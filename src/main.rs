#![allow(unused_imports)]
use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Store = Arc<Mutex<HashMap<Vec<u8>, (Vec<u8>, Option<Instant>)>>>;
type Lists = Arc<Mutex<HashMap<Vec<u8>, Vec<Vec<u8>>>>>;
type Waiters = Arc<Mutex<HashMap<Vec<u8>, VecDeque<mpsc::Sender<Vec<u8>>>>>>;

/// One stream entry: its ID split into milliseconds and sequence, plus the field/value pairs.
struct StreamEntry {
    ms: u64,
    seq: u64,
    fields: Vec<(Vec<u8>, Vec<u8>)>,
}

type Streams = Arc<Mutex<HashMap<Vec<u8>, Vec<StreamEntry>>>>;

/// Whether this server was started as a replica (--replicaof given).
static IS_REPLICA: AtomicBool = AtomicBool::new(false);

/// The master's replication ID. A real server generates this per boot; the
/// challenge lets us hardcode it.
const REPL_ID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

/// One replica link: the socket that carries propagated commands, plus the last
/// offset that replica reported in a REPLCONF ACK.
struct ReplicaHandle {
    stream: TcpStream,
    ack: Arc<AtomicUsize>,
}

/// Connections that finished the handshake and now receive every write command.
type Replicas = Arc<Mutex<Vec<ReplicaHandle>>>;

/// Bytes of write commands handed to the replicas so far, and the offset the
/// last WAIT was answered at, so a WAIT with nothing new to wait for answers at
/// once instead of asking the replicas anything.
static MASTER_OFFSET: AtomicUsize = AtomicUsize::new(0);
static LAST_WAIT_OFFSET: AtomicUsize = AtomicUsize::new(0);

/// Where the RDB file lives, from --dir and --dbfilename. The defaults are the
/// ones a real server uses.
static RDB_DIR: OnceLock<String> = OnceLock::new();
static RDB_FILENAME: OnceLock<String> = OnceLock::new();

/// An empty RDB file (no keys in the database), sent to a replica after FULLRESYNC.
const EMPTY_RDB: [u8; 88] = [
    0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72,
    0x65, 0x64, 0x69, 0x73, 0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32,
    0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2d, 0x62, 0x69,
    0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2,
    0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d,
    0x65, 0x6d, 0xc2, 0xb0, 0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66,
    0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff, 0xf0, 0x6e, 0x3b, 0xfe,
    0xc0, 0xff, 0x5a, 0xa2,
];
/// Clients parked in a blocking XREAD. Each push wakes them all; each re-checks
/// its own keys and ignores the wake-up if nothing relevant arrived.
type StreamWaiters = Arc<Mutex<Vec<mpsc::Sender<()>>>>;
/// Per-key mutation counter, bumped on every write. WATCH records the counter it
/// saw, so a key that was written and then set back still counts as modified.
type Versions = Arc<Mutex<HashMap<Vec<u8>, u64>>>;

/// Try to parse one RESP array of bulk strings from the front of `buf`.
/// Returns the parsed arguments and the number of bytes consumed.
fn parse_command(buf: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    fn read_line(buf: &[u8], pos: usize) -> Option<(&[u8], usize)> {
        let rest = buf.get(pos..)?;
        let i = rest.windows(2).position(|w| w == b"\r\n")?;
        Some((&rest[..i], pos + i + 2))
    }
    if buf.first() != Some(&b'*') {
        return None;
    }
    let (line, mut pos) = read_line(buf, 0)?;
    let count: usize = std::str::from_utf8(&line[1..]).ok()?.parse().ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        if buf.get(pos) != Some(&b'$') {
            return None;
        }
        let (line, next) = read_line(buf, pos)?;
        let len: usize = std::str::from_utf8(&line[1..]).ok()?.parse().ok()?;
        pos = next;
        let end = pos.checked_add(len)?;
        if buf.len() < end + 2 {
            return None;
        }
        args.push(buf[pos..end].to_vec());
        pos = end + 2;
    }
    Some((args, pos))
}

fn bulk_string(value: &[u8]) -> Vec<u8> {
    let mut r = format!("${}\r\n", value.len()).into_bytes();
    r.extend_from_slice(value);
    r.extend_from_slice(b"\r\n");
    r
}

fn array(items: &[Vec<u8>]) -> Vec<u8> {
    let mut r = format!("*{}\r\n", items.len()).into_bytes();
    for item in items {
        r.extend_from_slice(&bulk_string(item));
    }
    r
}

/// A range bound: "<ms>-<seq>", or a bare "<ms>" where the sequence defaults to 0
/// for a start and to the largest possible value for an end.
fn parse_range_bound(raw: &[u8], is_end: bool) -> Option<(u64, u64)> {
    if raw == b"-" {
        return Some((0, 0));
    }
    if raw == b"+" {
        return Some((u64::MAX, u64::MAX));
    }
    let text = std::str::from_utf8(raw).ok()?;
    match text.split_once('-') {
        Some((ms, seq)) => Some((ms.parse().ok()?, seq.parse().ok()?)),
        None => Some((text.parse().ok()?, if is_end { u64::MAX } else { 0 })),
    }
}

fn parse_stream_id(raw: &[u8]) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(raw).ok()?;
    let (ms, seq) = text.split_once('-')?;
    Some((ms.parse().ok()?, seq.parse().ok()?))
}

fn parse_timeout(raw: &[u8]) -> Option<f64> {
    std::str::from_utf8(raw).ok()?.trim().parse().ok()
}

fn parse_int(raw: &[u8]) -> Option<i64> {
    std::str::from_utf8(raw).ok()?.trim().parse().ok()
}

/// Read an RDB file into the key, value and expiry triples it holds. A file
/// that is missing or cannot be read leaves the database empty, which is what a
/// fresh server does.
fn load_rdb(path: &Path) -> Vec<(Vec<u8>, Vec<u8>, Option<Instant>)> {
    let data = match std::fs::read(path) {
        Ok(data) => data,
        Err(_) => return Vec::new(),
    };
    let mut reader = RdbReader { data: &data, pos: 0 };
    match reader.take(9) {
        Some(header) if &header[..5] == b"REDIS" => {}
        _ => return Vec::new(),
    }
    let mut loaded = Vec::new();
    // An expiry opcode applies to the key that follows it.
    let mut expiry: Option<Instant> = None;
    while let Some(opcode) = reader.byte() {
        match opcode {
            // Auxiliary field: two strings, metadata only.
            0xFA => {
                if reader.string().is_none() || reader.string().is_none() {
                    break;
                }
            }
            // Database selector, then the resize hint: no keys in either.
            0xFE => {
                if reader.length().is_none() {
                    break;
                }
            }
            0xFB => {
                if reader.length().is_none() || reader.length().is_none() {
                    break;
                }
            }
            // Expiry in milliseconds, then in seconds.
            0xFC => match reader.take(8) {
                Some(bytes) => {
                    let ms = u64::from_le_bytes(bytes.try_into().unwrap());
                    expiry = deadline_from_unix_ms(ms);
                }
                None => break,
            },
            0xFD => match reader.take(4) {
                Some(bytes) => {
                    let secs = u32::from_le_bytes(bytes.try_into().unwrap());
                    expiry = deadline_from_unix_ms(secs as u64 * 1000);
                }
                None => break,
            },
            // A string value: the key, then its value.
            0x00 => {
                let key = match reader.string() {
                    Some(key) => key,
                    None => break,
                };
                let value = match reader.string() {
                    Some(value) => value,
                    None => break,
                };
                if let Some(deadline) = expiry {
                    // A key that expired before the file was read is not loaded.
                    if deadline > Instant::now() {
                        loaded.push((key, value, Some(deadline)));
                    }
                } else {
                    loaded.push((key, value, None));
                }
                expiry = None;
            }
            // End of file, or a value type this stage does not handle yet.
            _ => break,
        }
    }
    loaded
}

/// Turn a unix timestamp in milliseconds into an instant this process can wait
/// for. One already in the past becomes "now", so the key reads as gone.
fn deadline_from_unix_ms(ms: u64) -> Option<Instant> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let now_ms = now.as_millis() as u64;
    let delta = ms.saturating_sub(now_ms);
    Instant::now().checked_add(Duration::from_millis(delta))
}

/// A cursor over an RDB file's bytes.
struct RdbReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> RdbReader<'a> {
    fn byte(&mut self) -> Option<u8> {
        let byte = *self.data.get(self.pos)?;
        self.pos += 1;
        Some(byte)
    }

    fn take(&mut self, count: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(count)?;
        let slice = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    /// A length: the top two bits say how many bytes it occupies, and the
    /// 0x80/0x81 forms hold a big-endian length in the bytes that follow.
    fn length(&mut self) -> Option<usize> {
        let first = self.byte()?;
        match first >> 6 {
            0 => Some((first & 0x3F) as usize),
            1 => {
                let second = self.byte()?;
                Some((((first & 0x3F) as usize) << 8) | second as usize)
            }
            2 => match first {
                0x80 => {
                    let bytes = self.take(4)?;
                    Some(u32::from_be_bytes(bytes.try_into().ok()?) as usize)
                }
                0x81 => {
                    let bytes = self.take(8)?;
                    Some(u64::from_be_bytes(bytes.try_into().ok()?) as usize)
                }
                _ => None,
            },
            // 11 means the value itself is encoded, which only strings can be.
            _ => None,
        }
    }

    /// A string: either a length and that many bytes, or an integer packed into
    /// the length field.
    fn string(&mut self) -> Option<Vec<u8>> {
        let first = *self.data.get(self.pos)?;
        if first >> 6 != 3 {
            let len = self.length()?;
            return Some(self.take(len)?.to_vec());
        }
        self.pos += 1;
        match first & 0x3F {
            0 => {
                let byte = self.byte()? as i8;
                Some(byte.to_string().into_bytes())
            }
            1 => {
                let bytes = self.take(2)?;
                Some(i16::from_le_bytes(bytes.try_into().ok()?).to_string().into_bytes())
            }
            2 => {
                let bytes = self.take(4)?;
                Some(i32::from_le_bytes(bytes.try_into().ok()?).to_string().into_bytes())
            }
            // LZF-compressed strings do not appear in the files these stages
            // read, and this stage does not need their contents.
            _ => None,
        }
    }
}

/// Match a key against a KEYS pattern: `*` stands for any run of bytes and `?`
/// for exactly one.
fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    match pattern.first() {
        None => text.is_empty(),
        Some(b'*') => (0..=text.len()).any(|skip| glob_match(&pattern[1..], &text[skip..])),
        Some(b'?') => !text.is_empty() && glob_match(&pattern[1..], &text[1..]),
        Some(byte) => text.first() == Some(byte) && glob_match(&pattern[1..], &text[1..]),
    }
}

/// Hand newly available elements to clients blocked in BLPOP, oldest waiter first.
fn serve_waiters(
    lists: &mut HashMap<Vec<u8>, Vec<Vec<u8>>>,
    waiters: &mut HashMap<Vec<u8>, VecDeque<mpsc::Sender<Vec<u8>>>>,
    key: &[u8],
) {
    loop {
        if !waiters.get(key).map(|q| !q.is_empty()).unwrap_or(false) {
            break;
        }
        let item = match lists.get_mut(key) {
            Some(list) if !list.is_empty() => list.remove(0),
            _ => break,
        };
        match waiters.get_mut(key).and_then(|q| q.pop_front()) {
            Some(tx) => {
                // A waiter whose timeout already fired is gone; put the element
                // back and offer it to the next client in line.
                if let Err(mpsc::SendError(give_back)) = tx.send(item) {
                    if let Some(list) = lists.get_mut(key) {
                        list.insert(0, give_back);
                    }
                }
            }
            None => {
                if let Some(list) = lists.get_mut(key) {
                    list.insert(0, item);
                }
                break;
            }
        }
    }
    if waiters.get(key).map(|q| q.is_empty()).unwrap_or(false) {
        waiters.remove(key);
    }
}

fn notify_stream_waiters(waiters: &Mutex<Vec<mpsc::Sender<()>>>) {
    let mut parked = waiters.lock().unwrap();
    parked.retain(|tx| tx.send(()).is_ok());
}

/// Commands that change the dataset, and so have to reach every replica.
fn is_write_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"SET" | b"INCR" | b"RPUSH" | b"LPUSH" | b"LPOP" | b"BLPOP" | b"XADD" | b"DEL"
    )
}

/// Read the ACKs a replica sends back and remember the newest offset it reports.
fn replica_ack_reader(mut stream: TcpStream, ack: Arc<AtomicUsize>) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => pending.extend_from_slice(&chunk[..n]),
        }
        while let Some((args, used)) = parse_command(&pending) {
            pending.drain(..used);
            if args.len() >= 3
                && args[0].eq_ignore_ascii_case(b"REPLCONF")
                && args[1].eq_ignore_ascii_case(b"ACK")
            {
                if let Some(offset) = parse_int(&args[2]) {
                    ack.store(offset.max(0) as usize, Ordering::Relaxed);
                }
            }
        }
    }
}

/// Send one command's raw bytes to every connected replica, dropping any that
/// have gone away.
fn broadcast_command(replicas: &Replicas, raw: &[u8]) {
    let mut registered = replicas.lock().unwrap();
    let mut alive = Vec::with_capacity(registered.len());
    for mut replica in registered.drain(..) {
        if replica.stream.write_all(raw).is_ok() {
            alive.push(replica);
        }
    }
    *registered = alive;
}

/// Record that `key` was written.
fn touch(versions: &Versions, key: &[u8]) {
    let mut versions = versions.lock().unwrap();
    *versions.entry(key.to_vec()).or_insert(0) += 1;
}

/// Run one command against the shared data and return the bytes to send back.
fn dispatch(
    args: &[Vec<u8>],
    store: &Store,
    lists: &Lists,
    waiters: &Waiters,
    streams: &Streams,
    stream_waiters: &StreamWaiters,
    versions: &Versions,
) -> Vec<u8> {
    let name = args.first().map(|a| a.to_ascii_uppercase()).unwrap_or_default();
        match name.as_slice() {
        b"PING" => b"+PONG\r\n".to_vec(),
        b"ECHO" if args.len() >= 2 => bulk_string(&args[1]),
        b"SET" if args.len() >= 3 => {
            let mut expiry = None;
            let mut i = 3;
            while i + 1 < args.len() {
                let opt = args[i].to_ascii_uppercase();
                let n = std::str::from_utf8(&args[i + 1])
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok());
                match (opt.as_slice(), n) {
                    (b"PX", Some(ms)) => {
                        expiry = Instant::now().checked_add(Duration::from_millis(ms))
                    }
                    (b"EX", Some(s)) => {
                        expiry = Instant::now().checked_add(Duration::from_secs(s))
                    }
                    _ => {}
                }
                i += 2;
            }
            store
                .lock()
                .unwrap()
                .insert(args[1].clone(), (args[2].clone(), expiry));
            touch(versions, &args[1]);
            b"+OK\r\n".to_vec()
        }
        b"INCR" if args.len() == 2 => {
            let mut store = store.lock().unwrap();
            let expired = matches!(store.get(&args[1]), Some((_, Some(deadline))) if *deadline <= Instant::now());
            if expired {
                store.remove(&args[1]);
            }
            let current = store.get(&args[1]).map(|(value, expiry)| (value.clone(), *expiry));
            match current {
                Some((value, expiry)) => {
                    match std::str::from_utf8(&value).ok().and_then(|text| text.parse::<i64>().ok()) {
                        // Overflow is "out of range", the same error as a non-number.
                        Some(number) => match number.checked_add(1) {
                            Some(next) => {
                                // Keep any expiry the key already had.
                                store.insert(
                                    args[1].clone(),
                                    (next.to_string().into_bytes(), expiry),
                                );
                                touch(versions, &args[1]);
                                format!(":{}\r\n", next).into_bytes()
                            }
                            None => b"-ERR value is not an integer or out of range\r\n".to_vec(),
                        },
                        None => b"-ERR value is not an integer or out of range\r\n".to_vec(),
                    }
                }
                None => {
                    // A missing key starts counting at 1.
                    store.insert(args[1].clone(), (b"1".to_vec(), None));
                    touch(versions, &args[1]);
                    b":1\r\n".to_vec()
                }
            }
        }
        b"GET" if args.len() >= 2 => {
            let value = {
                let mut map = store.lock().unwrap();
                match map.get(&args[1]) {
                    Some((_, Some(t))) if *t <= Instant::now() => {
                        map.remove(&args[1]);
                        None
                    }
                    Some((v, _)) => Some(v.clone()),
                    None => None,
                }
            };
            match value {
                Some(v) => bulk_string(&v),
                None => b"$-1\r\n".to_vec(),
            }
        }
        b"RPUSH" if args.len() >= 3 => {
            let mut lists = lists.lock().unwrap();
            let len = {
                let list = lists.entry(args[1].clone()).or_default();
                for item in &args[2..] {
                    list.push(item.clone());
                }
                list.len()
            };
            touch(versions, &args[1]);
            let mut waiting = waiters.lock().unwrap();
            serve_waiters(&mut lists, &mut waiting, &args[1]);
            format!(":{}\r\n", len).into_bytes()
        }
        b"BLPOP" if args.len() == 3 => match parse_timeout(&args[2]) {
            Some(seconds) if seconds >= 0.0 => {
                let key = args[1].clone();
                let mut lists_guard = lists.lock().unwrap();
                let ready = match lists_guard.get_mut(&key) {
                    Some(list) if !list.is_empty() => Some(list.remove(0)),
                    _ => None,
                };
                if let Some(item) = ready {
                    touch(versions, &key);
                    array(&[key, item])
                } else {
                    let (tx, rx) = mpsc::channel();
                    {
                        let mut waiting = waiters.lock().unwrap();
                        waiting.entry(key.clone()).or_default().push_back(tx);
                    }
                    drop(lists_guard);
                    let received = if seconds == 0.0 {
                        rx.recv().ok()
                    } else {
                        rx.recv_timeout(Duration::from_secs_f64(seconds)).ok()
                    };
                    match received {
                        Some(item) => array(&[key, item]),
                        None => b"*-1\r\n".to_vec(),
                    }
                }
            }
            _ => b"-ERR timeout is not a float or out of range\r\n".to_vec(),
        },
        b"LPOP" if args.len() == 2 => {
            let mut lists = lists.lock().unwrap();
            let popped = lists
                .get_mut(&args[1])
                .and_then(|list| if list.is_empty() { None } else { Some(list.remove(0)) });
            if popped.is_some() {
                touch(versions, &args[1]);
            }
            if popped.is_some() && lists.get(&args[1]).map(|l| l.is_empty()).unwrap_or(false) {
                lists.remove(&args[1]);
            }
            match popped {
                Some(item) => bulk_string(&item),
                None => b"$-1\r\n".to_vec(),
            }
        }
        b"LPOP" if args.len() == 3 => match parse_int(&args[2]) {
            Some(count) if count >= 0 => {
                let mut lists = lists.lock().unwrap();
                let removed: Vec<Vec<u8>> = match lists.get_mut(&args[1]) {
                    Some(list) => {
                        let take = (count as usize).min(list.len());
                        list.drain(..take).collect()
                    }
                    None => Vec::new(),
                };
                if !removed.is_empty() {
                    touch(versions, &args[1]);
                }
                if lists.get(&args[1]).map(|l| l.is_empty()).unwrap_or(false) {
                    lists.remove(&args[1]);
                }
                array(&removed)
            }
            _ => b"-ERR value is not an integer or out of range\r\n".to_vec(),
        },
        b"XREAD"
            if args.len() >= 6
                && args[1].eq_ignore_ascii_case(b"BLOCK")
                && args[3].eq_ignore_ascii_case(b"STREAMS")
                && (args.len() - 4) % 2 == 0 =>
        {
            let timeout = parse_int(&args[2]).filter(|ms| *ms >= 0);
            let pairs = (args.len() - 4) / 2;
            let keys = &args[4..4 + pairs];
            let ids = &args[4 + pairs..];
            let mut bounds = Vec::with_capacity(pairs);
            let mut bad_id = false;
            for (position, id) in ids.iter().enumerate() {
                // "$" means "only what arrives from now on", so it resolves to the
                // stream's newest ID at the moment the command is handled.
                if id == b"$" {
                    let streams_guard = streams.lock().unwrap();
                    let top = streams_guard
                        .get(&keys[position])
                        .and_then(|entries| entries.last())
                        .map(|entry| (entry.ms, entry.seq))
                        .unwrap_or((0, 0));
                    bounds.push(top);
                    continue;
                }
                match parse_range_bound(id, false) {
                    Some(bound) => bounds.push(bound),
                    None => {
                        bad_id = true;
                        break;
                    }
                }
            }
            if timeout.is_none() || bad_id {
                b"-ERR invalid BLOCK argument\r\n".to_vec()
            } else {
                let scan = |keys: &[Vec<u8>], bounds: &[(u64, u64)]| -> Option<Vec<u8>> {
                    let streams_guard = streams.lock().unwrap();
                    let mut found: Vec<(&Vec<u8>, Vec<&StreamEntry>)> = Vec::new();
                    for (key, after) in keys.iter().zip(bounds.iter()) {
                        let matching: Vec<&StreamEntry> = streams_guard
                            .get(key)
                            .map(|entries| {
                                entries.iter().filter(|e| (e.ms, e.seq) > *after).collect()
                            })
                            .unwrap_or_default();
                        if !matching.is_empty() {
                            found.push((key, matching));
                        }
                    }
                    if found.is_empty() {
                        None
                    } else {
                        let mut reply = Vec::new();
                        reply.extend_from_slice(format!("*{}\r\n", found.len()).as_bytes());
                        for (key, matching) in found {
                            reply.extend_from_slice(b"*2\r\n");
                            reply.extend_from_slice(&bulk_string(key));
                            reply.extend_from_slice(format!("*{}\r\n", matching.len()).as_bytes());
                            for entry in matching {
                                reply.extend_from_slice(b"*2\r\n");
                                reply.extend_from_slice(
                                    &bulk_string(format!("{}-{}", entry.ms, entry.seq).as_bytes()),
                                );
                                reply.extend_from_slice(
                                    format!("*{}\r\n", entry.fields.len() * 2).as_bytes(),
                                );
                                for (field, value) in &entry.fields {
                                    reply.extend_from_slice(&bulk_string(field));
                                    reply.extend_from_slice(&bulk_string(value));
                                }
                            }
                        }
                        Some(reply)
                    }
                };
                if let Some(reply) = scan(keys, &bounds) {
                    reply
                } else {
                    let (tx, rx) = mpsc::channel();
                    stream_waiters.lock().unwrap().push(tx);
                    let deadline = match timeout {
                        Some(0) => None,
                        Some(ms) => Some(Instant::now() + Duration::from_millis(ms as u64)),
                        None => None,
                    };
                    loop {
                        let woken = match deadline {
                            Some(end) => {
                                let now = Instant::now();
                                if now >= end {
                                    break b"*-1\r\n".to_vec();
                                }
                                rx.recv_timeout(end - now).is_ok()
                            }
                            // BLOCK 0: wait until an entry shows up, however long that takes.
                            None => rx.recv().is_ok(),
                        };
                        if let Some(reply) = scan(keys, &bounds) {
                            break reply;
                        }
                        if !woken {
                            break b"*-1\r\n".to_vec();
                        }
                    }
                }
            }
        }
        b"XREAD"
            if args.len() >= 4
                && (args.len() - 2) % 2 == 0
                && args[1].eq_ignore_ascii_case(b"STREAMS") =>
        {
            let pairs = (args.len() - 2) / 2;
            let keys = &args[2..2 + pairs];
            let ids = &args[2 + pairs..];
            let mut bounds = Vec::with_capacity(pairs);
            let mut bad_id = false;
            for id in ids {
                match parse_range_bound(id, false) {
                    Some(bound) => bounds.push(bound),
                    None => {
                        bad_id = true;
                        break;
                    }
                }
            }
            if bad_id {
                b"-ERR invalid stream ID\r\n".to_vec()
            } else {
                let streams_guard = streams.lock().unwrap();
                // XREAD is exclusive: only entries newer than the given ID.
                // Streams with nothing new are left out of the reply.
                let mut found: Vec<(&Vec<u8>, Vec<&StreamEntry>)> = Vec::new();
                for (key, after) in keys.iter().zip(bounds.iter()) {
                    let matching: Vec<&StreamEntry> = streams_guard
                        .get(key)
                        .map(|entries| {
                            entries.iter().filter(|e| (e.ms, e.seq) > *after).collect()
                        })
                        .unwrap_or_default();
                    if !matching.is_empty() {
                        found.push((key, matching));
                    }
                }
                if found.is_empty() {
                    b"*-1\r\n".to_vec()
                } else {
                    let mut reply = Vec::new();
                    reply.extend_from_slice(format!("*{}\r\n", found.len()).as_bytes());
                    for (key, matching) in found {
                        reply.extend_from_slice(b"*2\r\n");
                        reply.extend_from_slice(&bulk_string(key));
                        reply.extend_from_slice(format!("*{}\r\n", matching.len()).as_bytes());
                        for entry in matching {
                            reply.extend_from_slice(b"*2\r\n");
                            reply.extend_from_slice(
                                &bulk_string(format!("{}-{}", entry.ms, entry.seq).as_bytes()),
                            );
                            reply.extend_from_slice(
                                format!("*{}\r\n", entry.fields.len() * 2).as_bytes(),
                            );
                            for (field, value) in &entry.fields {
                                reply.extend_from_slice(&bulk_string(field));
                                reply.extend_from_slice(&bulk_string(value));
                            }
                        }
                    }
                    reply
                }
            }
        }
        b"XRANGE" if args.len() == 4 => {
            match (
                parse_range_bound(&args[2], false),
                parse_range_bound(&args[3], true),
            ) {
                (Some(start), Some(end)) => {
                    let streams_guard = streams.lock().unwrap();
                    let mut reply = Vec::new();
                    let matching: Vec<&StreamEntry> = streams_guard
                        .get(&args[1])
                        .map(|entries| {
                            entries
                                .iter()
                                .filter(|e| (e.ms, e.seq) >= start && (e.ms, e.seq) <= end)
                                .collect()
                        })
                        .unwrap_or_default();
                    reply.extend_from_slice(format!("*{}\r\n", matching.len()).as_bytes());
                    for entry in matching {
                        reply.extend_from_slice(b"*2\r\n");
                        reply.extend_from_slice(
                            &bulk_string(format!("{}-{}", entry.ms, entry.seq).as_bytes()),
                        );
                        reply.extend_from_slice(
                            format!("*{}\r\n", entry.fields.len() * 2).as_bytes(),
                        );
                        for (field, value) in &entry.fields {
                            reply.extend_from_slice(&bulk_string(field));
                            reply.extend_from_slice(&bulk_string(value));
                        }
                    }
                    reply
                }
                _ => b"-ERR invalid stream ID\r\n".to_vec(),
            }
        }
        b"XADD" if args.len() >= 5 && args.len() % 2 == 1 && args[2] == b"*" => {
            let mut streams_guard = streams.lock().unwrap();
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|since_epoch| since_epoch.as_millis() as u64)
                .unwrap_or(0);
            // Use the wall clock, unless the stream is already ahead of it, and
            // bump the sequence when that millisecond is already taken.
            let (ms, seq) = match streams_guard.get(&args[1]).and_then(|e| e.last()) {
                Some(top) if top.ms >= now_ms => (top.ms, top.seq + 1),
                _ => (now_ms, 0),
            };
            let fields: Vec<(Vec<u8>, Vec<u8>)> = args[3..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect();
            streams_guard
                .entry(args[1].clone())
                .or_default()
                .push(StreamEntry { ms, seq, fields });
            touch(versions, &args[1]);
            notify_stream_waiters(&stream_waiters);
            bulk_string(format!("{}-{}", ms, seq).as_bytes())
        }
        b"XADD" if args.len() >= 5 && args.len() % 2 == 1 && args[2].ends_with(b"-*") => {
            let ms_part = &args[2][..args[2].len() - 2];
            match std::str::from_utf8(ms_part).ok().and_then(|t| t.parse::<u64>().ok()) {
                Some(ms) => {
                    let mut streams_guard = streams.lock().unwrap();
                    let (usable, seq) = match streams_guard.get(&args[1]) {
                        Some(entries) => {
                            let top_ms = entries.last().map(|e| e.ms).unwrap_or(0);
                            let usable = entries.is_empty() || ms >= top_ms;
                            // Continue the sequence for this millisecond, or start
                            // it: 1 when the time part is 0, 0 otherwise.
                            let next = entries
                                .iter()
                                .filter(|e| e.ms == ms)
                                .map(|e| e.seq)
                                .max()
                                .map(|last| last + 1)
                                .unwrap_or(if ms == 0 { 1 } else { 0 });
                            (usable, next)
                        }
                        None => (true, if ms == 0 { 1 } else { 0 }),
                    };
                    if !usable {
                        b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".to_vec()
                    } else {
                        let fields: Vec<(Vec<u8>, Vec<u8>)> = args[3..]
                            .chunks(2)
                            .map(|pair| (pair[0].clone(), pair[1].clone()))
                            .collect();
                        streams_guard
                            .entry(args[1].clone())
                            .or_default()
                            .push(StreamEntry { ms, seq, fields });
                        touch(versions, &args[1]);
                        notify_stream_waiters(&stream_waiters);
                        bulk_string(format!("{}-{}", ms, seq).as_bytes())
                    }
                }
                None => b"-ERR invalid stream ID\r\n".to_vec(),
            }
        }
        b"XADD" if args.len() >= 5 && args.len() % 2 == 1 => {
            match parse_stream_id(&args[2]) {
                Some((0, 0)) => {
                    b"-ERR The ID specified in XADD must be greater than 0-0\r\n".to_vec()
                }
                Some((ms, seq)) => {
                    let mut streams_guard = streams.lock().unwrap();
                    // A new entry's ID has to beat the newest one already in the stream.
                    let newer_than_top = match streams_guard.get(&args[1]).and_then(|e| e.last()) {
                        Some(top) => ms > top.ms || (ms == top.ms && seq > top.seq),
                        None => true,
                    };
                    if !newer_than_top {
                        b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".to_vec()
                    } else {
                        let fields: Vec<(Vec<u8>, Vec<u8>)> = args[3..]
                            .chunks(2)
                            .map(|pair| (pair[0].clone(), pair[1].clone()))
                            .collect();
                        streams_guard
                            .entry(args[1].clone())
                            .or_default()
                            .push(StreamEntry { ms, seq, fields });
                        touch(versions, &args[1]);
                        notify_stream_waiters(&stream_waiters);
                        bulk_string(&args[2])
                    }
                }
                None => b"-ERR invalid stream ID\r\n".to_vec(),
            }
        }
        b"TYPE" if args.len() == 2 => {
            let is_string = {
                let mut store = store.lock().unwrap();
                match store.get(&args[1]) {
                    Some((_, Some(deadline))) if *deadline <= Instant::now() => {
                        store.remove(&args[1]);
                        false
                    }
                    Some(_) => true,
                    None => false,
                }
            };
            if is_string {
                b"+string\r\n".to_vec()
            } else if lists
                .lock()
                .unwrap()
                .get(&args[1])
                .map(|list| !list.is_empty())
                .unwrap_or(false)
            {
                b"+list\r\n".to_vec()
            } else if streams.lock().unwrap().contains_key(&args[1]) {
                b"+stream\r\n".to_vec()
            } else {
                b"+none\r\n".to_vec()
            }
        }
        b"LLEN" if args.len() == 2 => {
            let lists = lists.lock().unwrap();
            let len = lists.get(&args[1]).map(|l| l.len()).unwrap_or(0);
            format!(":{}\r\n", len).into_bytes()
        }
        b"LPUSH" if args.len() >= 3 => {
            let mut lists = lists.lock().unwrap();
            let len = {
                let list = lists.entry(args[1].clone()).or_default();
                for item in &args[2..] {
                    list.insert(0, item.clone());
                }
                list.len()
            };
            touch(versions, &args[1]);
            let mut waiting = waiters.lock().unwrap();
            serve_waiters(&mut lists, &mut waiting, &args[1]);
            format!(":{}\r\n", len).into_bytes()
        }
        b"LRANGE" if args.len() == 4 => {
            match (parse_int(&args[2]), parse_int(&args[3])) {
                (Some(start), Some(stop)) => {
                    let lists = lists.lock().unwrap();
                    let selected: Vec<Vec<u8>> = match lists.get(&args[1]) {
                        Some(list) => {
                            let len = list.len() as i64;
                            // Negative indexes count from the end; one that falls before
                            // the first element is treated as index 0.
                            let resolve = |i: i64| if i < 0 { (len + i).max(0) } else { i };
                            let start = resolve(start);
                            let stop = resolve(stop);
                            if start < len && start <= stop {
                                let end = stop.min(len - 1);
                                list[start as usize..=end as usize].to_vec()
                            } else {
                                Vec::new()
                            }
                        }
                        None => Vec::new(),
                    };
                    array(&selected)
                }
                _ => b"-ERR value is not an integer or out of range\r\n".to_vec(),
            }
        }
        // KEYS lists the keys that match a pattern, leaving out the expired.
        b"KEYS" if args.len() == 2 => {
            let now = Instant::now();
            let map = store.lock().unwrap();
            let keys: Vec<Vec<u8>> = map
                .iter()
                .filter(|(_, (_, deadline))| match deadline {
                    Some(deadline) => *deadline > now,
                    None => true,
                })
                .map(|(key, _)| key.clone())
                .filter(|key| glob_match(&args[1], key))
                .collect();
            array(&keys)
        }
        // CONFIG GET answers with the parameter names and values as a flat
        // array. Only the two RDB settings exist so far.
        b"CONFIG" if args.len() >= 3 && args[1].eq_ignore_ascii_case(b"GET") => {
            let mut pairs: Vec<Vec<u8>> = Vec::new();
            for param in &args[2..] {
                let value = if param.eq_ignore_ascii_case(b"dir") {
                    RDB_DIR.get().cloned().unwrap_or_else(|| ".".to_string())
                } else if param.eq_ignore_ascii_case(b"dbfilename") {
                    RDB_FILENAME
                        .get()
                        .cloned()
                        .unwrap_or_else(|| "dump.rdb".to_string())
                } else {
                    continue;
                };
                pairs.push(param.to_ascii_lowercase());
                pairs.push(value.into_bytes());
            }
            array(&pairs)
        }
        // As a master, the arguments of REPLCONF do not matter yet: acknowledge it.
        b"REPLCONF" => b"+OK\r\n".to_vec(),
        // INFO answers with the replication section; only the role key matters so
        // far, the rest of the fields come in later stages.
        b"INFO" => {
            let role = if IS_REPLICA.load(Ordering::Relaxed) {
                "slave"
            } else {
                "master"
            };
            bulk_string(
                format!(
                    "# Replication\r\nrole:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:0\r\n",
                    role, REPL_ID
                )
                .as_bytes(),
            )
        }
        _ => b"-ERR unknown command\r\n".to_vec(),
        }
}

fn handle_client(
    mut stream: TcpStream,
    store: Store,
    lists: Lists,
    waiters: Waiters,
    streams: Streams,
    stream_waiters: StreamWaiters,
    versions: Versions,
    replicas: Replicas,
) {
    let mut pending: Vec<u8> = Vec::new();
    // Whether this connection has an open transaction (MULTI seen, no EXEC yet),
    // and the commands it has queued up so far.
    let mut multi_open = false;
    let mut queued: Vec<Vec<Vec<u8>>> = Vec::new();
    // Keys this connection is watching, with the mutation counter each one had
    // when WATCH was called.
    let mut watched: HashMap<Vec<u8>, u64> = HashMap::new();
    // Set once this connection turns into a replica link, whose read side then
    // belongs to a thread of its own.
    let mut replica_ack: Option<Arc<AtomicUsize>> = None;
    let mut chunk = [0u8; 512];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => pending.extend_from_slice(&chunk[..n]),
        }
        while let Some((args, used)) = parse_command(&pending) {
            let raw = pending[..used].to_vec();
            pending.drain(..used);
            let name = args.first().map(|a| a.to_ascii_uppercase()).unwrap_or_default();
            let reply: Vec<u8> = if multi_open {
                if name.as_slice() == b"EXEC" && args.len() == 1 {
                    // A watched key that was written since WATCH aborts the whole
                    // transaction: nothing runs and the reply is a null array.
                    let dirty = {
                        let current = versions.lock().unwrap();
                        watched
                            .iter()
                            .any(|(key, seen)| current.get(key).copied().unwrap_or(0) != *seen)
                    };
                    if dirty {
                        multi_open = false;
                        queued.clear();
                        watched.clear();
                        b"*-1\r\n".to_vec()
                    } else {
                        // EXEC runs every queued command in order and answers with
                        // the array of their replies.
                        multi_open = false;
                        watched.clear();
                        let queued_commands = std::mem::take(&mut queued);
                        let mut out = format!("*{}\r\n", queued_commands.len()).into_bytes();
                        for command in &queued_commands {
                            out.extend_from_slice(&dispatch(
                                command,
                                &store,
                                &lists,
                                &waiters,
                                &streams,
                                &stream_waiters,
                                &versions,
                            ));
                        }
                        out
                    }
                } else if name.as_slice() == b"MULTI" && args.len() == 1 {
                    b"+OK\r\n".to_vec()
                } else if name.as_slice() == b"DISCARD" && args.len() == 1 {
                    // DISCARD throws away everything queued, closes the transaction
                    // and drops the watched keys, just like EXEC does.
                    multi_open = false;
                    queued.clear();
                    watched.clear();
                    b"+OK\r\n".to_vec()
                } else if name.as_slice() == b"WATCH" && args.len() >= 2 {
                    // WATCH has to come before MULTI, so it is rejected once the
                    // transaction has started.
                    b"-ERR WATCH inside MULTI is not allowed\r\n".to_vec()
                } else {
                    // Inside a transaction a normal command is only queued: it
                    // answers QUEUED and leaves the data untouched.
                    queued.push(args.clone());
                    b"+QUEUED\r\n".to_vec()
                }
            } else if name.as_slice() == b"EXEC" && args.len() == 1 {
                b"-ERR EXEC without MULTI\r\n".to_vec()
            } else if name.as_slice() == b"DISCARD" && args.len() == 1 {
                b"-ERR DISCARD without MULTI\r\n".to_vec()
            } else if name.as_slice() == b"MULTI" && args.len() == 1 {
                multi_open = true;
                queued.clear();
                b"+OK\r\n".to_vec()
            } else if name.as_slice() == b"PSYNC" {
                // As a master we cannot do a partial sync, so every PSYNC gets a
                // full one: the FULLRESYNC line, then the empty RDB file as
                // $<len>\r\n<bytes> (no trailing CRLF, not a RESP bulk string).
                // From here on this connection receives every write command.
                let ack = Arc::new(AtomicUsize::new(0));
                if let Ok(handle) = stream.try_clone() {
                    replicas.lock().unwrap().push(ReplicaHandle {
                        stream: handle,
                        ack: Arc::clone(&ack),
                    });
                }
                replica_ack = Some(ack);
                let mut reply = format!("+FULLRESYNC {} 0\r\n", REPL_ID).into_bytes();
                reply.extend_from_slice(format!("${}\r\n", EMPTY_RDB.len()).as_bytes());
                reply.extend_from_slice(&EMPTY_RDB);
                reply
            } else if name.as_slice() == b"WAIT" && args.len() == 3 {
                // WAIT counts the replicas that have processed every write sent
                // before it. Only a write since the last WAIT makes the master
                // ask the replicas how far they have got.
                let want = parse_int(&args[1]).unwrap_or(0).max(0) as usize;
                let timeout = parse_int(&args[2]).unwrap_or(0).max(0) as u64;
                let offset = MASTER_OFFSET.load(Ordering::Relaxed);
                if offset != LAST_WAIT_OFFSET.swap(offset, Ordering::Relaxed) {
                    let mut registered = replicas.lock().unwrap();
                    for replica in registered.iter_mut() {
                        let _ = replica.stream.write_all(
                            b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n",
                        );
                    }
                }
                let deadline = Instant::now() + Duration::from_millis(timeout);
                loop {
                    let count = {
                        let registered = replicas.lock().unwrap();
                        registered
                            .iter()
                            .filter(|replica| replica.ack.load(Ordering::Relaxed) >= offset)
                            .count()
                    };
                    if count >= want || Instant::now() >= deadline {
                        break format!(":{}\r\n", count).into_bytes();
                    }
                    thread::sleep(Duration::from_millis(5));
                }
            } else if name.as_slice() == b"UNWATCH" && args.len() == 1 {
                // UNWATCH drops every watched key, so later changes to them no
                // longer abort a transaction.
                watched.clear();
                b"+OK\r\n".to_vec()
            } else if name.as_slice() == b"WATCH" && args.len() >= 2 {
                // Outside a transaction WATCH records each key with the counter
                // it has right now.
                {
                    let current = versions.lock().unwrap();
                    for key in &args[1..] {
                        let seen = current.get(key).copied().unwrap_or(0);
                        watched.entry(key.clone()).or_insert(seen);
                    }
                }
                b"+OK\r\n".to_vec()
            } else {
                dispatch(&args, &store, &lists, &waiters, &streams, &stream_waiters, &versions)
            };
            if stream.write_all(&reply).is_err() {
                return;
            }
            if let Some(ack) = replica_ack.take() {
                // From here the link only carries ACKs, so a thread of its own
                // reads them and this loop is finished with the connection.
                if let Ok(read_side) = stream.try_clone() {
                    thread::spawn(move || replica_ack_reader(read_side, ack));
                }
                return;
            }
            if is_write_command(&name) {
                MASTER_OFFSET.fetch_add(raw.len(), Ordering::Relaxed);
                broadcast_command(&replicas, &raw);
            }
        }
    }
}

/// Talk to the master: connect, then send the first handshake step. The
/// connection is kept open for the later handshake steps.
/// Wait for one reply line from the master, giving up after a couple of seconds
/// so a quiet master cannot stall the handshake.
fn wait_reply(stream: &mut TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                line.push(byte[0]);
                if line.ends_with(b"\r\n") {
                    break;
                }
            }
        }
    }
}

fn replica_handshake(
    host: String,
    port: u16,
    own_port: u16,
    store: Store,
    lists: Lists,
    waiters: Waiters,
    streams: Streams,
    stream_waiters: StreamWaiters,
    versions: Versions,
) {
    let mut connected = None;
    for _ in 0..50 {
        match TcpStream::connect((host.as_str(), port)) {
            Ok(stream) => {
                connected = Some(stream);
                break;
            }
            Err(_) => thread::sleep(Duration::from_millis(200)),
        }
    }
    let mut stream = match connected {
        Some(stream) => stream,
        None => return,
    };
    // Step 1 of the handshake: PING, encoded as a RESP array.
    if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
        return;
    }
    wait_reply(&mut stream);
    // Step 2: tell the master which port we listen on, then our capabilities.
    let listening_port = own_port.to_string();
    let replconf_port = format!(
        "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n",
        listening_port.len(),
        listening_port
    );
    if stream.write_all(replconf_port.as_bytes()).is_err() {
        return;
    }
    wait_reply(&mut stream);
    if stream
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n")
        .is_err()
    {
        return;
    }
    wait_reply(&mut stream);
    // Step 3: ask for a full sync; "?" and -1 mean "I have nothing yet".
    if stream
        .write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
        .is_err()
    {
        return;
    }
    wait_reply(&mut stream);
    // The FULLRESYNC line came first. The RDB file follows it on this same
    // connection, and after that the master sends the commands it propagates.
    let _ = stream.set_read_timeout(None);
    replica_apply_stream(
        stream,
        store,
        lists,
        waiters,
        streams,
        stream_waiters,
        versions,
    );
}

/// Read what the master sends after the handshake: the RDB file first, then the
/// commands it propagates. Each propagated command is applied exactly like a
/// client command, except that nothing is written back to the master.
fn replica_apply_stream(
    mut stream: TcpStream,
    store: Store,
    lists: Lists,
    waiters: Waiters,
    streams: Streams,
    stream_waiters: StreamWaiters,
    versions: Versions,
) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut rdb_skipped = false;
    // Bytes of replicated commands processed so far, which is the offset the
    // master is told about when it asks for an ACK.
    let mut offset: usize = 0;
    loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => pending.extend_from_slice(&chunk[..n]),
        }
        if !rdb_skipped {
            // The RDB is a $<len> header followed by <len> raw bytes with no
            // trailing CRLF, so it cannot be read as a normal bulk string. A
            // command can arrive in the same segment, so only the file is
            // dropped and whatever follows stays in the buffer.
            let (header_end, len) = match pending.windows(2).position(|w| w == b"\r\n") {
                Some(pos) if pending.first() == Some(&b'$') => {
                    match std::str::from_utf8(&pending[1..pos])
                        .ok()
                        .and_then(|s| s.parse::<usize>().ok())
                    {
                        Some(len) => (pos, len),
                        None => return,
                    }
                }
                _ => continue,
            };
            let body = header_end + 2;
            if pending.len() < body + len {
                continue;
            }
            pending.drain(..body + len);
            rdb_skipped = true;
        }
        while let Some((args, used)) = parse_command(&pending) {
            pending.drain(..used);
            if args.is_empty() {
                continue;
            }
            let name = args[0].to_ascii_uppercase();
            if name == b"REPLCONF"
                && args.len() >= 2
                && args[1].eq_ignore_ascii_case(b"GETACK")
            {
                // The master asks how much of the stream we have processed. The
                // request itself is not part of the offset it is asking about,
                // but it counts towards the next one.
                let digits = offset.to_string();
                let reply = format!(
                    "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
                    digits.len(),
                    digits
                );
                offset += used;
                if stream.write_all(reply.as_bytes()).is_err() {
                    return;
                }
                continue;
            }
            offset += used;
            // Every other reply is thrown away: a replica answers the master
            // only for GETACK.
            let _ = dispatch(
                &args,
                &store,
                &lists,
                &waiters,
                &streams,
                &stream_waiters,
                &versions,
            );
        }
    }
}

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    let lists: Lists = Arc::new(Mutex::new(HashMap::new()));
    let waiters: Waiters = Arc::new(Mutex::new(HashMap::new()));
    let streams: Streams = Arc::new(Mutex::new(HashMap::new()));
    let stream_waiters: StreamWaiters = Arc::new(Mutex::new(Vec::new()));
    let versions: Versions = Arc::new(Mutex::new(HashMap::new()));
    let replicas: Replicas = Arc::new(Mutex::new(Vec::new()));
    // The tester may pass --port to run several servers at once; 6379 is the default.
    let mut port: u16 = 6379;
    // Where the master lives when this server was started with --replicaof.
    let mut master: Option<(String, u16)> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--port" {
            if let Some(value) = args.next() {
                if let Ok(parsed) = value.parse() {
                    port = parsed;
                }
            }
        } else if arg == "--dir" {
            if let Some(value) = args.next() {
                let _ = RDB_DIR.set(value);
            }
        } else if arg == "--dbfilename" {
            if let Some(value) = args.next() {
                let _ = RDB_FILENAME.set(value);
            }
        } else if arg == "--replicaof" {
            // The value is "<host> <port>".
            if let Some(value) = args.next() {
                IS_REPLICA.store(true, Ordering::Relaxed);
                let mut parts = value.split_whitespace();
                if let (Some(host), Some(master_port)) = (parts.next(), parts.next()) {
                    if let Ok(parsed) = master_port.parse() {
                        master = Some((host.to_string(), parsed));
                    }
                }
            }
        }
    }
    // Load whatever the RDB file holds, so a restart keeps the dataset.
    {
        let dir = RDB_DIR.get().cloned().unwrap_or_else(|| ".".to_string());
        let filename = RDB_FILENAME
            .get()
            .cloned()
            .unwrap_or_else(|| "dump.rdb".to_string());
        let path = Path::new(&dir).join(&filename);
        let loaded = load_rdb(&path);
        if !loaded.is_empty() {
            let mut map = store.lock().unwrap();
            for (key, value, expiry) in loaded {
                map.insert(key, (value, expiry));
            }
        }
    }
    if let Some((host, master_port)) = master {
        // The replica applies what the master propagates, so the handshake
        // thread needs the same shared state the clients use.
        let store = Arc::clone(&store);
        let lists = Arc::clone(&lists);
        let waiters = Arc::clone(&waiters);
        let streams = Arc::clone(&streams);
        let stream_waiters = Arc::clone(&stream_waiters);
        let versions = Arc::clone(&versions);
        thread::spawn(move || {
            replica_handshake(
                host,
                master_port,
                port,
                store,
                lists,
                waiters,
                streams,
                stream_waiters,
                versions,
            )
        });
    }
    let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("accepted new connection");
                let store = Arc::clone(&store);
                let lists = Arc::clone(&lists);
                let waiters = Arc::clone(&waiters);
                let streams = Arc::clone(&streams);
                let stream_waiters = Arc::clone(&stream_waiters);
                let versions = Arc::clone(&versions);
                let replicas = Arc::clone(&replicas);
                thread::spawn(move || {
                    handle_client(
                        stream,
                        store,
                        lists,
                        waiters,
                        streams,
                        stream_waiters,
                        versions,
                        replicas,
                    )
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
