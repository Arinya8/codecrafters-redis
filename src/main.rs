#![allow(unused_imports)]
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

type Store = Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>;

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

fn handle_client(mut stream: TcpStream, store: Store) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 512];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => pending.extend_from_slice(&chunk[..n]),
        }
        while let Some((args, used)) = parse_command(&pending) {
            pending.drain(..used);
            let name = args.first().map(|a| a.to_ascii_uppercase()).unwrap_or_default();
            let reply: Vec<u8> = match name.as_slice() {
                b"PING" => b"+PONG\r\n".to_vec(),
                b"ECHO" if args.len() >= 2 => bulk_string(&args[1]),
                b"SET" if args.len() >= 3 => {
                    store
                        .lock()
                        .unwrap()
                        .insert(args[1].clone(), args[2].clone());
                    b"+OK\r\n".to_vec()
                }
                b"GET" if args.len() >= 2 => {
                    let value = store.lock().unwrap().get(&args[1]).cloned();
                    match value {
                        Some(v) => bulk_string(&v),
                        None => b"$-1\r\n".to_vec(),
                    }
                }
                _ => b"-ERR unknown command\r\n".to_vec(),
            };
            if stream.write_all(&reply).is_err() {
                return;
            }
        }
    }
}

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("accepted new connection");
                let store = Arc::clone(&store);
                thread::spawn(move || handle_client(stream, store));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
