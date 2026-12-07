#![allow(unused_imports)]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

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

fn handle_client(mut stream: TcpStream) {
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
                b"ECHO" if args.len() >= 2 => {
                    let mut r = format!("${}\r\n", args[1].len()).into_bytes();
                    r.extend_from_slice(&args[1]);
                    r.extend_from_slice(b"\r\n");
                    r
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

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("accepted new connection");
                thread::spawn(move || handle_client(stream));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
