//! Ferrite: a fast in-memory key-value store that speaks the Redis protocol.

#![forbid(unsafe_code)]

mod cmd;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use ferrite_proto::{Frame, ParseError, parse_command};
use ferrite_store::Db;

const DEFAULT_ADDR: &str = "127.0.0.1:6380";

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let addr = std::env::args()
        .skip_while(|a| a != "--bind")
        .nth(1)
        .unwrap_or_else(|| DEFAULT_ADDR.to_string());

    let listener = TcpListener::bind(&addr).await?;
    println!("ferrite listening on {}", listener.local_addr()?);

    let db = Db::new();
    spawn_expiry_sweeper(db.clone());

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, peer) = accepted?;
                let db = db.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_client(socket, peer, db).await {
                        eprintln!("client {peer}: {e}");
                    }
                });
            }
            _ = tokio::signal::ctrl_c() => {
                println!("shutting down");
                return Ok(());
            }
        }
    }
}

/// Periodically drop keys whose TTL has passed, so memory is reclaimed
/// even for keys nobody reads again.
fn spawn_expiry_sweeper(db: Db) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            db.purge_expired();
        }
    });
}

/// Serve one client connection until it disconnects.
///
/// Reads into a buffer, executes every complete command found in it
/// (which handles pipelining), and writes all replies in one go.
async fn handle_client(mut socket: TcpStream, _peer: SocketAddr, db: Db) -> std::io::Result<()> {
    socket.set_nodelay(true)?;
    let mut buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut out: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut chunk = vec![0u8; 16 * 1024];

    loop {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);

        let mut consumed = 0;
        let mut quit = false;
        loop {
            match parse_command(&buf[consumed..]) {
                Ok((args, used)) => {
                    consumed += used;
                    if args.is_empty() {
                        continue;
                    }
                    if args[0].eq_ignore_ascii_case(b"QUIT") {
                        Frame::ok().encode(&mut out);
                        quit = true;
                        break;
                    }
                    cmd::execute(&db, args).encode(&mut out);
                }
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(msg)) => {
                    // Like Redis: report the protocol error and close the connection.
                    Frame::err(format!("ERR Protocol error: {msg}")).encode(&mut out);
                    quit = true;
                    break;
                }
            }
        }
        buf.drain(..consumed);

        if !out.is_empty() {
            socket.write_all(&out).await?;
            out.clear();
        }
        if quit {
            return Ok(());
        }
    }
}
