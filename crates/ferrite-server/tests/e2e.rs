//! End-to-end tests: start the real `ferrite` binary and talk RESP to it over TCP.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

/// A running server that is killed when the test ends.
struct Server {
    child: Child,
    addr: String,
}

impl Server {
    fn start() -> Server {
        // Ask the OS for a free port, then hand it to the server.
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = format!("127.0.0.1:{port}");
        let child = Command::new(env!("CARGO_BIN_EXE_ferrite"))
            .args(["--bind", &addr])
            .spawn()
            .expect("start ferrite");
        let deadline = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(&addr).is_err() {
            assert!(Instant::now() < deadline, "ferrite did not start on {addr}");
            std::thread::sleep(Duration::from_millis(20));
        }
        Server { child, addr }
    }

    fn connect(&self) -> TcpStream {
        let s = TcpStream::connect(&self.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Send raw bytes and read until `expected.len()` bytes arrive.
fn roundtrip(conn: &mut TcpStream, send: &[u8], expected: &[u8]) {
    conn.write_all(send).unwrap();
    let mut got = vec![0u8; expected.len()];
    conn.read_exact(&mut got).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(expected)
    );
}

#[test]
fn set_get_over_tcp() {
    let server = Server::start();
    let mut c = server.connect();
    roundtrip(
        &mut c,
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n",
        b"+OK\r\n",
    );
    roundtrip(
        &mut c,
        b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
        b"$5\r\nhello\r\n",
    );
}

#[test]
fn pipelined_replies_keep_order() {
    let server = Server::start();
    let mut c = server.connect();
    roundtrip(
        &mut c,
        b"INCR n\r\nINCR n\r\nGET n\r\nPING\r\n",
        b":1\r\n:2\r\n$1\r\n2\r\n+PONG\r\n",
    );
}
