//! End-to-end tests: start the real `ferrite` binary and talk RESP to it over TCP.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::Duration;

/// Core loops per test server: `FERRITE_TEST_THREADS`, default 2. CI also
/// runs the suite with 1 and 4.
fn threads() -> String {
    std::env::var("FERRITE_TEST_THREADS").unwrap_or_else(|_| "2".into())
}

/// A running server that is killed when the test ends.
struct Server {
    child: Child,
    addr: String,
    /// Kept open so later server output never hits a closed pipe.
    _stdout: BufReader<ChildStdout>,
}

impl Server {
    fn start() -> Server {
        Server::start_with(&[])
    }

    fn start_with(extra: &[&str]) -> Server {
        // Port 0 lets the OS pick a free port at bind time; the server prints
        // the address it got. Picking a port here and passing it on would race
        // with other tests starting servers in parallel.
        let mut child = Command::new(env!("CARGO_BIN_EXE_ferrite"))
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                "0",
                "--threads",
                &threads(),
            ])
            .args(extra)
            .stdout(Stdio::piped())
            .spawn()
            .expect("start ferrite");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut stdout = BufReader::new(stdout);
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        let addr = line
            .split_whitespace()
            .skip_while(|w| *w != "on")
            .nth(1)
            .unwrap_or_else(|| panic!("unexpected start-up line: {line:?}"))
            .to_string();
        Server {
            child,
            addr,
            _stdout: stdout,
        }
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

/// Read whatever arrives within a short time (for replies of unknown length).
fn read_some(conn: &mut TcpStream) -> Vec<u8> {
    conn.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    while let Ok(n) = conn.read(&mut chunk) {
        if n == 0 {
            break;
        }
        out.extend_from_slice(&chunk[..n]);
    }
    out
}

#[test]
fn huge_ttl_is_an_error_and_the_connection_survives() {
    let server = Server::start();
    let mut c = server.connect();
    roundtrip(&mut c, b"SET k v\r\n", b"+OK\r\n");
    roundtrip(
        &mut c,
        b"EXPIRE k 9223372036854775807\r\n",
        b"-ERR invalid expire time in 'expire' command\r\n",
    );
    roundtrip(&mut c, b"GET k\r\n", b"$1\r\nv\r\n");
}

#[test]
fn error_replies_cannot_inject_frames() {
    let server = Server::start();
    let mut c = server.connect();
    c.write_all(b"*1\r\n$12\r\nFOO\r\n+INJECT\r\nPING\r\n")
        .unwrap();
    let got = read_some(&mut c);
    // Exactly two replies: the sanitized error, then PONG.
    assert_eq!(
        got.windows(2).filter(|w| w == b"\r\n").count(),
        2,
        "{got:?}"
    );
    assert!(got.ends_with(b"+PONG\r\n"));
}

#[test]
fn http_requests_are_dropped() {
    let server = Server::start();
    let mut c = server.connect();
    c.write_all(b"POST / HTTP/1.1\r\nHost: localhost\r\n\r\nSET pwned 1\r\n")
        .unwrap();
    let _ = read_some(&mut c);
    let mut c2 = server.connect();
    roundtrip(&mut c2, b"EXISTS pwned\r\n", b":0\r\n");
}

#[test]
fn requirepass_is_enforced() {
    let server = Server::start_with(&["--requirepass", "s3cret"]);
    let mut c = server.connect();
    roundtrip(
        &mut c,
        b"GET k\r\n",
        b"-NOAUTH Authentication required.\r\n",
    );
    roundtrip(&mut c, b"AUTH s3cret\r\n", b"+OK\r\n");
    roundtrip(&mut c, b"GET k\r\n", b"$-1\r\n");
}

#[test]
fn large_pipelined_replies_are_streamed() {
    let server = Server::start();
    let mut c = server.connect();
    let value = vec![b'a'; 1 << 20];
    let mut set = format!("*3\r\n$3\r\nSET\r\n$1\r\nv\r\n${}\r\n", value.len()).into_bytes();
    set.extend_from_slice(&value);
    set.extend_from_slice(b"\r\n");
    roundtrip(&mut c, &set, b"+OK\r\n");
    // 200 GETs of a 1 MB value in one packet: replies must stream out as we
    // read them rather than pile up in server memory first.
    c.write_all(&b"GET v\r\n".repeat(200)).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut total = 0usize;
    let mut chunk = vec![0u8; 1 << 16];
    let expected = 200 * (value.len() + 12); // "$1048576\r\n" + value + "\r\n"
    while total < expected {
        let n = c.read(&mut chunk).unwrap();
        assert!(n > 0, "server closed early");
        total += n;
    }
    assert_eq!(total, expected);
}

#[test]
fn many_clients_on_all_cores_see_one_keyspace() {
    let server = Server::start();
    let clients = 16;
    let rounds = 250;
    std::thread::scope(|s| {
        for c in 0..clients {
            let server = &server;
            s.spawn(move || {
                let mut conn = server.connect();
                for i in 0..rounds {
                    let key = format!("c{c}:{i}");
                    let set = format!("*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n$1\r\nv\r\n", key.len());
                    roundtrip(&mut conn, set.as_bytes(), b"+OK\r\n");
                    conn.write_all(b"*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n")
                        .unwrap();
                    // An integer reply: ':' digits CRLF. Read up to the LF.
                    let mut byte = [0u8; 1];
                    loop {
                        conn.read_exact(&mut byte).unwrap();
                        if byte[0] == b'\n' {
                            break;
                        }
                    }
                }
            });
        }
    });
    let mut conn = server.connect();
    let total = (clients * rounds).to_string();
    let expected = format!("${}\r\n{total}\r\n", total.len());
    roundtrip(
        &mut conn,
        b"*2\r\n$3\r\nGET\r\n$7\r\ncounter\r\n",
        expected.as_bytes(),
    );
    let keys = (clients * rounds + 1).to_string();
    roundtrip(
        &mut conn,
        b"*1\r\n$6\r\nDBSIZE\r\n",
        format!(":{keys}\r\n").as_bytes(),
    );
}

#[test]
fn a_command_split_across_many_writes_is_served() {
    let server = Server::start();
    let mut conn = server.connect();
    conn.set_nodelay(true).unwrap();
    let cmd = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nhello\r\n";
    for b in cmd.chunks(3) {
        conn.write_all(b).unwrap();
        std::thread::sleep(Duration::from_millis(2));
    }
    roundtrip(
        &mut conn,
        b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
        b"+OK\r\n$5\r\nhello\r\n",
    );
}

#[test]
fn a_pipeline_larger_than_the_read_buffer_is_served_in_order() {
    // 3 MB of commands in one stream: many reads fill the shared buffer and
    // commands straddle its end, so their tails move to the connection.
    let server = Server::start();
    let mut conn = server.connect();
    let value = vec![b'v'; 1000];
    let count = 3000;
    let mut batch = Vec::new();
    for i in 0..count {
        let key = format!("big:{i:05}");
        batch.extend_from_slice(format!("*3\r\n$3\r\nSET\r\n$9\r\n{key}\r\n$1000\r\n").as_bytes());
        batch.extend_from_slice(&value);
        batch.extend_from_slice(b"\r\n");
    }
    let mut writer = conn.try_clone().unwrap();
    let sender = std::thread::spawn(move || writer.write_all(&batch).unwrap());
    let mut replies = vec![0u8; count * 5];
    conn.read_exact(&mut replies).unwrap();
    sender.join().unwrap();
    assert!(replies.chunks(5).all(|r| r == b"+OK\r\n"));
    let mut expected = b"$1000\r\n".to_vec();
    expected.extend_from_slice(&value);
    expected.extend_from_slice(b"\r\n");
    for key in ["big:00000", "big:01234", "big:02999"] {
        let get = format!("*2\r\n$3\r\nGET\r\n$9\r\n{key}\r\n");
        roundtrip(&mut conn, get.as_bytes(), &expected);
    }
}

#[test]
fn a_long_pipeline_runs_in_order_across_batches() {
    // More commands than one batch, all on one key: each must see the
    // effect of the one before it.
    let server = Server::start();
    let mut conn = server.connect();
    let mut send = Vec::new();
    let mut expected = Vec::new();
    for i in 1..=50 {
        send.extend_from_slice(b"*2\r\n$4\r\nINCR\r\n$3\r\nctr\r\n");
        expected.extend_from_slice(format!(":{i}\r\n").as_bytes());
        send.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nctr\r\n");
        let digits = i.to_string();
        expected.extend_from_slice(format!("${}\r\n{digits}\r\n", digits.len()).as_bytes());
    }
    roundtrip(&mut conn, &send, &expected);
}

#[test]
fn commands_after_quit_in_a_pipeline_do_not_run() {
    let server = Server::start();
    let mut conn = server.connect();
    conn.write_all(
        b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*1\r\n$4\r\nQUIT\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n2\r\n",
    )
    .unwrap();
    let mut replies = Vec::new();
    conn.read_to_end(&mut replies).unwrap();
    assert_eq!(replies, b"+OK\r\n+OK\r\n");
    let mut other = server.connect();
    roundtrip(
        &mut other,
        b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n",
        b"$1\r\n1\r\n",
    );
}
