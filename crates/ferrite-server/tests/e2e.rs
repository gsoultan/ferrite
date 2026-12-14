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

/// Socket I/O of the test servers: `FERRITE_TEST_IO` (auto, uring or
/// poll), default auto. CI runs the suite with each.
fn io() -> String {
    std::env::var("FERRITE_TEST_IO").unwrap_or_else(|_| "auto".into())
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
                "--io",
                &io(),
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

#[test]
fn a_client_that_never_reads_replies_is_pushed_back() {
    // The client sends GETs of a 1 MB value and reads nothing. The server
    // must stop taking its input (so TCP pushes back) instead of buffering
    // replies or requests without limit.
    let server = Server::start();
    let mut conn = server.connect();
    let value = vec![b'x'; 1 << 20];
    let mut set = format!("*3\r\n$3\r\nSET\r\n$1\r\nv\r\n${}\r\n", value.len()).into_bytes();
    set.extend_from_slice(&value);
    set.extend_from_slice(b"\r\n");
    roundtrip(&mut conn, &set, b"+OK\r\n");
    conn.set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let chunk = b"GET v\r\n".repeat(1024);
    let mut written = 0usize;
    let limit = 256 << 20;
    let blocked = loop {
        match conn.write(&chunk) {
            Ok(n) => written += n,
            Err(e) => {
                assert!(
                    matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ),
                    "unexpected error {e}"
                );
                break true;
            }
        }
        if written > limit {
            break false;
        }
    };
    assert!(
        blocked,
        "the server took {written} bytes without pushing back"
    );
    // A fresh client is still served.
    let mut other = server.connect();
    roundtrip(&mut other, b"PING\r\n", b"+PONG\r\n");
}

#[test]
fn more_clients_than_receive_buffers_are_all_served() {
    // 300 clients send pipelines at the same moment, more than the
    // io_uring receive buffers of a core, so some receives find none free
    // and must be retried.
    let server = Server::start();
    let mut conns: Vec<TcpStream> = (0..300).map(|_| server.connect()).collect();
    for round in 0..5 {
        for (i, c) in conns.iter_mut().enumerate() {
            let mut batch = Vec::new();
            for j in 0..20 {
                let key = format!("k{i}:{j}");
                let val = format!("{round}");
                batch.extend_from_slice(
                    format!(
                        "*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${}\r\n{val}\r\n",
                        key.len(),
                        val.len()
                    )
                    .as_bytes(),
                );
            }
            c.write_all(&batch).unwrap();
        }
        for c in &mut conns {
            let mut replies = vec![0u8; 20 * 5];
            c.read_exact(&mut replies).unwrap();
            assert!(replies.chunks(5).all(|r| r == b"+OK\r\n"));
        }
    }
    let mut c = server.connect();
    roundtrip(&mut c, b"DBSIZE\r\n", b":6000\r\n");
}

#[test]
fn collections_over_tcp() {
    let server = Server::start();
    let mut c = server.connect();
    roundtrip(
        &mut c,
        b"RPUSH l a b c\r\nLRANGE l 0 -1\r\nHSET h f v\r\nHGETALL h\r\n",
        b":3\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n:1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
    );
    roundtrip(
        &mut c,
        b"ZADD z 1.5 m\r\nZRANGE z 0 -1 WITHSCORES\r\nSADD s x\r\nSMEMBERS s\r\nGET l\r\n",
        b":1\r\n*2\r\n$1\r\nm\r\n$3\r\n1.5\r\n:1\r\n*1\r\n$1\r\nx\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    );
}

#[test]
fn collections_are_evicted_under_maxmemory() {
    let server = Server::start_with(&["--maxmemory", "2mb", "--maxmemory-policy", "allkeys-lru"]);
    let mut c = server.connect();
    // Far more than 2 MB of list items, in many keys.
    let mut batch = Vec::new();
    for i in 0..200 {
        batch.extend_from_slice(format!("RPUSH list{i}").as_bytes());
        for j in 0..200 {
            batch.extend_from_slice(format!(" item-{j:060}").as_bytes());
        }
        batch.extend_from_slice(b"\r\n");
    }
    c.write_all(&batch).unwrap();
    let mut seen = Vec::new();
    while seen.iter().filter(|&&b| b == b'\n').count() < 200 {
        seen.extend(read_some(&mut c));
    }
    assert!(
        !seen.starts_with(b"-"),
        "{}",
        String::from_utf8_lossy(&seen)
    );
    roundtrip(&mut c, b"DBSIZE\r\n", b":");
    let reply = read_some(&mut c);
    let n: usize = String::from_utf8_lossy(&reply).trim().parse().unwrap();
    assert!(n > 0 && n < 200, "{n} keys left");
}

/// A client that sends inline commands and reads whole replies, rendered
/// as text: `:1`, `$hello`, `nil`, `-ERR ...`, `[a,b]`.
struct Client {
    w: TcpStream,
    r: BufReader<TcpStream>,
}

impl Client {
    fn new(server: &Server) -> Client {
        let w = server.connect();
        let r = BufReader::new(w.try_clone().unwrap());
        Client { w, r }
    }

    fn cmd(&mut self, line: &str) -> String {
        self.w.write_all(format!("{line}\r\n").as_bytes()).unwrap();
        self.reply()
    }

    fn reply(&mut self) -> String {
        let mut line = String::new();
        self.r.read_line(&mut line).unwrap();
        let line = line.trim_end();
        let (kind, rest) = line.split_at(1);
        match kind {
            "+" | "-" | ":" => line.to_string(),
            "$" if rest == "-1" => "nil".into(),
            "$" => {
                let n: usize = rest.parse().unwrap();
                let mut buf = vec![0; n + 2];
                self.r.read_exact(&mut buf).unwrap();
                format!("${}", String::from_utf8_lossy(&buf[..n]))
            }
            "*" if rest == "-1" => "nil".into(),
            "*" => format!("[{}]", self.items(rest)),
            // RESP3
            "_" => "nil".into(),
            "," => line.to_string(),
            "~" => format!("~[{}]", self.items(rest)),
            ">" => format!(">[{}]", self.items(rest)),
            "%" => {
                let n: usize = rest.parse().unwrap();
                let pairs: Vec<String> = (0..n)
                    .map(|_| format!("{}:{}", self.reply(), self.reply()))
                    .collect();
                format!("{{{}}}", pairs.join(","))
            }
            _ => panic!("unexpected reply {line:?}"),
        }
    }

    fn items(&mut self, count: &str) -> String {
        let n: usize = count.parse().unwrap();
        let items: Vec<String> = (0..n).map(|_| self.reply()).collect();
        items.join(",")
    }
}

#[test]
fn watch_makes_check_and_set_safe_across_clients() {
    let server = Server::start_with(&["--threads", "4"]);
    let clients = 8;
    let rounds = 200;
    std::thread::scope(|s| {
        for _ in 0..clients {
            s.spawn(|| {
                let mut c = Client::new(&server);
                let mut done = 0;
                while done < rounds {
                    c.cmd("WATCH counter");
                    let v = c.cmd("GET counter");
                    let n: u64 = v.strip_prefix('$').map_or(0, |n| n.parse().unwrap());
                    c.cmd("MULTI");
                    c.cmd(&format!("SET counter {}", n + 1));
                    if c.cmd("EXEC") != "nil" {
                        done += 1;
                    }
                }
            });
        }
    });
    let mut c = Client::new(&server);
    assert_eq!(c.cmd("GET counter"), format!("${}", clients * rounds));
}

#[test]
fn no_command_runs_inside_another_clients_exec() {
    let server = Server::start_with(&["--threads", "4"]);
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                let mut c = Client::new(&server);
                for _ in 0..300 {
                    c.cmd("MULTI");
                    c.cmd("INCR x");
                    c.cmd("INCR y");
                    assert!(c.cmd("EXEC").starts_with("[:"));
                }
            });
        }
        let readers: Vec<_> = (0..3)
            .map(|_| {
                s.spawn(|| {
                    let mut c = Client::new(&server);
                    let mut reads = 0;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) || reads == 0 {
                        let r = c.cmd("MGET x y");
                        let parts: Vec<&str> = r.trim_matches(['[', ']']).split(',').collect();
                        assert_eq!(parts[0], parts[1], "{r}");
                        reads += 1;
                    }
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(1500));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
    });
}

#[test]
fn published_messages_reach_subscribers_on_every_core() {
    let server = Server::start_with(&["--threads", "4"]);
    // Enough subscribers that they land on different cores.
    let mut subs: Vec<Client> = (0..8).map(|_| Client::new(&server)).collect();
    for (i, s) in subs.iter_mut().enumerate() {
        if i % 2 == 0 {
            assert_eq!(s.cmd("SUBSCRIBE news"), "[$subscribe,$news,:1]");
        } else {
            assert_eq!(s.cmd("PSUBSCRIBE n*"), "[$psubscribe,$n*,:1]");
        }
    }
    let mut p = Client::new(&server);
    for i in 0..100 {
        assert_eq!(p.cmd(&format!("PUBLISH news m{i}")), ":8");
    }
    for (i, s) in subs.iter_mut().enumerate() {
        for j in 0..100 {
            let want = if i % 2 == 0 {
                format!("[$message,$news,$m{j}]")
            } else {
                format!("[$pmessage,$n*,$news,$m{j}]")
            };
            assert_eq!(s.reply(), want);
        }
    }
    drop(subs);
    // Closed subscribers are gone from the registry.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while p.cmd("PUBLISH news x") != ":0" {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A fresh, empty folder for one test's saved files.
fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("ferrite-e2e-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Write one key of each type, one with a TTL.
fn write_every_type(c: &mut Client) {
    for line in [
        "SET s hello",
        "SET counter 10",
        "INCRBY counter 5",
        "SET ttl v EX 1000",
        "HSET h f1 v1 f2 v2",
        "RPUSH l a b c",
        "LPUSH l z",
        "SADD set x y z",
        "ZADD z 1 a 2.5 b -3 c",
        "SET gone x",
        "DEL gone",
    ] {
        assert!(!c.cmd(line).starts_with('-'), "{line}");
    }
}

fn check_every_type(c: &mut Client) {
    assert_eq!(c.cmd("GET s"), "$hello");
    assert_eq!(c.cmd("GET counter"), "$15");
    let ttl: i64 = c.cmd("TTL ttl")[1..].parse().unwrap();
    assert!((990..=1000).contains(&ttl), "ttl {ttl}");
    assert_eq!(c.cmd("HGET h f2"), "$v2");
    assert_eq!(c.cmd("LRANGE l 0 -1"), "[$z,$a,$b,$c]");
    assert_eq!(c.cmd("SCARD set"), ":3");
    assert_eq!(c.cmd("ZRANGE z 0 -1 WITHSCORES"), "[$c,$-3,$a,$1,$b,$2.5]");
    assert_eq!(c.cmd("EXISTS gone"), ":0");
}

#[test]
fn snapshots_survive_a_restart() {
    let dir = temp_dir("snapshot");
    let d = dir.to_str().unwrap();
    {
        let server = Server::start_with(&["--dir", d]);
        let mut c = Client::new(&server);
        write_every_type(&mut c);
        assert_eq!(c.cmd("SAVE"), "+OK");
        let saved: u64 = c.cmd("LASTSAVE")[1..].parse().unwrap();
        assert!(saved > 1_700_000_000);
    }
    {
        let server = Server::start_with(&["--dir", d]);
        let mut c = Client::new(&server);
        check_every_type(&mut c);
        // BGSAVE runs beside clients and replaces the file when done.
        c.cmd("SET after bgsave");
        assert_eq!(c.cmd("BGSAVE"), "+Background saving started");
        while c
            .cmd("INFO persistence")
            .contains("rdb_bgsave_in_progress:1")
        {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let server = Server::start_with(&["--dir", d]);
    let mut c = Client::new(&server);
    check_every_type(&mut c);
    assert_eq!(c.cmd("GET after"), "$bgsave");
    drop(server);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_append_only_log_survives_a_crash() {
    let dir = temp_dir("aof");
    let d = dir.to_str().unwrap();
    let args = ["--dir", d, "--appendonly", "yes", "--appendfsync", "always"];
    {
        let server = Server::start_with(&args);
        let mut c = Client::new(&server);
        write_every_type(&mut c);
        // Random pops are logged as the members they removed.
        c.cmd("SADD pop a b c d e");
        c.cmd("SPOP pop 2");
        c.cmd("MULTI");
        c.cmd("INCR tx");
        c.cmd("INCR tx");
        assert_eq!(c.cmd("EXEC"), "[:1,:2]");
        // The server is killed without warning when `server` drops.
    }
    let aof = dir.join("appendonly.aof");
    {
        let server = Server::start_with(&args);
        let mut c = Client::new(&server);
        check_every_type(&mut c);
        assert_eq!(c.cmd("SCARD pop"), ":3");
        assert_eq!(c.cmd("GET tx"), "$2");
        let members = c.cmd("SMEMBERS pop");
        std::fs::write(dir.join("members"), members).unwrap();
        // Rewriting replaces the log with a snapshot and keeps later writes.
        assert_eq!(
            c.cmd("BGREWRITEAOF"),
            "+Background append only file rewriting started"
        );
        while c
            .cmd("INFO persistence")
            .contains("aof_rewrite_in_progress:1")
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        c.cmd("INCR tx");
    }
    assert!(std::fs::read(&aof).unwrap().starts_with(b"FERRITE-AOF\x01"));
    // A crash in the middle of writing a command leaves part of it.
    let mut f = std::fs::OpenOptions::new().append(true).open(&aof).unwrap();
    f.write_all(b"*3\r\n$3\r\nSET\r\n$4\r\nhalf").unwrap();
    drop(f);
    {
        let server = Server::start_with(&args);
        let mut c = Client::new(&server);
        check_every_type(&mut c);
        assert_eq!(c.cmd("GET tx"), "$3");
        assert_eq!(c.cmd("EXISTS half"), ":0");
        let members = std::fs::read_to_string(dir.join("members")).unwrap();
        assert_eq!(c.cmd("SMEMBERS pop"), members);
        c.cmd("SET last one");
    }
    // The cut-off command was dropped, and later writes follow it cleanly.
    let server = Server::start_with(&args);
    let mut c = Client::new(&server);
    assert_eq!(c.cmd("GET last"), "$one");
    drop(server);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_damaged_append_only_log_stops_the_start() {
    let dir = temp_dir("aof-damaged");
    std::fs::write(
        dir.join("appendonly.aof"),
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n#garbage\r\n*1\r\n$4\r\nPING\r\n",
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_ferrite"))
        .args(["--port", "0", "--dir", dir.to_str().unwrap()])
        .args(["--appendonly", "yes"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > Duration::from_secs(10) {
            let _ = child.kill();
            panic!("the server started on a damaged log");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(!status.success());
    let mut err = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    assert!(err.contains("damaged"), "{err}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn resp3_after_hello_3() {
    let server = Server::start();
    let mut c = Client::new(&server);
    assert_eq!(c.cmd("GET missing"), "nil");
    let hello = c.cmd("HELLO 3");
    assert!(hello.starts_with("{$server:$ferrite,"), "{hello}");
    assert!(hello.contains("$proto::3"), "{hello}");
    for (line, want) in [
        ("GET missing", "nil"),
        ("MGET missing", "[nil]"),
        ("HSET h f v", ":1"),
        ("HGETALL h", "{$f:$v}"),
        ("HGETALL nothing", "{}"),
        ("SADD s a", ":1"),
        ("SMEMBERS s", "~[$a]"),
        ("SINTER s", "~[$a]"),
        ("ZADD z 1.5 a 2 b", ":2"),
        ("ZSCORE z a", ",1.5"),
        ("ZINCRBY z 1 b", ",3"),
        ("ZRANGE z 0 -1 WITHSCORES", "[[$a,,1.5],[$b,,3]]"),
        ("ZRANGE z 0 -1", "[$a,$b]"),
        ("ZPOPMIN z", "[$a,,1.5]"),
        ("ZPOPMAX z 5", "[[$b,,3]]"),
        ("HRANDFIELD h 1 WITHVALUES", "[[$f,$v]]"),
        ("CONFIG GET maxmemory", "{$maxmemory:$0}"),
        ("INCRBYFLOAT f 1.5", "$1.5"),
    ] {
        assert_eq!(c.cmd(line), want, "{line}");
    }
    // Pub/sub messages are pushes, and other commands still work.
    assert_eq!(c.cmd("SUBSCRIBE ch"), ">[$subscribe,$ch,:1]");
    assert_eq!(c.cmd("GET missing"), "nil");
    assert_eq!(c.cmd("PING"), "+PONG");
    let mut p = Client::new(&server);
    assert_eq!(p.cmd("PUBLISH ch hi"), ":1");
    assert_eq!(c.reply(), ">[$message,$ch,$hi]");
    // Back to RESP2.
    assert!(c.cmd("HELLO 2").starts_with("[$server,$ferrite,"));
    assert_eq!(p.cmd("PUBLISH ch again"), ":1");
    assert_eq!(c.reply(), "[$message,$ch,$again]");
    assert!(c.cmd("GET x").starts_with("-ERR Can't execute 'get'"));
}

#[test]
fn blocking_pops_wait_for_writes_from_other_clients() {
    let server = Server::start_with(&["--threads", "4"]);
    let mut waiter = Client::new(&server);
    let mut pusher = Client::new(&server);
    // The waiter's next command waits behind its blocking one.
    waiter.w.write_all(b"BLPOP q1 q2 0\r\nPING\r\n").unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(pusher.cmd("RPUSH q2 a b"), ":2");
    assert_eq!(waiter.reply(), "[$q2,$a]");
    assert_eq!(waiter.reply(), "+PONG");
    assert_eq!(pusher.cmd("LRANGE q2 0 -1"), "[$b]");

    // Data already there: no wait.
    assert_eq!(waiter.cmd("BRPOP q2 0"), "[$q2,$b]");
    // The timeout runs out: a null reply, after about that long.
    let start = std::time::Instant::now();
    assert_eq!(waiter.cmd("BLPOP q1 0.1"), "nil");
    let took = start.elapsed();
    assert!(
        took >= Duration::from_millis(100) && took < Duration::from_secs(2),
        "{took:?}"
    );
    assert_eq!(waiter.cmd("BLPOP q1 -1"), "-ERR timeout is negative");
    assert_eq!(
        waiter.cmd("BLPOP q1 abc"),
        "-ERR timeout is not a float or out of range"
    );

    // Each waiter gets one item.
    let mut waiters: Vec<Client> = (0..3).map(|_| Client::new(&server)).collect();
    for w in &mut waiters {
        w.w.write_all(b"BLPOP many 5\r\n").unwrap();
    }
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(pusher.cmd("RPUSH many 1 2 3"), ":3");
    let mut got: Vec<String> = waiters.iter_mut().map(Client::reply).collect();
    got.sort();
    assert_eq!(got, ["[$many,$1]", "[$many,$2]", "[$many,$3]"]);

    // Moves, and sorted sets.
    waiter
        .w
        .write_all(b"BLMOVE src dst RIGHT LEFT 5\r\n")
        .unwrap();
    std::thread::sleep(Duration::from_millis(30));
    pusher.cmd("RPUSH src x y");
    assert_eq!(waiter.reply(), "$y");
    assert_eq!(pusher.cmd("LRANGE dst 0 -1"), "[$y]");
    waiter.w.write_all(b"BZPOPMIN z 5\r\n").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    pusher.cmd("ZADD z 2 b 1 a");
    assert_eq!(waiter.reply(), "[$z,$a,$1]");
    assert_eq!(waiter.cmd("BZMPOP 1 1 z MAX COUNT 5"), "[$z,[[$b,$2]]]");
    waiter
        .w
        .write_all(b"BLMPOP 5 2 l1 l2 RIGHT COUNT 2\r\n")
        .unwrap();
    std::thread::sleep(Duration::from_millis(30));
    pusher.cmd("RPUSH l2 a b c");
    assert_eq!(waiter.reply(), "[$l2,[$c,$b]]");

    // Inside MULTI nothing waits.
    waiter.cmd("MULTI");
    waiter.cmd("BLPOP nothing 0");
    assert_eq!(waiter.cmd("EXEC"), "[nil]");

    // A client that leaves while waiting takes nothing.
    {
        let mut gone = Client::new(&server);
        gone.w.write_all(b"BLPOP left 0\r\n").unwrap();
        std::thread::sleep(Duration::from_millis(30));
    }
    std::thread::sleep(Duration::from_millis(50));
    pusher.cmd("RPUSH left v");
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(pusher.cmd("LLEN left"), ":1");
}
