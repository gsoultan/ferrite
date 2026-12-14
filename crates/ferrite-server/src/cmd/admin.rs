//! Connection and server commands.

use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use ferrite_proto::{Frame, reply};
use ferrite_store::glob;

use super::{COMMANDS, Ctx, is, not_integer, parse_i64, shorten, syntax_error, wrong_args};
use crate::config::apply_setting;

pub fn ping(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    if !cx.sess.resp3 && cx.sess.subscriptions() > 0 {
        // Subscribed clients get PING back in the shape of a message.
        reply::array_len(out, 2);
        reply::bulk(out, b"pong");
        return reply::bulk(out, a.get(1).copied().unwrap_or_default());
    }
    match a {
        [_] => reply::simple(out, "PONG"),
        [_, msg] => reply::bulk(out, msg),
        _ => wrong_args("ping").encode(out),
    }
}

pub fn echo(_cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    match a {
        [_, msg] => reply::bulk(out, msg),
        _ => syntax_error().encode(out),
    }
}

/// Only database 0 exists for now.
pub fn select(_cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, db] = a else { return syntax_error() };
    match parse_i64(db) {
        Some(0) => Frame::ok(),
        Some(_) => Frame::err("ERR DB index is out of range"),
        None => not_integer(),
    }
}

/// Compare without stopping at the first difference, so response time does
/// not reveal how much of a guessed password was right.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Check a username/password pair. Only the `default` user exists.
fn check_password(cx: &mut Ctx<'_>, user: Option<&[u8]>, pass: &[u8]) -> Frame {
    let Some(expected) = cx.srv.settings.requirepass() else {
        return Frame::err(
            "ERR AUTH <password> called without any password configured for the default user. \
             Are you sure your configuration is correct?",
        );
    };
    let user_ok = user.is_none_or(|u| u == b"default");
    if user_ok && constant_time_eq(&expected, pass) {
        cx.sess.authenticated = true;
        Frame::ok()
    } else {
        Frame::err("WRONGPASS invalid username-password pair or user is disabled.")
    }
}

pub fn auth(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    match a {
        [_, pass] => check_password(cx, None, pass),
        [_, user, pass] => check_password(cx, Some(user), pass),
        _ => syntax_error(),
    }
}

/// HELLO [protover [AUTH username password] [SETNAME clientname]]
/// Only RESP2 is supported for now.
pub fn hello(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let mut rest = a.get(1..).unwrap_or_default();
    let mut proto = None;
    if let Some((ver, tail)) = rest.split_first() {
        match parse_i64(ver) {
            Some(n @ (2 | 3)) => proto = Some(n == 3),
            Some(_) => return Frame::err("NOPROTO unsupported protocol version"),
            None => return Frame::err("ERR Protocol version is not an integer or out of range"),
        }
        rest = tail;
    }
    while let Some((opt, tail)) = rest.split_first() {
        match tail {
            [user, pass, more @ ..] if is(opt, "AUTH") => {
                let r = check_password(cx, Some(user), pass);
                if matches!(r, Frame::Error(_)) {
                    return r;
                }
                rest = more;
            }
            [name, more @ ..] if is(opt, "SETNAME") => {
                cx.sess.name = Some(name.to_vec());
                rest = more;
            }
            _ => return syntax_error(),
        }
    }
    if !cx.sess.authenticated {
        return Frame::err(
            "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time",
        );
    }
    // The reply below already uses the new protocol.
    if let Some(resp3) = proto {
        cx.sess.resp3 = resp3;
        if let Some(subs) = &cx.sess.subs {
            subs.mailbox().set_resp3(resp3);
        }
    }
    let s = |v: &str| Frame::Bulk(v.as_bytes().to_vec());
    Frame::Map(vec![
        (s("server"), s("ferrite")),
        (s("version"), s(env!("CARGO_PKG_VERSION"))),
        (
            s("proto"),
            Frame::Integer(if cx.sess.resp3 { 3 } else { 2 }),
        ),
        (
            s("id"),
            Frame::Integer(i64::try_from(cx.sess.id).unwrap_or(i64::MAX)),
        ),
        (s("mode"), s("standalone")),
        (s("role"), s("master")),
        (s("modules"), Frame::Array(vec![])),
    ])
}

fn human(bytes: usize) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut v = bytes as f64;
    let mut u = 0;
    while v >= 1024.0 && u + 1 < UNITS.len() {
        v /= 1024.0;
        u += 1;
    }
    format!("{v:.2}{}", UNITS.get(u).copied().unwrap_or("B"))
}

pub fn info(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let wanted: Vec<String> = a
        .iter()
        .skip(1)
        .map(|s| String::from_utf8_lossy(s).to_ascii_lowercase())
        .collect();
    let show = |section: &str| {
        wanted.is_empty()
            || wanted
                .iter()
                .any(|w| w == section || w == "all" || w == "everything" || w == "default")
    };
    let srv = cx.srv;
    let st = &srv.stats;
    let mut out = String::new();
    if show("server") {
        out.push_str(&format!(
            "# Server\r\nferrite_version:{}\r\nredis_version:7.2.0\r\nredis_mode:standalone\r\n\
             os:{} {}\r\narch_bits:{}\r\nprocess_id:{}\r\ntcp_port:{}\r\nuptime_in_seconds:{}\r\n\
             uptime_in_days:{}\r\n\r\n",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
            usize::BITS,
            std::process::id(),
            srv.port,
            srv.started.elapsed().as_secs(),
            srv.started.elapsed().as_secs() / 86_400,
        ));
    }
    if show("clients") {
        out.push_str(&format!(
            "# Clients\r\nconnected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\n\r\n",
            st.connected_clients.load(Ordering::Relaxed),
            srv.settings.maxclients(),
            srv.blocking.count(),
        ));
    }
    if show("memory") {
        let used = srv.db.used_memory();
        let max = srv.settings.maxmemory();
        out.push_str(&format!(
            "# Memory\r\nused_memory:{used}\r\nused_memory_human:{}\r\nmaxmemory:{max}\r\n\
             maxmemory_human:{}\r\nmaxmemory_policy:{}\r\n\r\n",
            human(used),
            human(max),
            srv.settings.policy_name(),
        ));
    }
    if show("persistence") {
        let p = &srv.persist;
        out.push_str(&format!(
            "# Persistence\r\nloading:0\r\nrdb_changes_since_last_save:{}\r\n\
             rdb_bgsave_in_progress:{}\r\nrdb_last_save_time:{}\r\nrdb_last_bgsave_status:{}\r\n\
             aof_enabled:{}\r\naof_rewrite_in_progress:{}\r\naof_current_size:{}\r\n\r\n",
            p.changes_since_save(),
            u8::from(p.bgsave_running()),
            p.last_save(),
            if p.last_save_ok() { "ok" } else { "err" },
            u8::from(p.aof_enabled()),
            u8::from(p.aof_rewriting()),
            p.aof_size(),
        ));
    }
    if show("stats") {
        out.push_str(&format!(
            "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
             rejected_connections:{}\r\nexpired_keys:{}\r\nevicted_keys:{}\r\n\r\n",
            st.total_connections.load(Ordering::Relaxed),
            st.total_commands.load(Ordering::Relaxed),
            st.rejected_connections.load(Ordering::Relaxed),
            srv.db.expired_keys(),
            srv.db.evicted_keys(),
        ));
    }
    if show("keyspace") {
        out.push_str("# Keyspace\r\n");
        let keys = srv.db.len();
        if keys > 0 {
            out.push_str(&format!(
                "db0:keys={keys},expires={},avg_ttl=0\r\n",
                srv.db.volatile_len()
            ));
        }
    }
    Frame::Bulk(out.into_bytes())
}

/// The settings CONFIG GET can show, as (name, value) pairs.
fn config_values(cx: &Ctx<'_>) -> Vec<(&'static str, String)> {
    let s = cx.srv.settings.snapshot();
    vec![
        ("port", cx.srv.port.to_string()),
        (
            "requirepass",
            s.requirepass
                .map(|p| String::from_utf8_lossy(&p).into_owned())
                .unwrap_or_default(),
        ),
        ("maxclients", s.maxclients.to_string()),
        ("maxmemory", s.maxmemory.to_string()),
        ("maxmemory-policy", s.maxmemory_policy),
        (
            "protected-mode",
            if s.protected_mode { "yes" } else { "no" }.into(),
        ),
        // Read-only values that tools commonly ask for.
        ("databases", "1".into()),
        ("save", String::new()),
        ("appendonly", "no".into()),
    ]
}

pub fn config(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, sub, args @ ..] = a else {
        return syntax_error();
    };
    if is(sub, "GET") {
        if args.is_empty() {
            return wrong_args("config|get");
        }
        let mut out = Vec::new();
        for (name, value) in config_values(cx) {
            if args
                .iter()
                .any(|p| glob::matches(&p.to_ascii_lowercase(), name.as_bytes()))
            {
                out.push((
                    Frame::Bulk(name.as_bytes().to_vec()),
                    Frame::Bulk(value.into_bytes()),
                ));
            }
        }
        Frame::Map(out)
    } else if is(sub, "SET") {
        if args.is_empty() || args.len() % 2 != 0 {
            return wrong_args("config|set");
        }
        // All or nothing: apply every pair to a copy, then store it.
        let mut next = cx.srv.settings.snapshot();
        for [name, value] in args.as_chunks::<2>().0 {
            let name = String::from_utf8_lossy(name).to_ascii_lowercase();
            let value = String::from_utf8_lossy(value);
            if let Err(e) = apply_setting(&mut next, &name, &value) {
                return Frame::err(format!(
                    "ERR CONFIG SET failed (possibly related to argument '{name}') - {e}"
                ));
            }
        }
        match cx.srv.settings.store(&next) {
            Ok(()) => {
                cx.srv.db.set_policy(cx.srv.settings.policy());
                Frame::ok()
            }
            Err(e) => Frame::err(format!("ERR CONFIG SET failed - {e}")),
        }
    } else if is(sub, "RESETSTAT") {
        let st = &cx.srv.stats;
        st.total_commands.store(0, Ordering::Relaxed);
        st.total_connections.store(0, Ordering::Relaxed);
        st.rejected_connections.store(0, Ordering::Relaxed);
        Frame::ok()
    } else {
        Frame::err(format!(
            "ERR unknown subcommand '{}'. Try CONFIG HELP.",
            shorten(sub)
        ))
    }
}

pub fn client(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, sub, args @ ..] = a else {
        return syntax_error();
    };
    if is(sub, "ID") && args.is_empty() {
        Frame::Integer(i64::try_from(cx.sess.id).unwrap_or(i64::MAX))
    } else if is(sub, "SETNAME") {
        match args {
            [name] if !name.iter().any(|b| *b == b' ' || !b.is_ascii_graphic()) => {
                cx.sess.name = (!name.is_empty()).then(|| name.to_vec());
                Frame::ok()
            }
            [_] => Frame::err(
                "ERR Client names cannot contain spaces, newlines or special characters.",
            ),
            _ => wrong_args("client|setname"),
        }
    } else if is(sub, "GETNAME") {
        cx.sess.name.clone().map_or(Frame::Null, Frame::Bulk)
    } else if is(sub, "SETINFO") {
        // Client libraries send their name and version; accept and ignore.
        match args {
            [_, _] => Frame::ok(),
            _ => wrong_args("client|setinfo"),
        }
    } else if is(sub, "INFO") {
        Frame::Bulk(
            format!(
                "id={} addr={} name={}\n",
                cx.sess.id,
                cx.sess.peer,
                cx.sess
                    .name
                    .as_deref()
                    .map(String::from_utf8_lossy)
                    .unwrap_or_default()
            )
            .into_bytes(),
        )
    } else {
        Frame::err(format!(
            "ERR unknown subcommand '{}'. Try CLIENT HELP.",
            shorten(sub)
        ))
    }
}

pub fn command(_cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    match a.get(1) {
        Some(sub) if is(sub, "COUNT") => {
            Frame::Integer(i64::try_from(COMMANDS.len()).unwrap_or(i64::MAX))
        }
        Some(sub) if is(sub, "LIST") => Frame::Array(
            COMMANDS
                .iter()
                .map(|c| Frame::Bulk(c.name.as_bytes().to_vec()))
                .collect(),
        ),
        // redis-cli asks for COMMAND DOCS on connect; an empty reply is fine.
        _ => Frame::Array(vec![]),
    }
}

pub fn time(_cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Frame::Array(vec![
        Frame::Bulk(now.as_secs().to_string().into_bytes()),
        Frame::Bulk(now.subsec_micros().to_string().into_bytes()),
    ])
}

#[cfg(test)]
mod tests {
    use crate::cmd::tests::{run, server};
    use ferrite_proto::Frame;
    use std::net::SocketAddr;

    #[test]
    fn config_get_set() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        assert_eq!(
            run(
                &srv,
                &mut s,
                "CONFIG SET maxmemory 10mb maxmemory-policy allkeys-lru"
            ),
            Frame::ok()
        );
        assert_eq!(
            run(&srv, &mut s, "CONFIG GET maxmemory*"),
            Frame::Array(vec![
                Frame::Bulk(b"maxmemory".to_vec()),
                Frame::Bulk(b"10485760".to_vec()),
                Frame::Bulk(b"maxmemory-policy".to_vec()),
                Frame::Bulk(b"allkeys-lru".to_vec()),
            ])
        );
        // A bad pair rejects the whole call.
        assert!(matches!(
            run(
                &srv,
                &mut s,
                "CONFIG SET maxmemory 1 maxmemory-policy bogus"
            ),
            Frame::Error(_)
        ));
        assert_eq!(srv.settings.maxmemory(), 10 * 1024 * 1024);
    }

    #[test]
    fn misc() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        assert_eq!(run(&srv, &mut s, "PING"), Frame::Simple("PONG".into()));
        assert_eq!(run(&srv, &mut s, "SELECT 0"), Frame::ok());
        assert_eq!(
            run(&srv, &mut s, "SELECT 3"),
            Frame::err("ERR DB index is out of range")
        );
        assert_eq!(run(&srv, &mut s, "CLIENT SETNAME app"), Frame::ok());
        assert_eq!(
            run(&srv, &mut s, "CLIENT GETNAME"),
            Frame::Bulk(b"app".to_vec())
        );
        assert!(
            matches!(run(&srv, &mut s, "HELLO 4"), Frame::Error(e) if e.starts_with("NOPROTO"))
        );
        assert!(matches!(run(&srv, &mut s, "HELLO 2"), Frame::Array(_)));
        let Frame::Bulk(info) = run(&srv, &mut s, "INFO") else {
            panic!()
        };
        let info = String::from_utf8(info).unwrap();
        assert!(info.contains("redis_version:") && info.contains("# Keyspace"));
    }
}
