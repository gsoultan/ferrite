//! Transactions: MULTI, EXEC, DISCARD, WATCH, UNWATCH.

use ferrite_proto::{Frame, reply};

use super::Ctx;

pub fn multi(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    if cx.sess.multi.is_some() {
        return Frame::err("ERR MULTI calls can not be nested");
    }
    cx.sess.multi = Some(Vec::new());
    cx.sess.multi_failed = false;
    Frame::ok()
}

/// Run the queued commands with no other client's command in between.
/// Fails (a null reply) if a WATCHed key was written since WATCH.
pub fn exec(cx: &mut Ctx<'_>, _a: &[&[u8]], out: &mut Vec<u8>) {
    let Some(queue) = cx.sess.multi.take() else {
        return reply::error(out, "ERR EXEC without MULTI");
    };
    let watches = std::mem::take(&mut cx.sess.watches);
    if std::mem::take(&mut cx.sess.multi_failed) {
        return reply::error(
            out,
            "EXECABORT Transaction discarded because of previous errors.",
        );
    }
    let srv = cx.srv;
    srv.gate.exclusive(|| {
        if watches.iter().any(|w| w.changed()) {
            if cx.sess.resp3 {
                return reply::null3(out);
            }
            return out.extend_from_slice(b"*-1\r\n");
        }
        // In the log too, the writes stay one transaction.
        let logged = !cx.sess.replaying
            && srv.persist.aof_enabled()
            && queue
                .iter()
                .any(|c| c.first().is_some_and(|n| super::is_write(n)));
        if logged && let Some(mut log) = srv.persist.aof() {
            log.log(&[b"MULTI"]);
        }
        reply::array_len(out, queue.len());
        cx.sess.in_exec = true;
        for cmd in &queue {
            let args: Vec<&[u8]> = cmd.iter().map(Vec::as_slice).collect();
            super::execute(cx, &args, out);
        }
        cx.sess.in_exec = false;
        if logged && let Some(mut log) = srv.persist.aof() {
            log.log(&[b"EXEC"]);
            srv.persist.after_log(&mut log);
        }
    });
    // The watches end here, after the check.
    drop(watches);
}

pub fn discard(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    if cx.sess.multi.take().is_none() {
        return Frame::err("ERR DISCARD without MULTI");
    }
    cx.sess.multi_failed = false;
    cx.sess.watches.clear();
    Frame::ok()
}

pub fn watch(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    if cx.sess.multi.is_some() {
        return Frame::err("ERR WATCH inside MULTI is not allowed");
    }
    for key in a.get(1..).unwrap_or_default() {
        cx.sess.watches.push(cx.srv.db.watch(key));
    }
    Frame::ok()
}

pub fn unwatch(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    cx.sess.watches.clear();
    Frame::ok()
}

#[cfg(test)]
mod tests {
    use crate::cmd::tests::{run, server};
    use ferrite_proto::Frame;
    use std::net::SocketAddr;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    macro_rules! check {
        ($srv:expr, $sess:expr, $($line:expr => $want:expr),* $(,)?) => {
            $( assert_eq!(run(&$srv, &mut $sess, $line), $want, "{}", $line); )*
        };
    }

    #[test]
    fn multi_exec_discard() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        let queued = Frame::Simple("QUEUED".into());
        check!(srv, s,
            "EXEC" => Frame::err("ERR EXEC without MULTI"),
            "MULTI" => Frame::ok(),
            "MULTI" => Frame::err("ERR MULTI calls can not be nested"),
            "SET a 1" => queued.clone(),
            "INCR a" => queued.clone(),
            "LPUSH a x" => queued.clone(),
            "GET a" => queued.clone(),
            "EXEC" => Frame::Array(vec![
                Frame::ok(),
                Frame::Integer(2),
                Frame::err(crate::cmd::WRONGTYPE),
                bulk("2"),
            ]),
            "MULTI" => Frame::ok(),
            "SET a 5" => queued.clone(),
            "DISCARD" => Frame::ok(),
            "GET a" => bulk("2"),
            "DISCARD" => Frame::err("ERR DISCARD without MULTI"),
            "MULTI" => Frame::ok(),
            "SET a" => Frame::err("ERR wrong number of arguments for 'set' command"),
            "NOSUCHCMD" => Frame::err("ERR unknown command 'NOSUCHCMD', with args beginning with: "),
            "SET a 9" => queued,
            "EXEC" => Frame::err("EXECABORT Transaction discarded because of previous errors."),
            "GET a" => bulk("2"),
        );
    }

    #[test]
    fn watch_aborts_when_another_client_writes() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        let mut other = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 2)));
        check!(srv, s,
            "SET k 1" => Frame::ok(),
            "WATCH k" => Frame::ok(),
            "MULTI" => Frame::ok(),
            "WATCH k" => Frame::err("ERR WATCH inside MULTI is not allowed"),
            "INCR k" => Frame::Simple("QUEUED".into()),
        );
        check!(srv, other, "SET k 10" => Frame::ok());
        check!(srv, s,
            "EXEC" => Frame::NullArray,
            "GET k" => bulk("10"),
            // Watches end with EXEC: the next one goes through.
            "MULTI" => Frame::ok(),
            "INCR k" => Frame::Simple("QUEUED".into()),
            "EXEC" => Frame::Array(vec![Frame::Integer(11)]),
            "WATCH k other" => Frame::ok(),
            "UNWATCH" => Frame::ok(),
        );
        check!(srv, other, "SET k 0" => Frame::ok());
        check!(srv, s,
            "MULTI" => Frame::ok(),
            "GET k" => Frame::Simple("QUEUED".into()),
            "EXEC" => Frame::Array(vec![bulk("0")]),
        );
    }
}
