//! SAVE, BGSAVE, LASTSAVE, BGREWRITEAOF, and how write commands are
//! written to the append-only log.

use ferrite_proto::Frame;

use super::{Ctx, keys, unix_ms};
use crate::persist::AofState;

pub fn save(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    if cx.srv.persist.bgsave_running() {
        return Frame::err("ERR Background save already in progress");
    }
    match crate::persist::save(cx.srv) {
        Ok(_) => Frame::ok(),
        Err(e) => Frame::err(e),
    }
}

pub fn bgsave(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    match a.get(1) {
        None => {}
        Some(arg) if arg.eq_ignore_ascii_case(b"schedule") => {}
        Some(_) => return Frame::err("ERR syntax error"),
    }
    let Some(srv) = cx.srv.arc() else {
        return Frame::err("ERR background saving is not available");
    };
    if crate::persist::bgsave(&srv) {
        Frame::Simple("Background saving started".into())
    } else {
        Frame::err("ERR Background save already in progress")
    }
}

pub fn lastsave(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    Frame::Integer(i64::try_from(cx.srv.persist.last_save()).unwrap_or(i64::MAX))
}

pub fn bgrewriteaof(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    if !cx.srv.persist.aof_enabled() {
        return Frame::err("ERR the append-only file is off (start with --appendonly yes)");
    }
    let Some(srv) = cx.srv.arc() else {
        return Frame::err("ERR background rewriting is not available");
    };
    if crate::persist::bgrewriteaof(&srv) {
        Frame::Simple("Background append only file rewriting started".into())
    } else {
        Frame::err("ERR Background append only file rewriting already in progress")
    }
}

/// Add a write command that succeeded (with `reply`) to the log, in a form
/// that gives the same result when it is replayed later.
pub fn log_write(cx: &mut Ctx<'_>, name: &str, args: &[&[u8]], reply: &[u8], log: &mut AofState) {
    match name {
        // The members popped were chosen at random: log which ones.
        "spop" => {
            let members = reply_bulks(reply);
            if let Some(key) = args.get(1)
                && !members.is_empty()
            {
                let mut cmd: Vec<&[u8]> = Vec::with_capacity(members.len() + 2);
                cmd.push(b"SREM");
                cmd.push(key);
                cmd.extend(members.iter().map(Vec::as_slice));
                log.log(&cmd);
            }
            return;
        }
        _ => log.log(args),
    }
    // A relative expiry would restart when replayed: pin the deadline.
    let relative = match name {
        "expire" | "pexpire" | "setex" | "psetex" | "getex" => true,
        "set" => args.len() > 3,
        _ => false,
    };
    if relative && let Some(key) = args.get(1) {
        let ms = keys::pttl_of(cx, key);
        if ms >= 0 {
            let at = unix_ms().saturating_add(ms).to_string();
            log.log(&[b"PEXPIREAT", key, at.as_bytes()]);
        }
    }
}

/// The strings in a bulk or array-of-bulks reply.
fn reply_bulks(reply: &[u8]) -> Vec<Vec<u8>> {
    let parsed = match reply.first() {
        Some(b'*') => ferrite_proto::parse_command(reply),
        Some(b'$') if !reply.starts_with(b"$-1") => {
            let mut wrapped = b"*1\r\n".to_vec();
            wrapped.extend_from_slice(reply);
            ferrite_proto::parse_command(&wrapped)
        }
        _ => return Vec::new(),
    };
    parsed.map(|(v, _)| v).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::reply_bulks;

    #[test]
    fn reads_popped_members_from_replies() {
        assert_eq!(reply_bulks(b"$1\r\na\r\n"), vec![b"a".to_vec()]);
        assert_eq!(reply_bulks(b"$-1\r\n"), Vec::<Vec<u8>>::new());
        assert_eq!(
            reply_bulks(b"*2\r\n$1\r\na\r\n$2\r\nbc\r\n"),
            vec![b"a".to_vec(), b"bc".to_vec()]
        );
        assert_eq!(reply_bulks(b"*0\r\n"), Vec::<Vec<u8>>::new());
    }
}
