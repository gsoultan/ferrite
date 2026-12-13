//! Pub/sub commands.

use std::sync::Arc;

use ferrite_proto::{Frame, reply};

use super::{Ctx, bulks, int, is, syntax_error};
use crate::pubsub::{Mailbox, Subscriptions};

/// This connection's subscriptions, created on first use.
fn subs<'a>(cx: &'a mut Ctx<'_>) -> &'a mut Subscriptions {
    let (hub, id, home) = (&cx.srv.hub, cx.sess.id, cx.sess.home.clone());
    let resp3 = cx.sess.resp3;
    cx.sess.subs.get_or_insert_with(|| {
        Subscriptions::new(Arc::clone(hub), Arc::new(Mailbox::new(id, home, resp3)))
    })
}

/// One confirmation: `[kind, name or nil, count]`, a push in RESP3.
fn confirm(out: &mut Vec<u8>, resp3: bool, kind: &[u8], name: Option<&[u8]>, count: usize) {
    if resp3 {
        reply::push_len(out, 3);
    } else {
        reply::array_len(out, 3);
    }
    reply::bulk(out, kind);
    match name {
        Some(n) => reply::bulk(out, n),
        None if resp3 => reply::null3(out),
        None => reply::null(out),
    }
    reply::int(out, i64::try_from(count).unwrap_or(i64::MAX));
}

#[derive(Clone, Copy)]
enum What {
    Channel,
    Pattern,
}

fn subscribe_with(cx: &mut Ctx<'_>, a: &[&[u8]], what: What, out: &mut Vec<u8>) {
    let names = a.get(1..).unwrap_or_default();
    let resp3 = cx.sess.resp3;
    let s = subs(cx);
    for name in names {
        let kind: &[u8] = match what {
            What::Channel => {
                s.subscribe(name);
                b"subscribe"
            }
            What::Pattern => {
                s.psubscribe(name);
                b"psubscribe"
            }
        };
        confirm(out, resp3, kind, Some(name), s.count());
    }
}

fn unsubscribe_with(cx: &mut Ctx<'_>, a: &[&[u8]], what: What, out: &mut Vec<u8>) {
    let kind: &[u8] = match what {
        What::Channel => b"unsubscribe",
        What::Pattern => b"punsubscribe",
    };
    let resp3 = cx.sess.resp3;
    let s = subs(cx);
    let names: Vec<Vec<u8>> = match a.get(1..) {
        Some(n) if !n.is_empty() => n.iter().map(|x| x.to_vec()).collect(),
        // No names: all of them.
        _ => match what {
            What::Channel => s.channels(),
            What::Pattern => s.patterns(),
        },
    };
    if names.is_empty() {
        confirm(out, resp3, kind, None, s.count());
    }
    for name in &names {
        match what {
            What::Channel => s.unsubscribe(name),
            What::Pattern => s.punsubscribe(name),
        }
        confirm(out, resp3, kind, Some(name), s.count());
    }
    if s.count() == 0 {
        cx.sess.subs = None;
    }
}

pub fn subscribe(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    subscribe_with(cx, a, What::Channel, out);
}

pub fn psubscribe(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    subscribe_with(cx, a, What::Pattern, out);
}

pub fn unsubscribe(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    unsubscribe_with(cx, a, What::Channel, out);
}

pub fn punsubscribe(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    unsubscribe_with(cx, a, What::Pattern, out);
}

pub fn publish(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, channel, msg] = a else {
        return syntax_error();
    };
    int(cx.srv.hub.publish(channel, msg))
}

/// PUBSUB CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT
pub fn pubsub(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let hub = &cx.srv.hub;
    match a.get(1..).unwrap_or_default() {
        [sub] if is(sub, "CHANNELS") => bulks(hub.channels(None)),
        [sub, pattern] if is(sub, "CHANNELS") => bulks(hub.channels(Some(pattern))),
        [sub, channels @ ..] if is(sub, "NUMSUB") => Frame::Array(
            channels
                .iter()
                .flat_map(|c| [Frame::Bulk(c.to_vec()), int(hub.numsub(c))])
                .collect(),
        ),
        [sub] if is(sub, "NUMPAT") => int(hub.numpat()),
        _ => Frame::err("ERR unknown subcommand or wrong number of arguments for 'pubsub'"),
    }
}

#[cfg(test)]
mod tests {
    use crate::cmd::tests::{run, server};
    use ferrite_proto::Frame;
    use std::net::SocketAddr;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn subscribe_publish_and_restrictions() {
        let srv = server();
        let mut sub = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        let mut publ = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 2)));
        assert_eq!(
            run(&srv, &mut sub, "SUBSCRIBE news"),
            Frame::Array(vec![bulk("subscribe"), bulk("news"), Frame::Integer(1)])
        );
        assert_eq!(
            run(&srv, &mut sub, "GET x"),
            Frame::err(
                "ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            )
        );
        assert_eq!(
            run(&srv, &mut sub, "PING"),
            Frame::Array(vec![bulk("pong"), bulk("")])
        );
        assert_eq!(
            run(&srv, &mut publ, "PUBLISH news hello"),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&srv, &mut publ, "PUBLISH other hello"),
            Frame::Integer(0)
        );
        assert_eq!(
            run(&srv, &mut publ, "PUBSUB NUMSUB news x"),
            Frame::Array(vec![
                bulk("news"),
                Frame::Integer(1),
                bulk("x"),
                Frame::Integer(0)
            ])
        );
        assert_eq!(
            run(&srv, &mut sub, "UNSUBSCRIBE"),
            Frame::Array(vec![bulk("unsubscribe"), bulk("news"), Frame::Integer(0)])
        );
        // Out of subscribed mode: ordinary commands work again.
        assert_eq!(run(&srv, &mut sub, "GET x"), Frame::Null);
        assert_eq!(
            run(&srv, &mut publ, "PUBLISH news hello"),
            Frame::Integer(0)
        );
    }
}
