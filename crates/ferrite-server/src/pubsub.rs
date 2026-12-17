//! Publish/subscribe across cores.
//!
//! A subscriber's connection lives on one core, and a publisher may be on
//! any other. Each subscribed connection has a [`Mailbox`]: PUBLISH
//! encodes the message once, appends it to every matching mailbox, and
//! wakes each mailbox's core (once, however many messages arrive before it
//! runs). The core then moves the bytes into the connection's output.
//!
//! A subscriber that does not read falls behind; past [`MAILBOX_LIMIT`]
//! of undelivered messages its connection is closed, like Redis'
//! `client-output-buffer-limit pubsub`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use ferrite_proto::reply;

use crate::wake::Wake;

/// Undelivered message bytes a subscriber may hold before it is dropped.
pub const MAILBOX_LIMIT: usize = 32 * 1024 * 1024;

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The mail side of a core: mailboxes with new messages, blocked
/// connections to run again, and what wakes the core.
#[derive(Debug)]
pub struct CoreMail {
    pending: Mutex<Vec<Arc<Mailbox>>>,
    /// Blocked connections to run again: (slot, client id).
    ready: Mutex<Vec<(usize, u64)>>,
    wake: Option<Arc<Wake>>,
}

impl CoreMail {
    pub fn new(wake: Option<Arc<Wake>>) -> Self {
        CoreMail {
            pending: Mutex::default(),
            ready: Mutex::default(),
            wake,
        }
    }

    /// Mailboxes with messages, emptied.
    #[cfg(test)]
    pub fn take(&self) -> Vec<Arc<Mailbox>> {
        std::mem::take(&mut *locked(&self.pending))
    }

    /// Swap the mailboxes with messages into `out` (cleared first), so
    /// both lists keep their memory: no allocation once they have grown.
    pub fn take_into(&self, out: &mut Vec<Arc<Mailbox>>) {
        out.clear();
        std::mem::swap(&mut *locked(&self.pending), out);
    }

    /// Have the core run the blocked command of `client` in `slot` again.
    pub fn ready(&self, slot: usize, client: u64) {
        locked(&self.ready).push((slot, client));
        self.wake();
    }

    /// Blocked connections to run again, emptied.
    #[cfg(test)]
    pub fn take_ready(&self) -> Vec<(usize, u64)> {
        std::mem::take(&mut *locked(&self.ready))
    }

    /// Swap the blocked connections to run again into `out` (cleared
    /// first), as [`take_into`](Self::take_into) does.
    pub fn take_ready_into(&self, out: &mut Vec<(usize, u64)>) {
        out.clear();
        std::mem::swap(&mut *locked(&self.ready), out);
    }

    fn wake(&self) {
        if let Some(w) = &self.wake {
            w.wake();
        }
    }
}

/// Where a connection lives: its core's mail and its slot there.
#[derive(Debug, Clone)]
pub struct Home {
    pub mail: Arc<CoreMail>,
    pub slot: usize,
}

/// Messages waiting for one connection.
#[derive(Debug)]
pub struct Mailbox {
    /// The connection's client id, so a reused slot is never mistaken
    /// for it.
    pub client: u64,
    home: Option<Home>,
    buf: Mutex<Vec<u8>>,
    queued: AtomicBool,
    overflow: AtomicBool,
    /// Messages go out as RESP3 pushes instead of RESP2 arrays.
    resp3: AtomicBool,
}

impl Mailbox {
    pub fn new(client: u64, home: Option<Home>, resp3: bool) -> Self {
        Mailbox {
            client,
            home,
            buf: Mutex::default(),
            queued: AtomicBool::new(false),
            overflow: AtomicBool::new(false),
            resp3: AtomicBool::new(resp3),
        }
    }

    pub fn set_resp3(&self, on: bool) {
        self.resp3.store(on, Ordering::Relaxed);
    }

    pub fn slot(&self) -> Option<usize> {
        self.home.as_ref().map(|h| h.slot)
    }

    /// Move the waiting bytes into `out`. Returns false if the subscriber
    /// fell too far behind and must be disconnected.
    pub fn drain_into(&self, out: &mut Vec<u8>) -> bool {
        // Clear the flag first: a message that lands after it queues the
        // mailbox again, so none is left behind.
        self.queued.store(false, Ordering::Release);
        let mut buf = locked(&self.buf);
        out.append(&mut buf);
        if buf.capacity() > 1024 * 1024 {
            buf.shrink_to_fit();
        }
        drop(buf);
        !self.overflow.load(Ordering::Relaxed)
    }
}

/// All subscriptions of the server.
#[derive(Debug, Default)]
pub struct Hub {
    channels: Mutex<HashMap<Vec<u8>, Vec<Arc<Mailbox>>>>,
    patterns: Mutex<Vec<(Vec<u8>, Arc<Mailbox>)>>,
}

impl Hub {
    fn deliver(mb: &Arc<Mailbox>, msg: &[u8]) {
        {
            let mut buf = locked(&mb.buf);
            if buf.len() + msg.len() > MAILBOX_LIMIT {
                mb.overflow.store(true, Ordering::Relaxed);
            } else {
                let start = buf.len();
                buf.extend_from_slice(msg);
                // The same frame, as a push: only the first byte differs.
                if mb.resp3.load(Ordering::Relaxed)
                    && let Some(first) = buf.get_mut(start)
                {
                    *first = b'>';
                }
            }
        }
        if !mb.queued.swap(true, Ordering::AcqRel)
            && let Some(home) = &mb.home
        {
            locked(&home.mail.pending).push(Arc::clone(mb));
            home.mail.wake();
        }
    }

    /// Send `msg` to every subscriber of `channel` and every matching
    /// pattern. Returns how many received it.
    pub fn publish(&self, channel: &[u8], msg: &[u8]) -> usize {
        let mut n = 0;
        {
            let channels = locked(&self.channels);
            if let Some(subs) = channels.get(channel) {
                let mut frame = Vec::with_capacity(32 + channel.len() + msg.len());
                reply::array_len(&mut frame, 3);
                reply::bulk(&mut frame, b"message");
                reply::bulk(&mut frame, channel);
                reply::bulk(&mut frame, msg);
                for mb in subs {
                    Self::deliver(mb, &frame);
                }
                n += subs.len();
            }
        }
        let patterns = locked(&self.patterns);
        for (pattern, mb) in patterns.iter() {
            if ferrite_store::glob::matches(pattern, channel) {
                let mut frame = Vec::with_capacity(48 + channel.len() + msg.len());
                reply::array_len(&mut frame, 4);
                reply::bulk(&mut frame, b"pmessage");
                reply::bulk(&mut frame, pattern);
                reply::bulk(&mut frame, channel);
                reply::bulk(&mut frame, msg);
                Self::deliver(mb, &frame);
                n += 1;
            }
        }
        n
    }

    fn add_channel(&self, channel: &[u8], mb: &Arc<Mailbox>) {
        locked(&self.channels)
            .entry(channel.to_vec())
            .or_default()
            .push(Arc::clone(mb));
    }

    fn remove_channel(&self, channel: &[u8], mb: &Arc<Mailbox>) {
        let mut channels = locked(&self.channels);
        if let Some(subs) = channels.get_mut(channel) {
            subs.retain(|m| !Arc::ptr_eq(m, mb));
            if subs.is_empty() {
                channels.remove(channel);
            }
        }
    }

    fn add_pattern(&self, pattern: &[u8], mb: &Arc<Mailbox>) {
        locked(&self.patterns).push((pattern.to_vec(), Arc::clone(mb)));
    }

    fn remove_pattern(&self, pattern: &[u8], mb: &Arc<Mailbox>) {
        locked(&self.patterns).retain(|(p, m)| !(p == pattern && Arc::ptr_eq(m, mb)));
    }

    /// Channels with at least one subscriber, matching `pattern` if given.
    pub fn channels(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        locked(&self.channels)
            .keys()
            .filter(|c| pattern.is_none_or(|p| ferrite_store::glob::matches(p, c)))
            .cloned()
            .collect()
    }

    pub fn numsub(&self, channel: &[u8]) -> usize {
        locked(&self.channels).get(channel).map_or(0, Vec::len)
    }

    pub fn numpat(&self) -> usize {
        let patterns = locked(&self.patterns);
        let mut distinct: Vec<&[u8]> = patterns.iter().map(|(p, _)| p.as_slice()).collect();
        distinct.sort_unstable();
        distinct.dedup();
        distinct.len()
    }
}

/// One connection's subscriptions. Dropping it unsubscribes from all.
#[derive(Debug)]
pub struct Subscriptions {
    hub: Arc<Hub>,
    pub mailbox: Arc<Mailbox>,
    channels: Vec<Vec<u8>>,
    patterns: Vec<Vec<u8>>,
}

impl Subscriptions {
    pub fn new(hub: Arc<Hub>, mailbox: Arc<Mailbox>) -> Self {
        Subscriptions {
            hub,
            mailbox,
            channels: Vec::new(),
            patterns: Vec::new(),
        }
    }

    pub fn count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }

    pub fn mailbox(&self) -> &Mailbox {
        &self.mailbox
    }

    pub fn channels(&self) -> Vec<Vec<u8>> {
        self.channels.clone()
    }

    pub fn patterns(&self) -> Vec<Vec<u8>> {
        self.patterns.clone()
    }

    pub fn subscribe(&mut self, channel: &[u8]) {
        if !self.channels.iter().any(|c| c == channel) {
            self.channels.push(channel.to_vec());
            self.hub.add_channel(channel, &self.mailbox);
        }
    }

    pub fn unsubscribe(&mut self, channel: &[u8]) {
        if let Some(i) = self.channels.iter().position(|c| c == channel) {
            self.channels.swap_remove(i);
            self.hub.remove_channel(channel, &self.mailbox);
        }
    }

    pub fn psubscribe(&mut self, pattern: &[u8]) {
        if !self.patterns.iter().any(|p| p == pattern) {
            self.patterns.push(pattern.to_vec());
            self.hub.add_pattern(pattern, &self.mailbox);
        }
    }

    pub fn punsubscribe(&mut self, pattern: &[u8]) {
        if let Some(i) = self.patterns.iter().position(|p| p == pattern) {
            self.patterns.swap_remove(i);
            self.hub.remove_pattern(pattern, &self.mailbox);
        }
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        for c in std::mem::take(&mut self.channels) {
            self.hub.remove_channel(&c, &self.mailbox);
        }
        for p in std::mem::take(&mut self.patterns) {
            self.hub.remove_pattern(&p, &self.mailbox);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_reaches_channels_and_patterns_once_each() {
        let hub = Arc::new(Hub::default());
        let mail = Arc::new(CoreMail::new(None));
        let home = Home {
            mail: Arc::clone(&mail),
            slot: 7,
        };
        let mb = Arc::new(Mailbox::new(1, Some(home), false));
        let mut subs = Subscriptions::new(Arc::clone(&hub), Arc::clone(&mb));
        subs.subscribe(b"news");
        subs.subscribe(b"news");
        subs.psubscribe(b"n*");
        assert_eq!(subs.count(), 2);
        assert_eq!(hub.publish(b"news", b"hi"), 2);
        assert_eq!(hub.publish(b"other", b"x"), 0);
        // Queued with its core once, however many messages.
        let queued = mail.take();
        assert_eq!(queued.len(), 1);
        let mut out = Vec::new();
        assert!(queued[0].drain_into(&mut out));
        assert_eq!(
            out,
            b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n\
              *4\r\n$8\r\npmessage\r\n$2\r\nn*\r\n$4\r\nnews\r\n$2\r\nhi\r\n"
        );
        assert_eq!(hub.numsub(b"news"), 1);
        assert_eq!(hub.numpat(), 1);
        drop(subs);
        assert_eq!(hub.publish(b"news", b"hi"), 0);
        assert!(hub.channels(None).is_empty());
    }

    #[test]
    fn a_subscriber_that_falls_behind_is_flagged() {
        let hub = Arc::new(Hub::default());
        let mb = Arc::new(Mailbox::new(1, None, false));
        let mut subs = Subscriptions::new(Arc::clone(&hub), Arc::clone(&mb));
        subs.subscribe(b"c");
        let big = vec![b'x'; 1024 * 1024];
        for _ in 0..40 {
            hub.publish(b"c", &big);
        }
        let mut out = Vec::new();
        assert!(!mb.drain_into(&mut out));
        assert!(out.len() <= MAILBOX_LIMIT);
    }
}
