//! State shared by all connections, and the per-connection session.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use ferrite_store::{Db, Watch};

use crate::blocking::{Blocked, Blocking};
use crate::config::Settings;
use crate::gate::Gate;
use crate::persist::Persist;
use crate::pubsub::{Home, Hub, Subscriptions};

/// Everything a command handler may need that outlives one connection.
#[derive(Debug)]
pub struct Server {
    pub db: Db,
    pub settings: Settings,
    pub stats: Stats,
    pub started: Instant,
    pub port: u16,
    /// Held shared while commands run; EXEC holds it alone.
    pub gate: Gate,
    /// Pub/sub subscriptions of every connection.
    pub hub: Arc<Hub>,
    /// Snapshots and the append-only log.
    pub persist: Persist,
    /// Connections waiting in blocking commands.
    pub blocking: Arc<Blocking>,
    /// This server, for work handed to other threads (BGSAVE).
    me: Weak<Server>,
    next_client_id: AtomicU64,
}

#[derive(Debug, Default)]
pub struct Stats {
    pub connected_clients: AtomicUsize,
    pub total_connections: AtomicU64,
    pub rejected_connections: AtomicU64,
    pub total_commands: AtomicU64,
}

impl Server {
    /// A server that saves nothing to disk.
    #[cfg(test)]
    pub fn new(db: Db, settings: Settings, port: u16) -> Self {
        Server::build(db, settings, port, Persist::disabled(), Weak::new())
    }

    /// A shared server with the given persistence.
    pub fn shared(db: Db, settings: Settings, port: u16, persist: Persist) -> Arc<Self> {
        Arc::new_cyclic(|me| Server::build(db, settings, port, persist, me.clone()))
    }

    /// This server as an `Arc`, if it was made by [`Server::shared`].
    pub fn arc(&self) -> Option<Arc<Server>> {
        self.me.upgrade()
    }

    fn build(db: Db, settings: Settings, port: u16, persist: Persist, me: Weak<Server>) -> Self {
        db.set_policy(settings.policy());
        Server {
            db,
            settings,
            stats: Stats::default(),
            started: Instant::now(),
            port,
            gate: Gate::default(),
            hub: Arc::default(),
            persist,
            blocking: Arc::default(),
            me,
            next_client_id: AtomicU64::new(1),
        }
    }

    pub fn new_session(&self, peer: SocketAddr) -> Session {
        let id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        Session {
            id,
            peer,
            name: None,
            authenticated: !self.settings.has_password(),
            rng: id.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
            multi: None,
            multi_failed: false,
            watches: Vec::new(),
            home: None,
            subs: None,
            replaying: false,
            resp3: false,
            blocked: None,
            retry: None,
            in_exec: false,
        }
    }
}

/// Per-connection state.
#[derive(Debug)]
pub struct Session {
    pub id: u64,
    pub peer: SocketAddr,
    pub name: Option<Vec<u8>>,
    pub authenticated: bool,
    rng: u64,
    /// Commands queued since MULTI, if in a transaction.
    pub multi: Option<Vec<Vec<Vec<u8>>>>,
    /// A command queued since MULTI was refused: EXEC must fail.
    pub multi_failed: bool,
    /// Keys WATCHed for the next EXEC.
    pub watches: Vec<Watch>,
    /// The core and slot this connection lives in, for pub/sub delivery.
    pub home: Option<Home>,
    /// Pub/sub subscriptions, once the connection has subscribed.
    pub subs: Option<Subscriptions>,
    /// Replaying the append-only log at startup: writes are not logged.
    pub replaying: bool,
    /// Replies in RESP3 (after HELLO 3) instead of RESP2.
    pub resp3: bool,
    /// Waiting in a blocking command; no other command runs meanwhile.
    pub blocked: Option<Blocked>,
    /// While a blocked command runs again: the deadline it had.
    pub retry: Option<Option<Instant>>,
    /// Running the commands of EXEC, where nothing blocks.
    pub in_exec: bool,
}

impl Session {
    /// Channels and patterns subscribed to.
    pub fn subscriptions(&self) -> usize {
        self.subs.as_ref().map_or(0, Subscriptions::count)
    }
}

impl Session {
    /// A cheap pseudo-random number (xorshift), for RANDOMKEY and eviction.
    pub fn next_random(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }
}
