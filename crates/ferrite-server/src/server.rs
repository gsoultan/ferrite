//! State shared by all connections, and the per-connection session.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use ferrite_store::{Db, Watch};

use crate::config::Settings;
use crate::gate::Gate;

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
    pub fn new(db: Db, settings: Settings, port: u16) -> Self {
        db.set_policy(settings.policy());
        Server {
            db,
            settings,
            stats: Stats::default(),
            started: Instant::now(),
            port,
            gate: Gate::default(),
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
