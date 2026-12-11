//! The in-memory keyspace.
//!
//! Keys are spread across a fixed number of shards, each behind its own
//! mutex, so clients working on different keys rarely wait on each other.
//! Expired keys are removed lazily on access and by a background sweeper.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

const SHARDS: usize = 64;

#[derive(Debug, Clone)]
struct Entry {
    value: Vec<u8>,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at.is_some_and(|t| t <= now)
    }
}

type Shard = Mutex<HashMap<Vec<u8>, Entry>>;

/// A cheap-to-clone handle to the shared keyspace.
#[derive(Clone)]
pub struct Db {
    shards: Arc<Vec<Shard>>,
}

/// What `SET` should do depending on whether the key already exists.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SetCondition {
    Always,
    IfNotExists, // NX
    IfExists,    // XX
}

impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}

impl Db {
    pub fn new() -> Self {
        let shards = (0..SHARDS).map(|_| Mutex::new(HashMap::new())).collect();
        Db {
            shards: Arc::new(shards),
        }
    }

    fn shard(&self, key: &[u8]) -> MutexGuard<'_, HashMap<Vec<u8>, Entry>> {
        let mut h = DefaultHasher::new();
        key.hash(&mut h);
        let idx = (h.finish() as usize) % SHARDS;
        // A poisoned lock only means another thread panicked mid-operation;
        // the map itself is still usable, so keep serving.
        self.shards[idx].lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let mut map = self.shard(key);
        let now = Instant::now();
        match map.get(key) {
            Some(e) if e.is_expired(now) => {
                map.remove(key);
                None
            }
            Some(e) => Some(e.value.clone()),
            None => None,
        }
    }

    /// Store `value` under `key`. Returns false if the condition blocked the write.
    pub fn set(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl: Option<Duration>,
        cond: SetCondition,
    ) -> bool {
        let mut map = self.shard(&key);
        let now = Instant::now();
        let exists = map.get(&key).is_some_and(|e| !e.is_expired(now));
        let allowed = match cond {
            SetCondition::Always => true,
            SetCondition::IfNotExists => !exists,
            SetCondition::IfExists => exists,
        };
        if allowed {
            let expires_at = ttl.map(|d| now + d);
            map.insert(key, Entry { value, expires_at });
        }
        allowed
    }

    pub fn del(&self, key: &[u8]) -> bool {
        let mut map = self.shard(key);
        match map.remove(key) {
            Some(e) => !e.is_expired(Instant::now()),
            None => false,
        }
    }

    pub fn exists(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Set a timeout on an existing key. Returns false if the key is missing.
    pub fn expire(&self, key: &[u8], ttl: Duration) -> bool {
        let mut map = self.shard(key);
        let now = Instant::now();
        match map.get_mut(key) {
            Some(e) if !e.is_expired(now) => {
                e.expires_at = Some(now + ttl);
                true
            }
            Some(_) => {
                map.remove(key);
                false
            }
            None => false,
        }
    }

    /// Remaining time to live in milliseconds, Redis-style:
    /// -2 if the key does not exist, -1 if it has no expiry.
    pub fn pttl(&self, key: &[u8]) -> i64 {
        let mut map = self.shard(key);
        let now = Instant::now();
        match map.get(key) {
            Some(e) if e.is_expired(now) => {
                map.remove(key);
                -2
            }
            Some(Entry {
                expires_at: Some(t),
                ..
            }) => t.duration_since(now).as_millis() as i64,
            Some(_) => -1,
            None => -2,
        }
    }

    /// Atomically add `delta` to an integer value (INCR / INCRBY / DECR).
    pub fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64, &'static str> {
        let mut map = self.shard(key);
        let now = Instant::now();
        let entry = map.entry(key.to_vec()).or_insert_with(|| Entry {
            value: b"0".to_vec(),
            expires_at: None,
        });
        if entry.is_expired(now) {
            *entry = Entry {
                value: b"0".to_vec(),
                expires_at: None,
            };
        }
        let current: i64 = std::str::from_utf8(&entry.value)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or("ERR value is not an integer or out of range")?;
        let next = current
            .checked_add(delta)
            .ok_or("ERR increment or decrement would overflow")?;
        entry.value = next.to_string().into_bytes();
        Ok(next)
    }

    /// Number of live keys (DBSIZE). Counts keys whose expiry has not passed.
    pub fn len(&self) -> usize {
        let now = Instant::now();
        self.shards
            .iter()
            .map(|s| {
                let map = s.lock().unwrap_or_else(|e| e.into_inner());
                map.values().filter(|e| !e.is_expired(now)).count()
            })
            .sum()
    }

    /// True when there are no live keys.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn flush(&self) {
        for s in self.shards.iter() {
            s.lock().unwrap_or_else(|e| e.into_inner()).clear();
        }
    }

    /// Remove expired keys from every shard. Returns how many were removed.
    pub fn purge_expired(&self) -> usize {
        let now = Instant::now();
        let mut removed = 0;
        for s in self.shards.iter() {
            let mut map = s.lock().unwrap_or_else(|e| e.into_inner());
            let before = map.len();
            map.retain(|_, e| !e.is_expired(now));
            removed += before - map.len();
        }
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_get_del() {
        let db = Db::new();
        assert!(db.set(b"k".to_vec(), b"v".to_vec(), None, SetCondition::Always));
        assert_eq!(db.get(b"k"), Some(b"v".to_vec()));
        assert!(db.del(b"k"));
        assert!(!db.del(b"k"));
        assert_eq!(db.get(b"k"), None);
    }

    #[test]
    fn nx_and_xx() {
        let db = Db::new();
        assert!(!db.set(b"k".to_vec(), b"1".to_vec(), None, SetCondition::IfExists));
        assert!(db.set(
            b"k".to_vec(),
            b"1".to_vec(),
            None,
            SetCondition::IfNotExists
        ));
        assert!(!db.set(
            b"k".to_vec(),
            b"2".to_vec(),
            None,
            SetCondition::IfNotExists
        ));
        assert!(db.set(b"k".to_vec(), b"3".to_vec(), None, SetCondition::IfExists));
        assert_eq!(db.get(b"k"), Some(b"3".to_vec()));
    }

    #[test]
    fn keys_expire() {
        let db = Db::new();
        db.set(
            b"k".to_vec(),
            b"v".to_vec(),
            Some(Duration::from_millis(20)),
            SetCondition::Always,
        );
        assert!(db.pttl(b"k") > 0);
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(db.get(b"k"), None);
        assert_eq!(db.pttl(b"k"), -2);
    }

    #[test]
    fn purge_removes_expired_keys() {
        let db = Db::new();
        for i in 0..100u32 {
            db.set(
                i.to_string().into_bytes(),
                vec![],
                Some(Duration::ZERO),
                SetCondition::Always,
            );
        }
        db.set(b"keep".to_vec(), vec![], None, SetCondition::Always);
        assert_eq!(db.purge_expired(), 100);
        assert_eq!(db.len(), 1);
    }

    #[test]
    fn incr() {
        let db = Db::new();
        assert_eq!(db.incr_by(b"n", 1), Ok(1));
        assert_eq!(db.incr_by(b"n", 10), Ok(11));
        assert_eq!(db.incr_by(b"n", -12), Ok(-1));
        db.set(b"s".to_vec(), b"abc".to_vec(), None, SetCondition::Always);
        assert!(db.incr_by(b"s", 1).is_err());
        db.set(
            b"m".to_vec(),
            i64::MAX.to_string().into_bytes(),
            None,
            SetCondition::Always,
        );
        assert!(db.incr_by(b"m", 1).is_err());
    }
}
