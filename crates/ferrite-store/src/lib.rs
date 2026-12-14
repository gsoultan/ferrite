//! The in-memory keyspace.
//!
//! Keys are spread across a fixed number of shards, each behind its own
//! mutex, so clients working on different keys rarely wait on each other.
//! Expired keys are removed lazily on access, and a background task pops
//! them from a per-shard expiry heap, so no task ever scans every key.
//!
//! All changes to a shard go through [`ShardGuard`], which keeps the memory
//! accounting, the expiry heap and the counters in step with the map.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

mod access;
mod arena;
mod bytesmap;
pub mod clock;
mod entry;
pub mod glob;
pub mod hash;
mod pack;
pub mod persist;
mod prefetch;
mod table;
pub mod types;

use access::Track;
pub use entry::{Entry, EntryRef};
pub use hash::KeyHashBuilder;
pub use types::{Collection, Kind, WrongType};

use types::Object;

/// log2 of [`SHARDS`].
const SHARD_BITS: u32 = 10;
const SHARDS: usize = 1 << SHARD_BITS;
/// Where the shard index sits in a key's hash; see `Db::shard_index`.
const SHARD_SHIFT: u32 = 32;

fn signed(n: usize) -> isize {
    isize::try_from(n).unwrap_or(isize::MAX)
}

/// Copy `src` to the start of `dst`; does nothing if `dst` is too short.
fn fill(dst: &mut [u8], src: &[u8]) {
    if let Some(d) = dst.get_mut(..src.len()) {
        d.copy_from_slice(src);
    }
}

impl ShardData {
    fn empty(hasher: KeyHashBuilder) -> Self {
        ShardData {
            map: table::Table::with_hasher(hasher),
            ttl_heap: BinaryHeap::new(),
            volatile: 0,
            mem: 0,
            mem_delta: 0,
            track: Track::None,
            objects: Vec::new(),
            free_ids: Vec::new(),
            watched: Vec::new(),
        }
    }

    /// Store `o` and return its id.
    fn add_object(&mut self, o: Object) -> Option<u32> {
        if let Some(id) = self.free_ids.pop()
            && let Some(slot) = self.objects.get_mut(id as usize)
        {
            *slot = Some(o);
            return Some(id);
        }
        let id = u32::try_from(self.objects.len()).ok()?;
        self.objects.push(Some(o));
        Some(id)
    }

    /// Take out the object `id`, freeing the id.
    fn take_object(&mut self, id: u32) -> Option<Object> {
        let o = self.objects.get_mut(id as usize)?.take()?;
        if self.objects.len() == id as usize + 1 {
            self.objects.pop();
            // Trailing free slots go too, so the slab shrinks with its use.
            while self.objects.last().is_some_and(Option::is_none) {
                self.objects.pop();
            }
            let len = self.objects.len();
            self.free_ids.retain(|&f| (f as usize) < len);
        } else {
            self.free_ids.push(id);
        }
        Some(o)
    }

    fn object(&self, id: u32) -> Option<&Object> {
        self.objects.get(id as usize)?.as_ref()
    }

    fn object_mut(&mut self, id: u32) -> Option<&mut Object> {
        self.objects.get_mut(id as usize)?.as_mut()
    }
}

#[derive(Debug)]
struct ShardData {
    map: table::Table,
    /// Deadlines (clock ticks) of keys with a TTL, soonest first. Entries
    /// go stale when a key is deleted or its TTL changes; stale ones are
    /// skipped on pop and the heap is rebuilt when they pile up.
    ttl_heap: BinaryHeap<Reverse<(u64, Vec<u8>)>>,
    /// Number of keys in `map` that have a TTL.
    volatile: usize,
    /// Bytes this shard's entries take, as counted in `used_memory`.
    mem: usize,
    /// Memory change not yet added to the shared counter. Batching it keeps
    /// threads from fighting over one cache line on every write.
    mem_delta: isize,
    /// What uses of a key to record, set by the eviction policy. Kept in
    /// every shard so reading it costs nothing once the shard is locked.
    track: Track,
    /// The collections keys of this shard hold, by id (an entry of another
    /// kind than string stores its id as its value).
    objects: Vec<Option<Object>>,
    /// Ids in `objects` free for reuse.
    free_ids: Vec<u32>,
    /// Keys some client WATCHes, with a version bumped on every write.
    /// Usually empty, so writes check it with one branch.
    watched: Vec<Watched>,
}

#[derive(Debug)]
struct Watched {
    key: Box<[u8]>,
    version: u64,
    watchers: u32,
}

/// Flush a shard's memory delta to the shared counter once it reaches this
/// many bytes, so `used_memory` is off by at most SHARDS x this.
const MEM_FLUSH_BYTES: isize = 1024;

#[derive(Debug, Default)]
struct Counters {
    used_memory: AtomicUsize,
    expired_keys: AtomicU64,
    evicted_keys: AtomicU64,
}

/// A cheap-to-clone handle to the shared keyspace.
#[derive(Debug, Clone)]
pub struct Db {
    shards: Arc<[Mutex<ShardData>]>,
    hasher: KeyHashBuilder,
    counters: Arc<Counters>,
    pool: Arc<Mutex<EvictionPool>>,
}

impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}

/// Exclusive access to one shard. Every write goes through here.
#[derive(Debug)]
pub struct ShardGuard<'a> {
    data: MutexGuard<'a, ShardData>,
    counters: &'a Counters,
    now: Instant,
    /// `now` in clock ticks, as entries store deadlines.
    ticks: u64,
}

impl ShardGuard<'_> {
    /// The live entry for `key`. One table lookup: an expired entry is
    /// reported as missing and left for the next write or the background
    /// sweep to free.
    pub fn get(&mut self, key: &[u8]) -> Option<EntryRef<'_>> {
        let now = self.ticks;
        if self.data.track == Track::None {
            return self.data.map.get(key).filter(|e| !e.is_expired(now));
        }
        let pos = self.data.map.find(key)?;
        self.touch(pos);
        self.data.map.entry(pos).filter(|e| !e.is_expired(now))
    }

    /// Record a use of the entry at `pos` for LRU or LFU eviction.
    fn touch(&mut self, pos: table::Pos) {
        if self.data.track == Track::None {
            return;
        }
        if let Some(old) = self.data.map.access(pos) {
            let new = access::touched(self.data.track, old, self.ticks);
            if new != old {
                self.data.map.set_access(pos, new);
            }
        }
    }

    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Insert or replace `key` with a string. Returns the previous live
    /// entry (a collection's comes without the collection, which is freed).
    pub fn insert(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        expires_at: Option<Instant>,
    ) -> Option<Entry> {
        let old = self.get(&key).map(|e| e.to_owned());
        self.put(&key, &value, expires_at);
        old
    }

    /// Store a copy of `value` under `key` with the given deadline. An
    /// existing entry is rewritten in place when the new one fits its
    /// storage, so overwriting a key allocates nothing.
    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: Option<Instant>) {
        self.note_write(key);
        let ttl = expires_at.map_or(0, clock::to_ticks);
        let now = self.ticks;
        let track = self.data.track;
        let map = &mut self.data.map;
        let (delta, old_ttl) = if let Some((pos, e)) = map.lookup(key) {
            let (old_ttl, expired, id) = (e.ttl(), e.is_expired(now), e.object_id());
            if expired {
                self.counters.expired_keys.fetch_add(1, Ordering::Relaxed);
            }
            let mut delta = 0;
            if let Some(id) = id {
                // A collection is replaced by a string.
                map.set_kind(pos, Kind::String);
                let freed = self.data.take_object(id).map_or(0, |o| o.bytes());
                delta -= signed(freed);
            }
            let map = &mut self.data.map;
            if let Some((d, dst)) = map.reshape(pos, value.len(), ttl) {
                fill(dst, value);
                delta += d;
            }
            // The entry may have moved, but its position in the table holds.
            self.touch(pos);
            (delta, old_ttl)
        } else {
            let fresh = access::fresh(track, now);
            let Some(pos) = map.insert_new(key, value, ttl, fresh, Kind::String) else {
                return;
            };
            (signed(map.footprint(pos)), 0)
        };
        self.adjust_volatile(old_ttl, ttl);
        self.add_mem(delta);
        if ttl != 0 {
            self.push_deadline(ttl, key.to_vec());
        }
    }

    /// Remove `key`. Returns the entry if it was live, with its collection
    /// if it held one.
    pub fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let (pos, e) = self.data.map.lookup(key)?;
        if e.is_expired(self.ticks) {
            self.remove_at(pos);
            return None;
        }
        let (owned, id) = (e.to_owned(), e.object_id());
        let Some(id) = id else {
            self.remove_at(pos);
            return Some(owned);
        };
        // Detach the collection before the entry goes, so it is kept.
        let o = self.data.take_object(id)?;
        self.add_mem(-signed(o.bytes()));
        self.data.map.set_kind(pos, Kind::String);
        self.remove_at(pos);
        Some(Entry::with_object(o, owned.expires_at()))
    }

    /// Store a removed entry under `key`, replacing what is there (RENAME).
    pub fn insert_entry(&mut self, key: &[u8], entry: Entry) {
        let (value, expires_at, object) = entry.into_parts();
        match object {
            None => self.put(key, &value, expires_at),
            Some(o) => {
                self.delete(key);
                let ttl = expires_at.map_or(0, clock::to_ticks);
                self.add_collection(key, o, ttl);
            }
        }
    }

    /// Add `key`, which must be missing, holding the collection `o`.
    fn add_collection(&mut self, key: &[u8], o: Object, ttl: u64) {
        self.note_write(key);
        let (kind, bytes) = (o.kind(), o.bytes());
        let Some(id) = self.data.add_object(o) else {
            return;
        };
        let fresh = access::fresh(self.data.track, self.ticks);
        let map = &mut self.data.map;
        let Some(pos) = map.insert_new(key, &id.to_le_bytes(), ttl, fresh, kind) else {
            self.data.take_object(id);
            return;
        };
        let size = map.footprint(pos);
        self.adjust_volatile(0, ttl);
        self.add_mem(signed(size + bytes));
        if ttl != 0 {
            self.push_deadline(ttl, key.to_vec());
        }
    }

    /// What a live `key` holds.
    pub fn kind(&mut self, key: &[u8]) -> Option<Kind> {
        self.get(key).map(|e| e.kind())
    }

    /// The live string at `key`, or [`WrongType`] if it holds a collection.
    pub fn get_string(&mut self, key: &[u8]) -> Result<Option<EntryRef<'_>>, WrongType> {
        match self.get(key) {
            Some(e) if e.kind() != Kind::String => Err(WrongType),
            found => Ok(found),
        }
    }

    /// Run `f` on the collection at `key`. `Ok(None)` if the key is missing.
    pub fn view<T: Collection, R>(
        &mut self,
        key: &[u8],
        f: impl FnOnce(&T) -> R,
    ) -> Result<Option<R>, WrongType> {
        let Some(e) = self.get(key) else {
            return Ok(None);
        };
        if e.kind() != T::KIND {
            return Err(WrongType);
        }
        let id = e.object_id();
        let o = id.and_then(|id| self.data.object(id)).and_then(T::of);
        Ok(o.map(f))
    }

    /// Run `f` on the collection at `key`, creating an empty one first if
    /// the key is missing and `create` is set. Keeps the memory count in
    /// step, and deletes the key if `f` leaves the collection empty.
    /// `Ok(None)` if the key is missing and `create` is not set.
    pub fn update<T: Collection, R>(
        &mut self,
        key: &[u8],
        create: bool,
        f: impl FnOnce(&mut T) -> R,
    ) -> Result<Option<R>, WrongType> {
        self.note_write(key);
        let Some((pos, _, _)) = self.live(key) else {
            if !create {
                return Ok(None);
            }
            let mut c = T::create(*self.data.map.hasher());
            let r = f(&mut c);
            let o = c.into_object();
            if !o.is_empty() {
                self.add_collection(key, o, 0);
            }
            return Ok(Some(r));
        };
        let Some(e) = self.data.map.entry(pos) else {
            return Ok(None);
        };
        if e.kind() != T::KIND {
            return Err(WrongType);
        }
        let Some(id) = e.object_id() else {
            return Ok(None);
        };
        let Some(o) = self.data.object_mut(id) else {
            return Ok(None);
        };
        let before = o.bytes();
        let Some(c) = T::of_mut(o) else {
            return Ok(None);
        };
        let r = f(c);
        let (after, empty) = (o.bytes(), o.is_empty());
        self.add_mem(signed(after) - signed(before));
        if empty {
            self.remove_at(pos);
        }
        Ok(Some(r))
    }

    /// The position, value length and deadline of a live string at `key`.
    /// `None` if it is missing or holds a collection.
    fn live_string(&mut self, key: &[u8]) -> Option<(table::Pos, usize, u64)> {
        let found = self.live(key)?;
        let kind = self.data.map.entry(found.0)?.kind();
        (kind == Kind::String).then_some(found)
    }

    /// Remove `key`. Returns true if it was live. Allocates nothing.
    pub fn delete(&mut self, key: &[u8]) -> bool {
        let Some(pos) = self.data.map.find(key) else {
            return false;
        };
        let live = self
            .data
            .map
            .entry(pos)
            .is_some_and(|e| !e.is_expired(self.ticks));
        self.remove_at(pos);
        live
    }

    fn remove_at(&mut self, pos: table::Pos) {
        self.note_write_at(pos);
        let (ttl, expired, id) = self.data.map.entry(pos).map_or((0, false, None), |e| {
            (e.ttl(), e.is_expired(self.ticks), e.object_id())
        });
        if expired {
            self.counters.expired_keys.fetch_add(1, Ordering::Relaxed);
        }
        let mut size = self.data.map.footprint(pos);
        if let Some(id) = id {
            size += self.data.take_object(id).map_or(0, |o| o.bytes());
        }
        self.adjust_volatile(ttl, 0);
        self.add_mem(-signed(size));
        self.data.map.remove_at(pos);
    }

    /// The position of a live `key`, deleting it first if it has expired.
    /// Counts as a use of the key.
    fn live(&mut self, key: &[u8]) -> Option<(table::Pos, usize, u64)> {
        let (pos, e) = self.data.map.lookup(key)?;
        if e.is_expired(self.ticks) {
            self.remove_at(pos);
            return None;
        }
        let found = (pos, e.value().len(), e.ttl());
        self.touch(pos);
        Some(found)
    }

    /// Give a live entry a value of `len` bytes (keeping the start of the
    /// old one) and the deadline `ttl`, and return the value to fill.
    fn reshape(
        &mut self,
        pos: table::Pos,
        len: usize,
        old_ttl: u64,
        ttl: u64,
    ) -> Option<&mut [u8]> {
        self.note_write_at(pos);
        let (delta, _) = self.data.map.reshape(pos, len, ttl)?;
        self.adjust_volatile(old_ttl, ttl);
        self.add_mem(delta);
        if ttl != 0 && ttl != old_ttl {
            let key = self
                .data
                .map
                .key(pos)
                .map(<[u8]>::to_vec)
                .unwrap_or_default();
            self.push_deadline(ttl, key);
        }
        self.data.map.value_mut(pos)
    }

    /// Change the deadline of a live key. Returns false if the key is missing.
    pub fn set_expiry(&mut self, key: &[u8], expires_at: Option<Instant>) -> bool {
        let Some((pos, len, old_ttl)) = self.live(key) else {
            return false;
        };
        let ttl = expires_at.map_or(0, clock::to_ticks);
        if ttl == old_ttl {
            // Same deadline: still refresh the heap entry, as a new
            // deadline would.
            if ttl != 0 {
                self.push_deadline(ttl, key.to_vec());
            }
            return true;
        }
        self.reshape(pos, len, old_ttl, ttl);
        true
    }

    /// Append to a live value (APPEND), keeping its TTL. Returns the new
    /// length, or `None` if the key is missing.
    pub fn append(&mut self, key: &[u8], data: &[u8]) -> Option<usize> {
        let (pos, len, ttl) = self.live_string(key)?;
        let new_len = len.checked_add(data.len())?;
        let v = self.reshape(pos, new_len, ttl, ttl)?;
        fill(v.get_mut(len..).unwrap_or_default(), data);
        Some(new_len)
    }

    /// Overwrite part of a live value (SETRANGE), zero-padding it if it is
    /// shorter than `offset`. Keeps the TTL. Returns the new length, or
    /// `None` if the key is missing.
    pub fn set_range(&mut self, key: &[u8], offset: usize, data: &[u8]) -> Option<usize> {
        let (pos, len, ttl) = self.live_string(key)?;
        let new_len = len.max(offset.checked_add(data.len())?);
        let v = self.reshape(pos, new_len, ttl, ttl)?;
        fill(v.get_mut(offset..).unwrap_or_default(), data);
        Some(new_len)
    }

    /// Replace a live key's value with a copy of `value`, keeping its TTL.
    /// Returns false if the key is missing. Does not allocate when the new
    /// value fits the entry's storage.
    pub fn set_value(&mut self, key: &[u8], value: &[u8]) -> bool {
        let Some((pos, _, ttl)) = self.live_string(key) else {
            return false;
        };
        if let Some(v) = self.reshape(pos, value.len(), ttl, ttl) {
            fill(v, value);
        }
        true
    }

    /// Bump the version of `key` if a client watches it.
    #[inline]
    fn note_write(&mut self, key: &[u8]) {
        if self.data.watched.is_empty() {
            return;
        }
        for w in &mut self.data.watched {
            if *w.key == *key {
                w.version += 1;
            }
        }
    }

    /// [`note_write`](Self::note_write) for the entry at `pos`.
    #[inline]
    fn note_write_at(&mut self, pos: table::Pos) {
        if self.data.watched.is_empty() {
            return;
        }
        let data = &mut *self.data;
        if let Some(key) = data.map.key(pos) {
            for w in &mut data.watched {
                if *w.key == *key {
                    w.version += 1;
                }
            }
        }
    }

    /// The time this guard treats as "now".
    pub fn now(&self) -> Instant {
        self.now
    }

    fn adjust_volatile(&mut self, old_ttl: u64, ttl: u64) {
        match (old_ttl != 0, ttl != 0) {
            (false, true) => self.data.volatile += 1,
            (true, false) => self.data.volatile = self.data.volatile.saturating_sub(1),
            _ => {}
        }
    }

    fn add_mem(&mut self, delta: isize) {
        let data = &mut *self.data;
        data.mem = data.mem.saturating_add_signed(delta);
        data.mem_delta += delta;
        if data.mem_delta.abs() >= MEM_FLUSH_BYTES {
            self.flush_mem();
        }
    }

    /// Move this shard's pending memory delta into the shared counter.
    fn flush_mem(&mut self) {
        let d = std::mem::take(&mut self.data.mem_delta);
        if d > 0 {
            self.counters
                .used_memory
                .fetch_add(d.unsigned_abs(), Ordering::Relaxed);
        } else if d < 0 {
            self.counters
                .used_memory
                .fetch_sub(d.unsigned_abs(), Ordering::Relaxed);
        }
    }

    fn push_deadline(&mut self, t: u64, key: Vec<u8>) {
        let data = &mut *self.data;
        data.ttl_heap.push(Reverse((t, key)));
        // Stale heap entries come from TTLs that were changed or keys that
        // were deleted. Rebuild once they outnumber live ones, so the heap
        // stays proportional to the number of keys with a TTL.
        if data.ttl_heap.len() > 2 * data.volatile + 1024 {
            data.ttl_heap = data
                .map
                .iter()
                .filter(|(_, e, _)| e.ttl() != 0)
                .map(|(k, e, _)| Reverse((e.ttl(), k.to_vec())))
                .collect();
        }
    }

    /// Pop and delete up to `budget` expired keys. Returns how many were deleted.
    fn purge_expired(&mut self, budget: usize) -> usize {
        let mut removed = 0;
        let mut work = 0;
        while work < budget {
            let due =
                matches!(self.data.ttl_heap.peek(), Some(Reverse((t, _))) if *t <= self.ticks);
            if !due {
                break;
            }
            work += 1;
            let Some(Reverse((t, key))) = self.data.ttl_heap.pop() else {
                break;
            };
            // Only delete if the key still has exactly this deadline.
            if let Some(pos) = self.data.map.find(&key)
                && self.data.map.entry(pos).map(|e| e.ttl()) == Some(t)
            {
                self.remove_at(pos);
                removed += 1;
            }
        }
        removed
    }

    /// Delete the key with the soonest deadline (eviction policy volatile-ttl).
    fn evict_soonest(&mut self) -> bool {
        while let Some(Reverse((t, key))) = self.data.ttl_heap.pop() {
            if let Some(pos) = self.data.map.find(&key)
                && self.data.map.entry(pos).map(|e| e.ttl()) == Some(t)
            {
                self.remove_at(pos);
                self.flush_mem();
                return true;
            }
        }
        false
    }

    /// Delete the least useful of a few sampled keys: the longest idle
    /// (LRU), the least used (LFU), or any (`Track::None`, random). With
    /// `volatile`, only keys with a TTL are candidates. `rng` picks where
    /// in the table to sample.
    fn evict_sampled(&mut self, track: Track, volatile: bool, rng: u64) -> bool {
        if self.data.map.len() == 0 || (volatile && self.data.volatile == 0) {
            return false;
        }
        let want = if track == Track::None {
            1
        } else {
            EVICTION_SAMPLES
        };
        let mut found = [table::Pos::default(); EVICTION_SAMPLES];
        let out = found.get_mut(..want).unwrap_or_default();
        let start = usize::try_from(rng).unwrap_or(0);
        let keep = |e: EntryRef<'_>| !volatile || e.ttl() != 0;
        let mut n = self.data.map.sample(start, SAMPLE_GROUPS, out, keep);
        if n == 0 {
            // Candidates are rare here: look through the whole table.
            n = self.data.map.sample(start, usize::MAX, out, keep);
        }
        let now = self.ticks;
        let best = found
            .get(..n)
            .unwrap_or_default()
            .iter()
            .copied()
            .max_by_key(|&pos| {
                self.data
                    .map
                    .access(pos)
                    .map_or(0, |a| access::eviction_score(track, a, now))
            });
        let Some(pos) = best else {
            return false;
        };
        self.remove_at(pos);
        self.flush_mem();
        true
    }

    /// Sample keys of this shard (number `shard`) into the eviction pool.
    fn offer_candidates(
        &mut self,
        track: Track,
        volatile: bool,
        rng: u64,
        shard: usize,
        pool: &mut EvictionPool,
    ) {
        if self.data.map.len() == 0 || (volatile && self.data.volatile == 0) {
            return;
        }
        let mut found = [table::Pos::default(); POOL_SAMPLES];
        let start = usize::try_from(rng).unwrap_or(0);
        let keep = |e: EntryRef<'_>| !volatile || e.ttl() != 0;
        let mut n = self.data.map.sample(start, SAMPLE_GROUPS, &mut found, keep);
        if n == 0 {
            n = self.data.map.sample(start, usize::MAX, &mut found, keep);
        }
        let now = self.ticks;
        for &pos in found.get(..n).unwrap_or_default() {
            let score = self
                .data
                .map
                .access(pos)
                .map_or(0, |a| access::eviction_score(track, a, now));
            if pool.wants(score)
                && let Some(key) = self.data.map.key(pos)
            {
                pool.insert(score, shard, key);
            }
        }
    }

    /// Evict `key` if it is still here (and has a TTL, with `volatile`).
    fn evict_key(&mut self, key: &[u8], volatile: bool) -> bool {
        let Some((pos, e)) = self.data.map.lookup(key) else {
            return false;
        };
        if volatile && e.ttl() == 0 {
            return false;
        }
        self.remove_at(pos);
        self.flush_mem();
        true
    }
}

/// A key watched by one client (see [`Db::watch`]).
#[derive(Debug)]
pub struct Watch {
    db: Db,
    shard: usize,
    key: Box<[u8]>,
    version: u64,
}

impl Watch {
    /// Whether the key was written since the watch began.
    pub fn changed(&self) -> bool {
        let g = self.db.lock_index(self.shard, clock::now_and_ticks());
        let w = g.data.watched.iter().find(|w| w.key == self.key);
        w.is_none_or(|w| w.version != self.version)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut g = self.db.lock_index(self.shard, clock::now_and_ticks());
        let watched = &mut g.data.watched;
        if let Some(i) = watched.iter().position(|w| w.key == self.key)
            && let Some(w) = watched.get_mut(i)
        {
            w.watchers -= 1;
            if w.watchers == 0 {
                watched.swap_remove(i);
            }
        }
    }
}

/// Keys sampled per shard visit when filling the eviction pool.
const POOL_SAMPLES: usize = 5;
/// Candidates the eviction pool keeps.
const POOL_SIZE: usize = 16;

/// The best eviction candidates seen so far, across evictions and shards,
/// as in Redis: each eviction samples a few keys into the pool and evicts
/// the best candidate in it, so a key that looked good once is not
/// forgotten when the next sample is worse. Key buffers are reused.
#[derive(Debug, Default)]
struct EvictionPool {
    policy: Option<EvictionPolicy>,
    /// (score, shard, key); higher scores are evicted first.
    entries: Vec<(u32, usize, Vec<u8>)>,
    spare: Vec<Vec<u8>>,
}

impl EvictionPool {
    /// Forget candidates chosen under another policy.
    fn use_policy(&mut self, policy: EvictionPolicy) {
        if self.policy != Some(policy) {
            self.policy = Some(policy);
            while let Some((_, _, key)) = self.entries.pop() {
                self.spare.push(key);
            }
        }
    }

    fn wants(&self, score: u32) -> bool {
        self.entries.len() < POOL_SIZE || self.entries.iter().any(|e| e.0 < score)
    }

    fn insert(&mut self, score: u32, shard: usize, key: &[u8]) {
        if self.entries.iter().any(|e| e.1 == shard && e.2 == key) {
            return;
        }
        if self.entries.len() >= POOL_SIZE {
            let worst = self
                .entries
                .iter()
                .enumerate()
                .min_by_key(|(_, e)| e.0)
                .map(|(i, _)| i);
            match worst {
                Some(i) if self.entries.get(i).is_some_and(|e| e.0 < score) => {
                    let (_, _, old) = self.entries.swap_remove(i);
                    self.spare.push(old);
                }
                _ => return,
            }
        }
        let mut buf = self.spare.pop().unwrap_or_default();
        buf.clear();
        buf.extend_from_slice(key);
        self.entries.push((score, shard, buf));
    }

    /// The best candidate, taken out of the pool. Give its buffer back
    /// with [`recycle`](Self::recycle).
    fn take_best(&mut self) -> Option<(usize, Vec<u8>)> {
        let best = self
            .entries
            .iter()
            .enumerate()
            .max_by_key(|(_, e)| e.0)
            .map(|(i, _)| i)?;
        let (_, shard, key) = self.entries.swap_remove(best);
        Some((shard, key))
    }

    fn recycle(&mut self, key: Vec<u8>) {
        self.spare.push(key);
    }
}

/// Several shards locked together, for commands that must be atomic across
/// keys (MSET, DEL k1 k2, RENAME). Shards are locked in index order, so two
/// such commands can never deadlock.
#[derive(Debug)]
pub struct MultiGuard<'a> {
    guards: Vec<(usize, ShardGuard<'a>)>,
    db: &'a Db,
}

impl<'a> MultiGuard<'a> {
    /// The guard for the shard that owns `key`. The key must have been one
    /// of the keys passed to [`Db::lock_many`].
    pub fn shard(&mut self, key: &[u8]) -> Option<&mut ShardGuard<'a>> {
        let idx = self.db.shard_index(key);
        self.guards
            .iter_mut()
            .find(|(i, _)| *i == idx)
            .map(|(_, g)| g)
    }
}

/// How to free memory when `maxmemory` is reached (Redis' policies).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionPolicy {
    NoEviction,
    AllKeysRandom,
    AllKeysLru,
    AllKeysLfu,
    VolatileRandom,
    VolatileLru,
    VolatileLfu,
    VolatileTtl,
}

impl EvictionPolicy {
    fn track(self) -> Track {
        match self {
            EvictionPolicy::AllKeysLru | EvictionPolicy::VolatileLru => Track::Lru,
            EvictionPolicy::AllKeysLfu | EvictionPolicy::VolatileLfu => Track::Lfu,
            _ => Track::None,
        }
    }

    fn volatile_only(self) -> bool {
        matches!(
            self,
            EvictionPolicy::VolatileRandom
                | EvictionPolicy::VolatileLru
                | EvictionPolicy::VolatileLfu
                | EvictionPolicy::VolatileTtl
        )
    }
}

/// Keys compared per eviction. Redis compares 5 and keeps a pool of good
/// candidates between evictions; comparing 10 at once comes as close to
/// exact LRU without the pool (Redis documents 10 as near-exact).
const EVICTION_SAMPLES: usize = 10;
/// Groups (of 8 slots) an eviction looks through before scanning a shard.
const SAMPLE_GROUPS: usize = 64;

impl Db {
    pub fn new() -> Self {
        let hasher = KeyHashBuilder::random();
        let shards: Vec<_> = (0..SHARDS)
            .map(|_| Mutex::new(ShardData::empty(hasher)))
            .collect();
        Db {
            shards: shards.into(),
            hasher,
            counters: Arc::default(),
            pool: Arc::default(),
        }
    }

    /// Record key uses the way `policy` needs them (nothing, LRU or LFU).
    /// Call at startup and whenever the policy changes.
    pub fn set_policy(&self, policy: EvictionPolicy) {
        for shard in self.shards.iter() {
            shard.lock().unwrap_or_else(|e| e.into_inner()).track = policy.track();
        }
    }

    fn shard_index(&self, key: &[u8]) -> usize {
        // High bits pick the shard; the map inside uses the low bits.
        // Take bits from the middle of the hash. The shard's map uses the
        // low bits to pick a bucket and the top seven as the tag it checks
        // before comparing keys; reusing either here would make every key
        // in a shard share them, and lookups would compare many wrong keys.
        ((self.hasher.hash_bytes(key) >> SHARD_SHIFT) as usize) & (SHARDS - 1)
    }

    fn lock_index(&self, idx: usize, now: (Instant, u64)) -> ShardGuard<'_> {
        // `idx % SHARDS` is always in bounds: `shards` has exactly SHARDS
        // entries and SHARDS is a non-zero constant.
        let m = &self.shards[idx % SHARDS];
        // A poisoned lock only means another thread panicked mid-operation;
        // the map itself is still usable, so keep serving.
        let data = m.lock().unwrap_or_else(|e| e.into_inner());
        ShardGuard {
            data,
            counters: &self.counters,
            now: now.0,
            ticks: now.1,
        }
    }

    /// Lock the shard that owns `key`.
    /// Start loading the memory a command on `key` will read, without
    /// waiting for it. Called for every command of a pipelined batch before
    /// the first one runs, so their cache misses overlap. Skips the hint if
    /// the shard is busy.
    #[inline]
    pub fn prefetch(&self, key: &[u8]) {
        let hash = self.hasher.hash_bytes(key);
        self.with_shard_if_free(hash, |t| t.prefetch(hash));
    }

    /// Start loading what commands on `keys` will read, in two passes:
    /// the first loads each key's table group, the second reads those
    /// groups to load the entries they point to. The misses within each
    /// pass overlap. Up to 16 keys; more are ignored.
    pub fn prefetch_batch(&self, keys: &[&[u8]]) {
        let mut hashes = [0u64; 16];
        let n = keys.len().min(hashes.len());
        for (h, key) in hashes.iter_mut().zip(keys) {
            *h = self.hasher.hash_bytes(key);
            self.with_shard_if_free(*h, |t| t.prefetch(*h));
        }
        for &h in hashes.get(..n).unwrap_or_default() {
            self.with_shard_if_free(h, |t| t.prefetch_entry(h));
        }
    }

    #[inline]
    fn with_shard_if_free(&self, hash: u64, f: impl FnOnce(&table::Table)) {
        let idx = ((hash >> SHARD_SHIFT) as usize) & (SHARDS - 1);
        if let Some(Ok(shard)) = self.shards.get(idx).map(Mutex::try_lock) {
            f(&shard.map);
        }
    }

    /// Lock the shard that owns `key`.
    pub fn lock(&self, key: &[u8]) -> ShardGuard<'_> {
        self.lock_index(self.shard_index(key), clock::now_and_ticks())
    }

    /// Lock every shard that owns one of `keys`, in index order.
    pub fn lock_many<'k>(&self, keys: impl IntoIterator<Item = &'k [u8]>) -> MultiGuard<'_> {
        let mut idx: Vec<usize> = keys.into_iter().map(|k| self.shard_index(k)).collect();
        idx.sort_unstable();
        idx.dedup();
        let now = clock::now_and_ticks();
        let guards = idx
            .into_iter()
            .map(|i| (i, self.lock_index(i, now)))
            .collect();
        MultiGuard { guards, db: self }
    }

    /// Store copies of `kv` (key, value, key, value, ...) atomically, with no
    /// TTL: every shard involved is locked, in index order, before the first
    /// write. Existing keys reuse their buffers, and up to 32 pairs need no
    /// scratch allocation, so MSET over keys that exist allocates nothing.
    /// A trailing unpaired element is ignored.
    pub fn put_many(&self, kv: &[&[u8]]) {
        const INLINE: usize = 32;
        let (pairs, _) = kv.as_chunks::<2>();
        let n = pairs.len();
        if n > INLINE {
            let mut m = self.lock_many(pairs.iter().map(|[k, _]| *k));
            for [k, v] in pairs {
                if let Some(g) = m.shard(k) {
                    g.put(k, v, None);
                }
            }
            return;
        }
        // Shard of each pair, hashed once.
        let mut idx = [0usize; INLINE];
        for (slot, [k, _]) in idx.iter_mut().zip(pairs) {
            *slot = self.shard_index(k);
        }
        // Distinct shards in ascending order: the lock order that rules out
        // deadlock between concurrent multi-key writes.
        let mut order = idx;
        let order = order.get_mut(..n).unwrap_or_default();
        order.sort_unstable();
        let mut distinct = 0;
        for i in 0..order.len() {
            let x = order.get(i).copied().unwrap_or(0);
            if distinct == 0 || order.get(distinct - 1) != Some(&x) {
                if let Some(slot) = order.get_mut(distinct) {
                    *slot = x;
                }
                distinct += 1;
            }
        }
        let order = order.get(..distinct).unwrap_or_default();
        let now = clock::now_and_ticks();
        let mut guards: [Option<ShardGuard<'_>>; INLINE] = std::array::from_fn(|_| None);
        for (g, &i) in guards.iter_mut().zip(order) {
            *g = Some(self.lock_index(i, now));
        }
        for ([k, v], i) in pairs.iter().zip(idx) {
            if let Ok(p) = order.binary_search(&i)
                && let Some(Some(g)) = guards.get_mut(p)
            {
                g.put(k, v, None);
            }
        }
    }

    /// Run `f` on every shard in turn.
    fn for_each_shard(&self, mut f: impl FnMut(&mut ShardGuard<'_>)) {
        for i in 0..SHARDS {
            f(&mut self.lock_index(i, clock::now_and_ticks()));
        }
    }

    /// Keys stored, including expired ones not yet purged (like Redis DBSIZE).
    pub fn len(&self) -> usize {
        let mut n = 0;
        self.for_each_shard(|g| n += g.data.map.len());
        n
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Keys that have a TTL.
    pub fn volatile_len(&self) -> usize {
        let mut n = 0;
        self.for_each_shard(|g| n += g.data.volatile);
        n
    }

    pub fn flush(&self) {
        self.for_each_shard(|g| {
            g.flush_mem();
            let mut fresh = ShardData::empty(*g.data.map.hasher());
            // Watches survive, and see the flush as a change.
            fresh.watched = std::mem::take(&mut g.data.watched);
            for w in &mut fresh.watched {
                w.version += 1;
            }
            let old = std::mem::replace(&mut *g.data, fresh);
            g.counters.used_memory.fetch_sub(old.mem, Ordering::Relaxed);
            // Free the old entries here, outside other shards' locks.
            drop(old);
        });
    }

    /// Number of shards, for walking them one at a time.
    pub fn shard_count(&self) -> usize {
        SHARDS
    }

    /// Append the live keys of shard `idx` to a snapshot (see
    /// [`persist`]). The shard is locked meanwhile; others are not.
    /// Returns the number of keys written.
    pub fn snapshot_shard(&self, idx: usize, out: &mut Vec<u8>) -> usize {
        let g = self.lock_index(idx % SHARDS, clock::now_and_ticks());
        let now = g.ticks;
        let mut n = 0;
        for (key, e, _) in g.data.map.iter() {
            if e.is_expired(now) {
                continue;
            }
            match e.object_id() {
                None => persist::write_string(out, key, e.value(), e.ttl()),
                Some(id) => match g.data.object(id) {
                    Some(o) => persist::write_object(out, key, o, e.ttl()),
                    None => continue,
                },
            }
            n += 1;
        }
        n
    }

    /// A whole snapshot, shard by shard: each shard is consistent in
    /// itself; for one moment across all, call it while no command runs.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        persist::begin(&mut out);
        for i in 0..SHARDS {
            self.snapshot_shard(i, &mut out);
        }
        persist::finish(&mut out);
        out
    }

    /// Start watching `key` (WATCH): the returned watch reports whether
    /// the key was written since, and stops watching when dropped.
    pub fn watch(&self, key: &[u8]) -> Watch {
        let shard = self.shard_index(key);
        let mut g = self.lock_index(shard, clock::now_and_ticks());
        let watched = &mut g.data.watched;
        let version = match watched.iter_mut().find(|w| *w.key == *key) {
            Some(w) => {
                w.watchers += 1;
                w.version
            }
            None => {
                watched.push(Watched {
                    key: key.into(),
                    version: 0,
                    watchers: 1,
                });
                0
            }
        };
        drop(g);
        Watch {
            db: self.clone(),
            shard,
            key: key.into(),
            version,
        }
    }

    /// Delete expired keys, doing at most `budget_per_shard` heap pops per
    /// shard. Returns how many were deleted.
    pub fn purge_expired(&self, budget_per_shard: usize) -> usize {
        let mut removed = 0;
        self.for_each_shard(|g| removed += g.purge_expired(budget_per_shard));
        removed
    }

    /// Live keys matching a glob pattern (KEYS).
    pub fn keys(&self, pattern: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        self.for_each_shard(|g| {
            let now = g.ticks;
            out.extend(
                g.data
                    .map
                    .iter()
                    .filter(|(k, e, _)| !e.is_expired(now) && glob::matches(pattern, k))
                    .map(|(k, _, _)| k.to_vec()),
            );
        });
        out
    }

    /// One step of SCAN. The cursor is the next shard to visit; each call
    /// returns the matching live keys of one shard (of `kind` only, if set). Returns the next cursor
    /// (0 when done) and the keys.
    pub fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        kind: Option<Kind>,
    ) -> (u64, Vec<Vec<u8>>) {
        let Some(idx) = usize::try_from(cursor).ok().filter(|&i| i < SHARDS) else {
            return (0, Vec::new());
        };
        let g = self.lock_index(idx, clock::now_and_ticks());
        let now = g.ticks;
        let keys = g
            .data
            .map
            .iter()
            .filter(|(k, e, _)| {
                !e.is_expired(now)
                    && kind.is_none_or(|t| e.kind() == t)
                    && pattern.is_none_or(|p| glob::matches(p, k))
            })
            .map(|(k, _, _)| k.to_vec())
            .collect();
        let next = if idx + 1 >= SHARDS { 0 } else { idx as u64 + 1 };
        (next, keys)
    }

    /// Some live key, or `None` if the store is empty (RANDOMKEY).
    pub fn random_key(&self, seed: u64) -> Option<Vec<u8>> {
        let start = (seed as usize) % SHARDS;
        for step in 0..SHARDS {
            let g = self.lock_index((start + step) % SHARDS, clock::now_and_ticks());
            let now = g.ticks;
            let live = g.data.map.iter().find(|(_, e, _)| !e.is_expired(now));
            if let Some((k, _, _)) = live {
                return Some(k.to_vec());
            }
        }
        None
    }

    /// Bytes used by keys and values, give or take a few KB per shard of
    /// changes not yet flushed (see `MEM_FLUSH_BYTES`).
    pub fn used_memory(&self) -> usize {
        self.counters.used_memory.load(Ordering::Relaxed)
    }

    /// Exact `used_memory`: flushes every shard's pending delta first.
    pub fn used_memory_exact(&self) -> usize {
        self.for_each_shard(|g| g.flush_mem());
        self.used_memory()
    }

    pub fn expired_keys(&self) -> u64 {
        self.counters.expired_keys.load(Ordering::Relaxed)
    }

    pub fn evicted_keys(&self) -> u64 {
        self.counters.evicted_keys.load(Ordering::Relaxed)
    }

    /// Evict keys until `used_memory` is at most `limit`.
    /// Returns false if the policy could not free enough memory.
    pub fn evict_to(&self, limit: usize, policy: EvictionPolicy, seed: u64) -> bool {
        self.evict_at(limit, policy, seed, clock::now_and_ticks)
    }

    fn evict_at(
        &self,
        limit: usize,
        policy: EvictionPolicy,
        seed: u64,
        now: impl Fn() -> (Instant, u64),
    ) -> bool {
        if policy == EvictionPolicy::NoEviction {
            return self.used_memory() <= limit;
        }
        let mut rng = seed | 1;
        let mut idx = (seed as usize) % SHARDS;
        // LRU and LFU go through the shared pool of candidates, unless
        // another core is using it right now.
        if policy.track() != Track::None
            && let Ok(mut pool) = self.pool.try_lock()
        {
            pool.use_policy(policy);
            return self.evict_pooled(limit, policy, &mut pool, rng, idx, &now);
        }
        let mut empty_in_a_row = 0;
        while self.used_memory() > limit {
            if empty_in_a_row >= SHARDS {
                return false;
            }
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let mut g = self.lock_index(idx, now());
            let freed = match policy {
                EvictionPolicy::VolatileTtl => g.evict_soonest(),
                p => g.evict_sampled(p.track(), p.volatile_only(), rng),
            };
            drop(g);
            if freed {
                self.counters.evicted_keys.fetch_add(1, Ordering::Relaxed);
                empty_in_a_row = 0;
            } else {
                empty_in_a_row += 1;
            }
            idx = (idx + 1) % SHARDS;
        }
        true
    }

    fn evict_pooled(
        &self,
        limit: usize,
        policy: EvictionPolicy,
        pool: &mut EvictionPool,
        mut rng: u64,
        mut idx: usize,
        now: &impl Fn() -> (Instant, u64),
    ) -> bool {
        let (track, volatile) = (policy.track(), policy.volatile_only());
        let mut empty_in_a_row = 0;
        while self.used_memory() > limit {
            if empty_in_a_row >= SHARDS {
                return false;
            }
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            self.lock_index(idx, now())
                .offer_candidates(track, volatile, rng, idx, pool);
            idx = (idx + 1) % SHARDS;
            let mut freed = false;
            while let Some((shard, key)) = pool.take_best() {
                freed = self.lock_index(shard, now()).evict_key(&key, volatile);
                pool.recycle(key);
                if freed {
                    break;
                }
            }
            if freed {
                self.counters.evicted_keys.fetch_add(1, Ordering::Relaxed);
                empty_in_a_row = 0;
            } else {
                empty_in_a_row += 1;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::time::Duration;

    fn set(db: &Db, k: &[u8], v: &[u8], ttl: Option<Duration>) {
        let mut g = db.lock(k);
        let exp = ttl.map(|d| g.now() + d);
        g.insert(k.to_vec(), v.to_vec(), exp);
    }

    #[test]
    fn keys_of_one_shard_still_differ_in_the_bits_the_map_uses() {
        // The map inside a shard tells keys apart by the top seven hash
        // bits (its tag) and the low bits (its bucket). If the shard index
        // were cut from either, every key of a shard would share them.
        let db = Db::new();
        let (mut tags, mut buckets) = (HashSet::new(), HashSet::new());
        for i in 0..200_000u32 {
            let key = format!("key:{i}");
            if db.shard_index(key.as_bytes()) == 0 {
                let h = db.hasher.hash_bytes(key.as_bytes());
                tags.insert(h >> 57);
                buckets.insert(h & 0xff);
            }
        }
        assert!(tags.len() > 64, "only {} tags", tags.len());
        assert!(buckets.len() > 64, "only {} buckets", buckets.len());
    }

    fn get(db: &Db, k: &[u8]) -> Option<Vec<u8>> {
        db.lock(k).get(k).map(|e| e.value().to_vec())
    }

    #[test]
    fn set_get_del() {
        let db = Db::new();
        set(&db, b"k", b"v", None);
        assert_eq!(get(&db, b"k"), Some(b"v".to_vec()));
        assert!(db.lock(b"k").remove(b"k").is_some());
        assert!(db.lock(b"k").remove(b"k").is_none());
        assert_eq!(get(&db, b"k"), None);
        assert_eq!(db.used_memory_exact(), 0);
    }

    #[test]
    fn keys_expire_lazily_and_by_purge() {
        let db = Db::new();
        for i in 0..100u32 {
            set(&db, i.to_string().as_bytes(), b"", Some(Duration::ZERO));
        }
        set(&db, b"keep", b"", None);
        assert_eq!(db.volatile_len(), 100);
        assert_eq!(db.purge_expired(1000), 100);
        assert_eq!(db.len(), 1);
        assert_eq!(db.volatile_len(), 0);
        assert_eq!(db.expired_keys(), 100);
    }

    #[test]
    fn purge_skips_stale_deadlines() {
        let db = Db::new();
        set(&db, b"k", b"v", Some(Duration::ZERO));
        // Overwrite without TTL: the old heap entry is now stale.
        set(&db, b"k", b"v2", None);
        assert_eq!(db.purge_expired(1000), 0);
        assert_eq!(get(&db, b"k"), Some(b"v2".to_vec()));
    }

    #[test]
    fn heap_stays_bounded_when_ttls_are_refreshed() {
        let db = Db::new();
        set(&db, b"session", b"v", Some(Duration::from_secs(60)));
        for _ in 0..100_000 {
            let mut g = db.lock(b"session");
            let t = g.now() + Duration::from_secs(60);
            g.set_expiry(b"session", Some(t));
        }
        let g = db.lock(b"session");
        assert!(g.data.ttl_heap.len() <= 2 * g.data.volatile + 1025);
        drop(g);
        // Setting the same deadline again changes nothing.
        let mut g = db.lock(b"session");
        let t = g.get(b"session").unwrap().expires_at();
        assert!(g.set_expiry(b"session", t));
        assert_eq!(g.get(b"session").unwrap().expires_at(), t);
    }

    #[test]
    fn append_and_set_range_keep_ttl_and_memory_accounting() {
        let db = Db::new();
        // 15 bytes packed (with the deadline) in a 16-byte chunk.
        set(&db, b"k", b"a", Some(Duration::from_secs(60)));
        let before = db.used_memory_exact();
        assert_eq!(db.lock(b"k").append(b"k", b"b"), Some(2));
        // Still fits the same chunk, so memory use is unchanged.
        assert_eq!(db.used_memory_exact(), before);
        // Growing well past it moves the entry to a bigger home.
        assert_eq!(db.lock(b"k").append(b"k", &[b'x'; 96]), Some(98));
        assert!(db.used_memory_exact() >= before + 96);
        assert_eq!(db.lock(b"k").set_range(b"k", 100, b"yz"), Some(102));
        let mut g = db.lock(b"k");
        let e = g.get(b"k").unwrap();
        assert!(e.expires_at().is_some());
        assert_eq!(&e.value()[..2], b"ab");
        assert_eq!(&e.value()[98..], b"\0\0yz");
        assert_eq!(g.append(b"missing", b"x"), None);
        drop(g);
        db.lock(b"k").delete(b"k");
        assert_eq!(db.used_memory_exact(), 0);
    }

    #[test]
    fn small_keys_take_little_memory() {
        let db = Db::new();
        for i in 0..100_000u32 {
            let k = format!("key:{i:012}");
            set(&db, k.as_bytes(), b"xxx", None);
        }
        // 24 packed bytes fill a 24-byte chunk, plus the table share.
        assert_eq!(db.used_memory_exact(), 100_000 * (24 + table::SLOT_SHARE));
    }

    #[test]
    fn collections_are_typed_counted_and_freed() {
        use types::{HashObj, SetObj};
        let db = Db::new();
        set(&db, b"s", b"string", None);
        let base = db.used_memory_exact();
        let mut g = db.lock(b"h");
        // Missing without `create`: nothing happens.
        assert_eq!(g.update::<HashObj, _>(b"h", false, |h| h.len()), Ok(None));
        assert_eq!(g.kind(b"h"), None);
        for i in 0..1000 {
            let f = format!("field{i}");
            let r = g.update::<HashObj, _>(b"h", true, |h| h.set(f.as_bytes(), b"value"));
            assert_eq!(r, Ok(Some(true)));
        }
        assert_eq!(g.kind(b"h"), Some(Kind::Hash));
        assert_eq!(g.get_string(b"h").map(|e| e.is_some()), Err(WrongType));
        assert_eq!(g.view::<SetObj, _>(b"h", |s| s.len()), Err(WrongType));
        assert_eq!(
            g.view::<HashObj, _>(b"h", |h| h.get(b"field7").map(<[u8]>::to_vec)),
            Ok(Some(Some(b"value".to_vec())))
        );
        // String commands leave a collection alone.
        assert!(!g.set_value(b"h", b"x"));
        assert_eq!(g.append(b"h", b"x"), None);
        drop(g);
        let with_hash = db.used_memory_exact();
        assert!(with_hash > base + 1000 * 10, "{with_hash} vs {base}");

        // RENAME moves the collection with its TTL.
        let later = Instant::now() + std::time::Duration::from_secs(100);
        db.lock(b"h").set_expiry(b"h", Some(later));
        let e = db.lock(b"h").remove(b"h").unwrap();
        assert_eq!(e.kind(), Kind::Hash);
        db.lock(b"h2").insert_entry(b"h2", e);
        let mut g = db.lock(b"h2");
        assert_eq!(g.kind(b"h2"), Some(Kind::Hash));
        assert!(g.get(b"h2").unwrap().expires_at().is_some());
        assert_eq!(g.view::<HashObj, _>(b"h2", |h| h.len()), Ok(Some(1000)));
        drop(g);
        assert_eq!(db.lock(b"h").kind(b"h"), None);
        // The same, give or take the 8-byte deadline and the key length.
        assert!(db.used_memory_exact().abs_diff(with_hash) <= 16);

        // Removing every field deletes the key and gives the memory back.
        for i in 0..1000 {
            let f = format!("field{i}");
            let _ = db
                .lock(b"h2")
                .update::<HashObj, _>(b"h2", false, |h| h.remove(f.as_bytes()));
        }
        assert_eq!(db.lock(b"h2").kind(b"h2"), None);
        assert_eq!(db.used_memory_exact(), base);

        // SET over a collection frees it.
        let _ = db
            .lock(b"x")
            .update::<SetObj, _>(b"x", true, |s| s.add(b"m"));
        db.lock(b"x").put(b"x", b"v", None);
        let mut g = db.lock(b"x");
        assert_eq!(g.get_string(b"x").unwrap().unwrap().value(), b"v");
        drop(g);
        db.lock(b"x").delete(b"x");
        assert_eq!(db.used_memory_exact(), base);
    }

    #[test]
    fn watches_see_writes_to_their_key_only() {
        let db = Db::new();
        set(&db, b"a", b"1", None);
        let w = db.watch(b"a");
        let w2 = db.watch(b"a");
        let other = db.watch(b"b");
        assert!(!w.changed());
        set(&db, b"c", b"1", None);
        assert!(!w.changed());
        db.lock(b"a").put(b"a", b"2", None);
        assert!(w.changed() && w2.changed());
        assert!(!other.changed());
        let _ = db
            .lock(b"b")
            .update::<types::SetObj, _>(b"b", true, |s| s.add(b"x"));
        assert!(other.changed());
        drop((w, w2, other));
        assert!(db.lock(b"a").data.watched.is_empty());
        let w = db.watch(b"a");
        db.lock(b"a").delete(b"a");
        assert!(w.changed());
        let w = db.watch(b"z");
        db.flush();
        assert!(w.changed());
    }

    #[test]
    fn expired_collections_are_freed() {
        use types::ListObj;
        let db = Db::new();
        let base = db.used_memory_exact();
        for i in 0..100 {
            let k = format!("list{i}");
            let mut g = db.lock(k.as_bytes());
            let _ = g.update::<ListObj, _>(k.as_bytes(), true, |l| {
                for j in 0..200 {
                    l.push_back(format!("item{j}").as_bytes());
                }
            });
            g.set_expiry(k.as_bytes(), Some(Instant::now()));
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert_eq!(db.purge_expired(1000), 100);
        assert_eq!(db.len(), 0);
        assert_eq!(db.used_memory_exact(), base);
    }

    #[test]
    fn scan_visits_every_key_once() {
        let db = Db::new();
        for i in 0..1000u32 {
            set(&db, format!("k{i}").as_bytes(), b"", None);
        }
        let mut cursor = 0;
        let mut seen = Vec::new();
        loop {
            let (next, keys) = db.scan(cursor, Some(b"k1*"), None);
            seen.extend(keys);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), 111); // k1, k10..k19, k100..k199
    }

    const SEC: u64 = 1_000_000_000;

    /// Lock `key`'s shard as if the clock read `ticks`.
    fn lock_at<'a>(db: &'a Db, key: &[u8], ticks: u64) -> ShardGuard<'a> {
        db.lock_index(db.shard_index(key), (clock::from_ticks(ticks), ticks))
    }

    /// Fill `n` keys, use the even ones as `uses` says, then evict a
    /// quarter of the memory at `evict_t`. Returns the share of evicted
    /// keys that were not used (ideally all: half the keys were not).
    fn evicted_that_were_unused(
        policy: EvictionPolicy,
        n: u32,
        uses: impl Fn(&Db, &[u8]),
        evict_t: u64,
    ) -> f64 {
        let db = Db::new();
        db.set_policy(policy);
        for i in 0..n {
            let k = format!("key:{i}");
            lock_at(&db, k.as_bytes(), SEC).put(k.as_bytes(), b"v", None);
        }
        for i in (0..n).step_by(2) {
            uses(&db, format!("key:{i}").as_bytes());
        }
        let limit = db.used_memory_exact() / 4 * 3;
        assert!(db.evict_at(limit, policy, 7, || (clock::from_ticks(evict_t), evict_t)));
        assert!(db.used_memory_exact() <= limit);
        let (mut unused, mut evicted) = (0u32, 0u32);
        for i in 0..n {
            let k = format!("key:{i}");
            if lock_at(&db, k.as_bytes(), evict_t)
                .data
                .map
                .find(k.as_bytes())
                .is_none()
            {
                evicted += 1;
                unused += u32::from(i % 2 == 1);
            }
        }
        f64::from(unused) / f64::from(evicted)
    }

    #[test]
    fn lru_eviction_keeps_recently_used_keys() {
        let touch_later = |db: &Db, k: &[u8]| {
            lock_at(db, k, 100 * SEC).get(k);
        };
        let lru =
            evicted_that_were_unused(EvictionPolicy::AllKeysLru, 20_000, touch_later, 200 * SEC);
        let random = evicted_that_were_unused(
            EvictionPolicy::AllKeysRandom,
            20_000,
            touch_later,
            200 * SEC,
        );
        // Sampling is approximate, as in Redis, but close to exact here and
        // far better than chance.
        assert!(lru > 0.99, "lru: {lru:.3} of evicted keys were idle");
        assert!(random < 0.6, "random: {random:.3}");
    }

    #[test]
    fn lfu_eviction_keeps_frequently_used_keys() {
        let use_often = |db: &Db, k: &[u8]| {
            let mut g = lock_at(db, k, 2 * SEC);
            for _ in 0..100 {
                g.get(k);
            }
        };
        let lfu = evicted_that_were_unused(EvictionPolicy::AllKeysLfu, 20_000, use_often, 3 * SEC);
        assert!(lfu > 0.99, "lfu: {lfu:.3} of evicted keys were unused");
    }

    #[test]
    fn volatile_policies_only_evict_keys_with_a_ttl() {
        for policy in [
            EvictionPolicy::VolatileLru,
            EvictionPolicy::VolatileLfu,
            EvictionPolicy::VolatileRandom,
            EvictionPolicy::VolatileTtl,
        ] {
            let db = Db::new();
            db.set_policy(policy);
            for i in 0..2000u32 {
                let ttl = (i % 2 == 0).then(|| Duration::from_secs(1000));
                set(&db, format!("k{i}").as_bytes(), &[0u8; 50], ttl);
            }
            let start = db.used_memory_exact();
            // A quarter of the memory: the keys with a TTL can cover it.
            assert!(db.evict_to(start / 4 * 3, policy, 3), "{policy:?}");
            for i in (1..2000u32).step_by(2) {
                assert!(
                    db.lock(format!("k{i}").as_bytes())
                        .contains(format!("k{i}").as_bytes()),
                    "{policy:?} evicted k{i}, which has no TTL"
                );
            }
            // Asking for everything fails once no key with a TTL is left.
            assert!(!db.evict_to(0, policy, 3), "{policy:?}");
            assert_eq!(db.len(), 1000, "{policy:?}");
        }
    }

    #[test]
    fn eviction_frees_memory() {
        let db = Db::new();
        for i in 0..1000u32 {
            set(&db, i.to_string().as_bytes(), &[0u8; 100], None);
        }
        let limit = db.used_memory_exact() / 2;
        assert!(!db.evict_to(limit, EvictionPolicy::NoEviction, 1));
        assert!(db.evict_to(limit, EvictionPolicy::AllKeysRandom, 1));
        assert!(db.used_memory_exact() <= limit);
        assert!(db.evicted_keys() > 0);
        // volatile-ttl cannot free memory when no key has a TTL.
        assert!(!db.evict_to(0, EvictionPolicy::VolatileTtl, 1));
    }

    #[test]
    fn flush_resets_memory() {
        let db = Db::new();
        set(&db, b"a", b"1", Some(Duration::from_secs(5)));
        set(&db, b"b", b"2", None);
        db.flush();
        assert_eq!(db.len(), 0);
        assert_eq!(db.used_memory_exact(), 0);
        assert_eq!(db.volatile_len(), 0);
    }

    #[test]
    fn lock_many_gives_each_key_its_shard() {
        let db = Db::new();
        let keys: Vec<Vec<u8>> = (0..200u32).map(|i| i.to_string().into_bytes()).collect();
        let mut m = db.lock_many(keys.iter().map(|k| k.as_slice()));
        for k in &keys {
            let g = m.shard(k).unwrap();
            g.insert(k.clone(), b"v".to_vec(), None);
        }
        drop(m);
        assert_eq!(db.len(), 200);
    }

    #[test]
    fn put_many_writes_all_pairs_and_last_duplicate_wins() {
        let db = Db::new();
        db.put_many(&[b"a", b"1", b"b", b"2", b"a", b"3"]);
        assert_eq!(
            db.lock(b"a").get(b"a").map(|e| e.value().to_vec()),
            Some(b"3".to_vec())
        );
        assert_eq!(
            db.lock(b"b").get(b"b").map(|e| e.value().to_vec()),
            Some(b"2".to_vec())
        );

        // More pairs than fit on the stack take the general path.
        let keys: Vec<Vec<u8>> = (0..100).map(|i| format!("k{i}").into_bytes()).collect();
        let mut kv: Vec<&[u8]> = Vec::new();
        for k in &keys {
            kv.push(k);
            kv.push(b"v");
        }
        db.put_many(&kv);
        assert_eq!(db.len(), 102);
    }

    #[test]
    fn put_many_clears_an_old_ttl() {
        let db = Db::new();
        {
            let mut g = db.lock(b"t");
            let t = g.now() + std::time::Duration::from_secs(100);
            g.insert(b"t".to_vec(), b"x".to_vec(), Some(t));
        }
        assert_eq!(db.volatile_len(), 1);
        db.put_many(&[b"t", b"y"]);
        assert_eq!(db.volatile_len(), 0);
        assert!(
            db.lock(b"t")
                .get(b"t")
                .is_some_and(|e| e.expires_at().is_none())
        );
    }
}
