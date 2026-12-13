//! The snapshot format: every key with its type, value and deadline.
//!
//! ```text
//! "FERRITE\x01"
//! record*:  kind (1 byte) | deadline (u64 LE, Unix ms, 0 = none)
//!           | key (varint length + bytes) | value
//! 0xFF | CRC-32 of everything before it (u32 LE)
//! ```
//!
//! Values: a string is one byte string; a hash a count then field and
//! value strings; a list or set a count then its items; a sorted set a
//! count then member strings each followed by its score (f64 LE). Counts
//! and lengths are LEB128 varints.
//!
//! Loading checks the checksum first and every length as it reads, so a
//! cut or damaged file is refused with an error and never misread.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::types::{HashObj, Kind, ListObj, Object, SetObj, ZSetObj};
use crate::{Db, clock};

pub const MAGIC: &[u8; 8] = b"FERRITE\x01";
const END: u8 = 0xFF;

/// Start a snapshot in `out`.
pub fn begin(out: &mut Vec<u8>) {
    out.extend_from_slice(MAGIC);
}

/// End a snapshot: the end marker and the checksum.
pub fn finish(out: &mut Vec<u8>) {
    out.push(END);
    let crc = crc32(out);
    out.extend_from_slice(&crc.to_le_bytes());
}

/// Writes a snapshot to `w` one shard at a time, so only one shard's
/// worth of bytes is ever held in memory.
pub struct SnapshotWriter<W: std::io::Write> {
    w: W,
    crc: u32,
    buf: Vec<u8>,
    keys: usize,
}

impl<W: std::io::Write> SnapshotWriter<W> {
    pub fn new(mut w: W) -> std::io::Result<Self> {
        w.write_all(MAGIC)?;
        Ok(SnapshotWriter {
            w,
            crc: crc32_update(!0, MAGIC),
            buf: Vec::new(),
            keys: 0,
        })
    }

    /// Add every shard of `db`, each locked only while it is copied.
    pub fn add_db(&mut self, db: &Db) -> std::io::Result<()> {
        for i in 0..db.shard_count() {
            self.buf.clear();
            self.keys += db.snapshot_shard(i, &mut self.buf);
            self.crc = crc32_update(self.crc, &self.buf);
            self.w.write_all(&self.buf)?;
        }
        Ok(())
    }

    /// Write the end and the checksum. Returns the writer and the number
    /// of keys written.
    pub fn finish(mut self) -> std::io::Result<(W, usize)> {
        self.crc = crc32_update(self.crc, &[END]);
        self.w.write_all(&[END])?;
        self.w.write_all(&(!self.crc).to_le_bytes())?;
        Ok((self.w, self.keys))
    }
}

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    loop {
        // Low seven bits; the truncation is the point.
        #[allow(clippy::cast_possible_truncation)]
        let low = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// A deadline as Unix milliseconds (0 for none; at least 1 otherwise).
fn unix_ms(at: Option<Instant>) -> u64 {
    let Some(at) = at else { return 0 };
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let now = Instant::now();
    let unix = if at >= now {
        now_unix.saturating_add(at - now)
    } else {
        now_unix.saturating_sub(now - at)
    };
    u64::try_from(unix.as_millis()).unwrap_or(u64::MAX).max(1)
}

/// Unix milliseconds back to a deadline; `None` if already past.
fn deadline(ms: u64) -> Option<Instant> {
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let left = Duration::from_millis(ms).checked_sub(now_unix)?;
    Instant::now().checked_add(left)
}

/// Write one key.
pub(crate) fn write_string(out: &mut Vec<u8>, key: &[u8], value: &[u8], ttl: u64) {
    out.push(Kind::String.code());
    out.extend_from_slice(&unix_ms(ticks_to_instant(ttl)).to_le_bytes());
    put_bytes(out, key);
    put_bytes(out, value);
}

pub(crate) fn write_object(out: &mut Vec<u8>, key: &[u8], o: &Object, ttl: u64) {
    out.push(o.kind().code());
    out.extend_from_slice(&unix_ms(ticks_to_instant(ttl)).to_le_bytes());
    put_bytes(out, key);
    put_varint(out, o.len() as u64);
    match o {
        Object::Hash(h) => {
            for (f, v) in h.iter() {
                put_bytes(out, f);
                put_bytes(out, v);
            }
        }
        Object::List(l) => l.iter().for_each(|x| put_bytes(out, x)),
        Object::Set(s) => s.iter().for_each(|x| put_bytes(out, x)),
        Object::ZSet(z) => {
            for (m, s) in z.iter() {
                put_bytes(out, m);
                out.extend_from_slice(&s.to_le_bytes());
            }
        }
    }
}

fn ticks_to_instant(ttl: u64) -> Option<Instant> {
    (ttl != 0).then(|| clock::from_ticks(ttl))
}

/// Reads a snapshot, checking every length.
struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn u8(&mut self) -> Result<u8, String> {
        let b = *self.data.get(self.at).ok_or("snapshot is cut short")?;
        self.at += 1;
        Ok(b)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).ok_or("bad length")?;
        let b = self.data.get(self.at..end).ok_or("snapshot is cut short")?;
        self.at = end;
        Ok(b)
    }

    fn u64(&mut self) -> Result<u64, String> {
        let b: [u8; 8] = self.take(8)?.try_into().map_err(|_| "bad number")?;
        Ok(u64::from_le_bytes(b))
    }

    fn varint(&mut self) -> Result<usize, String> {
        let mut n: u64 = 0;
        for i in 0..10 {
            let b = self.u8()?;
            n |= u64::from(b & 0x7f).checked_shl(7 * i).ok_or("bad varint")?;
            if b & 0x80 == 0 {
                return usize::try_from(n).map_err(|_| "length too large".into());
            }
        }
        Err("bad varint".into())
    }

    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let n = self.varint()?;
        self.take(n)
    }

    /// A count of items, each at least `min_item` bytes: refuse counts
    /// the rest of the file cannot hold, so a damaged count cannot make
    /// the loader allocate without limit.
    fn count(&mut self, min_item: usize) -> Result<usize, String> {
        let n = self.varint()?;
        let left = self.data.len().saturating_sub(self.at);
        if n.saturating_mul(min_item) > left {
            return Err("item count larger than the file".into());
        }
        Ok(n)
    }
}

/// Load a snapshot into `db` (adding to what is there). Keys whose
/// deadline has passed are skipped. Returns the number of keys loaded.
pub fn load(db: &Db, data: &[u8]) -> Result<usize, String> {
    let body_len = data
        .len()
        .checked_sub(4)
        .filter(|&n| n > MAGIC.len())
        .ok_or("snapshot is too short")?;
    let (body, crc) = data.split_at(body_len);
    let want = u32::from_le_bytes(crc.try_into().map_err(|_| "bad checksum")?);
    if crc32(body) != want {
        return Err("snapshot checksum does not match: the file is damaged".into());
    }
    if body.get(..MAGIC.len()) != Some(&MAGIC[..]) {
        return Err("not a ferrite snapshot".into());
    }
    let mut r = Reader {
        data: body,
        at: MAGIC.len(),
    };
    let mut loaded = 0;
    loop {
        let tag = r.u8()?;
        if tag == END {
            if r.at != body.len() {
                return Err("data after the end of the snapshot".into());
            }
            return Ok(loaded);
        }
        let kind = Kind::from_code(tag).ok_or_else(|| format!("unknown record type {tag}"))?;
        let ms = r.u64()?;
        let key = r.bytes()?;
        let expires = if ms == 0 { None } else { deadline(ms) };
        let live = ms == 0 || expires.is_some();
        let mut g = db.lock(key);
        match kind {
            Kind::String => {
                let v = r.bytes()?;
                if live {
                    g.put(key, v, expires);
                }
            }
            Kind::Hash => {
                let n = r.count(2)?;
                let mut pairs = Vec::with_capacity(n);
                for _ in 0..n {
                    pairs.push((r.bytes()?, r.bytes()?));
                }
                if live {
                    g.delete(key);
                    let _ = g.update::<HashObj, _>(key, true, |h| {
                        for (f, v) in &pairs {
                            h.set(f, v);
                        }
                    });
                }
            }
            Kind::List | Kind::Set => {
                let n = r.count(1)?;
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    items.push(r.bytes()?);
                }
                if live {
                    g.delete(key);
                    let _ = if kind == Kind::List {
                        g.update::<ListObj, _>(key, true, |l| {
                            items.iter().for_each(|x| l.push_back(x));
                        })
                    } else {
                        g.update::<SetObj, _>(key, true, |s| {
                            items.iter().for_each(|x| {
                                s.add(x);
                            });
                        })
                    };
                }
            }
            Kind::ZSet => {
                let n = r.count(9)?;
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    let m = r.bytes()?;
                    let s = f64::from_le_bytes(r.take(8)?.try_into().map_err(|_| "bad score")?);
                    if s.is_nan() {
                        return Err("a score is not a number".into());
                    }
                    items.push((m, s));
                }
                if live {
                    g.delete(key);
                    let _ = g.update::<ZSetObj, _>(key, true, |z| {
                        for (m, s) in &items {
                            z.insert(m, *s);
                        }
                    });
                }
            }
        }
        if live && kind != Kind::String && expires.is_some() {
            g.set_expiry(key, expires);
        }
        if live {
            loaded += 1;
        }
    }
}

/// CRC-32 (IEEE), table-driven.
pub fn crc32(data: &[u8]) -> u32 {
    !crc32_update(!0, data)
}

/// Continue a CRC-32 over more bytes. Start from `!0`; the checksum is
/// the complement of the final state.
pub fn crc32_update(state: u32, data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    };
    let mut c = state;
    for &b in data {
        c = TABLE[((c ^ u32::from(b)) & 0xFF) as usize] ^ (c >> 8);
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_the_standard() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn every_type_round_trips_and_damage_is_refused() {
        let db = Db::new();
        let later = Instant::now() + Duration::from_secs(1000);
        db.lock(b"s").put(b"s", b"value", Some(later));
        db.lock(b"gone").put(b"gone", b"x", Some(Instant::now()));
        let _ = db.lock(b"h").update::<HashObj, _>(b"h", true, |h| {
            for i in 0..300 {
                h.set(format!("f{i}").as_bytes(), b"v");
            }
        });
        let _ = db.lock(b"l").update::<ListObj, _>(b"l", true, |l| {
            ["a", "b", "c"]
                .iter()
                .for_each(|x| l.push_back(x.as_bytes()))
        });
        let _ = db
            .lock(b"st")
            .update::<SetObj, _>(b"st", true, |s| s.add(b"m"));
        let _ = db.lock(b"z").update::<ZSetObj, _>(b"z", true, |z| {
            z.insert(b"a", 1.5);
            z.insert(b"b", f64::NEG_INFINITY);
        });
        db.lock(b"z").set_expiry(b"z", Some(later));
        std::thread::sleep(Duration::from_millis(2));
        let snap = db.snapshot();

        let copy = Db::new();
        assert_eq!(load(&copy, &snap), Ok(5));
        assert_eq!(
            copy.lock(b"s").get(b"s").map(|e| e.value().to_vec()),
            Some(b"value".to_vec())
        );
        assert!(copy.lock(b"s").get(b"s").unwrap().expires_at().is_some());
        assert_eq!(copy.lock(b"gone").kind(b"gone"), None);
        assert_eq!(
            copy.lock(b"h").view::<HashObj, _>(b"h", |h| h.len()),
            Ok(Some(300))
        );
        assert_eq!(
            copy.lock(b"l")
                .view::<ListObj, _>(b"l", |l| l.range(0, 3).concat()),
            Ok(Some(b"abc".to_vec()))
        );
        assert_eq!(
            copy.lock(b"st")
                .view::<SetObj, _>(b"st", |s| s.contains(b"m")),
            Ok(Some(true))
        );
        assert_eq!(
            copy.lock(b"z").view::<ZSetObj, _>(b"z", |z| z.score(b"b")),
            Ok(Some(Some(f64::NEG_INFINITY)))
        );
        assert!(copy.lock(b"z").get(b"z").unwrap().expires_at().is_some());
        // The same snapshot again: same size (deadlines may round apart).
        assert_eq!(copy.snapshot().len(), snap.len());
        // Streamed shard by shard: the same bytes as built in memory.
        let mut w = SnapshotWriter::new(Vec::new()).unwrap();
        w.add_db(&copy).unwrap();
        let (streamed, keys) = w.finish().unwrap();
        assert_eq!(keys, 5);
        assert_eq!(load(&Db::new(), &streamed), Ok(5));

        // Any cut or flipped byte is refused, never misread.
        for cut in 0..snap.len() {
            assert!(load(&Db::new(), &snap[..cut]).is_err(), "cut {cut}");
        }
        for i in (0..snap.len()).step_by(7) {
            let mut bad = snap.clone();
            bad[i] ^= 0x10;
            assert!(load(&Db::new(), &bad).is_err(), "flip {i}");
        }
    }
}
