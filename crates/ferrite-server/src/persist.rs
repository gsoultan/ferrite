//! Saving to disk: snapshots and the append-only log.
//!
//! **Snapshots** (`dump.ferrite`, see `ferrite_store::persist`) are
//! written by SAVE, BGSAVE, the `save` rules and shutdown, to a temporary
//! file that is then renamed over the old one, so a crash never leaves a
//! half-written snapshot. SAVE stops every client while it runs and gives
//! one moment in time; BGSAVE runs beside them and copies one shard at a
//! time, so each shard is consistent in itself.
//!
//! **The append-only log** (`appendonly.aof`) gets every write command
//! that succeeded, as RESP, in the order the commands ran. Commands whose
//! effect depends on when or how they ran are logged so that replaying
//! them gives the same data: relative expiry times become absolute
//! (PEXPIREAT), and SPOP becomes SREM of the members it popped. A
//! transaction is logged inside MULTI and EXEC.
//!
//! The log is rewritten when it doubles in size (and by BGREWRITEAOF): the
//! new file starts with a snapshot taken while no command runs, followed
//! by the commands that ran while the snapshot was being written. Loading
//! reads that snapshot and replays the commands after it. A command cut
//! short by a crash at the end of the log is dropped with a warning.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrite_proto::{ParseError, reply};
use ferrite_store::persist::SnapshotWriter;

use crate::config::{Fsync, PersistConfig};
use crate::server::Server;

/// Starts a rewritten log: then the snapshot's length (u64 LE), the
/// snapshot, and the commands.
const AOF_PREAMBLE: &[u8; 12] = b"FERRITE-AOF\x01";

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Counts writes since the last snapshot, without every core adding to
/// one shared cache line: each thread adds to its own slot.
#[derive(Debug)]
struct Dirty {
    slots: [Padded; 16],
}

#[repr(align(128))]
#[derive(Debug, Default)]
struct Padded(AtomicU64);

static NEXT_SLOT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static SLOT: usize = NEXT_SLOT.fetch_add(1, Ordering::Relaxed) % 16;
}

impl Dirty {
    fn add(&self, n: u64) {
        // In bounds: 16 slots, and SLOT is below 16.
        self.slots[SLOT.with(|s| *s) % 16]
            .0
            .fetch_add(n, Ordering::Relaxed);
    }

    fn total(&self) -> u64 {
        self.slots.iter().map(|s| s.0.load(Ordering::Relaxed)).sum()
    }

    fn subtract(&self, mut n: u64) {
        for s in &self.slots {
            let v = s.0.load(Ordering::Relaxed).min(n);
            s.0.fetch_sub(v, Ordering::Relaxed);
            n -= v;
        }
    }
}

#[derive(Debug)]
pub struct Persist {
    cfg: PersistConfig,
    dirty: Dirty,
    last_save: AtomicU64,
    bgsave_running: AtomicBool,
    last_save_ok: AtomicBool,
    aof: Option<Aof>,
}

#[derive(Debug)]
pub struct Aof {
    path: PathBuf,
    fsync: Fsync,
    st: Mutex<AofState>,
    rewriting: AtomicBool,
}

#[derive(Debug)]
pub struct AofState {
    file: File,
    /// Logged commands not yet written to the file.
    buf: Vec<u8>,
    /// Bytes in the file, and right after the last rewrite.
    size: u64,
    base_size: u64,
    /// While a rewrite runs: the commands logged since its snapshot.
    rewrite: Option<Vec<u8>>,
    /// Bytes written since the last fsync.
    unsynced: bool,
}

impl AofState {
    /// Append one command to the log.
    pub fn log(&mut self, args: &[&[u8]]) {
        let start = self.buf.len();
        reply::array_len(&mut self.buf, args.len());
        for a in args {
            reply::bulk(&mut self.buf, a);
        }
        if let Some(r) = self.rewrite.as_mut() {
            r.extend_from_slice(self.buf.get(start..).unwrap_or_default());
        }
    }

    fn write_out(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        self.file.write_all(&self.buf)?;
        self.size += self.buf.len() as u64;
        self.buf.clear();
        if self.buf.capacity() > 1024 * 1024 {
            self.buf.shrink_to(64 * 1024);
        }
        self.unsynced = true;
        Ok(())
    }

    fn sync(&mut self) -> std::io::Result<()> {
        if self.unsynced {
            self.file.sync_data()?;
            self.unsynced = false;
        }
        Ok(())
    }
}

impl Persist {
    /// No snapshots on a schedule and no log.
    #[cfg(test)]
    pub fn disabled() -> Self {
        Persist::new(PersistConfig::default(), None)
    }

    fn new(cfg: PersistConfig, aof: Option<Aof>) -> Self {
        Persist {
            cfg,
            dirty: Dirty {
                slots: std::array::from_fn(|_| Padded::default()),
            },
            last_save: AtomicU64::new(unix_secs()),
            bgsave_running: AtomicBool::new(false),
            last_save_ok: AtomicBool::new(true),
            aof,
        }
    }

    fn dump_path(&self) -> PathBuf {
        self.cfg.dir.join(&self.cfg.dbfilename)
    }

    /// Whether write commands must be counted (only for `save` rules).
    pub fn counts_writes(&self) -> bool {
        !self.cfg.save.is_empty()
    }

    pub fn wrote(&self) {
        self.dirty.add(1);
    }

    pub fn changes_since_save(&self) -> u64 {
        self.dirty.total()
    }

    pub fn last_save(&self) -> u64 {
        self.last_save.load(Ordering::Relaxed)
    }

    pub fn bgsave_running(&self) -> bool {
        self.bgsave_running.load(Ordering::Relaxed)
    }

    pub fn last_save_ok(&self) -> bool {
        self.last_save_ok.load(Ordering::Relaxed)
    }

    pub fn aof_enabled(&self) -> bool {
        self.aof.is_some()
    }

    pub fn aof_rewriting(&self) -> bool {
        self.aof
            .as_ref()
            .is_some_and(|a| a.rewriting.load(Ordering::Relaxed))
    }

    /// Bytes in the log file.
    pub fn aof_size(&self) -> u64 {
        self.aof.as_ref().map_or(0, |a| locked(&a.st).size)
    }

    /// The log, locked, if there is one.
    pub fn aof(&self) -> Option<MutexGuard<'_, AofState>> {
        self.aof.as_ref().map(|a| locked(&a.st))
    }

    /// After a logged command: with `appendfsync always`, make it durable
    /// before its reply goes out.
    pub fn after_log(&self, st: &mut AofState) {
        if let Some(aof) = &self.aof
            && aof.fsync == Fsync::Always
            && let Err(e) = st.write_out().and_then(|()| st.sync())
        {
            eprintln!("append-only file: write failed: {e}");
        }
    }
}

/// Write a snapshot of `srv`'s data to `path` through a temporary file.
fn write_snapshot(srv: &Server, path: &Path) -> std::io::Result<usize> {
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let result = (|| {
        let file = File::create(&tmp)?;
        let mut w = SnapshotWriter::new(BufWriter::with_capacity(1 << 20, file))?;
        w.add_db(&srv.db)?;
        let (buf, keys) = w.finish()?;
        let file = buf.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        std::fs::rename(&tmp, path)?;
        sync_dir(path);
        Ok(keys)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Make a rename durable: fsync the folder that holds `path`.
fn sync_dir(path: &Path) {
    if let Some(dir) = path.parent()
        && let Ok(d) = File::open(if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        })
    {
        let _ = d.sync_all();
    }
}

/// SAVE: a snapshot of one moment, with every client waiting.
pub fn save(srv: &Server) -> Result<usize, String> {
    let p = &srv.persist;
    let path = p.dump_path();
    let changes = p.changes_since_save();
    let r = srv.gate.exclusive(|| write_snapshot(srv, &path));
    finish_save(srv, changes, r)
}

fn finish_save(srv: &Server, changes: u64, r: std::io::Result<usize>) -> Result<usize, String> {
    let p = &srv.persist;
    match r {
        Ok(keys) => {
            p.dirty.subtract(changes);
            p.last_save.store(unix_secs(), Ordering::Relaxed);
            p.last_save_ok.store(true, Ordering::Relaxed);
            Ok(keys)
        }
        Err(e) => {
            p.last_save_ok.store(false, Ordering::Relaxed);
            eprintln!("snapshot failed: {e}");
            Err(format!("ERR snapshot failed: {e}"))
        }
    }
}

/// BGSAVE: a snapshot written beside running clients. False if one is
/// already running.
pub fn bgsave(srv: &Arc<Server>) -> bool {
    if srv.persist.bgsave_running.swap(true, Ordering::AcqRel) {
        return false;
    }
    let srv2 = Arc::clone(srv);
    let started = std::thread::Builder::new()
        .name("ferrite-bgsave".into())
        .spawn(move || {
            let p = &srv2.persist;
            let changes = p.changes_since_save();
            let r = write_snapshot(&srv2, &p.dump_path());
            let _ = finish_save(&srv2, changes, r);
            p.bgsave_running.store(false, Ordering::Release);
        });
    if started.is_err() {
        srv.persist.bgsave_running.store(false, Ordering::Release);
        return false;
    }
    true
}

/// Rewrite the log (BGREWRITEAOF) on a background thread. False if there
/// is no log or a rewrite is running.
pub fn bgrewriteaof(srv: &Arc<Server>) -> bool {
    let Some(aof) = &srv.persist.aof else {
        return false;
    };
    if aof.rewriting.swap(true, Ordering::AcqRel) {
        return false;
    }
    let srv2 = Arc::clone(srv);
    let started = std::thread::Builder::new()
        .name("ferrite-aof-rewrite".into())
        .spawn(move || {
            if let Err(e) = rewrite(&srv2) {
                eprintln!("append-only file rewrite failed: {e}");
            }
            if let Some(aof) = &srv2.persist.aof {
                aof.rewriting.store(false, Ordering::Release);
            }
        });
    if started.is_err()
        && let Some(aof) = &srv.persist.aof
    {
        aof.rewriting.store(false, Ordering::Release);
        return false;
    }
    true
}

fn rewrite(srv: &Server) -> std::io::Result<()> {
    let Some(aof) = &srv.persist.aof else {
        return Ok(());
    };
    // One moment: no command runs while the data is copied, and every
    // command after it is also kept for the new file.
    let snapshot = srv.gate.exclusive(|| {
        let mut st = locked(&aof.st);
        st.rewrite = Some(Vec::new());
        srv.db.snapshot()
    });
    let tmp = aof
        .path
        .with_extension(format!("rewrite-{}", std::process::id()));
    let result = (|| {
        let mut file = File::create(&tmp)?;
        file.write_all(AOF_PREAMBLE)?;
        file.write_all(&(snapshot.len() as u64).to_le_bytes())?;
        file.write_all(&snapshot)?;
        file.sync_data()?;
        let base = AOF_PREAMBLE.len() as u64 + 8 + snapshot.len() as u64;
        // Switch files with logging paused: the tail goes into the new
        // file, which then replaces the old one.
        let mut st = locked(&aof.st);
        let tail = st.rewrite.take().unwrap_or_default();
        file.write_all(&tail)?;
        file.sync_data()?;
        std::fs::rename(&tmp, &aof.path)?;
        sync_dir(&aof.path);
        st.file = OpenOptions::new().append(true).open(&aof.path)?;
        // Logged but unwritten commands are in the tail already.
        st.buf.clear();
        st.size = base + tail.len() as u64;
        st.base_size = st.size;
        st.unsynced = false;
        Ok(())
    })();
    if result.is_err() {
        locked(&aof.st).rewrite = None;
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Open the log for appending, creating it if missing.
fn open_aof(path: &Path) -> std::io::Result<(File, u64)> {
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    let size = file.metadata()?.len();
    Ok((file, size))
}

/// Set up persistence from the settings, opening the log if it is on.
pub fn open(cfg: &PersistConfig) -> std::io::Result<Persist> {
    if !cfg.appendonly {
        return Ok(Persist::new(cfg.clone(), None));
    }
    let path = cfg.dir.join(&cfg.appendfilename);
    let (file, size) = open_aof(&path)?;
    let aof = Aof {
        path,
        fsync: cfg.appendfsync,
        st: Mutex::new(AofState {
            file,
            buf: Vec::with_capacity(64 * 1024),
            size,
            base_size: size,
            rewrite: None,
            unsynced: false,
        }),
        rewriting: AtomicBool::new(false),
    };
    Ok(Persist::new(cfg.clone(), Some(aof)))
}

/// Load what is on disk into the database: the log if it is on and not
/// empty, otherwise the snapshot. Called once, before clients are served.
/// Returns a line saying what was loaded.
pub fn load(srv: &Arc<Server>) -> std::io::Result<String> {
    let p = &srv.persist;
    if let Some(aof) = &p.aof {
        let size = locked(&aof.st).size;
        if size > 0 {
            let (keys, n) = replay_aof(srv, &aof.path)?;
            return Ok(format!(
                "loaded {keys} keys and {n} commands from {}",
                aof.path.display()
            ));
        }
        // A new log: start it from the snapshot, if there is one.
        let msg = load_dump(srv)?;
        if !srv.db.is_empty() {
            rewrite(srv)?;
        }
        return Ok(msg);
    }
    load_dump(srv)
}

fn load_dump(srv: &Server) -> std::io::Result<String> {
    let path = srv.persist.dump_path();
    let data = match std::fs::read(&path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok("no saved data".into());
        }
        Err(e) => return Err(e),
    };
    let n = ferrite_store::persist::load(&srv.db, &data)
        .map_err(|e| std::io::Error::other(format!("{}: {e}", path.display())))?;
    Ok(format!("loaded {n} keys from {}", path.display()))
}

/// Replay the log at `path`. A command cut short at the very end (a crash
/// while writing it) is cut off the file with a warning; damage anywhere
/// else stops the server from starting.
fn replay_aof(srv: &Arc<Server>, path: &Path) -> std::io::Result<(usize, usize)> {
    let mut data = Vec::new();
    File::open(path)?.read_to_end(&mut data)?;
    let mut at = 0;
    let mut keys = 0;
    if data.starts_with(AOF_PREAMBLE) {
        let len_at = AOF_PREAMBLE.len();
        let len = data
            .get(len_at..len_at + 8)
            .and_then(|b| b.try_into().ok())
            .map(u64::from_le_bytes)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| std::io::Error::other("append-only file: bad snapshot length"))?;
        let start = len_at + 8;
        let snap = data
            .get(start..start.saturating_add(len))
            .ok_or_else(|| std::io::Error::other("append-only file: snapshot is cut short"))?;
        keys = ferrite_store::persist::load(&srv.db, snap)
            .map_err(|e| std::io::Error::other(format!("append-only file: {e}")))?;
        at = start + len;
    }
    let mut sess = srv.new_session(std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
    sess.authenticated = true;
    sess.replaying = true;
    let mut out = Vec::new();
    let mut n = 0;
    while at < data.len() {
        let rest = data.get(at..).unwrap_or_default();
        // The log holds only RESP arrays, never inline commands.
        let parsed = if rest.first() == Some(&b'*') {
            ferrite_proto::parse_command(rest)
        } else {
            Err(ParseError::Invalid("expected '*'".into()))
        };
        match parsed {
            Ok((args, used)) => {
                let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
                out.clear();
                crate::cmd::execute(
                    &mut crate::cmd::Ctx {
                        srv,
                        sess: &mut sess,
                    },
                    &args,
                    &mut out,
                );
                at += used;
                n += 1;
            }
            Err(ParseError::Incomplete) => {
                eprintln!(
                    "warning: {} ends inside a command (cut off by a crash?); dropping its last {} bytes",
                    path.display(),
                    rest.len()
                );
                let f = OpenOptions::new().write(true).open(path)?;
                f.set_len(at as u64)?;
                f.sync_all()?;
                if let Some(aof) = &srv.persist.aof {
                    let mut st = locked(&aof.st);
                    st.size = at as u64;
                    st.base_size = st.size;
                }
                break;
            }
            Err(ParseError::Invalid(e)) => {
                return Err(std::io::Error::other(format!(
                    "{} is damaged at byte {at}: {e}",
                    path.display()
                )));
            }
        }
    }
    Ok((keys, n))
}

/// Background work: write and fsync the log, run the `save` rules and
/// rewrite the log once it has grown.
pub fn spawn(srv: Arc<Server>) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("ferrite-persist".into())
        .spawn(move || {
            let mut ticks = 0u64;
            loop {
                std::thread::sleep(Duration::from_millis(10));
                ticks += 1;
                let p = &srv.persist;
                if let Some(aof) = &p.aof {
                    let mut st = locked(&aof.st);
                    if let Err(e) = st.write_out() {
                        eprintln!("append-only file: write failed: {e}");
                    }
                    if aof.fsync == Fsync::EverySec
                        && ticks.is_multiple_of(100)
                        && let Err(e) = st.sync()
                    {
                        eprintln!("append-only file: fsync failed: {e}");
                    }
                    let grown = st.size > p.cfg.auto_aof_rewrite_min_size as u64
                        && p.cfg.auto_aof_rewrite_percentage > 0
                        && st.size
                            > st.base_size + st.base_size * p.cfg.auto_aof_rewrite_percentage / 100;
                    drop(st);
                    if grown && ticks.is_multiple_of(100) {
                        bgrewriteaof(&srv);
                    }
                }
                if ticks.is_multiple_of(100) && due(p) {
                    bgsave(&srv);
                }
            }
        })?;
    Ok(())
}

/// Whether a `save` rule calls for a snapshot now.
fn due(p: &Persist) -> bool {
    if p.bgsave_running() {
        return false;
    }
    let changes = p.changes_since_save();
    let since = unix_secs().saturating_sub(p.last_save());
    p.cfg
        .save
        .iter()
        .any(|&(secs, n)| changes >= n.max(1) && since >= secs)
}

/// On shutdown: flush the log, and take a final snapshot if `save` rules
/// are set (as Redis does).
pub fn shutdown(srv: &Server) {
    let p = &srv.persist;
    if let Some(aof) = &p.aof {
        let mut st = locked(&aof.st);
        if let Err(e) = st.write_out().and_then(|()| st.sync()) {
            eprintln!("append-only file: final write failed: {e}");
        }
    }
    if !p.cfg.save.is_empty() {
        match save(srv) {
            Ok(n) => println!("saved {n} keys"),
            Err(e) => eprintln!("{e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_rules_need_both_time_and_changes() {
        let cfg = PersistConfig {
            save: vec![(60, 3)],
            ..PersistConfig::default()
        };
        let p = Persist::new(cfg, None);
        for _ in 0..5 {
            p.wrote();
        }
        assert_eq!(p.changes_since_save(), 5);
        // Changes enough, but the last save was just now.
        assert!(!due(&p));
        p.last_save.store(unix_secs() - 61, Ordering::Relaxed);
        assert!(due(&p));
        // Writes made while a snapshot was written still count after it.
        p.dirty.subtract(4);
        assert_eq!(p.changes_since_save(), 1);
        assert!(!due(&p));
    }
}
