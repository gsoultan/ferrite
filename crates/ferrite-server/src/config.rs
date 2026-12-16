//! Server settings: defaults, `ferrite.conf` files and `--flag value` arguments.
//!
//! The format follows `redis.conf`: one `name value` pair per line, `#`
//! comments. Command-line flags use the same names (`--port 7000`) and win
//! over the file.

use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use ferrite_store::EvictionPolicy;

pub const DEFAULT_PORT: u16 = 6380;

/// Spinning this long before sleeping answers a client that sends its next
/// request right away without a trip through the kernel's scheduler. An
/// idle server does not spin.
pub const DEFAULT_IO_SPIN_US: u64 = 50;

/// Settings fixed at startup.
#[derive(Debug, Clone)]
pub struct StartupConfig {
    pub bind: String,
    pub port: u16,
    pub threads: usize,
    pub io: Io,
    /// How long an idle core keeps looking for new work before it sleeps
    /// in the kernel, in microseconds.
    pub io_spin_us: u64,
    pub settings: InitialSettings,
    pub persist: PersistConfig,
}

/// Where and how data is saved to disk.
#[derive(Debug, Clone)]
pub struct PersistConfig {
    pub dir: std::path::PathBuf,
    pub dbfilename: String,
    /// Snapshot after `.0` seconds if at least `.1` writes happened.
    pub save: Vec<(u64, u64)>,
    pub appendonly: bool,
    pub appendfilename: String,
    pub appendfsync: Fsync,
    /// Rewrite the log once it doubles (percent growth) past this size.
    pub auto_aof_rewrite_percentage: u64,
    pub auto_aof_rewrite_min_size: usize,
}

/// When the append-only log is flushed to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fsync {
    /// After every write command, before its reply is sent.
    Always,
    /// Once a second, from a background thread.
    EverySec,
    /// When the operating system decides.
    No,
}

impl Default for PersistConfig {
    fn default() -> Self {
        PersistConfig {
            dir: ".".into(),
            dbfilename: "dump.ferrite".into(),
            save: Vec::new(),
            appendonly: false,
            appendfilename: "appendonly.aof".into(),
            appendfsync: Fsync::EverySec,
            auto_aof_rewrite_percentage: 100,
            auto_aof_rewrite_min_size: 64 * 1024 * 1024,
        }
    }
}

/// Parse a `save` value: pairs of seconds and changes, or "" for none.
fn parse_save(value: &str) -> Result<Vec<(u64, u64)>, String> {
    let nums: Vec<u64> = value
        .split_whitespace()
        .map(|n| {
            n.parse()
                .map_err(|_| format!("invalid save value '{value}'"))
        })
        .collect::<Result<_, _>>()?;
    if !nums.len().is_multiple_of(2) {
        return Err("save takes pairs of <seconds> <changes>".into());
    }
    let (pairs, _) = nums.as_chunks::<2>();
    Ok(pairs.iter().map(|[a, b]| (*a, *b)).collect())
}

/// How the cores do their socket I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Io {
    /// io_uring where the kernel allows it, otherwise `Poll`.
    Auto,
    /// io_uring (Linux); startup fails without it.
    Uring,
    /// Readiness polling: epoll on Linux, kqueue on macOS and the BSDs.
    Poll,
}

/// Settings that `CONFIG SET` can change while running.
#[derive(Debug, Clone)]
pub struct InitialSettings {
    pub requirepass: Option<Vec<u8>>,
    pub maxclients: usize,
    pub maxmemory: usize,
    pub maxmemory_policy: String,
    pub protected_mode: bool,
}

impl Default for StartupConfig {
    fn default() -> Self {
        StartupConfig {
            bind: "127.0.0.1".into(),
            port: DEFAULT_PORT,
            threads: std::thread::available_parallelism().map_or(1, |n| n.get()),
            io: Io::Auto,
            io_spin_us: DEFAULT_IO_SPIN_US,
            settings: InitialSettings {
                requirepass: None,
                maxclients: 10_000,
                maxmemory: 0,
                maxmemory_policy: "noeviction".into(),
                protected_mode: true,
            },
            persist: PersistConfig::default(),
        }
    }
}

impl StartupConfig {
    /// Build the config from command-line arguments (without the program name).
    ///
    /// `ferrite [path/to/ferrite.conf] [--name value ...]`
    pub fn from_args(args: &[String]) -> Result<Self, String> {
        let mut cfg = StartupConfig::default();
        let mut rest = args;
        if let Some(first) = rest.first().filter(|f| !f.starts_with("--")) {
            let text = std::fs::read_to_string(first)
                .map_err(|e| format!("cannot read config file {first}: {e}"))?;
            cfg.apply_file(&text)?;
            rest = rest.get(1..).unwrap_or_default();
        }
        let mut it = rest.iter();
        while let Some(flag) = it.next() {
            if flag == "--help" || flag == "-h" {
                return Err(usage());
            }
            if flag == "--version" || flag == "-v" {
                return Err(format!("ferrite {}", env!("CARGO_PKG_VERSION")));
            }
            let name = flag
                .strip_prefix("--")
                .ok_or_else(|| format!("unexpected argument '{flag}'\n\n{}", usage()))?;
            let value = it
                .next()
                .ok_or_else(|| format!("missing value for --{name}"))?;
            cfg.set(name, value)?;
        }
        Ok(cfg)
    }

    fn apply_file(&mut self, text: &str) -> Result<(), String> {
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (name, value) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
            let value = value.trim().trim_matches('"');
            self.set(name, value)
                .map_err(|e| format!("config line {}: {e}", n + 1))?;
        }
        Ok(())
    }

    fn set(&mut self, name: &str, value: &str) -> Result<(), String> {
        match name.to_ascii_lowercase().as_str() {
            // `--bind 0.0.0.0:6380` sets both host and port.
            "bind" => match value.rsplit_once(':') {
                Some((host, port)) if !host.contains(':') || host.starts_with('[') => {
                    self.bind = host.trim_matches(['[', ']']).to_string();
                    self.port = parse_port(port)?;
                }
                _ => self.bind = value.to_string(),
            },
            "port" => self.port = parse_port(value)?,
            "threads" | "io-threads" => {
                self.threads = value
                    .parse()
                    .ok()
                    .filter(|&n| n > 0 && n <= 1024)
                    .ok_or("threads must be between 1 and 1024")?;
            }
            "io" => {
                self.io = match value.to_ascii_lowercase().as_str() {
                    "auto" => Io::Auto,
                    "uring" | "io_uring" | "io-uring" => Io::Uring,
                    "poll" | "epoll" | "kqueue" => Io::Poll,
                    _ => return Err(format!("io must be auto, uring or poll, got '{value}'")),
                };
            }
            "io-spin" => {
                self.io_spin_us = value
                    .parse()
                    .ok()
                    .filter(|&n| n <= 10_000)
                    .ok_or("io-spin must be between 0 and 10000 microseconds")?;
            }
            "dir" => self.persist.dir = value.into(),
            "dbfilename" => self.persist.dbfilename = file_name(value)?,
            // Each `save` line adds rules, as in redis.conf; `save ""` clears them.
            "save" => {
                let rules = parse_save(value)?;
                if rules.is_empty() {
                    self.persist.save.clear();
                } else {
                    self.persist.save.extend(rules);
                }
            }
            "appendonly" => self.persist.appendonly = parse_yes_no(value)?,
            "appendfilename" => self.persist.appendfilename = file_name(value)?,
            "appendfsync" => {
                self.persist.appendfsync = match value.to_ascii_lowercase().as_str() {
                    "always" => Fsync::Always,
                    "everysec" => Fsync::EverySec,
                    "no" => Fsync::No,
                    _ => {
                        return Err(format!(
                            "appendfsync must be always, everysec or no, got '{value}'"
                        ));
                    }
                };
            }
            "auto-aof-rewrite-percentage" => {
                self.persist.auto_aof_rewrite_percentage = value
                    .parse()
                    .map_err(|_| format!("invalid auto-aof-rewrite-percentage '{value}'"))?;
            }
            "auto-aof-rewrite-min-size" => {
                self.persist.auto_aof_rewrite_min_size = parse_memory(value)?;
            }
            other => apply_setting(&mut self.settings, other, value)?,
        }
        Ok(())
    }
}

/// A file name inside `dir`: no path separators.
fn file_name(s: &str) -> Result<String, String> {
    if s.is_empty() || s.contains('/') || s.contains('\\') || s == "." || s == ".." {
        return Err(format!(
            "'{s}' must be a plain file name (set the folder with dir)"
        ));
    }
    Ok(s.to_string())
}

fn parse_port(s: &str) -> Result<u16, String> {
    s.parse().map_err(|_| format!("invalid port '{s}'"))
}

/// Apply one runtime-changeable setting. Shared by startup and `CONFIG SET`.
pub fn apply_setting(s: &mut InitialSettings, name: &str, value: &str) -> Result<(), String> {
    match name {
        "requirepass" => {
            s.requirepass = (!value.is_empty()).then(|| value.as_bytes().to_vec());
        }
        "maxclients" => {
            s.maxclients = value
                .parse()
                .ok()
                .filter(|&n| n > 0)
                .ok_or("maxclients must be a positive integer")?;
        }
        "maxmemory" => s.maxmemory = parse_memory(value)?,
        "maxmemory-policy" => {
            policy_from_name(value)?;
            s.maxmemory_policy = value.to_ascii_lowercase();
        }
        "protected-mode" => s.protected_mode = parse_yes_no(value)?,
        other => return Err(format!("unknown setting '{other}'")),
    }
    Ok(())
}

/// Map a Redis policy name to the policy.
pub fn policy_from_name(name: &str) -> Result<EvictionPolicy, String> {
    match name.to_ascii_lowercase().as_str() {
        "noeviction" => Ok(EvictionPolicy::NoEviction),
        "allkeys-random" => Ok(EvictionPolicy::AllKeysRandom),
        "allkeys-lru" => Ok(EvictionPolicy::AllKeysLru),
        "allkeys-lfu" => Ok(EvictionPolicy::AllKeysLfu),
        "volatile-random" => Ok(EvictionPolicy::VolatileRandom),
        "volatile-lru" => Ok(EvictionPolicy::VolatileLru),
        "volatile-lfu" => Ok(EvictionPolicy::VolatileLfu),
        "volatile-ttl" => Ok(EvictionPolicy::VolatileTtl),
        other => Err(format!("invalid maxmemory-policy '{other}'")),
    }
}

fn parse_yes_no(s: &str) -> Result<bool, String> {
    match s.to_ascii_lowercase().as_str() {
        "yes" => Ok(true),
        "no" => Ok(false),
        _ => Err(format!("expected yes or no, got '{s}'")),
    }
}

/// Parse `1048576`, `100mb`, `2gb`, `512k` and friends (Redis units).
pub fn parse_memory(s: &str) -> Result<usize, String> {
    let lower = s.trim().to_ascii_lowercase();
    let split = lower
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(lower.len());
    let (num, unit) = lower.split_at(split);
    let n: usize = num
        .parse()
        .map_err(|_| format!("invalid memory size '{s}'"))?;
    let mult: usize = match unit {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return Err(format!("invalid memory unit in '{s}'")),
    };
    n.checked_mul(mult)
        .ok_or_else(|| format!("memory size '{s}' is too large"))
}

fn usage() -> String {
    format!(
        "ferrite {} - a fast in-memory key-value store that speaks the Redis protocol

USAGE:
    ferrite [ferrite.conf] [--name value ...]

OPTIONS (also valid as `name value` lines in a config file):
    --bind <host[:port]>        address to listen on (default 127.0.0.1)
    --port <port>               TCP port (default {DEFAULT_PORT})
    --threads <n>               worker threads (default: number of CPUs)
    --io <auto|uring|poll>      socket I/O: io_uring on Linux where allowed, else
                                epoll or kqueue (default auto)
    --io-spin <microseconds>    how long an idle core looks for new work before it
                                sleeps; 0 uses the least CPU (default {DEFAULT_IO_SPIN_US})
    --requirepass <password>    require AUTH before other commands
    --maxclients <n>            maximum connected clients (default 10000)
    --maxmemory <size>          memory limit, e.g. 512mb, 2gb (default 0 = none)
    --maxmemory-policy <name>   noeviction | allkeys-lru | allkeys-lfu | allkeys-random
                                | volatile-lru | volatile-lfu | volatile-random | volatile-ttl
    --protected-mode <yes|no>   refuse remote clients when no password is set (default yes)
    --dir <path>                folder for snapshot and log files (default .)
    --dbfilename <name>         snapshot file (default dump.ferrite); loaded at start
    --save \"<secs> <changes> ...\"  snapshot after <secs> if <changes> writes (default off)
    --appendonly <yes|no>       log every write to the append-only file (default no)
    --appendfilename <name>     append-only file (default appendonly.aof)
    --appendfsync <always|everysec|no>  when the log reaches the disk (default everysec)
    --version                   print the version
",
        env!("CARGO_PKG_VERSION")
    )
}

/// The live, shared view of the runtime-changeable settings.
#[derive(Debug)]
pub struct Settings {
    requirepass: RwLock<Option<Vec<u8>>>,
    maxclients: AtomicUsize,
    maxmemory: AtomicUsize,
    policy: RwLock<(String, EvictionPolicy)>,
    protected_mode: AtomicBool,
}

impl Settings {
    pub fn new(init: &InitialSettings) -> Result<Self, String> {
        Ok(Settings {
            requirepass: RwLock::new(init.requirepass.clone()),
            maxclients: AtomicUsize::new(init.maxclients),
            maxmemory: AtomicUsize::new(init.maxmemory),
            policy: RwLock::new((
                init.maxmemory_policy.clone(),
                policy_from_name(&init.maxmemory_policy)?,
            )),
            protected_mode: AtomicBool::new(init.protected_mode),
        })
    }

    pub fn snapshot(&self) -> InitialSettings {
        InitialSettings {
            requirepass: self.requirepass(),
            maxclients: self.maxclients(),
            maxmemory: self.maxmemory(),
            maxmemory_policy: self.policy_name(),
            protected_mode: self.protected_mode(),
        }
    }

    /// Replace all settings at once (CONFIG SET is all-or-nothing).
    pub fn store(&self, s: &InitialSettings) -> Result<(), String> {
        let policy = policy_from_name(&s.maxmemory_policy)?;
        *self.requirepass.write().unwrap_or_else(|e| e.into_inner()) = s.requirepass.clone();
        self.maxclients.store(s.maxclients, Ordering::Relaxed);
        self.maxmemory.store(s.maxmemory, Ordering::Relaxed);
        *self.policy.write().unwrap_or_else(|e| e.into_inner()) =
            (s.maxmemory_policy.clone(), policy);
        self.protected_mode
            .store(s.protected_mode, Ordering::Relaxed);
        Ok(())
    }

    pub fn requirepass(&self) -> Option<Vec<u8>> {
        self.requirepass
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn has_password(&self) -> bool {
        self.requirepass
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    pub fn maxclients(&self) -> usize {
        self.maxclients.load(Ordering::Relaxed)
    }

    pub fn maxmemory(&self) -> usize {
        self.maxmemory.load(Ordering::Relaxed)
    }

    pub fn policy(&self) -> EvictionPolicy {
        self.policy.read().unwrap_or_else(|e| e.into_inner()).1
    }

    pub fn policy_name(&self) -> String {
        self.policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .clone()
    }

    pub fn protected_mode(&self) -> bool {
        self.protected_mode.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn flags_override_defaults() {
        let c = StartupConfig::from_args(&args("--port 7000 --maxmemory 1gb --requirepass s3cret"))
            .unwrap();
        assert_eq!(c.port, 7000);
        assert_eq!(c.settings.maxmemory, 1024 * 1024 * 1024);
        assert_eq!(c.settings.requirepass.as_deref(), Some(&b"s3cret"[..]));
    }

    #[test]
    fn io_spin_is_bounded() {
        assert_eq!(StartupConfig::default().io_spin_us, DEFAULT_IO_SPIN_US);
        let c = StartupConfig::from_args(&args("--io-spin 0")).unwrap();
        assert_eq!(c.io_spin_us, 0);
        assert!(StartupConfig::from_args(&args("--io-spin 20000")).is_err());
        assert!(StartupConfig::from_args(&args("--io-spin -1")).is_err());
    }

    #[test]
    fn bind_with_port_still_works() {
        let c = StartupConfig::from_args(&args("--bind 0.0.0.0:6390")).unwrap();
        assert_eq!((c.bind.as_str(), c.port), ("0.0.0.0", 6390));
        let c = StartupConfig::from_args(&args("--bind 10.0.0.1")).unwrap();
        assert_eq!((c.bind.as_str(), c.port), ("10.0.0.1", DEFAULT_PORT));
    }

    #[test]
    fn config_file_lines() {
        let mut c = StartupConfig::default();
        c.apply_file("# comment\nport 7001\nmaxmemory-policy allkeys-lru\n\nprotected-mode no\n")
            .unwrap();
        assert_eq!(c.port, 7001);
        assert_eq!(c.settings.maxmemory_policy, "allkeys-lru");
        assert!(!c.settings.protected_mode);
        assert!(c.apply_file("nonsense 1").is_err());
    }

    #[test]
    fn persistence_settings() {
        let mut c = StartupConfig::default();
        c.apply_file("save 900 1 300 10\nappendonly yes\nappendfsync always\ndir /tmp\n")
            .unwrap();
        assert_eq!(c.persist.save, vec![(900, 1), (300, 10)]);
        assert!(c.persist.appendonly);
        assert_eq!(c.persist.appendfsync, Fsync::Always);
        assert!(c.apply_file("save 900").is_err());
        assert!(c.apply_file("dbfilename ../x").is_err());
        c.apply_file("save \"\"").unwrap();
        assert!(c.persist.save.is_empty());
    }

    #[test]
    fn memory_units() {
        assert_eq!(parse_memory("100").unwrap(), 100);
        assert_eq!(parse_memory("1kb").unwrap(), 1024);
        assert_eq!(parse_memory("1k").unwrap(), 1000);
        assert_eq!(parse_memory("2GB").unwrap(), 2 * 1024 * 1024 * 1024);
        assert!(parse_memory("12xb").is_err());
        assert!(parse_memory("99999999999999999999gb").is_err());
    }
}
