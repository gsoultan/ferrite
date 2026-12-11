//! Command dispatch: turns parsed arguments into a reply.

use std::time::Duration;

use ferrite_proto::Frame;
use ferrite_store::{Db, SetCondition};

pub fn execute(db: &Db, args: Vec<Vec<u8>>) -> Frame {
    let Some(name) = args.first() else {
        return Frame::err("ERR empty command");
    };
    let name = String::from_utf8_lossy(name).to_ascii_uppercase();
    let argv = &args[1..];

    match name.as_str() {
        "PING" => match argv {
            [] => Frame::Simple("PONG".into()),
            [msg] => Frame::Bulk(msg.clone()),
            _ => wrong_args("ping"),
        },
        "ECHO" => match argv {
            [msg] => Frame::Bulk(msg.clone()),
            _ => wrong_args("echo"),
        },
        "GET" => match argv {
            [key] => db.get(key).map(Frame::Bulk).unwrap_or(Frame::Null),
            _ => wrong_args("get"),
        },
        "SET" => set(db, argv),
        "DEL" | "UNLINK" => {
            if argv.is_empty() {
                return wrong_args(&name.to_lowercase());
            }
            Frame::Integer(argv.iter().filter(|k| db.del(k)).count() as i64)
        }
        "EXISTS" => {
            if argv.is_empty() {
                return wrong_args("exists");
            }
            Frame::Integer(argv.iter().filter(|k| db.exists(k)).count() as i64)
        }
        "EXPIRE" | "PEXPIRE" => match argv {
            [key, amount] => match parse_i64(amount) {
                Some(n) if n > 0 => {
                    let ttl = if name == "EXPIRE" {
                        Duration::from_secs(n as u64)
                    } else {
                        Duration::from_millis(n as u64)
                    };
                    Frame::Integer(db.expire(key, ttl) as i64)
                }
                // Redis deletes the key when the timeout is zero or negative.
                Some(_) => Frame::Integer(db.del(key) as i64),
                None => not_integer(),
            },
            _ => wrong_args(&name.to_lowercase()),
        },
        "TTL" => match argv {
            [key] => {
                let ms = db.pttl(key);
                // Round up like Redis does, so a key with 0.4s left shows 1.
                Frame::Integer(if ms < 0 { ms } else { (ms + 999) / 1000 })
            }
            _ => wrong_args("ttl"),
        },
        "PTTL" => match argv {
            [key] => Frame::Integer(db.pttl(key)),
            _ => wrong_args("pttl"),
        },
        "INCR" => incr(db, argv, 1, "incr"),
        "DECR" => incr(db, argv, -1, "decr"),
        "INCRBY" | "DECRBY" => match argv {
            [key, delta] => match parse_i64(delta) {
                Some(d) => {
                    let d = if name == "DECRBY" {
                        d.checked_neg()
                    } else {
                        Some(d)
                    };
                    match d {
                        Some(d) => reply_int(db.incr_by(key, d)),
                        None => Frame::err("ERR decrement would overflow"),
                    }
                }
                None => not_integer(),
            },
            _ => wrong_args(&name.to_lowercase()),
        },
        "DBSIZE" => Frame::Integer(db.len() as i64),
        "FLUSHDB" | "FLUSHALL" => {
            db.flush();
            Frame::ok()
        }
        // redis-cli sends COMMAND DOCS on connect; an empty reply keeps it happy.
        "COMMAND" => Frame::Array(vec![]),
        // Clients often call CLIENT SETNAME / SETINFO; accept them quietly.
        "CLIENT" => Frame::ok(),
        _ => Frame::err(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(&args[0])
        )),
    }
}

/// SET key value [NX | XX] [EX seconds | PX milliseconds]
fn set(db: &Db, argv: &[Vec<u8>]) -> Frame {
    let [key, value, opts @ ..] = argv else {
        return wrong_args("set");
    };
    let mut cond = SetCondition::Always;
    let mut ttl = None;
    let mut i = 0;
    while i < opts.len() {
        let opt = String::from_utf8_lossy(&opts[i]).to_ascii_uppercase();
        match opt.as_str() {
            "NX" if cond == SetCondition::Always => cond = SetCondition::IfNotExists,
            "XX" if cond == SetCondition::Always => cond = SetCondition::IfExists,
            "EX" | "PX" if ttl.is_none() => {
                let Some(n) = opts.get(i + 1).and_then(|v| parse_i64(v)) else {
                    return not_integer();
                };
                if n <= 0 {
                    return Frame::err("ERR invalid expire time in 'set' command");
                }
                ttl = Some(if opt == "EX" {
                    Duration::from_secs(n as u64)
                } else {
                    Duration::from_millis(n as u64)
                });
                i += 1;
            }
            _ => return Frame::err("ERR syntax error"),
        }
        i += 1;
    }
    if db.set(key.clone(), value.clone(), ttl, cond) {
        Frame::ok()
    } else {
        Frame::Null
    }
}

fn incr(db: &Db, argv: &[Vec<u8>], delta: i64, name: &str) -> Frame {
    match argv {
        [key] => reply_int(db.incr_by(key, delta)),
        _ => wrong_args(name),
    }
}

fn reply_int(r: Result<i64, &'static str>) -> Frame {
    match r {
        Ok(n) => Frame::Integer(n),
        Err(e) => Frame::err(e),
    }
}

fn parse_i64(b: &[u8]) -> Option<i64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

fn wrong_args(cmd: &str) -> Frame {
    Frame::err(format!("ERR wrong number of arguments for '{cmd}' command"))
}

fn not_integer() -> Frame {
    Frame::err("ERR value is not an integer or out of range")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(db: &Db, line: &str) -> Frame {
        execute(db, line.split(' ').map(|s| s.as_bytes().to_vec()).collect())
    }

    #[test]
    fn basic_commands() {
        let db = Db::new();
        assert_eq!(run(&db, "PING"), Frame::Simple("PONG".into()));
        assert_eq!(run(&db, "set a 1"), Frame::ok());
        assert_eq!(run(&db, "GET a"), Frame::Bulk(b"1".to_vec()));
        assert_eq!(run(&db, "INCRBY a 41"), Frame::Integer(42));
        assert_eq!(run(&db, "EXISTS a b"), Frame::Integer(1));
        assert_eq!(run(&db, "DEL a b"), Frame::Integer(1));
        assert_eq!(run(&db, "GET a"), Frame::Null);
    }

    #[test]
    fn set_options() {
        let db = Db::new();
        assert_eq!(run(&db, "SET k v NX EX 100"), Frame::ok());
        assert_eq!(run(&db, "SET k v2 NX"), Frame::Null);
        assert_eq!(run(&db, "TTL k"), Frame::Integer(100));
        assert_eq!(
            run(&db, "SET k v EX 0"),
            Frame::err("ERR invalid expire time in 'set' command")
        );
        assert_eq!(run(&db, "SET k v NX XX"), Frame::err("ERR syntax error"));
        assert_eq!(run(&db, "SET k v EX"), not_integer());
        assert_eq!(run(&db, "TTL missing"), Frame::Integer(-2));
    }

    #[test]
    fn errors() {
        let db = Db::new();
        assert_eq!(run(&db, "GET"), wrong_args("get"));
        assert!(matches!(run(&db, "NOPE"), Frame::Error(_)));
    }
}
