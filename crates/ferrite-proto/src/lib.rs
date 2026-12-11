//! RESP2 (REdis Serialization Protocol) parsing and encoding.
//!
//! Clients send commands as arrays of bulk strings, e.g. `SET k v` is
//! `*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n`. Inline commands
//! (`PING\r\n`, as typed over telnet) are also accepted.

#![forbid(unsafe_code)]

use std::io::Write;

/// A value that can be sent back to a client.
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    NullArray,
    Array(Vec<Frame>),
}

impl Frame {
    pub fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    pub fn err(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }

    pub fn bulk(b: impl Into<Vec<u8>>) -> Frame {
        Frame::Bulk(b.into())
    }

    /// Append the wire encoding of this frame to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => encode_line(out, b'+', s),
            Frame::Error(s) => encode_line(out, b'-', s),
            Frame::Integer(n) => {
                // Writing into a Vec cannot fail.
                let _ = write!(out, ":{n}\r\n");
            }
            Frame::Bulk(b) => {
                let _ = write!(out, "${}\r\n", b.len());
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Frame::Array(items) => {
                let _ = write!(out, "*{}\r\n", items.len());
                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

/// Simple strings and errors are one line on the wire, so CR and LF inside
/// them would let a client forge extra replies. Replace them with spaces,
/// as Redis does.
fn encode_line(out: &mut Vec<u8>, prefix: u8, s: &str) {
    out.push(prefix);
    out.extend(
        s.bytes()
            .map(|b| if b == b'\r' || b == b'\n' { b' ' } else { b }),
    );
    out.extend_from_slice(b"\r\n");
}

#[derive(Debug, PartialEq)]
pub enum ParseError {
    /// The buffer does not hold a full command yet; read more bytes.
    Incomplete,
    /// The client sent something that is not valid RESP.
    Invalid(String),
}

/// Upper bounds that stop a client from making us allocate huge buffers.
pub const MAX_ARGS: usize = 1024 * 1024;
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024; // same as Redis' proto-max-bulk-len
pub const MAX_INLINE_LEN: usize = 64 * 1024;

/// A command whose arguments have only partly arrived.
#[derive(Debug, Default)]
struct Partial {
    /// Arguments still expected.
    remaining: usize,
    /// `(start, end)` byte ranges of the arguments parsed so far.
    args: Vec<(usize, usize)>,
    /// Where parsing resumes.
    pos: usize,
}

/// A resumable RESP parser.
///
/// Feed it the unconsumed part of the connection buffer, which must start
/// at the same byte each time until a command completes. A command that
/// arrives over many reads is parsed once in total, not once per read.
#[derive(Debug, Default)]
pub struct Parser {
    partial: Option<Partial>,
}

impl Parser {
    pub fn new() -> Self {
        Parser::default()
    }

    /// True while a multi-bulk command is half received.
    pub fn in_progress(&self) -> bool {
        self.partial.is_some()
    }

    /// Try to parse one command from the start of `buf`.
    ///
    /// On success returns the arguments and how many bytes were consumed.
    pub fn parse(&mut self, buf: &[u8]) -> Result<(Vec<Vec<u8>>, usize), ParseError> {
        let mut st = match self.partial.take() {
            Some(st) => st,
            None => {
                let Some(&first) = buf.first() else {
                    return Err(ParseError::Incomplete);
                };
                if first != b'*' {
                    return parse_inline(buf);
                }
                let (count, pos) = read_int_line(buf, 1)?;
                if count <= 0 {
                    // `*0` and `*-1` are empty commands; skip them.
                    return Ok((Vec::new(), pos));
                }
                let count = usize::try_from(count).unwrap_or(usize::MAX);
                if count > MAX_ARGS {
                    return Err(ParseError::Invalid("invalid multibulk length".into()));
                }
                Partial {
                    remaining: count,
                    args: Vec::with_capacity(count.min(64)),
                    pos,
                }
            }
        };

        while st.remaining > 0 {
            match parse_bulk(buf, st.pos) {
                Ok((start, end, next)) => {
                    st.args.push((start, end));
                    st.pos = next;
                    st.remaining -= 1;
                }
                Err(ParseError::Incomplete) => {
                    self.partial = Some(st);
                    return Err(ParseError::Incomplete);
                }
                Err(e) => return Err(e),
            }
        }

        let args = st
            .args
            .iter()
            .map(|&(s, e)| buf.get(s..e).map(<[u8]>::to_vec).unwrap_or_default())
            .collect();
        Ok((args, st.pos))
    }
}

/// Parse one command with a fresh parser. Handy for tests and one-shot use.
pub fn parse_command(buf: &[u8]) -> Result<(Vec<Vec<u8>>, usize), ParseError> {
    Parser::new().parse(buf)
}

/// Parse a `$<len>\r\n<bytes>\r\n` bulk string at `pos`.
/// Returns the byte range of the payload and the position after it.
fn parse_bulk(buf: &[u8], pos: usize) -> Result<(usize, usize, usize), ParseError> {
    let Some(&marker) = buf.get(pos) else {
        return Err(ParseError::Incomplete);
    };
    if marker != b'$' {
        return Err(ParseError::Invalid(format!(
            "expected '$', got '{}'",
            printable(marker)
        )));
    }
    let (len, start) = read_int_line(buf, pos + 1)?;
    let len = usize::try_from(len)
        .ok()
        .filter(|&l| l <= MAX_BULK_LEN)
        .ok_or_else(|| ParseError::Invalid("invalid bulk length".into()))?;
    let end = start + len;
    match buf.get(end..end + 2) {
        None => Err(ParseError::Incomplete),
        Some(b"\r\n") => Ok((start, end, end + 2)),
        Some(_) => Err(ParseError::Invalid(
            "bulk string not terminated by CRLF".into(),
        )),
    }
}

fn printable(b: u8) -> char {
    if b.is_ascii_graphic() { b as char } else { '?' }
}

/// Parse a space-separated inline command terminated by `\n` or `\r\n`.
fn parse_inline(buf: &[u8]) -> Result<(Vec<Vec<u8>>, usize), ParseError> {
    let nl = match buf.iter().position(|&b| b == b'\n') {
        Some(i) => i,
        None if buf.len() > MAX_INLINE_LEN => {
            return Err(ParseError::Invalid("too big inline request".into()));
        }
        None => return Err(ParseError::Incomplete),
    };
    let line = buf.get(..nl).unwrap_or_default();
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let args = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|s| !s.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    Ok((args, nl + 1))
}

/// Read an integer terminated by CRLF starting at `start`.
/// Returns the number and the position just after the CRLF.
fn read_int_line(buf: &[u8], start: usize) -> Result<(i64, usize), ParseError> {
    let rest = buf.get(start..).ok_or(ParseError::Incomplete)?;
    // A length line is at most 20 digits plus CRLF; never scan further.
    let window = rest.get(..rest.len().min(34)).unwrap_or(rest);
    let cr = match window.windows(2).position(|w| w == b"\r\n") {
        Some(i) => i,
        None if rest.len() > 32 => {
            return Err(ParseError::Invalid("length line too long".into()));
        }
        None => return Err(ParseError::Incomplete),
    };
    let n = window
        .get(..cr)
        .and_then(|d| std::str::from_utf8(d).ok())
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| ParseError::Invalid("invalid length".into()))?;
    Ok((n, start + cr + 2))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_array_command() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
        let (args, used) = parse_command(input).unwrap();
        assert_eq!(
            args,
            vec![b"SET".to_vec(), b"k".to_vec(), b"hello".to_vec()]
        );
        assert_eq!(used, input.len());
    }

    #[test]
    fn reports_incomplete_at_every_split_point() {
        let input = b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n";
        for cut in 0..input.len() {
            assert_eq!(
                parse_command(&input[..cut]),
                Err(ParseError::Incomplete),
                "cut={cut}"
            );
        }
        assert!(parse_command(input).is_ok());
    }

    #[test]
    fn resumes_across_reads() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
        // Feed the command one more byte at a time, reusing one parser.
        let mut p = Parser::new();
        for cut in 1..input.len() {
            assert_eq!(
                p.parse(&input[..cut]),
                Err(ParseError::Incomplete),
                "cut={cut}"
            );
        }
        let (args, used) = p.parse(input).unwrap();
        assert_eq!(args.len(), 3);
        assert_eq!(used, input.len());
        assert!(!p.in_progress());
    }

    #[test]
    fn many_args_parse_in_linear_time() {
        // 200k args fed in 4 KB pieces: a parser that restarts each time
        // would do ~10^10 steps here; a resumable one does ~10^6.
        let n = 200_000;
        let mut input = format!("*{}\r\n$3\r\nDEL\r\n", n + 1).into_bytes();
        for _ in 0..n {
            input.extend_from_slice(b"$1\r\nx\r\n");
        }
        let mut p = Parser::new();
        let start = std::time::Instant::now();
        let mut cut = 4096;
        while cut < input.len() {
            assert_eq!(p.parse(&input[..cut]), Err(ParseError::Incomplete));
            cut += 4096;
        }
        let (args, _) = p.parse(&input).unwrap();
        assert_eq!(args.len(), n + 1);
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }

    #[test]
    fn parses_pipelined_commands_one_at_a_time() {
        let input = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let (_, used) = parse_command(input).unwrap();
        let (args, used2) = parse_command(&input[used..]).unwrap();
        assert_eq!(args, vec![b"PING".to_vec()]);
        assert_eq!(used + used2, input.len());
    }

    #[test]
    fn parses_inline_command() {
        let (args, used) = parse_command(b"SET  a b\r\nrest").unwrap();
        assert_eq!(args, vec![b"SET".to_vec(), b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(used, 10);
    }

    #[test]
    fn handles_binary_values() {
        let input = b"*2\r\n$3\r\nGET\r\n$4\r\n\r\n\x00\xff\r\n";
        let (args, _) = parse_command(input).unwrap();
        assert_eq!(args[1], b"\r\n\x00\xff".to_vec());
    }

    #[test]
    fn rejects_garbage() {
        assert!(matches!(
            parse_command(b"*1\r\n+oops\r\n"),
            Err(ParseError::Invalid(_))
        ));
        assert!(matches!(
            parse_command(b"*x\r\n"),
            Err(ParseError::Invalid(_))
        ));
        assert!(matches!(
            parse_command(b"*1\r\n$-5\r\n"),
            Err(ParseError::Invalid(_))
        ));
        assert!(matches!(
            parse_command(b"*1\r\n$99999999999999999999999\r\n"),
            Err(ParseError::Invalid(_))
        ));
    }

    #[test]
    fn encodes_frames() {
        let mut out = Vec::new();
        Frame::Array(vec![
            Frame::ok(),
            Frame::err("ERR x"),
            Frame::Integer(-3),
            Frame::Bulk(b"hi".to_vec()),
            Frame::Null,
            Frame::NullArray,
        ])
        .encode(&mut out);
        assert_eq!(
            out,
            b"*6\r\n+OK\r\n-ERR x\r\n:-3\r\n$2\r\nhi\r\n$-1\r\n*-1\r\n"
        );
    }

    #[test]
    fn line_replies_cannot_inject_frames() {
        let mut out = Vec::new();
        Frame::err("ERR unknown 'a\r\n+OK'").encode(&mut out);
        assert_eq!(out, b"-ERR unknown 'a  +OK'\r\n");
    }
}
