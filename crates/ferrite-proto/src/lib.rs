//! RESP2 (REdis Serialization Protocol) parsing and encoding.
//!
//! Clients send commands as arrays of bulk strings, e.g. `SET k v` is
//! `*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n`. Inline commands
//! (`PING\r\n`, as typed over telnet) are also accepted.

#![forbid(unsafe_code)]

/// A value that can be sent back to a client.
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Frame>),
}

impl Frame {
    pub fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    pub fn err(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }

    /// Append the wire encoding of this frame to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Error(s) => {
                out.push(b'-');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Integer(n) => {
                out.push(b':');
                out.extend_from_slice(n.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Bulk(b) => {
                out.push(b'$');
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
            Frame::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum ParseError {
    /// The buffer does not hold a full command yet; read more bytes.
    Incomplete,
    /// The client sent something that is not valid RESP.
    Invalid(String),
}

/// Upper bounds that stop a client from making us allocate huge buffers.
const MAX_ARGS: usize = 1024 * 1024;
const MAX_BULK_LEN: usize = 512 * 1024 * 1024; // same as Redis' proto-max-bulk-len

/// Try to parse one command from the start of `buf`.
///
/// On success returns the arguments and how many bytes were consumed.
pub fn parse_command(buf: &[u8]) -> Result<(Vec<Vec<u8>>, usize), ParseError> {
    if buf.is_empty() {
        return Err(ParseError::Incomplete);
    }
    if buf[0] != b'*' {
        return parse_inline(buf);
    }

    let (count, mut pos) = read_int_line(buf, 1)?;
    if count < 0 {
        return Ok((Vec::new(), pos));
    }
    let count = count as usize;
    if count > MAX_ARGS {
        return Err(ParseError::Invalid("invalid multibulk length".into()));
    }

    let mut args = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        if pos >= buf.len() {
            return Err(ParseError::Incomplete);
        }
        if buf[pos] != b'$' {
            return Err(ParseError::Invalid(format!(
                "expected '$', got '{}'",
                buf[pos] as char
            )));
        }
        let (len, next) = read_int_line(buf, pos + 1)?;
        if len < 0 || len as usize > MAX_BULK_LEN {
            return Err(ParseError::Invalid("invalid bulk length".into()));
        }
        let len = len as usize;
        let end = next + len;
        if buf.len() < end + 2 {
            return Err(ParseError::Incomplete);
        }
        if &buf[end..end + 2] != b"\r\n" {
            return Err(ParseError::Invalid(
                "bulk string not terminated by CRLF".into(),
            ));
        }
        args.push(buf[next..end].to_vec());
        pos = end + 2;
    }
    Ok((args, pos))
}

/// Parse a space-separated inline command terminated by `\n` or `\r\n`.
fn parse_inline(buf: &[u8]) -> Result<(Vec<Vec<u8>>, usize), ParseError> {
    let nl = match buf.iter().position(|&b| b == b'\n') {
        Some(i) => i,
        None if buf.len() > 64 * 1024 => {
            return Err(ParseError::Invalid("too big inline request".into()));
        }
        None => return Err(ParseError::Incomplete),
    };
    let line = buf[..nl].strip_suffix(b"\r").unwrap_or(&buf[..nl]);
    let args = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_vec())
        .collect();
    Ok((args, nl + 1))
}

/// Read an integer terminated by CRLF starting at `start`.
/// Returns the number and the position just after the CRLF.
fn read_int_line(buf: &[u8], start: usize) -> Result<(i64, usize), ParseError> {
    let rest = buf.get(start..).ok_or(ParseError::Incomplete)?;
    let cr = match rest.windows(2).position(|w| w == b"\r\n") {
        Some(i) => i,
        None if rest.len() > 32 => {
            return Err(ParseError::Invalid("length line too long".into()));
        }
        None => return Err(ParseError::Incomplete),
    };
    let n = std::str::from_utf8(&rest[..cr])
        .ok()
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
        ])
        .encode(&mut out);
        assert_eq!(out, b"*5\r\n+OK\r\n-ERR x\r\n:-3\r\n$2\r\nhi\r\n$-1\r\n");
    }
}
