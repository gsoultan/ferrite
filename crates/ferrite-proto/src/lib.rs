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
            Frame::Simple(s) => reply::simple(out, s),
            Frame::Error(s) => reply::error(out, s),
            Frame::Integer(n) => reply::int(out, *n),
            Frame::Bulk(b) => reply::bulk(out, b),
            Frame::Null => reply::null(out),
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Frame::Array(items) => {
                reply::array_len(out, items.len());
                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

/// Write replies straight into an output buffer, with no intermediate
/// [`Frame`] and no heap allocation (beyond growing `out`).
pub mod reply {
    pub fn ok(out: &mut Vec<u8>) {
        out.extend_from_slice(b"+OK\r\n");
    }

    pub fn simple(out: &mut Vec<u8>, s: &str) {
        line(out, b'+', s);
    }

    /// An error line. CR and LF are replaced so client text echoed in an
    /// error cannot forge extra replies.
    pub fn error(out: &mut Vec<u8>, s: &str) {
        line(out, b'-', s);
    }

    /// Append `n` in decimal. Hand-written because the standard formatter
    /// costs several times more, and every integer and bulk reply needs it.
    pub fn push_u64(out: &mut Vec<u8>, mut n: u64) {
        let mut digits = [0u8; 20];
        let mut at = digits.len();
        loop {
            at -= 1;
            if let Some(d) = digits.get_mut(at) {
                // `n % 10` is below 10, so it fits a digit.
                *d = b'0' + (n % 10) as u8;
            }
            n /= 10;
            if n == 0 || at == 0 {
                break;
            }
        }
        out.extend_from_slice(digits.get(at..).unwrap_or_default());
    }

    /// Append `n` in decimal, with a minus sign if negative.
    pub fn push_i64(out: &mut Vec<u8>, n: i64) {
        if n < 0 {
            out.push(b'-');
        }
        push_u64(out, n.unsigned_abs());
    }

    pub fn int(out: &mut Vec<u8>, n: i64) {
        out.push(b':');
        push_i64(out, n);
        out.extend_from_slice(b"\r\n");
    }

    pub fn bulk(out: &mut Vec<u8>, b: &[u8]) {
        out.push(b'$');
        push_u64(out, b.len() as u64);
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(b);
        out.extend_from_slice(b"\r\n");
    }

    pub fn null(out: &mut Vec<u8>) {
        out.extend_from_slice(b"$-1\r\n");
    }

    pub fn array_len(out: &mut Vec<u8>, n: usize) {
        out.push(b'*');
        push_u64(out, n as u64);
        out.extend_from_slice(b"\r\n");
    }

    fn line(out: &mut Vec<u8>, prefix: u8, s: &str) {
        out.push(prefix);
        out.extend(
            s.bytes()
                .map(|b| if b == b'\r' || b == b'\n' { b' ' } else { b }),
        );
        out.extend_from_slice(b"\r\n");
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
pub const MAX_ARGS: usize = 1024 * 1024;
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024; // same as Redis' proto-max-bulk-len
pub const MAX_INLINE_LEN: usize = 64 * 1024;

/// A resumable, allocation-free RESP parser.
///
/// Feed it the unconsumed part of the connection buffer, which must start
/// at the same byte each time until a command completes. A command that
/// arrives over many reads is parsed once in total, not once per read.
///
/// Arguments are reported as byte ranges into that buffer, kept in a vector
/// the parser reuses, so steady-state parsing allocates nothing.
#[derive(Debug, Default)]
pub struct Parser {
    /// `(start, end)` byte ranges of the arguments parsed so far.
    ranges: Vec<(usize, usize)>,
    /// Arguments still expected for the command in progress.
    remaining: usize,
    /// Where parsing resumes.
    pos: usize,
    /// True while a multi-bulk command is half received.
    active: bool,
}

impl Parser {
    pub fn new() -> Self {
        Parser::default()
    }

    /// Forget a half-received command, so the next call starts at the
    /// beginning of a command again.
    pub fn reset(&mut self) {
        self.ranges.clear();
        self.remaining = 0;
        self.pos = 0;
        self.active = false;
    }

    /// True while a multi-bulk command is half received.
    pub fn in_progress(&self) -> bool {
        self.active
    }

    /// Argument ranges of the command the last successful
    /// [`parse_next`](Self::parse_next) found, relative to the buffer it was given.
    pub fn ranges(&self) -> &[(usize, usize)] {
        &self.ranges
    }

    /// Try to parse one command from the start of `buf`.
    ///
    /// On success returns how many bytes it used; the arguments are then in
    /// [`ranges`](Self::ranges). An empty command (`*0`, a blank line) gives
    /// no ranges.
    pub fn parse_next(&mut self, buf: &[u8]) -> Result<usize, ParseError> {
        if !self.active {
            self.ranges.clear();
            let Some(&first) = buf.first() else {
                return Err(ParseError::Incomplete);
            };
            if first != b'*' {
                return parse_inline(buf, &mut self.ranges);
            }
            let (count, pos) = read_int_line(buf, 1)?;
            if count <= 0 {
                // `*0` and `*-1` are empty commands; skip them.
                return Ok(pos);
            }
            let count = usize::try_from(count).unwrap_or(usize::MAX);
            if count > MAX_ARGS {
                return Err(ParseError::Invalid("invalid multibulk length".into()));
            }
            self.remaining = count;
            self.pos = pos;
            self.active = true;
        }

        while self.remaining > 0 {
            match parse_bulk(buf, self.pos) {
                Ok((start, end, next)) => {
                    self.ranges.push((start, end));
                    self.pos = next;
                    self.remaining -= 1;
                }
                Err(e) => {
                    if e != ParseError::Incomplete {
                        self.active = false;
                    }
                    return Err(e);
                }
            }
        }
        self.active = false;
        // Do not keep a huge range vector around after one giant command.
        if self.ranges.capacity() > 4096 && self.ranges.len() <= 64 {
            self.ranges.shrink_to(64);
        }
        Ok(self.pos)
    }

    /// Like [`parse_next`](Self::parse_next), but returns owned arguments.
    /// Convenient for tests and tools; the server uses `parse_next`.
    pub fn parse(&mut self, buf: &[u8]) -> Result<(Vec<Vec<u8>>, usize), ParseError> {
        let used = self.parse_next(buf)?;
        let args = self
            .ranges
            .iter()
            .map(|&(s, e)| buf.get(s..e).map(<[u8]>::to_vec).unwrap_or_default())
            .collect();
        Ok((args, used))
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
fn parse_inline(buf: &[u8], ranges: &mut Vec<(usize, usize)>) -> Result<usize, ParseError> {
    let nl = match buf.iter().position(|&b| b == b'\n') {
        Some(i) => i,
        None if buf.len() > MAX_INLINE_LEN => {
            return Err(ParseError::Invalid("too big inline request".into()));
        }
        None => return Err(ParseError::Incomplete),
    };
    let line_end = if nl > 0 && buf.get(nl - 1) == Some(&b'\r') {
        nl - 1
    } else {
        nl
    };
    let mut start = None;
    for (i, b) in buf.iter().enumerate().take(line_end) {
        match (b.is_ascii_whitespace(), start) {
            (false, None) => start = Some(i),
            (true, Some(s)) => {
                ranges.push((s, i));
                start = None;
            }
            _ => {}
        }
    }
    if let Some(s) = start {
        ranges.push((s, line_end));
    }
    Ok(nl + 1)
}

/// Read an integer terminated by CRLF starting at `start`.
/// Returns the number and the position just after the CRLF.
fn read_int_line(buf: &[u8], start: usize) -> Result<(i64, usize), ParseError> {
    let rest = buf.get(start..).ok_or(ParseError::Incomplete)?;
    let (negative, digits_from) = match rest.first() {
        Some(b'-') => (true, 1),
        Some(_) => (false, 0),
        None => return Err(ParseError::Incomplete),
    };
    let mut n: i64 = 0;
    let mut i = digits_from;
    // A length line is at most 20 digits plus CRLF; never scan further.
    while i < 32 {
        match rest.get(i) {
            Some(d @ b'0'..=b'9') => {
                // Build the negative value so i64::MIN parses too.
                n = n
                    .checked_mul(10)
                    .and_then(|n| n.checked_sub(i64::from(d - b'0')))
                    .ok_or_else(|| ParseError::Invalid("invalid length".into()))?;
                i += 1;
            }
            Some(b'\r') if i > digits_from => {
                return match rest.get(i + 1) {
                    Some(b'\n') => {
                        let n = if negative { Some(n) } else { n.checked_neg() };
                        let n = n.ok_or_else(|| ParseError::Invalid("invalid length".into()))?;
                        Ok((n, start + i + 2))
                    }
                    Some(_) => Err(ParseError::Invalid("invalid length".into())),
                    None => Err(ParseError::Incomplete),
                };
            }
            Some(_) => return Err(ParseError::Invalid("invalid length".into())),
            None => return Err(ParseError::Incomplete),
        }
    }
    Err(ParseError::Invalid("length line too long".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn length_lines_parse_exactly() {
        assert_eq!(read_int_line(b"0\r\n", 0), Ok((0, 3)));
        assert_eq!(read_int_line(b"xx1024\r\nrest", 2), Ok((1024, 8)));
        assert_eq!(read_int_line(b"-1\r\n", 0), Ok((-1, 4)));
        assert_eq!(
            read_int_line(b"9223372036854775807\r\n", 0),
            Ok((i64::MAX, 21))
        );
        assert_eq!(
            read_int_line(b"-9223372036854775808\r\n", 0),
            Ok((i64::MIN, 22))
        );
        for cut in [&b""[..], b"-", b"12", b"12\r"] {
            assert_eq!(read_int_line(cut, 0), Err(ParseError::Incomplete));
        }
        for bad in [
            &b"9223372036854775808\r\n"[..],
            b"\r\n",
            b"-\r\n",
            b"+5\r\n",
            b"1a\r\n",
            b"12\rX",
            b"000000000000000000000000000000000001\r\n",
        ] {
            assert!(
                matches!(read_int_line(bad, 0), Err(ParseError::Invalid(_))),
                "{bad:?}"
            );
        }
    }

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
