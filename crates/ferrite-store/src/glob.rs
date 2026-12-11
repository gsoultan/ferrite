//! Redis-style glob matching for KEYS, SCAN MATCH and CONFIG GET.
//!
//! Supports `*`, `?`, `[abc]`, `[^abc]`, `[a-z]` and `\` escapes. Runs in
//! O(pattern x text) time with no recursion, so a hostile pattern such as
//! `*a*a*a*a*b` cannot blow up.

/// True if `text` matches `pattern`.
pub fn matches(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    // Position after the last `*` seen, and the text position it matched up to.
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        if let Some((true, next_p)) = match_one(pattern, p, text.get(t).copied()) {
            p = next_p;
            t += 1;
            continue;
        }
        if pattern.get(p) == Some(&b'*') {
            // Collapse runs of stars; first try matching zero characters.
            while pattern.get(p) == Some(&b'*') {
                p += 1;
            }
            star = Some((p, t));
            continue;
        }
        match star {
            Some((sp, st)) => {
                // Let the last star swallow one more character and retry.
                p = sp;
                t = st + 1;
                star = Some((sp, st + 1));
            }
            None => return false,
        }
    }
    while pattern.get(p) == Some(&b'*') {
        p += 1;
    }
    p == pattern.len()
}

/// Try to match one text byte at pattern position `p` (not a `*`).
/// Returns `Some((true, next_p))` on a match.
fn match_one(pattern: &[u8], p: usize, c: Option<u8>) -> Option<(bool, usize)> {
    let c = c?;
    match *pattern.get(p)? {
        b'*' => None,
        b'?' => Some((true, p + 1)),
        b'[' => {
            let mut i = p + 1;
            let negate = pattern.get(i) == Some(&b'^');
            if negate {
                i += 1;
            }
            let mut hit = false;
            loop {
                match pattern.get(i) {
                    // Unterminated class: Redis treats the end as closing it.
                    None => break,
                    Some(b']') => {
                        i += 1;
                        break;
                    }
                    Some(b'\\') => {
                        if pattern.get(i + 1) == Some(&c) {
                            hit = true;
                        }
                        i += 2;
                    }
                    Some(&lo)
                        if pattern.get(i + 1) == Some(&b'-')
                            && pattern.get(i + 2).is_some_and(|&b| b != b']') =>
                    {
                        let hi = pattern.get(i + 2).copied().unwrap_or(lo);
                        let (lo, hi) = if lo <= hi { (lo, hi) } else { (hi, lo) };
                        if (lo..=hi).contains(&c) {
                            hit = true;
                        }
                        i += 3;
                    }
                    Some(&b) => {
                        if b == c {
                            hit = true;
                        }
                        i += 1;
                    }
                }
            }
            Some((hit != negate, i))
        }
        b'\\' if p + 1 < pattern.len() => Some((pattern.get(p + 1) == Some(&c), p + 2)),
        b => Some((b == c, p + 1)),
    }
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn redis_examples() {
        assert!(matches(b"h?llo", b"hello"));
        assert!(matches(b"h*llo", b"heeeello"));
        assert!(matches(b"h*llo", b"hllo"));
        assert!(matches(b"h[ae]llo", b"hallo"));
        assert!(!matches(b"h[ae]llo", b"hillo"));
        assert!(matches(b"h[^e]llo", b"hallo"));
        assert!(!matches(b"h[^e]llo", b"hello"));
        assert!(matches(b"h[a-b]llo", b"hbllo"));
        assert!(!matches(b"h[a-b]llo", b"hcllo"));
        assert!(matches(b"*", b""));
        assert!(matches(b"user:*:name", b"user:42:name"));
        assert!(!matches(b"user:*:name", b"user:42:age"));
        assert!(matches(b"a\\*b", b"a*b"));
        assert!(!matches(b"a\\*b", b"axb"));
        assert!(!matches(b"abc", b"ab"));
        assert!(!matches(b"ab", b"abc"));
    }

    #[test]
    fn hostile_pattern_is_fast() {
        let text = vec![b'a'; 10_000];
        let start = std::time::Instant::now();
        assert!(!matches(b"*a*a*a*a*a*a*a*a*b", &text));
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
    }
}
