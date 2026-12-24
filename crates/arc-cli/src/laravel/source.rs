//! Finding code in a Rust source file without parsing it.

/// A copy of `source`, byte for byte as long, with the contents of comments, strings and
/// character literals replaced by spaces, so a search on it finds only code and its positions
/// are valid in `source`. Line breaks are kept.
pub fn code_only(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut out = bytes.to_vec();
    let mut at = 0;
    while at < bytes.len() {
        let end = match bytes[at] {
            b'/' if bytes.get(at + 1) == Some(&b'/') => line_end(bytes, at),
            b'/' if bytes.get(at + 1) == Some(&b'*') => block_comment_end(bytes, at),
            b'"' => string_end(bytes, at),
            b'r' | b'b' | b'c' if at == 0 || !is_identifier(bytes[at - 1]) => {
                match raw_string_end(bytes, at) {
                    Some(end) => end,
                    None => {
                        at += 1;
                        continue;
                    }
                }
            }
            b'\'' => match char_end(source, at) {
                Some(end) => end,
                None => {
                    at += 1;
                    continue;
                }
            },
            _ => {
                at += 1;
                continue;
            }
        };
        for byte in &mut out[at..end] {
            if !matches!(byte, b'\n' | b'\r') {
                *byte = b' ';
            }
        }
        at = end;
    }
    // Only whole comments and literals were replaced, by ASCII.
    String::from_utf8(out).unwrap_or_default()
}

/// Whether `byte` can be part of an identifier. Every non-ASCII byte counts as one.
pub fn is_identifier(byte: u8) -> bool {
    byte == b'_' || byte.is_ascii_alphanumeric() || !byte.is_ascii()
}

/// The positions in `code` of `needle` standing on its own, not inside a longer identifier.
pub fn find_all(code: &str, needle: &str) -> Vec<usize> {
    let bytes = code.as_bytes();
    code.match_indices(needle)
        .map(|(at, _)| at)
        .filter(|&at| at == 0 || !is_identifier(bytes[at - 1]))
        .filter(|&at| {
            let end = at + needle.len();
            !is_identifier(bytes[end - 1]) || bytes.get(end).is_none_or(|&b| !is_identifier(b))
        })
        .collect()
}

fn line_end(bytes: &[u8], at: usize) -> usize {
    bytes[at..]
        .iter()
        .position(|&byte| byte == b'\n')
        .map_or(bytes.len(), |length| at + length)
}

/// Rust block comments nest.
fn block_comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 0;
    let mut at = start;
    while at < bytes.len() {
        match (bytes[at], bytes.get(at + 1)) {
            (b'/', Some(b'*')) => {
                depth += 1;
                at += 2;
            }
            (b'*', Some(b'/')) => {
                depth -= 1;
                at += 2;
                if depth == 0 {
                    return at;
                }
            }
            _ => at += 1,
        }
    }
    bytes.len()
}

fn string_end(bytes: &[u8], start: usize) -> usize {
    let mut at = start + 1;
    while at < bytes.len() {
        match bytes[at] {
            b'\\' => at += 2,
            b'"' => return at + 1,
            _ => at += 1,
        }
    }
    bytes.len()
}

/// The end of the raw string (`r"`, `br#"`, `cr##"`) that starts at `start`, if one does.
fn raw_string_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut at = start;
    if matches!(bytes[at], b'b' | b'c') {
        at += 1;
    }
    if bytes.get(at) != Some(&b'r') {
        return None;
    }
    at += 1;
    let hashes = bytes[at..].iter().take_while(|&&b| b == b'#').count();
    at += hashes;
    if bytes.get(at) != Some(&b'"') {
        return None;
    }
    let close: Vec<u8> = std::iter::once(b'"')
        .chain(std::iter::repeat_n(b'#', hashes))
        .collect();
    at += 1;
    Some(
        bytes[at..]
            .windows(close.len())
            .position(|window| window == close)
            .map_or(bytes.len(), |length| at + length + close.len()),
    )
}

/// The end of the character literal at `start`; `None` for a lifetime or a loop label.
fn char_end(source: &str, start: usize) -> Option<usize> {
    let rest = &source[start + 1..];
    let first = rest.chars().next()?;
    if first == '\\' {
        // Skip the escaped character, which may itself be a quote.
        let close = rest.get(2..)?.find('\'')?;
        return Some(start + 1 + 2 + close + 1);
    }
    let after = first.len_utf8();
    rest[after..]
        .starts_with('\'')
        .then_some(start + 1 + after + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hides_comments_and_literals_and_keeps_positions() {
        for hidden in [
            "// X\n",
            "/* X /* X */ X */",
            "\"X \\\" X\"",
            "b\"X\"",
            "r\"X\\\"",
            "br##\"X \"# X\"##",
            "'X'",
            "'\\''; \"X\"",
            "'\\u{58}'; \"X\"",
            "'\"'; \"X\"",
            "'\u{e9}'; \"X\"",
            "\"\u{e9} X\"",
        ] {
            let source = format!("Y {hidden} Y");
            let code = code_only(&source);
            assert_eq!(code.len(), source.len(), "{source}");
            assert!(!code.contains('X'), "{source}: {code}");
            assert!(
                code.starts_with('Y') && code.ends_with('Y'),
                "{source}: {code}"
            );
        }
    }

    #[test]
    fn keeps_lifetimes_raw_identifiers_and_code_around_them() {
        for source in [
            "fn f<'a>(x: &'a str) -> &'a str { X }",
            "let r#type = X;",
            "'outer: loop { break 'outer; } X",
            "let bar = X; let \u{e9} = X;",
            "a / b * X",
        ] {
            assert_eq!(code_only(source), source);
        }
    }

    #[test]
    fn unterminated_literals_do_not_panic() {
        for source in ["\"abc\\", "r#\"abc", "/* abc", "'", "'\\", "b", "r", "br#"] {
            assert_eq!(code_only(source).len(), source.len());
        }
    }

    #[test]
    fn finds_whole_identifiers_only() {
        assert_eq!(find_all("App MyApp App2 x::App", "App"), vec![0, 18]);
        assert_eq!(
            find_all("App::new() App::new()x", "App::new()"),
            vec![0, 11]
        );
    }
}
