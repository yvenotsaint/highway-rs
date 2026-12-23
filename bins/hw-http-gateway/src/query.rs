//! Query strings and path patterns.

use std::collections::BTreeMap;

/// Decode `%XX` and `+`. Every decoded byte becomes the character with that code.
fn url_decode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        rest = tail;
        match (byte, tail) {
            (b'%', &[high, low, ref after @ ..]) => {
                if let Some(value) = hex_byte(high, low) {
                    out.push(char::from(value));
                    rest = after;
                } else {
                    out.push('%');
                }
            }
            (b'+', _) => out.push(' '),
            _ => out.push(char::from(byte)),
        }
    }
    out
}

fn hex_byte(high: u8, low: u8) -> Option<u8> {
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    Some((digit(high)? << 4) | digit(low)?)
}

pub(crate) fn parse_query(query: &str) -> BTreeMap<String, String> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (url_decode(key), url_decode(value)))
        .collect()
}

/// Whether an upper-case `path` matches one of the comma-separated patterns: a prefix ending
/// in `*`, or a text the path contains.
pub(crate) fn wildcard_match(patterns: &str, path: &str) -> bool {
    patterns.split(',').any(|pattern| {
        let pattern = pattern.trim().to_ascii_uppercase();
        match pattern.strip_suffix('*') {
            Some(prefix) => path.starts_with(prefix),
            None => path.contains(&pattern),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_escapes_and_keeps_broken_ones() {
        for (text, decoded) in [
            ("a%2Eb+c", "a.b c"),
            ("%41", "A"),
            ("%4", "%4"),
            ("%", "%"),
            ("%zz", "%zz"),
            ("%%41", "%A"),
            ("%+1", "% 1"),
            // The two bytes after `%` end inside a multi-byte character.
            ("%\u{20ac}", "%\u{e2}\u{82}\u{ac}"),
            ("%4\u{e9}", "%4\u{c3}\u{a9}"),
        ] {
            assert_eq!(url_decode(text), decoded, "{text}");
        }
    }

    #[test]
    fn matches_prefixes_and_parts() {
        for (patterns, expected) in [
            ("", true),
            ("*", true),
            ("moex.*", true),
            ("sber", true),
            ("okx.*, sber", true),
            ("okx.*,", true),
            ("OKX.*", false),
            ("SBERP", false),
        ] {
            assert_eq!(
                wildcard_match(patterns, "MOEX.TQBR.SBER"),
                expected,
                "{patterns}"
            );
        }
    }
}
