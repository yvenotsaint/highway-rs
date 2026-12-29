//! Places in a text file, for errors that must not quote it.

/// The line, from 1, where the parser stopped. 1 if it does not say.
pub(crate) fn line_of(text: &str, error: &toml::de::Error) -> usize {
    let offset = error.span().map_or(0, |span| span.start);
    let before = text.as_bytes().iter().take(offset);
    before
        .filter(|&&byte| byte == b'\n')
        .count()
        .saturating_add(1)
}
