//! Topics: a whole instrument path, or a parent topic ending in `*`.

use std::fmt;
use std::str::FromStr;

use hw_types::{is_private_path, InstrumentPath, PathError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// Stand-ins that complete a parent topic to a whole path, by position.
const FILLERS: [&str; 4] = ["AA", "AA", "A", "A"];
/// Parts of a market path.
const MARKET_PARTS: usize = 3;
/// Parts of a path under `PRIV`.
const PRIVATE_PARTS: usize = 4;
/// A token hash is 64 hexadecimal digits; no part of a path needs this many in a row.
const HIDDEN_HEX_DIGITS: usize = 32;
/// The longest part of a faulty file that an error repeats.
const SHOWN_CHARACTERS: usize = 128;

/// Text from the file as an error may repeat it: bounded, on one line, and never a token hash
/// that was written in the wrong place.
pub(crate) fn shown(text: &str) -> String {
    let mut run = 0usize;
    let has_hash = text.bytes().any(|byte| {
        run = if byte.is_ascii_hexdigit() {
            run.saturating_add(1)
        } else {
            0
        };
        run >= HIDDEN_HEX_DIGITS
    });
    if has_hash {
        return "<hidden>".to_string();
    }
    text.chars()
        .take(SHOWN_CHARACTERS)
        .map(|character| {
            if character.is_control() {
                '?'
            } else {
                character
            }
        })
        .collect()
}

/// Why a text is not a topic. Every message starts with `topic`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TopicError {
    /// The `*` is in a place where it would also match neighbours such as `C10` for `C1`.
    #[error(
        "topic `{topic}`: `*` may only be the last character, after a dot or inside the last \
         part of a path"
    )]
    Star {
        /// The topic as written.
        topic: String,
    },
    /// Too many or too few dot-separated parts.
    #[error(
        "topic `{topic}`: a whole path has 3 parts, or 4 under `PRIV`; a parent has fewer and \
         ends in `.*`"
    )]
    Parts {
        /// The topic as written.
        topic: String,
    },
    /// Longer than a path may be.
    #[error("topic `{topic}`: longer than a path may be")]
    TooLong {
        /// The topic as written.
        topic: String,
    },
    /// A part has the wrong length or a character that paths do not have.
    #[error("topic `{topic}`: the {segment} part is not valid")]
    Segment {
        /// The topic as written.
        topic: String,
        /// Which part of a path it is.
        segment: &'static str,
    },
    /// The topic names a virtual order book.
    #[error(
        "topic `{topic}`: an order book follows the rule of its instrument, write `{instead}`"
    )]
    OrderBook {
        /// The topic as written.
        topic: String,
        /// The topic without the order-book prefix.
        instead: String,
    },
    /// The topic uses the alias `MOEX.ROPD`.
    #[error(
        "topic `{topic}`: `MOEX.ROPD` is another name for `MOEX.ROPT` and a rule for it does \
         nothing, write `{instead}`"
    )]
    Ropd {
        /// The topic as written.
        topic: String,
        /// The topic with `MOEX.ROPT`.
        instead: String,
    },
}

/// A whole path, or a parent topic such as `MOEX.TQBR.*`. Upper case.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Topic {
    /// The path, or what every covered path starts with.
    prefix: String,
    is_parent: bool,
}

impl Topic {
    /// Whether a rule for this topic holds for `path`. Ignores case and does not allocate.
    #[must_use]
    pub fn covers(&self, path: &str) -> bool {
        if !self.is_parent {
            return path.eq_ignore_ascii_case(&self.prefix);
        }
        path.as_bytes()
            .get(..self.prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(self.prefix.as_bytes()))
    }

    /// Whether the topic names private data: `PRIV.` or `PRIVATE.`. `*` alone does not.
    #[must_use]
    pub fn is_private(&self) -> bool {
        is_protected_path(&self.prefix)
    }

    /// `*`: every path.
    pub(crate) fn is_everything(&self) -> bool {
        self.is_parent && self.prefix.is_empty()
    }

    pub(crate) fn is_parent(&self) -> bool {
        self.is_parent
    }

    /// The number of characters that the topic fixes; more is more specific.
    pub(crate) fn length(&self) -> usize {
        self.prefix.len()
    }
}

/// Whether `path` is private: `PRIV.` or the contributed `PRIVATE.`, in any case.
#[must_use]
pub fn is_protected_path(path: &str) -> bool {
    is_private_path(path)
        // As bytes, because byte 8 may lie inside a multi-byte character.
        || path
            .as_bytes()
            .get(..8)
            .is_some_and(|start| start.eq_ignore_ascii_case(b"PRIVATE."))
}

impl FromStr for Topic {
    type Err = TopicError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let text = raw.trim();
        refuse_order_book(text)?;
        refuse_alias(text)?;
        match text.strip_suffix('*') {
            Some(body) => parse_parent(text, body),
            None => parse_whole(text),
        }
    }
}

fn refuse_order_book(text: &str) -> Result<(), TopicError> {
    let Some((head, rest)) = text.split_once('.') else {
        return Ok(());
    };
    // The depths that the hub and the client library accept as a prefix.
    let is_order_book = head.split_at_checked(2).is_some_and(|(start, depth)| {
        start.eq_ignore_ascii_case("OB")
            && (depth.is_empty()
                || depth
                    .parse::<usize>()
                    .is_ok_and(|levels| (1..=50).contains(&levels)))
    });
    if is_order_book {
        return Err(TopicError::OrderBook {
            topic: shown(text),
            instead: shown(&rest.to_ascii_uppercase()),
        });
    }
    Ok(())
}

fn refuse_alias(text: &str) -> Result<(), TopicError> {
    let mut parts = text.splitn(3, '.');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(exchange), Some(board), Some(rest))
            if exchange.eq_ignore_ascii_case("MOEX") && board.eq_ignore_ascii_case("ROPD") =>
        {
            Err(TopicError::Ropd {
                topic: shown(text),
                instead: shown(&format!("MOEX.ROPT.{}", rest.to_ascii_uppercase())),
            })
        }
        _ => Ok(()),
    }
}

/// The number of parts of a whole path that starts with `first`.
fn whole_parts(first: &str) -> usize {
    if first.eq_ignore_ascii_case("PRIV") {
        PRIVATE_PARTS
    } else {
        MARKET_PARTS
    }
}

fn parse_whole(text: &str) -> Result<Topic, TopicError> {
    let path = InstrumentPath::parse(text).map_err(|error| path_error(text, &error))?;
    // `InstrumentPath` reads `PRIV.AB.CD` as a market path, which no account has.
    if path.is_private() && path.as_str().split('.').count() != PRIVATE_PARTS {
        return Err(TopicError::Parts { topic: shown(text) });
    }
    Ok(Topic {
        prefix: path.as_str().to_string(),
        is_parent: false,
    })
}

/// `body` is the topic without its final `*`.
fn parse_parent(text: &str, body: &str) -> Result<Topic, TopicError> {
    let star = || TopicError::Star { topic: shown(text) };
    if body.contains('*') {
        return Err(star());
    }
    if let Some(stem) = body.strip_suffix('.') {
        check_stem(text, stem)?;
    } else if !body.is_empty() {
        let parts = body.split('.').count();
        let first = body.split('.').next().unwrap_or(body);
        // A space before the star would be trimmed away by `InstrumentPath`.
        if parts != whole_parts(first) || body.trim_end() != body {
            return Err(star());
        }
        InstrumentPath::parse(body).map_err(|error| path_error(text, &error))?;
    } else {
        // `*` alone: every path.
    }
    Ok(Topic {
        prefix: body.to_ascii_uppercase(),
        is_parent: true,
    })
}

/// Check the complete parts in front of `.*` with the rules for whole paths.
fn check_stem(text: &str, stem: &str) -> Result<(), TopicError> {
    let mut parts: Vec<&str> = stem.split('.').collect();
    let full = whole_parts(parts.first().copied().unwrap_or_default());
    let Some(missing) = FILLERS
        .get(parts.len()..full)
        .filter(|rest| !rest.is_empty())
    else {
        return Err(TopicError::Parts { topic: shown(text) });
    };
    parts.extend_from_slice(missing);
    InstrumentPath::parse(&parts.join("."))
        .map(drop)
        .map_err(|error| path_error(text, &error))
}

fn path_error(text: &str, error: &PathError) -> TopicError {
    let topic = shown(text);
    match error {
        PathError::TooLong(_) => TopicError::TooLong { topic },
        PathError::InvalidSegments(_) => TopicError::Parts { topic },
        PathError::InvalidSegmentChars { segment, .. } => TopicError::Segment { topic, segment },
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.prefix)?;
        if self.is_parent {
            formatter.write_str("*")?;
        }
        Ok(())
    }
}

impl Serialize for Topic {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Topic {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
