#![forbid(unsafe_code)]

//! Canonical `EXCHANGE.BOARD.SYMBOL` instrument path grammar and validation.

use std::fmt;
use thiserror::Error;

/// Maximum UTF-8/ASCII length of a canonical instrument path (fits in `PathRegPayload`).
pub const MAX_PATH_LEN: usize = 64;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PathError {
    #[error("path `{0}` exceeds maximum length of {MAX_PATH_LEN} bytes")]
    TooLong(String),
    #[error("path `{0}` must have exactly 3 dot-separated segments (EXCHANGE.BOARD.SYMBOL)")]
    InvalidSegments(String),
    #[error("invalid {segment} segment `{value}` in path")]
    InvalidSegmentChars {
        segment: &'static str,
        value: String,
    },
}

/// Validated, normalized (upper-case) `EXCHANGE.BOARD.SYMBOL` path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InstrumentPath {
    canonical: String,
}

impl InstrumentPath {
    /// Parse and normalize either:
    /// - a 3-segment market-data path (`EXCHANGE.BOARD.SYMBOL`), or
    /// - a 4-segment private-data path (`PRIV.<ENTITY>.<ACCOUNT>.<ITEM>`).
    pub fn parse(raw: &str) -> Result<Self, PathError> {
        let trimmed = raw.trim();
        if trimmed.len() > MAX_PATH_LEN {
            return Err(PathError::TooLong(trimmed.to_string()));
        }
        let parts: Vec<&str> = trimmed.split('.').collect();
        match parts.as_slice() {
            [ex, board, sym] => {
                validate_segment("exchange", ex, 2, 8, false)?;
                validate_segment("board", board, 2, 12, true)?;
                validate_symbol(sym)?;
                Ok(Self {
                    canonical: format!(
                        "{}.{}.{}",
                        ex.to_ascii_uppercase(),
                        board.to_ascii_uppercase(),
                        sym.to_ascii_uppercase()
                    ),
                })
            }
            [ns, entity, account, item] if ns.eq_ignore_ascii_case("PRIV") => {
                validate_segment("entity", entity, 2, 12, true)?;
                validate_segment("account", account, 1, 16, true)?;
                validate_symbol(item)?;
                Ok(Self {
                    canonical: format!(
                        "PRIV.{}.{}.{}",
                        entity.to_ascii_uppercase(),
                        account.to_ascii_uppercase(),
                        item.to_ascii_uppercase()
                    ),
                })
            }
            _ => Err(PathError::InvalidSegments(trimmed.to_string())),
        }
    }

    #[inline]
    pub fn is_private(&self) -> bool {
        is_private_path(&self.canonical)
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.canonical
    }

    #[inline]
    pub fn exchange(&self) -> &str {
        self.canonical.split('.').next().unwrap_or("")
    }

    #[inline]
    pub fn board(&self) -> &str {
        self.canonical.split('.').nth(1).unwrap_or("")
    }

    #[inline]
    pub fn symbol(&self) -> &str {
        self.canonical.split('.').nth(2).unwrap_or("")
    }
}

/// Returns `true` if `path` is in the RBAC-protected `PRIV.` namespace.
#[inline]
pub fn is_private_path(path: &str) -> bool {
    // As bytes, because byte 5 may lie inside a multi-byte character.
    path.as_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"PRIV."))
}

fn validate_segment(
    segment: &'static str,
    value: &str,
    min_len: usize,
    max_len: usize,
    allow_underscore: bool,
) -> Result<(), PathError> {
    if value.len() < min_len
        || value.len() > max_len
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || (allow_underscore && b == b'_'))
    {
        return Err(PathError::InvalidSegmentChars {
            segment,
            value: value.to_string(),
        });
    }
    Ok(())
}

fn validate_symbol(value: &str) -> Result<(), PathError> {
    if value.is_empty()
        || value.len() > 32
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(PathError::InvalidSegmentChars {
            segment: "symbol",
            value: value.to_string(),
        });
    }
    Ok(())
}

impl fmt::Display for InstrumentPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.canonical)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_uppercases_valid_paths() {
        let p = InstrumentPath::parse("moex.tqbr.sber").unwrap();
        assert_eq!(p.as_str(), "MOEX.TQBR.SBER");
        assert_eq!(p.exchange(), "MOEX");
        assert_eq!(p.board(), "TQBR");
        assert_eq!(p.symbol(), "SBER");

        let p2 = InstrumentPath::parse("ACME.CURVE.RUB_OIS").unwrap();
        assert_eq!(p2.as_str(), "ACME.CURVE.RUB_OIS");
        assert!(!p2.is_private());

        let priv_cash = InstrumentPath::parse("priv.desk1.acc01.cash_rub_t0").unwrap();
        assert_eq!(priv_cash.as_str(), "PRIV.DESK1.ACC01.CASH_RUB_T0");
        assert!(priv_cash.is_private());

        let priv_pos = InstrumentPath::parse("PRIV.FUND2.77001.POS_SIH7").unwrap();
        assert_eq!(priv_pos.as_str(), "PRIV.FUND2.77001.POS_SIH7");
        assert!(priv_pos.is_private());

        // Crypto canonical paths (6 exchanges, incl. HL abbreviation & Deribit options).
        for raw in [
            "BINANCE.SPOT.BTCUSDT",
            "BINANCE.USDM.BTCUSDT",
            "BYBIT.LINEAR.BTCUSDT",
            "HL.PERP.BTC",
            "HL.SPOT.PURR_USDC",
            "HL.HIP3.XYZ_BRENTOIL",
            "OKX.SWAP.BTC-USDT-SWAP",
            "BITGET.USDTFUT.BTCUSDT",
            "DERIBIT.OPT.BTC-26DEC26-100000-C",
            "PRIV.DESK1.ACC01.POS_BTC-26DEC26-100000-C",
        ] {
            let parsed = InstrumentPath::parse(raw).unwrap_or_else(|e| panic!("{raw}: {e}"));
            assert_eq!(parsed.as_str(), raw);
        }
    }

    #[test]
    fn private_prefix_check_accepts_any_utf8() {
        assert!(is_private_path("priv."));
        assert!(is_private_path("PRIV.DESK1.ACC01.POS_\u{e9}"));
        for path in [
            "",
            "PRIV",
            "PRIVATE.X",
            "PRIV\u{e9}",
            "PRI\u{20ac}.X",
            "\u{1f600}\u{1f600}",
        ] {
            assert!(!is_private_path(path), "{path}");
        }
    }

    #[test]
    fn rejects_invalid_paths() {
        assert!(InstrumentPath::parse("MOEX.SBER").is_err());
        assert!(InstrumentPath::parse("M.TQBR.SBER").is_err());
        assert!(InstrumentPath::parse("MOEX.TQBR.SBER.EXTRA").is_err());
        assert!(InstrumentPath::parse("MOEX.TQBR.SBER$1").is_err());
    }
}
