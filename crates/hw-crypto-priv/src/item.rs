//! The last part of a path, `<ITEM>` in `PRIV.<OWNER>.<ACCOUNT>.<ITEM>`.

use xxhash_rust::xxh3::xxh3_64;

/// Letters of an item.
const LONGEST: usize = 32;
/// `_` and 8 hexadecimal digits.
const HASH_LENGTH: usize = 9;

/// The direction that a position has at the exchange, not the sign of its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Slot {
    /// There is one position for both directions. It keeps its path when it turns.
    Net,
    /// The long one of two.
    Long,
    /// The short one of two.
    Short,
}

/// Which money secures a position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Margin {
    /// All of the account, or there is only one kind for this position.
    Cross,
    /// Its own part, where a position with cross margin can exist beside it.
    Isolated,
}

/// `POS_<SYMBOL>`, then `_<CCY>` for `currency`, `_L` or `_S`, and `_I`.
///
/// `symbol` is the exact name of the exchange. `currency` is for exchanges where positions in
/// one symbol differ by it.
#[must_use]
pub fn position_item(symbol: &str, currency: Option<&str>, slot: Slot, margin: Margin) -> String {
    let mut end = String::new();
    if let Some(currency) = currency {
        end.push('_');
        end.push_str(currency);
    }
    end.push_str(match slot {
        Slot::Net => "",
        Slot::Long => "_L",
        Slot::Short => "_S",
    });
    end.push_str(match margin {
        Margin::Cross => "",
        Margin::Isolated => "_I",
    });
    item("POS_", symbol, &end)
}

/// `CASH_<WALLET>_<COIN>`. `coin` is the exact name of the exchange.
#[must_use]
pub fn balance_item(wallet: &'static str, coin: &str) -> String {
    item(&format!("CASH_{wallet}_"), coin, "")
}

/// `CASH_TOTAL_<SCOPE>_<UNIT>`, for the totals of a margin account.
#[must_use]
pub fn total_item(scope: &'static str, unit: &str) -> String {
    item(&format!("CASH_TOTAL_{scope}_"), unit, "")
}

/// `LIMIT_POS_<SYMBOL>`.
#[must_use]
pub fn position_limit_item(symbol: &str) -> String {
    item("LIMIT_POS_", symbol, "")
}

/// Never cut silently: if letters are lost, the name ends with a hash of the exact one. So two
/// names stay different. `end` stays readable behind it.
fn item(start: &str, exact: &str, end: &str) -> String {
    let (name, is_whole) = plain(exact);
    let (end, is_end_whole) = plain(end);
    let used = start.len().saturating_add(end.len());
    let room = LONGEST.saturating_sub(used);
    if is_whole && is_end_whole && name.len() <= room {
        return format!("{start}{name}{end}");
    }
    // Only the last 8 digits.
    let hash = xxh3_64(exact.as_bytes()) & 0xFFFF_FFFF;
    let kept = name.chars().take(room.saturating_sub(HASH_LENGTH));
    format!("{start}{}_{hash:08X}{end}", kept.collect::<String>())
}

/// In the letters of a path, as `hw_crypto::sanitize_symbol` does it for public data, but
/// uncut. Also whether every letter has a counterpart.
fn plain(exact: &str) -> (String, bool) {
    let mut name = String::new();
    let mut is_whole = true;
    for letter in exact.chars() {
        match letter {
            '/' | ':' | '.' => name.push('_'),
            _ if letter.is_ascii_alphanumeric() || letter == '_' || letter == '-' => {
                name.push(letter.to_ascii_uppercase());
            }
            _ if letter.is_ascii() => is_whole = false,
            _ => name.push_str(&format!("U{:04X}", u32::from(letter))),
        }
    }
    (name, is_whole)
}

#[cfg(test)]
mod tests {
    use hw_crypto::sanitize_symbol;
    use hw_types::InstrumentPath;

    use super::*;

    #[test]
    fn items_are_named_by_what_they_are() {
        let net = |symbol| position_item(symbol, None, Slot::Net, Margin::Cross);
        assert_eq!(net("BTCUSDT"), "POS_BTCUSDT");
        assert_eq!(net("XRP-270101-0.65-C"), "POS_XRP-270101-0_65-C");
        let isolated = position_item("BTC-USDT-SWAP", None, Slot::Long, Margin::Isolated);
        assert_eq!(isolated, "POS_BTC-USDT-SWAP_L_I");
        let short = position_item("BTCUSDT", None, Slot::Short, Margin::Cross);
        assert_eq!(short, "POS_BTCUSDT_S");
        let margin = position_item("BTC-USDT", Some("USDT"), Slot::Net, Margin::Cross);
        assert_eq!(margin, "POS_BTC-USDT_USDT");
        assert_eq!(balance_item("UTA", "BTC"), "CASH_UTA_BTC");
        assert_eq!(total_item("UTA", "USD"), "CASH_TOTAL_UTA_USD");
        assert_eq!(position_limit_item("BTCUSDT"), "LIMIT_POS_BTCUSDT");
    }

    #[test]
    fn a_name_that_loses_letters_ends_with_a_hash() {
        let long = |symbol| position_item(symbol, None, Slot::Long, Margin::Isolated);
        let first = long("INVENTED-LONG-NAME-USDT-270326");
        let second = long("INVENTED-LONG-NAME-USDT-270625");
        assert_ne!(first, second);
        for item in [&first, &second] {
            assert_eq!(item.len(), LONGEST, "{item}");
            assert!(item.starts_with("POS_INVENTED-LONG-N"), "{item}");
            assert!(item.ends_with("_L_I"), "{item}");
        }
        // With another direction it is easy to see that they belong together.
        let short = position_item(
            "INVENTED-LONG-NAME-USDT-270326",
            None,
            Slot::Short,
            Margin::Isolated,
        );
        assert_eq!(short.replace("_S_I", "_L_I"), first);

        let coins = ["A", "$A", "A+", "A&", "$", "+", " A"];
        let items: std::collections::BTreeSet<String> = coins
            .iter()
            .map(|coin| balance_item("FUND", coin))
            .collect();
        assert_eq!(items.len(), coins.len(), "{items:?}");
        for item in &items {
            let path = format!("PRIV.C00100200300.IV_1234567890.{item}");
            assert!(InstrumentPath::parse(&path).is_ok(), "{item}");
        }
    }

    #[test]
    fn a_position_has_the_name_of_its_price() {
        for symbol in [
            "btc-usdt",
            "A/B:C",
            "\u{5e01}\u{5b89}USDT",
            "BTC-26DEC26-100000-C",
        ] {
            let item = position_item(symbol, None, Slot::Net, Margin::Cross);
            assert_eq!(item, format!("POS_{}", sanitize_symbol(symbol)));
        }
    }
}
