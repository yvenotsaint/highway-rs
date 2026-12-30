//! The overview of all wallets. It repeats other answers, so nothing of it is published: it only
//! finds money where this program does not look.

use serde_json::Value;

use super::{list, text};
use crate::session::Wallet;

/// The names, as far as they are known, and the wallets that read them.
// ASSUMED: no document lists the names; only `Spot` is shown.
const KNOWN: [(&str, &[Wallet]); 8] = [
    ("Spot", &[Wallet::Spot]),
    ("Funding", &[Wallet::Fund]),
    ("Cross Margin", &[Wallet::Cross, Wallet::Pm]),
    ("Isolated Margin", &[Wallet::Isolated]),
    ("USD\u{24c8}-M Futures", &[Wallet::Usdm, Wallet::PmUm]),
    ("COIN-M Futures", &[Wallet::Coinm, Wallet::PmCm]),
    ("Earn", &[Wallet::EarnFlexible, Wallet::EarnLocked]),
    ("Options", &[Wallet::Options]),
];

const LONGEST_NAME: usize = 40;

/// The names of the wallets with something in them. `None` if the answer is not understood.
pub(crate) fn holding(body: &Value) -> Option<Vec<String>> {
    let mut names = Vec::new();
    for row in list(body, None)? {
        let name = text(row, "walletName")?;
        let balance = text(row, "balance")?;
        // Exact: whether it is zero needs no number.
        if balance.bytes().any(|byte| matches!(byte, b'1'..=b'9')) {
            names.push(name.to_string());
        }
    }
    Some(names)
}

/// Whether this program reads what is in the wallet of this name. Earn and margin in portfolio
/// margin need one of the wallets that are listed for them.
pub(crate) fn is_read(name: &str, is_loaded: impl Fn(&Wallet) -> bool) -> bool {
    let known = KNOWN.iter().find(|(known, _)| *known == name);
    known.is_some_and(|(_, wallets)| wallets.iter().any(is_loaded))
}

/// A name that is safe in a log.
pub(crate) fn shown(name: &str) -> &str {
    let is_plain = |letter: char| letter.is_alphanumeric() || " -&".contains(letter);
    let is_known = KNOWN.iter().any(|(known, _)| *known == name);
    if is_known || (name.len() <= LONGEST_NAME && name.chars().all(is_plain)) {
        name
    } else {
        "a wallet whose name is not shown"
    }
}
