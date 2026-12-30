//! The overview of all wallets. It repeats other answers, so nothing of it is published: it only
//! finds money where this program does not look.

use serde_json::Value;

use super::{list, text};
use crate::session::Wallet;

/// The names, as far as they are known, and the wallets that read them. Without any: known,
/// and never read.
// ASSUMED: no document lists the names; only `Spot` is shown. Funding becomes the Stocks
// Account, and P2P gets a wallet of its own.
const KNOWN: [(&str, &[Wallet]); 14] = [
    ("Spot", &[Wallet::Spot]),
    ("Funding", &[Wallet::Fund]),
    ("Stocks Account", &[Wallet::Fund]),
    ("P2P", &[Wallet::P2p]),
    ("P2P Funds", &[Wallet::P2p]),
    ("P2P Wallet", &[Wallet::P2p]),
    ("Cross Margin", &[Wallet::Cross, Wallet::Pm]),
    ("Isolated Margin", &[Wallet::Isolated]),
    ("USD\u{24c8}-M Futures", &[Wallet::Usdm, Wallet::PmUm]),
    ("COIN-M Futures", &[Wallet::Coinm, Wallet::PmCm]),
    ("Earn", &[Wallet::EarnFlexible, Wallet::EarnLocked]),
    ("Options", &[Wallet::Options]),
    ("Trading Bots", &[]),
    ("Copy Trading", &[]),
];

/// Without regard to case and spaces.
fn known(name: &str) -> Option<&'static (&'static str, &'static [Wallet])> {
    let plain = |text: &str| -> String {
        let letters = text.chars().filter(|letter| !letter.is_whitespace());
        letters.flat_map(char::to_lowercase).collect()
    };
    let wanted = plain(name);
    KNOWN.iter().find(|(known, _)| plain(known) == wanted)
}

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
    known(name).is_some_and(|(_, wallets)| wallets.iter().any(is_loaded))
}

/// What the log says about money under a name that is not read.
pub(crate) fn line(name: &str) -> String {
    if let Some((known, _)) = known(name) {
        return format!("{known} has money that is not read");
    }
    let is_plain = |letter: char| letter.is_alphanumeric() || " -&".contains(letter);
    let shown = if name.len() <= LONGEST_NAME && name.chars().all(is_plain) {
        name
    } else {
        "(not shown)"
    };
    format!("the wallet name {shown} is unknown; it has something in it that may not be read")
}
