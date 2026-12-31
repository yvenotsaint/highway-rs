//! Invented users, each with one board of the market that is hidden.

use std::fmt::Write;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};

use crate::mix::{account, BOARDS};

const FILE: &str = "access.toml";

/// Before and after the change of the access file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rules {
    First,
    Second,
}

/// This many users.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Users(pub(crate) usize);

/// The token of a user. It protects nothing but simulated data.
pub(crate) fn token(user: usize) -> String {
    format!("load-user-{user}")
}

/// The board that `user` may not see.
pub(crate) fn hidden_board(user: usize, rules: Rules) -> usize {
    let shift = match rules {
        Rules::First => 0,
        Rules::Second => 1,
    };
    user.wrapping_add(shift) % BOARDS
}

/// The user whose account `user` may see. The change swaps those of two neighbours.
fn owner(user: usize, rules: Rules) -> usize {
    match rules {
        Rules::First => user,
        Rules::Second => user ^ 1,
    }
}

/// Whether `user` may see `path`.
pub(crate) fn may_see(user: usize, rules: Rules, path: &str) -> bool {
    if path.starts_with("PRIV") {
        return path.starts_with(&account(owner(user, rules)));
    }
    let hidden = format!("SIM.B{}.", hidden_board(user, rules));
    path.starts_with("SIM.") && !path.starts_with(&hidden)
}

impl Users {
    /// The user of a client, if there are users. Several clients can have the same one.
    pub(crate) fn of_client(self, client: usize) -> Option<usize> {
        client.checked_rem(self.0)
    }

    fn file(self, rules: Rules) -> Result<String> {
        let mut text = String::from("version = 1\ndefault = \"hide\"\n");
        let hash = |token: &str| hw_access::sha256_hex(token.as_bytes());
        for board in 0..BOARDS {
            write!(
                text,
                "\n[[group]]\nname = \"without-{board}\"\nshow = [\"*\"]\nhide = [\"SIM.B{board}.*\"]\n"
            )?;
        }
        let gateway = hash("gateway");
        write!(
            text,
            "\n[[user]]\nname = \"gateway\"\ntoken_sha256 = [\"{gateway}\"]\nshow = [\"*\"]\n"
        )?;
        for user in 0..self.0 {
            let (hash, board) = (hash(&token(user)), hidden_board(user, rules));
            let account = account(owner(user, rules));
            write!(
                text,
                "\n[[user]]\nname = \"user-{user}\"\ntoken_sha256 = [\"{hash}\"]\ngroups = [\"without-{board}\"]\nshow = [\"{account}*\"]\n"
            )?;
        }
        Ok(text)
    }

    /// Write the access file in one step, so that nobody reads half of it.
    pub(crate) fn write(self, dir: &Path, rules: Rules) -> Result<()> {
        let (path, new) = (dir.join(FILE), dir.join("access.new"));
        fs::write(&new, self.file(rules)?)
            .and_then(|()| fs::rename(&new, &path))
            .with_context(|| format!("write {}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_access::{AccessPolicy, TokenHash};

    #[test]
    fn the_file_allows_exactly_what_the_test_expects() {
        for rules in [Rules::First, Rules::Second] {
            let policy = AccessPolicy::from_text(&Users(12).file(rules).unwrap()).unwrap();
            let gateway = policy.login(&TokenHash::of("gateway")).unwrap();
            assert!(gateway.view.shows_all_market_data());
            for user in 0..12 {
                let view = policy.login(&TokenHash::of(&token(user))).unwrap().view;
                let hidden = (0..BOARDS).filter(|board| {
                    let path = format!("SIM.B{board}.S00001");
                    assert_eq!(view.shows(&path), may_see(user, rules, &path), "{path}");
                    !view.shows(&path)
                });
                assert_eq!(hidden.count(), 1);
                let accounts = (0..12).filter(|&owner| {
                    let path = format!("{}POS_0", account(owner));
                    assert_eq!(view.shows(&path), may_see(user, rules, &path), "{path}");
                    view.shows(&path)
                });
                assert_eq!(accounts.count(), 1);
            }
        }
        assert_eq!(Users(0).of_client(3), None);
        assert_eq!(Users(2).of_client(3), Some(1));
    }
}
