//! The settings file of a program.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};

use hw_crypto::Network;
use serde::Deserialize;
use thiserror::Error;

use crate::number::PLACES;
use crate::text::line_of;

/// What is fixed for an exchange, as constants in its adapter.
#[derive(Debug, Clone, Copy)]
pub struct Exchange {
    /// In small letters, such as `okx`. It is part of the names of environment variables.
    pub name: &'static str,
    /// The start of all account names, such as `OK_`. So two adapters cannot write one path.
    pub account_mark: &'static str,
    /// The names of the exchange's sites. A key works only on the one where it was made.
    pub regions: &'static [&'static str],
    /// Whether each key has a passphrase.
    pub has_passphrase: bool,
    /// Whether the adapter can use Ed25519 keys.
    pub has_ed25519: bool,
}

/// Where the key of a login is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySource {
    /// A file, see [`Credentials`](crate::Credentials).
    File(PathBuf),
    /// Environment variables. Only for a program with one login.
    Environment,
}

/// One key, and so one account.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Login {
    /// Only for the log.
    pub name: String,
    /// One of [`Exchange::regions`].
    pub region: &'static str,
    /// Where the key is.
    pub key: KeySource,
    /// The ring to `hw-core`. Each login needs one of its own, because a load speaks for the
    /// whole ring.
    pub shm_path: PathBuf,
    /// The number of the login at `hw-core`.
    pub source_id: NonZeroU16,
}

/// The settings of a program.
///
/// ```toml
/// network  = "mainnet"      # or "testnet" or "demo"
/// accounts = "/etc/highway/okx-accounts.toml"
/// # allow_unbound_key = true  # only a warning if a key is not bound to our addresses
/// # places = { PEPE = 2 }     # fewer decimal places, for coins with very large amounts
///
/// [[login]]
/// name      = "a1"          # only for the log
/// region    = "global"
/// key_file  = "/etc/highway/keys/okx-a1.toml"
/// shm_path  = "/dev/shm/hw-in-okx-priv-a1.ring"
/// source_id = 201
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Settings {
    /// Which of the exchange's networks. It has no default.
    pub network: Network,
    /// The file for [`Directory`](crate::Directory).
    pub accounts: PathBuf,
    /// Whether a key may be valid from every address.
    pub allows_unbound_key: bool,
    /// At least one.
    pub logins: Vec<Login>,
    /// See [`Settings::places`].
    places: BTreeMap<String, u8>,
}

/// Why the settings cannot be used.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SettingsError {
    /// The file is missing or cannot be read.
    #[error("cannot read the settings {}", path.display())]
    Read {
        /// The file.
        path: PathBuf,
        /// What the system reports.
        source: io::Error,
    },
    /// The file is not TOML, or a field is missing, unknown or of the wrong type. The cause is
    /// left out, because the parser quotes the file, and somebody may have put a key there.
    #[error(
        "settings, line {line}: not readable; there are network (\"mainnet\", \"testnet\" or \
         \"demo\"), accounts, allow_unbound_key, places, and in each [[login]] name, region, key_file, \
         shm_path and source_id (1 to 65535)"
    )]
    Syntax {
        /// Where the parser stopped. 1 if it does not say.
        line: usize,
    },
    /// More places than usual would leave less room for the amount.
    #[error("places: {coin} must have 0 to {PLACES}")]
    BadPlaces {
        /// The coin.
        coin: String,
    },
    /// There is no login.
    #[error("the settings have no [[login]]")]
    NoLogin,
    /// The name would be hard to read in a log.
    #[error("[[login]] number {number}: name must have 1 to 32 letters, digits, _ or -")]
    BadName {
        /// Its place in the file, from 1.
        number: usize,
    },
    /// The region is unknown.
    #[error("login {login}: region must be one of {}", known.join(", "))]
    UnknownRegion {
        /// The login.
        login: String,
        /// The regions of the exchange.
        known: &'static [&'static str],
    },
    /// Two logins would disturb each other.
    #[error("login {login}: another login has the same {field}")]
    Repeated {
        /// The later login.
        login: String,
        /// The setting.
        field: &'static str,
    },
    /// The environment has room for one key only.
    #[error("login {login}: key_file is missing; only a single login can use the environment")]
    NoKeyFile {
        /// The login.
        login: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    network: Network,
    accounts: PathBuf,
    #[serde(default)]
    allow_unbound_key: bool,
    #[serde(default)]
    places: BTreeMap<String, u8>,
    #[serde(default)]
    login: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    name: String,
    region: String,
    key_file: Option<PathBuf>,
    shm_path: PathBuf,
    source_id: NonZeroU16,
}

impl Settings {
    /// Read the settings of an adapter for `exchange`.
    ///
    /// # Errors
    /// If the file cannot be read or has any mistake.
    pub fn load(path: &Path, exchange: &Exchange) -> Result<Self, SettingsError> {
        let text = fs::read_to_string(path).map_err(|source| SettingsError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&text, exchange)
    }

    fn parse(text: &str, exchange: &Exchange) -> Result<Self, SettingsError> {
        let file: File = toml::from_str(text).map_err(|e| SettingsError::Syntax {
            line: line_of(text, &e),
        })?;
        if let Some((coin, _)) = file.places.iter().find(|(_, places)| **places > PLACES) {
            let coin = coin.clone();
            return Err(SettingsError::BadPlaces { coin });
        }
        let is_single = file.login.len() == 1;
        let mut logins = Vec::new();
        for (number, entry) in (1..).zip(file.login) {
            if !is_name(&entry.name) {
                return Err(SettingsError::BadName { number });
            }
            logins.push(login(entry, is_single, exchange)?);
        }
        if logins.is_empty() {
            return Err(SettingsError::NoLogin);
        }
        refuse_repeated(&logins, "name", |login| Some(&login.name))?;
        refuse_repeated(&logins, "source_id", |login| Some(login.source_id))?;
        refuse_repeated(&logins, "shm_path", |login| Some(&login.shm_path))?;
        refuse_repeated(&logins, "key_file", |login| match &login.key {
            KeySource::File(path) => Some(path),
            KeySource::Environment => None,
        })?;
        Ok(Self {
            network: file.network,
            accounts: file.accounts,
            allows_unbound_key: file.allow_unbound_key,
            logins,
            places: file.places,
        })
    }

    /// The decimal places of amounts in `coin`. They stay the same while the program runs, so
    /// that a client never joins an amount with the places of another one.
    #[must_use]
    pub fn places(&self, coin: &str) -> u8 {
        self.places.get(coin).copied().unwrap_or(PLACES)
    }
}

fn is_name(name: &str) -> bool {
    let is_allowed = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-';
    (1..=32).contains(&name.len()) && name.bytes().all(is_allowed)
}

fn login(entry: Entry, is_single: bool, exchange: &Exchange) -> Result<Login, SettingsError> {
    let known = exchange.regions;
    let Some(region) = known.iter().find(|region| **region == entry.region) else {
        let login = entry.name;
        return Err(SettingsError::UnknownRegion { login, known });
    };
    let key = match entry.key_file {
        Some(path) => KeySource::File(path),
        None if is_single => KeySource::Environment,
        None => return Err(SettingsError::NoKeyFile { login: entry.name }),
    };
    Ok(Login {
        name: entry.name,
        region,
        key,
        shm_path: entry.shm_path,
        source_id: entry.source_id,
    })
}

fn refuse_repeated<'a, T: Ord>(
    logins: &'a [Login],
    field: &'static str,
    value: impl Fn(&'a Login) -> Option<T>,
) -> Result<(), SettingsError> {
    let mut seen = BTreeSet::new();
    for login in logins {
        if value(login).is_some_and(|value| !seen.insert(value)) {
            let login = login.name.clone();
            return Err(SettingsError::Repeated { login, field });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXCHANGE: Exchange = Exchange {
        name: "invented",
        account_mark: "IV_",
        regions: &["global", "eea"],
        has_passphrase: false,
        has_ed25519: false,
    };

    const HEAD: &str = "network = \"demo\"\naccounts = \"/a.toml\"\n";

    fn entry(name: &str, region: &str, number: u16) -> String {
        format!(
            "[[login]]\nname = \"{name}\"\nregion = \"{region}\"\nkey_file = \"/k{number}\"\n\
             shm_path = \"/s{number}\"\nsource_id = {number}\n"
        )
    }

    fn refused(text: &str) -> String {
        Settings::parse(text, &EXCHANGE).unwrap_err().to_string()
    }

    #[test]
    fn a_file_with_two_logins_is_read() {
        let text = format!(
            "{HEAD}{}{}",
            entry("a1", "eea", 201),
            entry("a2", "global", 202)
        );
        let settings = Settings::parse(&text, &EXCHANGE).unwrap();
        assert_eq!(settings.network, Network::Demo);
        assert!(!settings.allows_unbound_key);
        let [first, second] = &settings.logins[..] else {
            panic!("{settings:?}");
        };
        assert_eq!((first.region, second.region), ("eea", "global"));
        assert_eq!(first.key, KeySource::File("/k201".into()));
        assert_eq!(second.source_id.get(), 202);
    }

    #[test]
    fn a_coin_can_have_fewer_places() {
        let text = format!("{HEAD}places = {{ PEPE = 2 }}\n{}", entry("a1", "eea", 1));
        let settings = Settings::parse(&text, &EXCHANGE).unwrap();
        assert_eq!((settings.places("PEPE"), settings.places("BTC")), (2, 8));
    }

    #[test]
    fn only_a_single_login_can_do_without_a_key_file() {
        let one = entry("a1", "eea", 1).replace("key_file = \"/k1\"\n", "");
        let settings = Settings::parse(&format!("{HEAD}{one}"), &EXCHANGE).unwrap();
        assert_eq!(settings.logins[0].key, KeySource::Environment);
        let two = format!("{HEAD}{one}{}", entry("a2", "eea", 2));
        assert!(refused(&two).starts_with("login a1: key_file is missing"));
    }

    #[test]
    fn mistakes_are_refused() {
        let good = entry("a1", "eea", 1);
        let second = entry("a2", "eea", 2);
        let line = |old: &str, new: &str| format!("{HEAD}{good}{}", second.replace(old, new));
        for (text, expected) in [
            (HEAD.to_string(), "no [[login]]"),
            (line("a2", "a1"), "the same name"),
            (line("/k2", "/k1"), "the same key_file"),
            (line("/s2", "/s1"), "the same shm_path"),
            (line("source_id = 2", "source_id = 1"), "the same source_id"),
            (line("source_id = 2", "source_id = 0"), "line 14"),
            (line("a2", "a 2"), "number 2"),
            (format!("{HEAD}places = {{ PEPE = 9 }}\n{good}"), "PEPE"),
            (line("eea", "moon"), "global, eea"),
            // A network that is spelled wrong must not become the real one.
            (HEAD.replace("demo", "demoo"), "line 1"),
            (HEAD.replace("network", "# network"), "network"),
        ] {
            let refused = refused(&text);
            assert!(refused.contains(expected), "{refused}");
        }
        let with_key = format!("{HEAD}secret = \"HIDDEN\"\n{good}");
        assert!(!refused(&with_key).contains("HIDDEN"));
    }
}
