#![forbid(unsafe_code)]

//! The `[session]` part of the configuration: how to reach the exchange.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use hw_mtesrl::ConnectParams;
use serde::de::DeserializeOwned;
use serde::Deserialize;

/// Parameters that have a setting of their own, or that must not be changed: the texts of
/// refused logins are recognised in English only.
const RESERVED: [&str; 3] = ["USERID", "PASSWORD", "LANGUAGE"];
/// The library's own log would hold account data, so it stays off unless asked for.
const LOGGING: (&str, &str) = ("LOGGING", "0,0");

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConfig {
    /// Absolute path of the exchange's client library.
    pub library: PathBuf,
    pub user: String,
    /// Name of the environment variable that holds the password.
    #[serde(default)]
    pub password_env: Option<String>,
    /// File that holds the password.
    #[serde(default)]
    pub password_file: Option<PathBuf>,
    /// All other connection parameters, as the exchange's guide names them.
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    /// Time between two refreshes.
    #[serde(default = "default_refresh_ms")]
    pub refresh_ms: u64,
    /// The wait after the first failure. It doubles with every further one.
    #[serde(default = "default_reconnect_min_ms")]
    pub reconnect_min_ms: u64,
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_ms: u64,
    /// A table with an unreadable value is loaded again at once. If that does not help, this is
    /// the wait before the next attempt. It doubles with every further one, up to an hour.
    #[serde(default = "default_reload_min_ms")]
    pub reload_min_ms: u64,
}

fn default_refresh_ms() -> u64 {
    1000
}

fn default_reconnect_min_ms() -> u64 {
    1000
}

fn default_reconnect_max_ms() -> u64 {
    60_000
}

fn default_reload_min_ms() -> u64 {
    60_000
}

impl SessionConfig {
    /// Check the settings and add the password.
    pub fn connect_params(&self) -> Result<ConnectParams> {
        self.connect_params_with(&self.password()?)
    }

    /// Check the settings and log in with this password instead of the configured one.
    pub fn connect_params_with(&self, password: &str) -> Result<ConnectParams> {
        ensure!(self.refresh_ms > 0, "refresh_ms must not be 0");
        ensure!(self.reconnect_min_ms > 0, "reconnect_min_ms must not be 0");
        ensure!(self.reload_min_ms > 0, "reload_min_ms must not be 0");
        for name in self.params.keys() {
            let reserved = RESERVED.iter().any(|r| r.eq_ignore_ascii_case(name));
            ensure!(!reserved, "{name} must not be in [session.params]");
        }
        let mut pairs = vec![
            ("USERID", self.user.as_str()),
            ("PASSWORD", password),
            ("LANGUAGE", "English"),
        ];
        if !self.params.keys().any(|name| is_logging(name)) {
            pairs.push(LOGGING);
        }
        pairs.extend(self.params.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        Ok(ConnectParams::new(pairs)?)
    }

    /// Keep the library's own log off, whatever the settings say. It would hold a password that
    /// is sent in a transaction.
    pub fn forbid_logging(&mut self) {
        self.params.retain(|name, _| !is_logging(name));
    }

    /// The configured password.
    pub fn password(&self) -> Result<String> {
        let password = match (&self.password_env, &self.password_file) {
            (Some(name), None) => {
                std::env::var(name).with_context(|| format!("environment variable {name}"))?
            }
            (None, Some(path)) => read_password(path)?,
            _ => bail!("set either password_env or password_file"),
        };
        ensure!(!password.is_empty(), "the password is empty");
        Ok(password)
    }

    #[must_use]
    pub fn refresh_interval(&self) -> Duration {
        Duration::from_millis(self.refresh_ms)
    }
}

fn is_logging(name: &str) -> bool {
    name.eq_ignore_ascii_case(LOGGING.0)
}

/// Read a file that holds only a password. A line break at the end does not count.
pub fn read_password(path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("password file {}", path.display()))?;
    Ok(text.trim_end_matches(['\r', '\n']).to_string())
}

/// Read a TOML file.
pub fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(extra: &str) -> SessionConfig {
        let text = format!("library = '/opt/example/lib.so'\nuser = 'DEMO'\n{extra}");
        toml::from_str(&text).unwrap()
    }

    #[test]
    fn a_password_comes_from_exactly_one_place() {
        let file = std::env::temp_dir().join(format!("hw-asts-config-{}", std::process::id()));
        std::fs::write(&file, "example\n").unwrap();
        let from_file = format!("password_file = '{}'", file.display());
        assert_eq!(parse(&from_file).password().unwrap(), "example");
        assert!(parse(&from_file).connect_params().is_ok());
        std::fs::write(&file, "\n").unwrap();
        for bad in ["", "password_env = 'HW_NO_SUCH_VARIABLE'", &from_file] {
            assert!(parse(bad).connect_params().is_err(), "{bad}");
        }
        std::fs::remove_file(file).unwrap();
        let both = "password_env = 'PATH'\npassword_file = '/dev/null'";
        assert!(parse(both).connect_params().is_err());
    }

    #[test]
    fn unusable_settings_are_refused() {
        let env = "password_env = 'PATH'\n";
        assert!(parse(env).connect_params().is_ok());
        for bad in [
            "refresh_ms = 0",
            "reconnect_min_ms = 0",
            "reload_min_ms = 0",
            "params = { password = 'x' }",
            "params = { LANGUAGE = 'Russian' }",
        ] {
            assert!(
                parse(&format!("{env}{bad}")).connect_params().is_err(),
                "{bad}"
            );
        }
        assert!(toml::from_str::<SessionConfig>("library = '/x'\nuser = 'D'\nhots = 1").is_err());
    }
}
