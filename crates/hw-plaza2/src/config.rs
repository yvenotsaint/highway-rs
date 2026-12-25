//! The parts of the config file that both programs share.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::Deserialize;

/// The access key of the library, if it needs one. An environment variable, so that it does
/// not have to be in the config file.
pub const KEY_VARIABLE: &str = "HW_CGATE_KEY";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CgateConfig {
    /// Path of the CGate library.
    pub library: PathBuf,
    /// Settings of the library's environment, usually `ini=<file>`.
    pub environment: String,
    /// Settings of the connection to the router program. The `app_name` in it must be used by
    /// no other program.
    pub connection: String,
    #[serde(default = "default_retry_min_ms")]
    pub retry_min_ms: u64,
    #[serde(default = "default_retry_max_ms")]
    pub retry_max_ms: u64,
}

/// Where a stream comes from.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamConfig {
    /// Name of the stream at the exchange.
    pub name: String,
    /// The scheme file that came with the library.
    pub scheme_file: PathBuf,
    /// The section of the file.
    #[serde(default = "default_scheme_section")]
    pub scheme_section: String,
}

fn default_retry_min_ms() -> u64 {
    1000
}

fn default_retry_max_ms() -> u64 {
    60_000
}

fn default_scheme_section() -> String {
    "CustReplScheme".into()
}

impl CgateConfig {
    /// The environment settings with the key added.
    #[must_use]
    pub fn environment_settings(&self) -> String {
        match std::env::var(KEY_VARIABLE) {
            Ok(key) if !key.is_empty() => format!("{};key={key}", self.environment),
            _ => self.environment.clone(),
        }
    }

    pub(crate) fn retry_min(&self) -> Duration {
        Duration::from_millis(self.retry_min_ms.max(1))
    }

    pub(crate) fn retry_max(&self) -> Duration {
        Duration::from_millis(self.retry_max_ms).max(self.retry_min())
    }
}

impl StreamConfig {
    pub(crate) fn settings(&self) -> String {
        let file = self.scheme_file.display();
        format!(
            "p2repl://{};scheme=|FILE|{file}|{}",
            self.name, self.scheme_section
        )
    }
}

/// Read a TOML config file.
///
/// # Errors
///
/// If it cannot be read or does not have the expected content.
pub fn load<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let text = std::fs::read_to_string(path);
    let text = text.with_context(|| format!("cannot read the config {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("invalid config {}", path.display()))
}
