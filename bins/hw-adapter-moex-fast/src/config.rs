//! The command line and the config file.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_ring::ShmSpscProducer;
use hw_types::SourceId;
use serde::Deserialize;

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::channels::FeedEndpoint;
use crate::mapper::Mapper;
use crate::spectra::SpectraFastMapper;

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-moex-fast",
    about = "Isolated MOEX FAST multicast adapter for highway-rs (ASTS and SPECTRA)"
)]
pub(crate) struct Cli {
    /// Market segment: `asts-fond`, `asts-curr`, or `spectra-forts`.
    #[arg(long)]
    pub(crate) market: String,
    /// Path to the TOML config (multicast lines, interface, path of the template XML).
    #[arg(long)]
    pub(crate) config: PathBuf,
    /// Override the ASTS book mode of the config: `obr` (aggregated) or `olr` (order log).
    #[arg(long)]
    pub(crate) book_mode: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FastAdapterConfig {
    /// The ring that `hw-core` has created for this adapter.
    pub(crate) shm_path: PathBuf,
    /// The FAST templates of the market, as MOEX publishes them.
    pub(crate) template_xml: PathBuf,
    #[serde(default = "default_book_mode")]
    pub(crate) book_mode: String,
    /// Price levels per side that the book feed carries (`FO-BOOK-20`: 20), at most 50. A larger
    /// number brings back prices that are gone when `hw-core` restarts. For a feed without a
    /// limit, use the `book_depth` of `hw-core`.
    #[serde(default = "default_book_depth")]
    pub(crate) book_depth: usize,
    /// All instruments are stale once a channel has sent nothing for this long. SPECTRA sends a
    /// heartbeat after 30 seconds without data. ASTS does not say how often.
    #[serde(default = "default_silence")]
    pub(crate) silence_timeout_sec: u32,
    #[serde(default)]
    pub(crate) feeds: Vec<FeedEndpoint>,
}

fn default_book_mode() -> String {
    "obr".into()
}

fn default_book_depth() -> usize {
    hw_lvc::DEFAULT_BOOK_DEPTH
}

/// Two heartbeats of SPECTRA and some time to spare.
fn default_silence() -> u32 {
    75
}

impl FastAdapterConfig {
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read config {}", path.display()))?;
        let config: Self = toml::from_str(&raw)?;
        if !(1..=hw_lvc::MAX_BOOK_DEPTH).contains(&config.book_depth) {
            bail!("book_depth must be 1 to {}", hw_lvc::MAX_BOOK_DEPTH);
        }
        if config.silence_timeout_sec == 0 {
            bail!("silence_timeout_sec must be 1 or more");
        }
        Ok(config)
    }
}

impl Cli {
    fn book_mode(&self, config: &FastAdapterConfig) -> AstsBookMode {
        AstsBookMode::parse(self.book_mode.as_deref().unwrap_or(&config.book_mode))
    }

    pub(crate) fn mapper(
        &self,
        config: &FastAdapterConfig,
        ring: ShmSpscProducer,
    ) -> Result<Mapper> {
        let mode = self.book_mode(config);
        let depth = config.book_depth;
        let source = match self.market.trim().to_ascii_lowercase().as_str() {
            "asts-fond" => SourceId::FastAstsFond,
            "asts-curr" => SourceId::FastAstsCurr,
            "spectra-forts" => {
                let mapper = SpectraFastMapper::new(ring).with_book_depth(depth);
                return Ok(Mapper::Spectra(mapper));
            }
            other => {
                bail!("unknown --market `{other}` (use asts-fond | asts-curr | spectra-forts)")
            }
        };
        let mapper = AstsFastMapper::new(source, mode, ring).with_book_depth(depth);
        Ok(Mapper::Asts(mapper))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fault in an earlier version: `--book-mode obr` did not override `olr`.
    #[test]
    fn the_command_line_overrides_the_book_mode() {
        let mode = |option: &[&str], in_config: &str| {
            let args = ["adapter", "--market", "asts-fond", "--config", "x.toml"];
            let cli = Cli::try_parse_from(args.iter().chain(option)).unwrap();
            let config = format!("shm_path = 'x'\ntemplate_xml = 'x'\n{in_config}");
            cli.book_mode(&toml::from_str(&config).unwrap())
        };
        let (olr, obr) = ("book_mode = 'olr'", "book_mode = 'obr'");
        assert_eq!(mode(&["--book-mode", "obr"], olr), AstsBookMode::Obr);
        assert_eq!(mode(&["--book-mode", "olr"], obr), AstsBookMode::Olr);
        assert_eq!(mode(&[], olr), AstsBookMode::Olr);
        assert_eq!(mode(&[], obr), AstsBookMode::Obr);
        assert_eq!(mode(&[], ""), AstsBookMode::Obr);
    }
}
