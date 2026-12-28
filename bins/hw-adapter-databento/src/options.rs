#![forbid(unsafe_code)]

//! What the user asks for.

use std::fmt;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Parser;
use databento::Symbols;
use dbn::SType;

use crate::feed::Choice;
use crate::market::Market;
use crate::plan::Plan;

/// The variable with the key of the API.
const KEY_VARIABLE: &str = "DATABENTO_API_KEY";

/// Length of a key of Databento.
const KEY_LENGTH: usize = 32;

/// Databento takes only so many requests in a second, with 500 symbols each.
const MAX_SYMBOLS: usize = 5_000;

const ALL_SYMBOLS: &str = "ALL_SYMBOLS";

const MAX_DEPTH: usize = 50;

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-databento",
    about = "Isolated Databento market-data adapter: live or from files"
)]
pub(crate) struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-databento.ring")]
    pub(crate) shm_path: PathBuf,
    /// Play a file instead of the live feed: DBN (also compressed with zstd) or JSON lines.
    /// Repeat it for more files, the one with the definitions first.
    #[arg(long)]
    pub(crate) replay: Vec<PathBuf>,
    /// Dataset, such as `GLBX.MDP3`.
    #[arg(long, required_unless_present = "replay")]
    dataset: Option<String>,
    /// Comma-separated schemas. The definitions always come too. With `--replay` those of the
    /// file.
    #[arg(long)]
    schemas: Option<String>,
    /// Comma-separated symbols, or `ALL_SYMBOLS`.
    #[arg(long, required_unless_present = "replay")]
    symbols: Option<String>,
    /// How the symbols are written: `raw_symbol`, `parent`, `continuous` or `instrument_id`.
    #[arg(long, default_value = "raw_symbol")]
    stype_in: String,
    /// Comma-separated patterns such as `ES*`. Of what the symbols bring, only instruments with
    /// such a name are published.
    #[arg(long)]
    select: Option<String>,
    /// The most instruments to publish. Needed if the symbols can bring any number of them.
    #[arg(long)]
    max_instruments: Option<usize>,
    /// Levels on each side of a book, at most 50.
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    /// `HOST:PORT` of the gateway. Without it, the one of the dataset.
    #[arg(long)]
    gateway: Option<String>,
    /// File with the key of the API. Without it, the key is in `DATABENTO_API_KEY`.
    #[arg(long)]
    api_key_file: Option<PathBuf>,
}

/// Published if the user names no schemas.
const DEFAULT_SCHEMAS: &str = "mbp-1,trades";

/// The key of the API, which must not appear in any output.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Key(String);

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Key(..)")
    }
}

impl Key {
    fn new(raw: &str) -> Result<Self> {
        let key = raw.trim();
        if key.len() != KEY_LENGTH || !key.bytes().all(|b| b.is_ascii_graphic()) {
            bail!("the key of the API must have {KEY_LENGTH} letters and digits");
        }
        Ok(Self(key.to_owned()))
    }

    pub(crate) fn expose(&self) -> &str {
        &self.0
    }

    /// `text` without the key.
    pub(crate) fn hide_in(&self, text: &str) -> String {
        text.replace(&self.0, "(the key)")
    }
}

/// What to ask Databento for.
#[derive(Debug, Clone)]
pub(crate) struct Order {
    pub(crate) key: Key,
    pub(crate) gateway: Option<String>,
    pub(crate) symbols: Symbols,
    pub(crate) stype: SType,
}

impl Cli {
    pub(crate) fn order(&self) -> Result<Order> {
        let stype = self
            .stype_in
            .parse::<SType>()
            .ok()
            .with_context(|| format!("Databento has no symbols of type {:?}", self.stype_in))?;
        let symbols = parse_symbols(self.symbols.as_deref().unwrap_or_default())?;
        let is_open =
            symbols == Symbols::All || !matches!(stype, SType::RawSymbol | SType::InstrumentId);
        if is_open && self.max_instruments.is_none() {
            bail!("these symbols can bring any number of instruments; set --max-instruments");
        }
        Ok(Order {
            key: self.key()?,
            gateway: self.gateway.clone(),
            symbols,
            stype,
        })
    }

    fn key(&self) -> Result<Key> {
        let raw = match &self.api_key_file {
            Some(path) => std::fs::read_to_string(path)
                .with_context(|| format!("read the key of the API in {}", path.display()))?,
            None => std::env::var(KEY_VARIABLE)
                .ok()
                .with_context(|| format!("set {KEY_VARIABLE} or --api-key-file"))?,
        };
        Key::new(&raw)
    }

    /// The schemas that the user names.
    pub(crate) fn named_plan(&self) -> Result<Option<Plan>> {
        self.schemas.as_deref().map(Plan::parse).transpose()
    }

    pub(crate) fn plan(&self) -> Result<Plan> {
        Plan::parse(self.schemas.as_deref().unwrap_or(DEFAULT_SCHEMAS))
    }

    /// `of_file` is the dataset that a file names.
    pub(crate) fn market(&self, of_file: Option<&str>, plan: &Plan) -> Result<Market> {
        let dataset = self.dataset.as_deref().or(of_file).unwrap_or_default();
        Market::new(dataset, plan.is_consolidated())
    }

    pub(crate) fn choice(&self) -> Result<Choice> {
        if !(1..=MAX_DEPTH).contains(&self.book_depth) {
            bail!("--book-depth must be between 1 and {MAX_DEPTH}");
        }
        Ok(Choice {
            patterns: list(self.select.as_deref().unwrap_or_default()),
            max: self.max_instruments.unwrap_or(MAX_SYMBOLS),
            depth: self.book_depth,
        })
    }
}

fn list(raw: &str) -> Vec<String> {
    let names = raw.split(',').map(str::trim).filter(|n| !n.is_empty());
    names.map(ToOwned::to_owned).collect()
}

fn parse_symbols(raw: &str) -> Result<Symbols> {
    let symbols = list(raw);
    if symbols.is_empty() {
        bail!("--symbols must contain at least one symbol");
    }
    if symbols.iter().any(|symbol| symbol == ALL_SYMBOLS) {
        return Ok(Symbols::All);
    }
    if symbols.iter().any(|s| s.contains(['|', '\n', '='])) {
        bail!("a symbol must not contain `|` or `=`");
    }
    if symbols.len() > MAX_SYMBOLS {
        bail!("more than {MAX_SYMBOLS} symbols; use ALL_SYMBOLS with --select");
    }
    Ok(Symbols::Symbols(symbols))
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0123456789abcdef0123456789abcdef";

    fn order(name: &str, arguments: &[&str]) -> Result<Order> {
        let file = std::env::temp_dir().join(format!("hw-dbn-{name}-{}", std::process::id()));
        std::fs::write(&file, format!("{KEY}\n")).unwrap();
        let key_file = ["--api-key-file", file.to_str().unwrap()];
        let program = ["adapter", "--dataset", "GLBX.MDP3"];
        let cli = Cli::try_parse_from(program.iter().chain(&key_file).chain(arguments))?;
        let order = cli.order();
        std::fs::remove_file(&file).unwrap();
        order
    }

    #[test]
    fn the_key_comes_from_a_file_and_is_never_shown() {
        let order = order("key", &["--symbols", "ESZ6, NQZ6"]).unwrap();
        assert_eq!(order.key.expose(), KEY);
        assert!(!format!("{order:?}").contains(&KEY[..8]));
        let echo = format!("no access for {KEY}");
        assert_eq!(order.key.hide_in(&echo), "no access for (the key)");
        assert!(Key::new("short").is_err());
        let error = Key::new(&KEY.replace('0', "\u{e9}")).unwrap_err();
        assert!(!format!("{error:?}").contains("123456789"));
    }

    #[test]
    fn symbols_without_an_end_need_a_limit() {
        assert!(order("raw", &["--symbols", "A"]).is_ok());
        for open in [
            &["--symbols", "ALL_SYMBOLS"][..],
            &["--symbols", "ES.FUT", "--stype-in", "parent"],
            &["--symbols", "ES.c.0", "--stype-in", "continuous"],
        ] {
            assert!(order("open", open).is_err(), "{open:?}");
            let limited: Vec<_> = open
                .iter()
                .chain(&["--max-instruments", "9"])
                .copied()
                .collect();
            assert!(order("limited", &limited).is_ok(), "{open:?}");
        }
        for wrong in [
            &["--symbols", ","][..],
            &["--symbols", "A|B"],
            &["--symbols", "A", "--stype-in", "x"],
        ] {
            assert!(order("wrong", wrong).is_err(), "{wrong:?}");
        }
    }
}
