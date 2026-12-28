#![forbid(unsafe_code)]

//! The paths of the instruments of a dataset.

use anyhow::{bail, Result};
use dbn::{Publisher, Venue};
use hw_crypto::sanitize_symbol;
use hw_types::{InstrumentClass, SourceId};
use xxhash_rust::xxh3::xxh3_64;

/// First parts of the datasets of US stocks.
const US_STOCKS: [&str; 18] = [
    "XNAS", "XNYS", "XASE", "ARCX", "XBOS", "XPSX", "XCIS", "XCHI", "BATS", "BATY", "EDGA", "EDGX",
    "MEMX", "EPRL", "IEXG", "OCEA", "DBEQ", "EQUS",
];

/// Datasets whose trades come from many venues, while their best prices are those of all venues
/// together. All of it belongs to one instrument.
const MERGED: [&str; 3] = ["OPRA.PILLAR", "XNAS.BASIC", "XNAS.NLS"];

/// Venues that only report trades. They have no best prices of their own.
const TRADES_ONLY: [Venue; 5] = [
    Venue::Xoff,
    Venue::Finn,
    Venue::Finc,
    Venue::Finy,
    Venue::Xadf,
];

/// Letters in the symbol of a path.
const MAX_SYMBOL: usize = 32;

/// The part of a path that belongs to one venue. `None` is the dataset as a whole.
pub(crate) type VenueId = Option<u16>;

/// The names of one dataset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Market {
    pub(crate) dataset: String,
    /// First part of the dataset.
    code: String,
    /// First part of the path.
    exchange: String,
    pub(crate) source: SourceId,
    is_stocks: bool,
    is_merged: bool,
}

impl Market {
    /// `consolidated` says that the best prices are those of all venues together.
    pub(crate) fn new(dataset: &str, consolidated: bool) -> Result<Self> {
        let dataset = dataset.trim().to_ascii_uppercase();
        let is_word = |word: &str| word.bytes().all(|b| b.is_ascii_alphanumeric());
        let code = match dataset.split_once('.') {
            Some((code, feed))
                if (2..=8).contains(&code.len())
                    && is_word(code)
                    && !feed.is_empty()
                    && is_word(feed) =>
            {
                code.to_owned()
            }
            _ => bail!("{dataset:?} is not a dataset such as GLBX.MDP3"),
        };
        let is_stocks = US_STOCKS.contains(&code.as_str());
        let (exchange, source) = match code.as_str() {
            "GLBX" => ("CME", SourceId::DatabentoGlbx),
            "OPRA" => ("US", SourceId::DatabentoOpra),
            _ if is_stocks => ("US", SourceId::DatabentoEq),
            other => (other, SourceId::DatabentoOther),
        };
        Ok(Self {
            exchange: exchange.to_owned(),
            source,
            is_stocks,
            is_merged: consolidated || MERGED.contains(&dataset.as_str()),
            code,
            dataset,
        })
    }

    /// Whether `publisher` speaks for the dataset as a whole.
    pub(crate) fn is_whole(&self, publisher: u16) -> bool {
        let Ok(publisher) = Publisher::try_from(publisher) else {
            return false;
        };
        let venue = publisher.venue();
        matches!(venue, Venue::Cta | Venue::Utp) || venue.as_str() == self.code
    }

    /// Whose instrument a record of `publisher` belongs to. Best prices of two venues never
    /// share one.
    pub(crate) fn venue(&self, publisher: u16) -> VenueId {
        if self.is_merged {
            return None;
        }
        // The feed of one stock exchange shows only a part of the market.
        let is_one_exchange = self.is_stocks && !matches!(self.code.as_str(), "EQUS" | "DBEQ");
        let is_whole = self.is_whole(publisher) && !is_one_exchange;
        (!is_whole).then_some(publisher)
    }

    /// Whether best prices can come for the instrument of `venue`.
    pub(crate) fn has_quotes(venue: VenueId) -> bool {
        let known = venue.and_then(|publisher| Publisher::try_from(publisher).ok());
        !known.is_some_and(|publisher| TRADES_ONLY.contains(&publisher.venue()))
    }

    /// Whether the numbers of orders are something else in this dataset.
    pub(crate) fn has_order_counts(&self) -> bool {
        self.dataset != "EQUS.SIP"
    }

    pub(crate) fn is_cme(&self) -> bool {
        self.code == "GLBX"
    }

    pub(crate) fn is_stocks(&self) -> bool {
        self.is_stocks
    }

    /// `EXCHANGE.BOARD.SYMBOL`, or `EXCHANGE.BOARD_VENUE.SYMBOL` for one venue.
    pub(crate) fn path(&self, board: &str, venue: VenueId, symbol: &str) -> String {
        let exchange = &self.exchange;
        let Some(publisher) = venue else {
            return format!("{exchange}.{board}.{symbol}");
        };
        match Publisher::try_from(publisher) {
            Ok(known) => format!("{exchange}.{board}_{}.{symbol}", known.venue()),
            Err(_) => format!("{exchange}.{board}_{publisher:X}.{symbol}"),
        }
    }

    /// The symbol of the path. Names that `hw-core` cannot spell get a hash, so that two of them
    /// never share a path. Those of CME stay as they always were.
    pub(crate) fn symbol(&self, raw: &str) -> String {
        let raw = raw.trim();
        let spelled = if self.is_stocks {
            // The space in `BRK B` separates the class of the share.
            raw.replace(' ', "_")
        } else {
            raw.to_owned()
        };
        let symbol = sanitize_symbol(&spelled);
        let is_kept = |c: char| {
            c.is_ascii_digit()
                || c.is_ascii_uppercase()
                || matches!(c, '_' | '-' | '/' | ':' | '.' | ' ' | '!')
        };
        let is_cut = spelled.chars().filter(|c| !matches!(c, ' ' | '!')).count() > MAX_SYMBOL;
        if is_cut || !(self.is_cme() || spelled.chars().all(is_kept)) {
            return hashed(raw);
        }
        symbol
    }
}

/// The symbol with a hash of the whole name at its end.
pub(crate) fn hashed(raw: &str) -> String {
    let hash = format!("{:016X}", xxh3_64(raw.trim().as_bytes()));
    let hash: String = hash.chars().take(8).collect();
    let mut symbol = sanitize_symbol(raw);
    symbol.truncate(MAX_SYMBOL.saturating_sub(hash.len()).saturating_sub(1));
    format!("{symbol}_{hash}")
}

/// Second part of the path, and the class, for Databento's letter for the kind of instrument.
pub(crate) fn board(class: char) -> (&'static str, InstrumentClass) {
    match class {
        'F' => ("FUT", InstrumentClass::Future),
        'C' | 'P' => ("OPT", InstrumentClass::Option),
        'S' | 'T' | 'M' => ("SPREAD", InstrumentClass::Unknown),
        'K' => ("EQ", InstrumentClass::Equity),
        'B' => ("BOND", InstrumentClass::Bond),
        'X' => ("FX", InstrumentClass::Fx),
        'Y' => ("SPOT", InstrumentClass::Spot),
        'I' => ("IDX", InstrumentClass::Unknown),
        _ => ("OTHER", InstrumentClass::Unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::InstrumentPath;

    fn path(dataset: &str, publisher: Publisher, class: char, raw: &str) -> String {
        let market = Market::new(dataset, false).unwrap();
        let venue = market.venue(u16::from(publisher));
        let path = market.path(board(class).0, venue, &market.symbol(raw));
        assert!(InstrumentPath::parse(&path).is_ok(), "{path}");
        path
    }

    #[test]
    fn every_dataset_has_clear_paths() {
        use Publisher as P;
        for (dataset, publisher, class, raw, expected) in [
            ("GLBX.MDP3", P::GlbxMdp3Glbx, 'F', "ESZ6", "CME.FUT.ESZ6"),
            (
                "GLBX.MDP3",
                P::GlbxMdp3Glbx,
                'C',
                "ESZ6 C5000",
                "CME.OPT.ESZ6C5000",
            ),
            (
                "GLBX.MDP3",
                P::GlbxMdp3Glbx,
                'S',
                "ESZ6-ESH7",
                "CME.SPREAD.ESZ6-ESH7",
            ),
            ("XNAS.ITCH", P::XnasItchXnas, 'K', "AAA", "US.EQ_XNAS.AAA"),
            ("EQUS.MINI", P::EqusMiniEqus, 'K', "BB B", "US.EQ.BB_B"),
            ("EQUS.SIP", P::EqusSipIexg, 'K', "AAA", "US.EQ_IEXG.AAA"),
            ("EQUS.SIP", P::EqusSipCta, 'K', "AAA", "US.EQ.AAA"),
            ("DBEQ.BASIC", P::DbeqBasicXchi, 'K', "AAA", "US.EQ_XCHI.AAA"),
            ("XNAS.BASIC", P::XnasBasicFinn, 'K', "AAA", "US.EQ.AAA"),
            (
                "OPRA.PILLAR",
                P::OpraPillarXcbo,
                'P',
                "AAA   310117P00086000",
                "US.OPT.AAA310117P00086000",
            ),
            (
                "IFEU.IMPACT",
                P::IfeuImpactIfeu,
                'F',
                "ZZZ FMZ0031!",
                "IFEU.FUT.ZZZFMZ0031",
            ),
            (
                "IFEU.IMPACT",
                P::IfeuImpactXoff,
                'F',
                "ZZZ FMZ0031!",
                "IFEU.FUT_XOFF.ZZZFMZ0031",
            ),
            (
                "XCBF.PITCH",
                P::XcbfPitchXcbf,
                'F',
                "ZX/J6",
                "XCBF.FUT.ZX_J6",
            ),
        ] {
            assert_eq!(path(dataset, publisher, class, raw), expected);
        }
    }

    #[test]
    fn a_dataset_that_is_not_known_yet_works_by_its_code() {
        let market = Market::new("xnew.feed", false).unwrap();
        assert_eq!(market.source, SourceId::DatabentoOther);
        assert_eq!(market.path("EQ", None, "A"), "XNEW.EQ.A");
        assert_eq!(market.venue(60_000), Some(60_000));
        assert_eq!(market.path("EQ", Some(60_000), "A"), "XNEW.EQ_EA60.A");
        for name in ["", "GLBX", "GLBX.", ".MDP3", "A.B", "X/Y.Z", "GLBX.MDP3.X"] {
            assert!(Market::new(name, false).is_err(), "{name}");
        }
    }

    #[test]
    fn names_that_look_alike_stay_apart() {
        let stocks = Market::new("XNYS.PILLAR", false).unwrap();
        let symbols: Vec<_> = ["AB", "AB+", "AB=", "ABp", "ABP", "A B"]
            .map(|raw| stocks.symbol(raw))
            .into();
        for (i, symbol) in symbols.iter().enumerate() {
            assert!(!symbols[..i].contains(symbol), "{symbols:?}");
            assert!(symbol.len() <= MAX_SYMBOL);
        }
        let ice = Market::new("IFEU.IMPACT", false).unwrap();
        let long = "ZZZ FMZ0031_OMCA00000870020625240";
        let (a, b) = (
            ice.symbol(&format!("{long}12")),
            ice.symbol(&format!("{long}13")),
        );
        assert_ne!(a, b);
        assert_eq!((a.len(), b.len()), (MAX_SYMBOL, MAX_SYMBOL));
    }

    #[test]
    fn best_prices_of_all_venues_are_one_instrument() {
        let nbbo = Market::new("EQUS.SIP", true).unwrap();
        assert_eq!(nbbo.venue(u16::from(Publisher::EqusSipIexg)), None);
        assert!(Market::has_quotes(None));
        assert!(!Market::has_quotes(Some(u16::from(Publisher::EqusSipFinn))));
    }
}
