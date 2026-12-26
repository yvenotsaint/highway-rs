//! The ASTS instrument definition (`IDF`).

use hw_fast::DecodedFastMsg;
use hw_types::{InstrumentClass, SourceId};

use crate::fields::{decimal_places, text, whole, Decimal, MAX_DECIMALS};

/// `InstrAttribType` of the price precision.
const ATTRIBUTE_PRICE_PRECISION: i64 = 27;

/// Most decimal places of a size.
const MAX_SIZE_DECIMALS: u8 = 8;

/// One definition covers every board that the instrument is listed on.
pub(super) struct Definition<'a> {
    pub(super) symbol: &'a str,
    pub(super) class: InstrumentClass,
    pub(super) price_step: Option<Decimal>,
    /// `None` if the message does not say how precise the prices are.
    pub(super) decimals: Option<u8>,
    pub(super) listings: Vec<Listing<'a>>,
}

/// An instrument on one board.
pub(super) struct Listing<'a> {
    pub(super) board: &'a str,
    pub(super) lot_size: Option<i64>,
    /// `LotDivider`: orders can be for this part of a lot. 1 if only whole lots are traded.
    pub(super) lot_divider: Option<i64>,
    pub(super) status: Option<i64>,
}

impl<'a> Definition<'a> {
    pub(super) fn parse(msg: &'a DecodedFastMsg, source: SourceId) -> Option<Self> {
        let price_step = msg.get_decimal("MinPriceIncrement");
        Some(Self {
            symbol: text(msg, "Symbol")?,
            class: class(msg, source),
            price_step,
            decimals: decimals(msg, price_step),
            listings: listings(msg),
        })
    }
}

impl Listing<'_> {
    /// Decimal places of the sizes, which are in lots: as many as the smallest part of a lot has.
    pub(super) fn size_decimals(&self) -> u8 {
        let divider = self.lot_divider.unwrap_or(1).max(1);
        (0..MAX_SIZE_DECIMALS)
            .find(|&places| hw_types::pow10(places).checked_rem(divider) == Some(0))
            .unwrap_or(MAX_SIZE_DECIMALS)
    }
}

fn class(msg: &DecodedFastMsg, source: SourceId) -> InstrumentClass {
    let is_bond_type = |s: &str| s.contains("BOND") || s == "CORP" || s == "GO";
    if source == SourceId::FastAstsCurr {
        InstrumentClass::Fx
    } else if text(msg, "SecurityType").is_some_and(is_bond_type)
        || text(msg, "CFICode").is_some_and(|cfi| cfi.starts_with('D'))
    {
        InstrumentClass::Bond
    } else {
        InstrumentClass::Equity
    }
}

fn decimals(msg: &DecodedFastMsg, price_step: Option<Decimal>) -> Option<u8> {
    // The templates have no field for it. The price step has as many decimals as the prices.
    let stated = msg
        .get_uint("PricePrecision")
        .or_else(|| price_step.map(|(_, exponent)| u64::from(decimal_places(exponent))))
        .or_else(|| precision_attribute(msg))?;
    Some(u8::try_from(stated).map_or(MAX_DECIMALS, |d| d.min(MAX_DECIMALS)))
}

fn precision_attribute(msg: &DecodedFastMsg) -> Option<u64> {
    let attributes = msg.get_sequence("GroupInstrAttrib")?;
    let precision = attributes
        .iter()
        .find(|a| a.get_int("InstrAttribType") == Some(ATTRIBUTE_PRICE_PRECISION))?;
    text(precision, "InstrAttribValue")?.parse().ok()
}

/// The boards are in `TradingSessionRulesGrp`, inside `MarketSegmentGrp`, which has the lot size.
fn listings(msg: &DecodedFastMsg) -> Vec<Listing<'_>> {
    let mut listings = Vec::new();
    for segment in msg.get_sequence("MarketSegmentGrp").unwrap_or_default() {
        let sessions = segment.get_sequence("TradingSessionRulesGrp");
        listings.extend(sessions.unwrap_or_default().iter().filter_map(|session| {
            Some(Listing {
                board: text(session, "TradingSessionID")?,
                lot_size: whole(segment, "RoundLot"),
                lot_divider: segment.get_int("LotDivider"),
                status: session.get_int("SecurityTradingStatus"),
            })
        }));
    }
    if listings.is_empty() {
        listings.extend(text(msg, "TradingSessionID").map(|board| Listing {
            board,
            lot_size: whole(msg, "RoundLot"),
            lot_divider: msg.get_int("LotDivider"),
            status: None,
        }));
    }
    listings
}
