#![forbid(unsafe_code)]

//! Canonical MOEX ISS-aligned key dictionary for the SecDef-first KV model.
//!
//! LIVE keys are placed in the lowest slot indices (0..32) so hot fields
//! (`BID`, `OFFER`, `LAST`, `QTY`, `TIME`, `BIDDEPTH`, `OFFERDEPTH`, etc.)
//! fit inside the first cache lines of `KvRecord` and within a single `u128`
//! subscription key mask.

use serde::{Deserialize, Serialize};

/// Dense key identifier and slot index inside `KvRecord<MAX_SLOTS>`.
pub type KeyId = u16;

/// Number of fixed `i64` key slots per `KvRecord` (fits cleanly in a `u128` bitmask).
pub const MAX_SLOTS: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum KeyClass {
    /// Tick-by-tick live fields (conflated per key when throttled/slow).
    Live = 0,
    /// Static/daily reference fields (sent on subscribe and on change, never throttled).
    Ref = 1,
    /// Platform metadata (`UPDATETIME`, `SEQ`, `SRC_STATUS`).
    Meta = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum ValueType {
    /// Fixed-point price mantissa (scale = instrument's `DECIMALS`).
    Px = 0,
    /// Quantity in lots or pieces.
    Qty = 1,
    /// Monetary amount (fixed scale 2, or instrument-defined).
    Amt = 2,
    /// Yield / rate / percentage (fixed scale 4).
    Rate = 3,
    /// Integer count or parameter.
    Int = 4,
    /// YYYYMMDD.
    Date = 5,
    /// HHMMSSmmm (exchange local time, MSK).
    Time = 6,
    /// Nanoseconds since Unix epoch.
    Ts = 7,
    /// Interned string ID (resolved via string dictionary).
    Str = 8,
    /// Compact enum (`u8` stored in `i64`).
    Enum = 9,
}

#[derive(Debug, Clone, Copy)]
pub struct KeyDef {
    pub id: KeyId,
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub class: KeyClass,
    pub value_type: ValueType,
}

// ── Hot LIVE keys (slots 0..31) ──────────────────────────────────────────────
pub const KEY_BID: KeyId = 0;
pub const KEY_OFFER: KeyId = 1;
pub const KEY_LAST: KeyId = 2;
pub const KEY_QTY: KeyId = 3;
pub const KEY_TIME: KeyId = 4;
pub const KEY_BIDDEPTH: KeyId = 5;
pub const KEY_OFFERDEPTH: KeyId = 6;
pub const KEY_BIDDEPTHT: KeyId = 7;
pub const KEY_OFFERDEPTHT: KeyId = 8;
pub const KEY_NUMBIDS: KeyId = 9;
pub const KEY_NUMOFFERS: KeyId = 10;
pub const KEY_OPEN: KeyId = 11;
pub const KEY_HIGH: KeyId = 12;
pub const KEY_LOW: KeyId = 13;
pub const KEY_CHANGE: KeyId = 14;
pub const KEY_NUMTRADES: KeyId = 15;
pub const KEY_VOLTODAY: KeyId = 16;
pub const KEY_VALTODAY: KeyId = 17;
pub const KEY_WAPRICE: KeyId = 18;
pub const KEY_CLOSEPRICE: KeyId = 19;
pub const KEY_LCLOSEPRICE: KeyId = 20;
pub const KEY_LCURRENTPRICE: KeyId = 21;
pub const KEY_MARKETPRICE: KeyId = 22;
pub const KEY_MARKETPRICETODAY: KeyId = 23;
pub const KEY_YIELD: KeyId = 24;
pub const KEY_DURATION: KeyId = 25;
pub const KEY_SETTLEPRICE: KeyId = 26;
pub const KEY_OPENPOSITION: KeyId = 27;
pub const KEY_VOLAT: KeyId = 28;
pub const KEY_THEORPRICE: KeyId = 29;
pub const KEY_SWAPRATE: KeyId = 30;
pub const KEY_TRADINGSTATUS: KeyId = 31;

// ── META keys (slots 32..39) ─────────────────────────────────────────────────
pub const KEY_UPDATETIME: KeyId = 32;
pub const KEY_SEQ: KeyId = 33;
pub const KEY_SRC_STATUS: KeyId = 34;
pub const KEY_TRADE_SESSION_DATE: KeyId = 35;
pub const KEY_TRADINGSESSION: KeyId = 36;
pub const KEY_CONTRIB_VERSION: KeyId = 37;
pub const KEY_CONTRIB_ASOF: KeyId = 38;
pub const KEY_CONTRIB_VALUE: KeyId = 39;

// ── REF keys (slots 40..79) ──────────────────────────────────────────────────
pub const KEY_SECID: KeyId = 40;
pub const KEY_BOARDID: KeyId = 41;
pub const KEY_SHORTNAME: KeyId = 42;
pub const KEY_SECNAME: KeyId = 43;
pub const KEY_ISIN: KeyId = 44;
pub const KEY_CURRENCYID: KeyId = 45;
pub const KEY_DECIMALS: KeyId = 46;
pub const KEY_MINSTEP: KeyId = 47;
pub const KEY_LOTSIZE: KeyId = 48;
pub const KEY_PREVPRICE: KeyId = 49;
pub const KEY_PREVLEGALCLOSEPRICE: KeyId = 50;
pub const KEY_PREVWAPRICE: KeyId = 51;
pub const KEY_FACEVALUE: KeyId = 52;
pub const KEY_FACEUNIT: KeyId = 53;
pub const KEY_MATDATE: KeyId = 54;
pub const KEY_COUPONVALUE: KeyId = 55;
pub const KEY_COUPONPERCENT: KeyId = 56;
pub const KEY_COUPONPERIOD: KeyId = 57;
pub const KEY_NEXTCOUPON: KeyId = 58;
pub const KEY_ACCRUEDINT: KeyId = 59;
pub const KEY_STEPPRICE: KeyId = 60;
pub const KEY_INITIALMARGIN: KeyId = 61;
pub const KEY_HIGHLIMIT: KeyId = 62;
pub const KEY_LOWLIMIT: KeyId = 63;
pub const KEY_PREVSETTLEPRICE: KeyId = 64;
pub const KEY_SETTLEPRICE_CLR: KeyId = 65;
pub const KEY_LASTTRADEDATE: KeyId = 66;
pub const KEY_OPTIONTYPE: KeyId = 67;
pub const KEY_STRIKE: KeyId = 68;
pub const KEY_UNDERLYINGASSET: KeyId = 69;
pub const KEY_ASSETCODE: KeyId = 70;
pub const KEY_STATUS: KeyId = 71;

// ── Private-data keys (slots 72..82, Phase 4) ────────────────────────────────
pub const KEY_POS_OPEN: KeyId = 72;
pub const KEY_POS_CURRENT: KeyId = 73;
pub const KEY_POS_PLANNED: KeyId = 74;
pub const KEY_POS_AVG_PRICE: KeyId = 75;
pub const KEY_POS_VM: KeyId = 76;
pub const KEY_CASH_OPEN: KeyId = 77;
pub const KEY_CASH_CURRENT: KeyId = 78;
pub const KEY_CASH_BLOCKED: KeyId = 79;
pub const KEY_CASH_AVAIL: KeyId = 80;
pub const KEY_LIMIT_VALUE: KeyId = 81;
pub const KEY_LIMIT_USED: KeyId = 82;
// ── Private cash & asset obligation keys (slots 83..90) ──────────────────────
pub const KEY_CASH_OBLIG_BUY: KeyId = 83;
pub const KEY_CASH_OBLIG_SELL: KeyId = 84;
pub const KEY_CASH_NET_OBLIG: KeyId = 85;
pub const KEY_CASH_COLLATERAL: KeyId = 86;
pub const KEY_POS_OBLIG_BUY: KeyId = 87;
pub const KEY_POS_OBLIG_SELL: KeyId = 88;
pub const KEY_POS_NET_OBLIG: KeyId = 89;
pub const KEY_POS_BLOCKED: KeyId = 90;

// ── Crypto, Derivatives & Options Greeks keys (slots 91..114) ────────────────
pub const KEY_MARK_PRICE: KeyId = 91;
pub const KEY_INDEX_PRICE: KeyId = 92;
pub const KEY_FUNDING_RATE: KeyId = 93;
pub const KEY_NEXT_FUNDING_TS: KeyId = 94;
pub const KEY_PREDICTED_FUNDING: KeyId = 95;
pub const KEY_QTY_DECIMALS: KeyId = 96;
pub const KEY_AMT_DECIMALS: KeyId = 97;
pub const KEY_DELTA: KeyId = 98;
pub const KEY_GAMMA: KeyId = 99;
pub const KEY_VEGA: KeyId = 100;
pub const KEY_THETA: KeyId = 101;
pub const KEY_MARK_IV: KeyId = 102;
pub const KEY_BID_IV: KeyId = 103;
pub const KEY_ASK_IV: KeyId = 104;
pub const KEY_UNDERLYING_PX: KeyId = 105;
pub const KEY_POS_LIQ_PRICE: KeyId = 106;
pub const KEY_POS_LEVERAGE: KeyId = 107;
pub const KEY_POS_IM: KeyId = 108;
pub const KEY_POS_MM: KeyId = 109;
pub const KEY_CASH_EQUITY: KeyId = 110;
pub const KEY_PORTFOLIO_DELTA: KeyId = 111;
pub const KEY_PORTFOLIO_GAMMA: KeyId = 112;
pub const KEY_PORTFOLIO_VEGA: KeyId = 113;
pub const KEY_PORTFOLIO_THETA: KeyId = 114;
// ── Later additions (slots 115..) ────────────────────────────────────────────
/// Units that one lot is divided into where an exchange trades parts of a lot.
pub const KEY_LOTDIVIDER: KeyId = 115;
/// Statistics of the last 24 hours, for markets without a trading day. Unlike `OPEN`, `HIGH`,
/// `LOW` and `VOLTODAY` they never start over: a high can fall when it is older than a day.
/// The price 24 hours ago, or that of the first trade since.
pub const KEY_OPEN24H: KeyId = 116;
pub const KEY_HIGH24H: KeyId = 117;
pub const KEY_LOW24H: KeyId = 118;
/// In the unit of the trades and of the order book.
pub const KEY_VOL24H: KeyId = 119;
/// In the currency of the price.
pub const KEY_VAL24H: KeyId = 120;
/// The day on which the amounts of `PRIV.*.*.DUE_*` are due, as `YYYYMMDD`.
pub const KEY_DUE_DATE: KeyId = 121;
/// In `PRIV.*.*.ACCOUNT` the holdings that are up to date, in `PRIV.OPS.*.FEED` the codes of the
/// exchange that the accounts file lacks.
pub const KEY_COUNT: KeyId = 122;
/// Odd while the holdings of an account are changing, see [`crate::account`].
pub const KEY_UPDATE_NO: KeyId = 123;
/// When the adapter last loaded everything.
pub const KEY_LOADED_AT: KeyId = 124;
/// Everything that is owed in `PRIV.*.*.CASH_*`, with interest, and never negative. It stands
/// beside `CASH_CURRENT` and must not be subtracted from it: whether a loan is part of the balance
/// depends on the exchange and on the kind of debt.
pub const KEY_CASH_DEBT: KeyId = 125;

/// Static canonical key dictionary.
pub static KEY_DICT: &[KeyDef] = &[
    // LIVE (0..31)
    KeyDef { id: KEY_BID, name: "BID", aliases: &["BEST_BID"], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_OFFER, name: "OFFER", aliases: &["ASK", "BEST_ASK"], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_LAST, name: "LAST", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_QTY, name: "QTY", aliases: &["QUANTITY"], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_TIME, name: "TIME", aliases: &[], class: KeyClass::Live, value_type: ValueType::Time },
    KeyDef { id: KEY_BIDDEPTH, name: "BIDDEPTH", aliases: &["BID_SZ"], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_OFFERDEPTH, name: "OFFERDEPTH", aliases: &["ASK_SZ"], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_BIDDEPTHT, name: "BIDDEPTHT", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_OFFERDEPTHT, name: "OFFERDEPTHT", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_NUMBIDS, name: "NUMBIDS", aliases: &[], class: KeyClass::Live, value_type: ValueType::Int },
    KeyDef { id: KEY_NUMOFFERS, name: "NUMOFFERS", aliases: &[], class: KeyClass::Live, value_type: ValueType::Int },
    KeyDef { id: KEY_OPEN, name: "OPEN", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_HIGH, name: "HIGH", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_LOW, name: "LOW", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_CHANGE, name: "CHANGE", aliases: &["LASTCHANGE"], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_NUMTRADES, name: "NUMTRADES", aliases: &[], class: KeyClass::Live, value_type: ValueType::Int },
    KeyDef { id: KEY_VOLTODAY, name: "VOLTODAY", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_VALTODAY, name: "VALTODAY", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_WAPRICE, name: "WAPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_CLOSEPRICE, name: "CLOSEPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_LCLOSEPRICE, name: "LCLOSEPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_LCURRENTPRICE, name: "LCURRENTPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_MARKETPRICE, name: "MARKETPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_MARKETPRICETODAY, name: "MARKETPRICETODAY", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_YIELD, name: "YIELD", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_DURATION, name: "DURATION", aliases: &[], class: KeyClass::Live, value_type: ValueType::Int },
    KeyDef { id: KEY_SETTLEPRICE, name: "SETTLEPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_OPENPOSITION, name: "OPENPOSITION", aliases: &["OI"], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_VOLAT, name: "VOLAT", aliases: &["IV"], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_THEORPRICE, name: "THEORPRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_SWAPRATE, name: "SWAPRATE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_TRADINGSTATUS, name: "TRADINGSTATUS", aliases: &[], class: KeyClass::Live, value_type: ValueType::Enum },
    // META (32..39)
    KeyDef { id: KEY_UPDATETIME, name: "UPDATETIME", aliases: &[], class: KeyClass::Meta, value_type: ValueType::Ts },
    KeyDef { id: KEY_SEQ, name: "SEQ", aliases: &[], class: KeyClass::Meta, value_type: ValueType::Int },
    KeyDef { id: KEY_SRC_STATUS, name: "SRC_STATUS", aliases: &[], class: KeyClass::Meta, value_type: ValueType::Enum },
    KeyDef { id: KEY_TRADE_SESSION_DATE, name: "TRADE_SESSION_DATE", aliases: &["TRADEDATE"], class: KeyClass::Meta, value_type: ValueType::Date },
    KeyDef { id: KEY_TRADINGSESSION, name: "TRADINGSESSION", aliases: &[], class: KeyClass::Meta, value_type: ValueType::Enum },
    KeyDef { id: KEY_CONTRIB_VERSION, name: "VERSION", aliases: &[], class: KeyClass::Meta, value_type: ValueType::Int },
    KeyDef { id: KEY_CONTRIB_ASOF, name: "ASOF", aliases: &[], class: KeyClass::Meta, value_type: ValueType::Ts },
    KeyDef { id: KEY_CONTRIB_VALUE, name: "VALUE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    // REF (40..71)
    KeyDef { id: KEY_SECID, name: "SECID", aliases: &["SECCODE"], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_BOARDID, name: "BOARDID", aliases: &["SECBOARD"], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_SHORTNAME, name: "SHORTNAME", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_SECNAME, name: "SECNAME", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_ISIN, name: "ISIN", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_CURRENCYID, name: "CURRENCYID", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_DECIMALS, name: "DECIMALS", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Int },
    KeyDef { id: KEY_MINSTEP, name: "MINSTEP", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_LOTSIZE, name: "LOTSIZE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Int },
    KeyDef { id: KEY_PREVPRICE, name: "PREVPRICE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_PREVLEGALCLOSEPRICE, name: "PREVLEGALCLOSEPRICE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_PREVWAPRICE, name: "PREVWAPRICE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_FACEVALUE, name: "FACEVALUE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Amt },
    KeyDef { id: KEY_FACEUNIT, name: "FACEUNIT", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_MATDATE, name: "MATDATE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Date },
    KeyDef { id: KEY_COUPONVALUE, name: "COUPONVALUE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Amt },
    KeyDef { id: KEY_COUPONPERCENT, name: "COUPONPERCENT", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Rate },
    KeyDef { id: KEY_COUPONPERIOD, name: "COUPONPERIOD", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Int },
    KeyDef { id: KEY_NEXTCOUPON, name: "NEXTCOUPON", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Date },
    KeyDef { id: KEY_ACCRUEDINT, name: "ACCRUEDINT", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Amt },
    KeyDef { id: KEY_STEPPRICE, name: "STEPPRICE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Amt },
    KeyDef { id: KEY_INITIALMARGIN, name: "INITIALMARGIN", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Amt },
    KeyDef { id: KEY_HIGHLIMIT, name: "HIGHLIMIT", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_LOWLIMIT, name: "LOWLIMIT", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_PREVSETTLEPRICE, name: "PREVSETTLEPRICE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_SETTLEPRICE_CLR, name: "SETTLEPRICE_CLR", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_LASTTRADEDATE, name: "LASTTRADEDATE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Date },
    KeyDef { id: KEY_OPTIONTYPE, name: "OPTIONTYPE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Enum },
    KeyDef { id: KEY_STRIKE, name: "STRIKE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Px },
    KeyDef { id: KEY_UNDERLYINGASSET, name: "UNDERLYINGASSET", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_ASSETCODE, name: "ASSETCODE", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Str },
    KeyDef { id: KEY_STATUS, name: "STATUS", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Enum },
    // Private-data keys (72..82)
    KeyDef { id: KEY_POS_OPEN, name: "POS_OPEN", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_POS_CURRENT, name: "POS_CURRENT", aliases: &["POS"], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_POS_PLANNED, name: "POS_PLANNED", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_POS_AVG_PRICE, name: "POS_AVG_PRICE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_POS_VM, name: "POS_VM", aliases: &["VARMARGIN"], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_OPEN, name: "CASH_OPEN", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_CURRENT, name: "CASH_CURRENT", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_BLOCKED, name: "CASH_BLOCKED", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_AVAIL, name: "CASH_AVAIL", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_LIMIT_VALUE, name: "LIMIT_VALUE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_LIMIT_USED, name: "LIMIT_USED", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    // Private cash & asset obligation keys (83..90)
    KeyDef { id: KEY_CASH_OBLIG_BUY, name: "CASH_OBLIG_BUY", aliases: &["OBLIG_BUY"], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_OBLIG_SELL, name: "CASH_OBLIG_SELL", aliases: &["OBLIG_SELL"], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_NET_OBLIG, name: "CASH_NET_OBLIG", aliases: &["NET_OBLIG"], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_COLLATERAL, name: "CASH_COLLATERAL", aliases: &["COLLATERAL"], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_POS_OBLIG_BUY, name: "POS_OBLIG_BUY", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_POS_OBLIG_SELL, name: "POS_OBLIG_SELL", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_POS_NET_OBLIG, name: "POS_NET_OBLIG", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_POS_BLOCKED, name: "POS_BLOCKED", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    // Crypto, Derivatives & Options Greeks keys (91..114)
    KeyDef { id: KEY_MARK_PRICE, name: "MARK_PRICE", aliases: &["MARK"], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_INDEX_PRICE, name: "INDEX_PRICE", aliases: &["INDEX", "ORACLE_PX"], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_FUNDING_RATE, name: "FUNDING_RATE", aliases: &["FUNDING"], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_NEXT_FUNDING_TS, name: "NEXT_FUNDING_TS", aliases: &[], class: KeyClass::Live, value_type: ValueType::Ts },
    KeyDef { id: KEY_PREDICTED_FUNDING, name: "PREDICTED_FUNDING", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_QTY_DECIMALS, name: "QTY_DECIMALS", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Int },
    KeyDef { id: KEY_AMT_DECIMALS, name: "AMT_DECIMALS", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Int },
    KeyDef { id: KEY_DELTA, name: "DELTA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_GAMMA, name: "GAMMA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_VEGA, name: "VEGA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_THETA, name: "THETA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_MARK_IV, name: "MARK_IV", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_BID_IV, name: "BID_IV", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_ASK_IV, name: "ASK_IV", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_UNDERLYING_PX, name: "UNDERLYING_PX", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_POS_LIQ_PRICE, name: "POS_LIQ_PRICE", aliases: &["LIQ_PRICE"], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_POS_LEVERAGE, name: "POS_LEVERAGE", aliases: &["LEVERAGE"], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_POS_IM, name: "POS_IM", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_POS_MM, name: "POS_MM", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_CASH_EQUITY, name: "CASH_EQUITY", aliases: &["EQUITY"], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_PORTFOLIO_DELTA, name: "PORTFOLIO_DELTA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_PORTFOLIO_GAMMA, name: "PORTFOLIO_GAMMA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_PORTFOLIO_VEGA, name: "PORTFOLIO_VEGA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    KeyDef { id: KEY_PORTFOLIO_THETA, name: "PORTFOLIO_THETA", aliases: &[], class: KeyClass::Live, value_type: ValueType::Rate },
    // Later additions (115..)
    KeyDef { id: KEY_LOTDIVIDER, name: "LOTDIVIDER", aliases: &[], class: KeyClass::Ref, value_type: ValueType::Int },
    KeyDef { id: KEY_OPEN24H, name: "OPEN24H", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_HIGH24H, name: "HIGH24H", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_LOW24H, name: "LOW24H", aliases: &[], class: KeyClass::Live, value_type: ValueType::Px },
    KeyDef { id: KEY_VOL24H, name: "VOL24H", aliases: &[], class: KeyClass::Live, value_type: ValueType::Qty },
    KeyDef { id: KEY_VAL24H, name: "VAL24H", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
    KeyDef { id: KEY_DUE_DATE, name: "DUE_DATE", aliases: &[], class: KeyClass::Live, value_type: ValueType::Date },
    KeyDef { id: KEY_COUNT, name: "COUNT", aliases: &[], class: KeyClass::Live, value_type: ValueType::Int },
    KeyDef { id: KEY_UPDATE_NO, name: "UPDATE_NO", aliases: &[], class: KeyClass::Live, value_type: ValueType::Int },
    KeyDef { id: KEY_LOADED_AT, name: "LOADED_AT", aliases: &[], class: KeyClass::Live, value_type: ValueType::Ts },
    KeyDef { id: KEY_CASH_DEBT, name: "CASH_DEBT", aliases: &[], class: KeyClass::Live, value_type: ValueType::Amt },
];

/// Look up a canonical `KeyId` by name or alias (case-insensitive).
pub fn lookup_key(name: &str) -> Option<KeyId> {
    let needle = name.trim();
    for def in KEY_DICT {
        if def.name.eq_ignore_ascii_case(needle) {
            return Some(def.id);
        }
        for alias in def.aliases {
            if alias.eq_ignore_ascii_case(needle) {
                return Some(def.id);
            }
        }
    }
    None
}

/// Look up key metadata by `KeyId`.
#[inline]
pub fn key_def(id: KeyId) -> Option<&'static KeyDef> {
    KEY_DICT.get(usize::from(id)).filter(|d| d.id == id)
}

/// Precomputed bitmask for all keys in a given `KeyClass`.
pub fn class_mask(class: KeyClass) -> u128 {
    let mut mask = 0u128;
    for def in KEY_DICT {
        if def.class == class && usize::from(def.id) < MAX_SLOTS {
            mask |= 1u128 << def.id;
        }
    }
    mask
}

/// Precomputed bitmask for all defined keys (`*`).
pub fn all_keys_mask() -> u128 {
    let mut mask = 0u128;
    for def in KEY_DICT {
        if usize::from(def.id) < MAX_SLOTS {
            mask |= 1u128 << def.id;
        }
    }
    mask
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dictionary_ids_are_contiguous_and_aliases_resolve() {
        for (i, def) in KEY_DICT.iter().enumerate() {
            assert_eq!(def.id as usize, i, "key {} has non-contiguous id", def.name);
        }
        assert_eq!(lookup_key("bid"), Some(KEY_BID));
        assert_eq!(lookup_key("ASK"), Some(KEY_OFFER));
        assert_eq!(lookup_key("best_bid"), Some(KEY_BID));
        assert_eq!(lookup_key("OI"), Some(KEY_OPENPOSITION));
        assert_eq!(lookup_key("cash_debt"), Some(KEY_CASH_DEBT));
        assert_eq!(lookup_key("UNKNOWN_KEY"), None);
    }
}
