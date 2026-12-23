//! One instrument's fields from a snapshot.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_types::keys::{
    KEY_BID, KEY_CLOSEPRICE, KEY_DECIMALS, KEY_LAST, KEY_LCLOSEPRICE, KEY_MARK_PRICE, KEY_OFFER,
    KEY_QTY_DECIMALS, KEY_SETTLEPRICE, KEY_SETTLEPRICE_CLR, KEY_SRC_STATUS, KEY_THEORPRICE,
    KEY_TRADE_SESSION_DATE, KEY_UPDATETIME,
};
use hw_types::{pow10, InstrumentId, KeyId, Seq, SourceStatus};

#[derive(Debug, Clone)]
pub struct SnapshotRow {
    pub inst: InstrumentId,
    pub path: String,
    pub seq: Seq,
    pub fields: HashMap<KeyId, i64, RandomState>,
}

impl SnapshotRow {
    #[inline]
    pub fn get(&self, key: KeyId) -> Option<i64> {
        self.fields.get(&key).copied()
    }

    #[inline]
    pub fn decimals(&self) -> u8 {
        self.decimals_from(KEY_DECIMALS, 2)
    }

    #[inline]
    pub fn qty_decimals(&self) -> u8 {
        self.decimals_from(KEY_QTY_DECIMALS, 0)
    }

    fn decimals_from(&self, key: KeyId, default: i64) -> u8 {
        let decimals = self.get(key).unwrap_or(default).clamp(0, 12);
        u8::try_from(decimals).unwrap_or(0)
    }

    /// Format a fixed-point `Qty` mantissa as a decimal string using `QTY_DECIMALS`.
    pub fn format_qty(&self, mantissa: i64) -> String {
        format_fixed(mantissa, self.qty_decimals())
    }

    #[inline]
    pub fn status(&self) -> SourceStatus {
        self.get(KEY_SRC_STATUS)
            .map_or(SourceStatus::Online, |value| {
                // The code is the lowest byte.
                let [code, ..] = value.to_le_bytes();
                SourceStatus::from_u8(code)
            })
    }

    #[inline]
    pub fn update_time_ns(&self) -> u64 {
        self.get(KEY_UPDATETIME)
            .and_then(|ns| u64::try_from(ns).ok())
            .unwrap_or(0)
    }

    #[inline]
    pub fn trade_session_date(&self) -> Option<u32> {
        self.positive(KEY_TRADE_SESSION_DATE)
            .and_then(|date| u32::try_from(date).ok())
    }

    /// Format a fixed-point `Px` mantissa as a decimal string using `DECIMALS`.
    pub fn format_px(&self, mantissa: i64) -> String {
        format_fixed(mantissa, self.decimals())
    }

    /// Select authoritative EOD closing mark `(mark_type, mantissa)`.
    /// Priority: `CLOSEPRICE` -> `LCLOSEPRICE` -> `SETTLEPRICE` -> `SETTLEPRICE_CLR`
    /// -> `THEORPRICE` -> `LAST` -> `MID(BID, OFFER)`.
    pub fn select_eod_mark(&self) -> Option<(&'static str, i64)> {
        self.first_positive(&[
            ("CLOSEPRICE", KEY_CLOSEPRICE),
            ("LCLOSEPRICE", KEY_LCLOSEPRICE),
            ("SETTLEPRICE", KEY_SETTLEPRICE),
            ("SETTLEPRICE_CLR", KEY_SETTLEPRICE_CLR),
            ("THEORPRICE", KEY_THEORPRICE),
            ("LAST", KEY_LAST),
        ])
        .or_else(|| self.bbo_mid())
    }

    /// Select live intraday mark `(mark_type, mantissa)`.
    /// Priority: `MARK_PRICE` -> `THEORPRICE` -> `BBO_MID` -> `LAST` -> `SETTLEPRICE` -> `CLOSEPRICE`.
    pub fn select_intraday_mark(&self) -> Option<(&'static str, i64)> {
        self.first_positive(&[
            ("MARK_PRICE", KEY_MARK_PRICE),
            ("THEORETICAL", KEY_THEORPRICE),
        ])
        .or_else(|| self.bbo_mid())
        .or_else(|| {
            self.first_positive(&[
                ("LAST", KEY_LAST),
                ("SETTLEPRICE", KEY_SETTLEPRICE),
                ("CLOSEPRICE", KEY_CLOSEPRICE),
            ])
        })
    }

    fn positive(&self, key: KeyId) -> Option<i64> {
        self.get(key).filter(|&value| value > 0)
    }

    fn first_positive(&self, keys: &[(&'static str, KeyId)]) -> Option<(&'static str, i64)> {
        keys.iter()
            .find_map(|&(label, key)| Some((label, self.positive(key)?)))
    }

    /// The middle of the best bid and offer, unless they are crossed.
    fn bbo_mid(&self) -> Option<(&'static str, i64)> {
        let (bid, ask) = (self.positive(KEY_BID)?, self.positive(KEY_OFFER)?);
        (bid <= ask).then(|| ("BBO_MID", bid.midpoint(ask)))
    }
}

fn format_fixed(mantissa: i64, decimals: u8) -> String {
    if decimals == 0 {
        return mantissa.to_string();
    }
    let sign = if mantissa < 0 { "-" } else { "" };
    let scale = pow10(decimals).unsigned_abs();
    let abs = mantissa.unsigned_abs();
    // A power of ten is never zero.
    let whole = abs.checked_div(scale).unwrap_or(abs);
    let frac = abs.checked_rem(scale).unwrap_or(0);
    format!(
        "{sign}{whole}.{frac:0width$}",
        width = usize::from(decimals)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eod_and_intraday_mark_selection_respects_priority() {
        let mut fields = HashMap::with_hasher(RandomState::new());
        fields.insert(KEY_DECIMALS, 2);
        fields.insert(KEY_BID, 27720);
        fields.insert(KEY_OFFER, 27730);
        fields.insert(KEY_LAST, 27722);
        fields.insert(KEY_CLOSEPRICE, 27725);
        let row = SnapshotRow {
            inst: 1,
            path: "MOEX.TQBR.SBER".into(),
            seq: 10,
            fields,
        };
        assert_eq!(row.select_eod_mark(), Some(("CLOSEPRICE", 27725)));
        assert_eq!(row.format_px(27725), "277.25");
        assert_eq!(row.select_intraday_mark(), Some(("BBO_MID", 27725)));
    }

    fn row(fields: &[(KeyId, i64)]) -> SnapshotRow {
        SnapshotRow {
            inst: 1,
            path: "MOEX.TQBR.SBER".into(),
            seq: 1,
            fields: fields.iter().copied().collect(),
        }
    }

    #[test]
    fn mid_price_does_not_overflow() {
        let mid = |bid, ask| row(&[(KEY_BID, bid), (KEY_OFFER, ask)]).select_eod_mark();
        assert_eq!(mid(i64::MAX - 2, i64::MAX), Some(("BBO_MID", i64::MAX - 1)));
        assert_eq!(mid(3, 4), Some(("BBO_MID", 3)));
        for (bid, ask) in [(4, 3), (0, 3), (-5, 3)] {
            assert_eq!(mid(bid, ask), None, "{bid} {ask}");
        }
    }

    #[test]
    fn formats_extreme_values() {
        for (decimals, mantissa, text) in [
            (2, -5, "-0.05"),
            (0, -5, "-5"),
            (-3, 7, "7"),
            (99, 1, "0.000000000001"),
            (2, i64::MIN, "-92233720368547758.08"),
        ] {
            let row = row(&[(KEY_DECIMALS, decimals), (KEY_QTY_DECIMALS, decimals)]);
            assert_eq!(row.format_px(mantissa), text);
            assert_eq!(row.format_qty(mantissa), text);
        }
    }

    #[test]
    fn out_of_range_fields_are_absent() {
        let row = row(&[(KEY_TRADE_SESSION_DATE, 1 << 32), (KEY_UPDATETIME, -1)]);
        assert_eq!(row.trade_session_date(), None);
        assert_eq!(row.update_time_ns(), 0);
    }
}
