use hw_types::KeyId;
use serde_json::json;

use super::*;

// ASSUMED: netAsset is free plus locked less borrowed and interest.
const UNIT: i64 = 100_000_000;

fn get(state: &State, key: KeyId) -> Option<i64> {
    let State::Open(values) = state else {
        panic!("{state:?}");
    };
    values.iter().find(|(k, _)| *k == key).and_then(|(_, v)| *v)
}

fn row(asset: &str, free: &str, net: &str) -> Value {
    json!({"asset": asset, "free": free, "locked": "1", "borrowed": "3", "interest": "0.5",
           "netAsset": net})
}

fn found(listed: &Listed, item: &str) -> State {
    let is_item =
        |row: &&hw_crypto_priv::Row<Holding>| hw_crypto_priv::Holding::item(&row.holding) == item;
    listed.rows.iter().find(is_item).unwrap().state.clone()
}

#[test]
fn cross_margin_has_debts_and_totals_and_is_never_whole() {
    let zero = json!({"asset": "ETH", "free": "0", "locked": "0", "borrowed": "0",
                      "interest": "0", "netAsset": "0"});
    let body = json!({
        "userAssets": [row("BTC", "5", "2.5"), zero, row("BNB", "5", "9")],
        "totalNetAssetOfBtc": "2", "totalLiabilityOfBtc": "0.5",
        "TotalCollateralValueInUSDT": "1000",
    });
    let listed = cross(&body, &|_| 8);
    assert!(!listed.is_whole);
    let btc = found(&listed, "CASH_CROSS_BTC");
    for (key, value) in [
        (KEY_CASH_CURRENT, 6 * UNIT),
        (KEY_CASH_AVAIL, 5 * UNIT),
        (KEY_CASH_BLOCKED, UNIT),
        (KEY_CASH_DEBT, 7 * UNIT / 2),
        (KEY_CASH_EQUITY, 5 * UNIT / 2),
    ] {
        assert_eq!(get(&btc, key), Some(value), "{key}");
    }
    assert_eq!(found(&listed, "CASH_CROSS_ETH"), State::Closed);
    let total = found(&listed, "CASH_TOTAL_CROSS_BTC");
    assert_eq!(get(&total, KEY_CASH_EQUITY), Some(2 * UNIT));
    assert_eq!(get(&total, KEY_CASH_DEBT), Some(UNIT / 2));
    let dollars = found(&listed, "CASH_TOTAL_CROSS_USDT");
    assert_eq!(get(&dollars, KEY_CASH_COLLATERAL), Some(1_000 * UNIT));
    // Only the coin whose amounts do not add up is noted, without them.
    assert_eq!(
        listed.notes,
        ["CASH_CROSS_BNB: the net amount is not free, locked and debt"]
    );
}

#[test]
fn isolated_margin_names_the_pair_and_the_coin() {
    let body = json!({"assets": [{
        "symbol": "BTCUSDT", "marginLevel": "3",
        "baseAsset": row("BTC", "5", "2.5"), "quoteAsset": {"asset": "USDT", "free": "x"},
    }]});
    let listed = isolated(&body, &|_| 8);
    assert!(!listed.is_whole);
    let btc = found(&listed, "CASH_ISO_BTCUSDT_BTC");
    assert_eq!(get(&btc, KEY_CASH_DEBT), Some(7 * UNIT / 2));
    assert_eq!(found(&listed, "CASH_ISO_BTCUSDT_USDT"), State::Unclear);
    assert!(isolated(&json!({}), &|_| 8).rows.is_empty());
}
