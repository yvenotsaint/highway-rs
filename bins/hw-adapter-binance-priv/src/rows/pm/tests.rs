use hw_crypto_priv::Holding as _;
use hw_types::keys::{
    KEY_LIMIT_USED, KEY_LIMIT_VALUE, KEY_MARK_PRICE, KEY_POS_AVG_PRICE, KEY_POS_CURRENT,
    KEY_POS_LEVERAGE, KEY_POS_LIQ_PRICE, KEY_POS_VM,
};
use hw_types::KeyId;

use super::*;

// ASSUMED: all forms of portfolio margin answers here: the field names, the signs of sizes,
// that the margins list the same positions as the risk answer, and that COIN-M writes
// `unRealizedProfit` as USD-M does.
const UNIT: i64 = 100_000_000;
const ONE_WAY: Modes = Modes {
    hedge: false,
    multi_assets: false,
};

fn get(state: &State, key: KeyId) -> Option<i64> {
    let State::Open(values) = state else {
        panic!("{state:?}");
    };
    values.iter().find(|(k, _)| *k == key).and_then(|(_, v)| *v)
}

fn found(listed: &Listed, item: &str) -> State {
    let is_item = |row: &&hw_crypto_priv::Row<Holding>| row.holding.item() == item;
    listed.rows.iter().find(is_item).unwrap().state.clone()
}

fn risk(symbol: &str, amount: &str) -> Value {
    json!({
        "symbol": symbol, "positionSide": "BOTH", "positionAmt": amount, "entryPrice": "100",
        "unRealizedProfit": "2", "markPrice": "101", "liquidationPrice": "50", "leverage": "10",
        "maxNotionalValue": "5000", "notional": "-303",
    })
}

fn um_margin(symbol: &str, amount: &str) -> Value {
    json!({"symbol": symbol, "positionSide": "BOTH", "positionAmt": amount,
           "initialMargin": "30", "maintMargin": "3"})
}

fn contracts() -> Value {
    json!({"symbols": [{"symbol": "ETHUSDT", "marginAsset": "USDT"},
                       {"symbol": "BTCUSDT", "marginAsset": "USDT"}]})
}

fn um(risk: &Value, margins: Option<&Value>) -> Vec<Listed> {
    let info = contracts();
    let answers = Um {
        risk,
        margins,
        info: &info,
        modes: ONE_WAY,
    };
    answers.read(&|_| 8)
}

#[test]
fn coins_and_totals_have_every_field() {
    let balance = json!([
        {"asset": "USDT", "totalWalletBalance": "120", "crossMarginFree": "90",
         "crossMarginLocked": "10", "crossMarginBorrowed": "4", "crossMarginInterest": "1",
         "umWalletBalance": "20", "umUnrealizedPNL": "7"},
        {"asset": "ETH", "totalWalletBalance": "0", "crossMarginFree": "0",
         "crossMarginLocked": "0", "crossMarginBorrowed": "0", "crossMarginInterest": "0"},
        {"asset": "BNB", "totalWalletBalance": "x"},
    ]);
    let account = json!({"actualEquity": "1000", "accountEquity": "950",
                         "totalAvailableBalance": "", "accountInitialMargin": "100",
                         "accountMaintMargin": "10"});
    let listed = coins(&account, &balance, &|_| 8);
    assert_eq!(listed.unproven, Unproven::All);
    // Nothing says that these are all.
    assert!(!listed.is_whole);
    let usdt = found(&listed, "CASH_PM_USDT");
    for (key, value) in [
        (KEY_CASH_CURRENT, 120 * UNIT),
        (KEY_CASH_AVAIL, 90 * UNIT),
        (KEY_CASH_BLOCKED, 10 * UNIT),
        (KEY_CASH_DEBT, 5 * UNIT),
    ] {
        assert_eq!(get(&usdt, key), Some(value), "{key}");
    }
    assert_eq!(found(&listed, "CASH_PM_ETH"), State::Closed);
    assert_eq!(found(&listed, "CASH_PM_BNB"), State::Unclear);
    let total = found(&listed, "CASH_TOTAL_PM_USD");
    assert_eq!(get(&total, KEY_CASH_EQUITY), Some(1_000 * UNIT));
    assert_eq!(get(&total, KEY_CASH_COLLATERAL), Some(950 * UNIT));
    assert_eq!(get(&total, KEY_CASH_AVAIL), None);
    assert_eq!(get(&total, KEY_POS_IM), Some(100 * UNIT));
    assert_eq!(get(&total, KEY_POS_MM), Some(10 * UNIT));
}

#[test]
fn a_usd_m_position_is_made_of_both_answers() {
    let margins = json!({"positions": [um_margin("ETHUSDT", "-3"), um_margin("BTCUSDT", "1")]});
    let all = um(&json!([risk("ETHUSDT", "-3")]), Some(&margins));
    let held = found(&all[0], "POS_ETHUSDT");
    for (key, value) in [
        (KEY_POS_CURRENT, -3 * UNIT),
        (KEY_POS_AVG_PRICE, 100 * UNIT),
        (KEY_POS_VM, 2 * UNIT),
        (KEY_MARK_PRICE, 101 * UNIT),
        (KEY_POS_LIQ_PRICE, 50 * UNIT),
        (KEY_POS_IM, 30 * UNIT),
        (KEY_POS_MM, 3 * UNIT),
        (KEY_POS_LEVERAGE, 10),
    ] {
        assert_eq!(get(&held, key), Some(value), "{key}");
    }
    // Only the margins know this one, so nothing is known about it.
    assert_eq!(found(&all[0], "POS_BTCUSDT"), State::Unclear);
    let limit = found(&all[1], "LIMIT_POS_ETHUSDT");
    assert_eq!(get(&limit, KEY_LIMIT_VALUE), Some(5_000 * UNIT));
    assert_eq!(get(&limit, KEY_LIMIT_USED), Some(303 * UNIT));
    assert!(all[0].is_whole);
}

#[test]
fn without_the_margins_nothing_counts_as_closed() {
    let all = um(&json!([risk("ETHUSDT", "-3")]), None);
    assert!(all.iter().all(|listed| !listed.is_whole));
    let held = found(&all[0], "POS_ETHUSDT");
    assert_eq!(get(&held, KEY_POS_CURRENT), Some(-3 * UNIT));
    assert_eq!(get(&held, KEY_POS_IM), None);
    // A position without its row of margins is stale.
    let empty = json!({"positions": []});
    let all = um(&json!([risk("ETHUSDT", "-3")]), Some(&empty));
    assert_eq!(found(&all[0], "POS_ETHUSDT"), State::Unclear);
    let broken = um(&json!({}), Some(&empty));
    assert!(broken
        .iter()
        .all(|listed| listed.rows.is_empty() && !listed.is_whole));
}

#[test]
fn coin_m_positions_are_contracts_and_never_whole() {
    let mut row = risk("BTCUSD_PERP", "7");
    row["unRealizedProfit"] = json!("0.5");
    let margins = json!({"positions": [
        {"symbol": "BTCUSD_PERP", "positionSide": "BOTH", "positionAmt": "7",
         "positionInitialMargin": "0.01", "maintMargin": "0.001"},
    ]});
    let contracts = json!({"symbols": [
        {"symbol": "BTCUSD_PERP", "contractSize": 100, "marginAsset": "BTC"},
    ]});
    let risk = json!([row]);
    let answers = Cm {
        risk: &risk,
        margins: Some(&margins),
        contracts: &contracts,
        modes: ONE_WAY,
    };
    let listed = answers.read(&|_| 8);
    assert!(!listed.is_whole);
    let held = found(&listed, "POS_BTCUSD_PERP");
    assert_eq!(get(&held, KEY_POS_CURRENT), Some(7 * UNIT));
    assert_eq!(get(&held, KEY_POS_VM), Some(UNIT / 2));
    assert_eq!(get(&held, KEY_POS_IM), Some(UNIT / 100));
    assert_eq!(get(&held, KEY_MARK_PRICE), Some(101 * UNIT));
}
