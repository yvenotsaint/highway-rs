use serde_json::json;

use super::*;

const UNIT: i64 = 100_000_000;
const ONE_WAY: Modes = Modes {
    hedge: false,
    multi_assets: false,
};
const HEDGE: Modes = Modes {
    hedge: true,
    multi_assets: false,
};

fn get(state: &State, key: KeyId) -> Option<i64> {
    let State::Open(values) = state else {
        panic!("{state:?}");
    };
    values.iter().find(|(k, _)| *k == key).and_then(|(_, v)| *v)
}

fn has(state: &State, key: KeyId) -> bool {
    matches!(state, State::Open(values) if values.iter().any(|(k, _)| *k == key))
}

fn um_row(symbol: &str, side: &str, amount: &str) -> Value {
    json!({
        "symbol": symbol, "positionSide": side, "positionAmt": amount, "entryPrice": "3100.10",
        "markPrice": "3101.34", "unRealizedProfit": "-3.10000000", "liquidationPrice": "4200.5",
        "notional": "-7753.35", "marginAsset": "USDT", "initialMargin": "800",
        "positionInitialMargin": "775.33", "maintMargin": "31.01",
    })
}

fn account() -> Value {
    json!({
        "totalWalletBalance": "5012.4", "totalUnrealizedProfit": "-3.1",
        "totalMarginBalance": "5009.3", "availableBalance": "4200", "totalInitialMargin": "800",
        "totalMaintMargin": "31.01",
        "assets": [
            {"asset": "USDT", "walletBalance": "-5012.4", "availableBalance": "1",
             "marginBalance": "2", "initialMargin": "3", "maintMargin": "4"},
            {"asset": "BUSD", "walletBalance": "0", "availableBalance": "7",
             "marginBalance": "0", "initialMargin": "0", "maintMargin": "0"},
        ],
    })
}

fn usdm(positions: Value, modes: Modes) -> Vec<Listed> {
    let symbols = json!([{"symbol": "ETHUSDT", "marginType": "CROSSED", "leverage": 20,
                          "maxNotionalValue": "1000000"}]);
    Usdm {
        account: &account(),
        positions: &positions,
        symbols: &symbols,
        modes,
    }
    .read(&|_| 8)
}

fn states(listed: &Listed) -> Vec<(String, &State)> {
    let item = |holding| hw_crypto_priv::Holding::item(holding);
    listed
        .rows
        .iter()
        .map(|row| (item(&row.holding), &row.state))
        .collect()
}

// ASSUMED: a zero row in BOTH says nothing in hedge mode, one position mode holds for USD-M
// and COIN-M, and 8 places are enough for every price and size.

#[test]
fn every_field_of_a_position_coin_and_total() {
    let all = usdm(json!([um_row("ETHUSDT", "BOTH", "-2.500")]), ONE_WAY);
    let [coins, positions, limits] = all.as_slice() else {
        panic!();
    };
    let positions = states(positions);
    assert_eq!(positions[0].0, "POS_ETHUSDT");
    let state = positions[0].1;
    for (key, value) in [
        (KEY_POS_CURRENT, -250_000_000),
        (KEY_POS_AVG_PRICE, 310_010_000_000),
        (KEY_POS_VM, -310_000_000),
        (KEY_MARK_PRICE, 310_134_000_000),
        (KEY_POS_LIQ_PRICE, 420_050_000_000),
        (KEY_POS_IM, 77_533_000_000),
        (KEY_POS_MM, 3_101_000_000),
        (KEY_POS_LEVERAGE, 20),
    ] {
        assert_eq!(get(state, key), Some(value), "{key}");
    }
    let limits = states(limits);
    assert_eq!(limits[0].0, "LIMIT_POS_ETHUSDT");
    assert_eq!(get(limits[0].1, KEY_LIMIT_VALUE), Some(1_000_000 * UNIT));
    assert_eq!(get(limits[0].1, KEY_LIMIT_USED), Some(775_335_000_000));

    let coins = states(coins);
    let items: Vec<&str> = coins.iter().map(|(item, _)| item.as_str()).collect();
    assert_eq!(
        items,
        [
            "CASH_USDM_USDT",
            "CASH_USDM_BUSD",
            "CASH_TOTAL_USDM_USDT",
            "CASH_TOTAL_USDM_USD"
        ]
    );
    let coin = coins[0].1;
    for (key, value) in [
        (KEY_CASH_CURRENT, -501_240_000_000),
        (KEY_CASH_AVAIL, UNIT),
        (KEY_CASH_EQUITY, 2 * UNIT),
        (KEY_POS_IM, 3 * UNIT),
        (KEY_POS_MM, 4 * UNIT),
    ] {
        assert_eq!(get(coin, key), Some(value), "{key}");
    }
    // Nothing in it, although something could be used from other coins.
    assert_eq!(coins[1].1, &State::Closed);
    let total = coins[2].1;
    assert_eq!(get(total, KEY_CASH_CURRENT), Some(501_240_000_000));
    assert_eq!(get(total, KEY_POS_VM), Some(-310_000_000));
    assert_eq!(get(total, KEY_CASH_EQUITY), Some(500_930_000_000));
    assert_eq!(get(total, KEY_CASH_AVAIL), Some(4_200 * UNIT));
    assert_eq!(get(total, KEY_POS_IM), Some(800 * UNIT));
    assert_eq!(get(total, KEY_POS_MM), Some(3_101_000_000));
    assert_eq!(coins[3].1, &State::Closed);
}

#[test]
fn with_every_coin_as_margin_the_totals_are_in_dollars_and_positions_have_no_margins() {
    let modes = Modes {
        hedge: false,
        multi_assets: true,
    };
    let all = usdm(json!([um_row("ETHUSDT", "BOTH", "1")]), modes);
    let coins = states(&all[0]);
    assert_eq!(coins[2].0, "CASH_TOTAL_USDM_USD");
    assert!(matches!(coins[2].1, State::Open(_)));
    assert_eq!(
        coins[3],
        ("CASH_TOTAL_USDM_USDT".to_string(), &State::Closed)
    );
    let position = &all[1].rows[0].state;
    // Cleared, so that what was said before the mode changed does not stay.
    for key in [KEY_POS_IM, KEY_POS_MM] {
        assert!(has(position, key) && get(position, key).is_none(), "{key}");
    }
}

#[test]
fn in_hedge_mode_an_empty_both_row_closes_nothing() {
    let rows = json!([
        um_row("ETHUSDT", "BOTH", "0"),
        um_row("ETHUSDT", "SHORT", "-2.5"),
        um_row("ETHUSDT", "LONG", "3"),
    ]);
    let all = usdm(rows, HEDGE);
    let positions = states(&all[1]);
    let items: Vec<&str> = positions.iter().map(|(item, _)| item.as_str()).collect();
    assert_eq!(items, ["POS_ETHUSDT_S", "POS_ETHUSDT_L"]);
    assert!(all[1].is_whole);
    // With both sides open nothing says what is used of the limit.
    assert_eq!(get(&all[2].rows[0].state, KEY_LIMIT_USED), None);
    // The other way round.
    let rows = json!([
        um_row("ETHUSDT", "LONG", "0"),
        um_row("ETHUSDT", "BOTH", "1")
    ]);
    let all = usdm(rows, ONE_WAY);
    assert_eq!(states(&all[1]).len(), 1);
    assert!(all[1].is_whole);
}

#[test]
fn a_side_that_cannot_be_is_an_error_and_never_turned() {
    for (side, amount, modes) in [("LONG", "-1", HEDGE), ("SHORT", "1", HEDGE)] {
        let all = usdm(json!([um_row("ETHUSDT", side, amount)]), modes);
        assert_eq!(all[1].rows[0].state, State::Unclear, "{side}");
    }
    for (side, modes) in [("BOTH", HEDGE), ("LONG", ONE_WAY), ("UP", ONE_WAY)] {
        let all = usdm(json!([um_row("ETHUSDT", side, "1")]), modes);
        assert!(!all[1].is_whole && all[1].rows.is_empty(), "{side}");
        assert!(!all[2].is_whole, "{side}");
    }
}

#[test]
fn a_value_that_is_missing_or_bad_makes_the_position_stale() {
    for name in [
        "positionAmt",
        "entryPrice",
        "unRealizedProfit",
        "markPrice",
        "liquidationPrice",
        "positionInitialMargin",
        "maintMargin",
        "marginAsset",
    ] {
        let mut row = um_row("ETHUSDT", "BOTH", "1");
        row.as_object_mut().unwrap().remove(name);
        let all = usdm(json!([row]), ONE_WAY);
        assert_eq!(all[1].rows[0].state, State::Unclear, "{name}");
    }
    // A size is never rounded.
    let all = usdm(json!([um_row("ETHUSDT", "BOTH", "1.000000001")]), ONE_WAY);
    assert_eq!(all[1].rows[0].state, State::Unclear);
    // Not given is not zero.
    let mut row = um_row("ETHUSDT", "BOTH", "1");
    row["liquidationPrice"] = json!("");
    let all = usdm(json!([row]), ONE_WAY);
    assert_eq!(get(&all[1].rows[0].state, KEY_POS_LIQ_PRICE), None);
}

#[test]
fn credits_mode_leaves_usd_m_out() {
    let account = json!({"assets": [{"asset": "BNFCR"}]});
    let none = json!([]);
    let all = Usdm {
        account: &account,
        positions: &none,
        symbols: &none,
        modes: ONE_WAY,
    }
    .read(&|_| 8);
    assert!(all
        .iter()
        .all(|listed| !listed.is_whole && listed.rows.is_empty()));
    assert!(all[0].notes[0].contains("BNFCR"));
}

fn coinm(positions: Value, risk: Value) -> Vec<Listed> {
    let account = json!({
        "assets": [{"asset": "BTC", "walletBalance": "0.5", "availableBalance": "0.4",
                    "marginBalance": "0.6", "initialMargin": "0.1", "maintMargin": "0.01"}],
        "positions": positions,
    });
    let contracts = json!({"symbols": [
        {"symbol": "BTCUSD_PERP", "contractSize": 100, "marginAsset": "BTC"},
        {"symbol": "ETHUSD_PERP", "contractSize": 10, "marginAsset": "ETH"},
        {"symbol": "NOSIZE_PERP", "marginAsset": "ETH"},
    ]});
    Coinm {
        account: &account,
        risk: &risk,
        contracts: &contracts,
        modes: ONE_WAY,
    }
    .read(&|_| 8)
}

fn cm_row(symbol: &str, amount: &str) -> Value {
    json!({
        "symbol": symbol, "positionSide": "BOTH", "positionAmt": amount,
        "entryPrice": "100000.0", "unrealizedProfit": "0.00010000",
        "positionInitialMargin": "0.0008", "maintMargin": "0.00004", "leverage": "5",
        "maxQty": "1000",
    })
}

#[test]
fn coin_m_sizes_are_contracts_and_money_is_the_coin() {
    let risk = json!([{"symbol": "BTCUSD_PERP", "positionSide": "BOTH", "markPrice": "101000",
                       "liquidationPrice": "0"}]);
    let rows = json!([
        cm_row("BTCUSD_PERP", "40"),
        cm_row("ETHUSD_PERP", "-3"),
        cm_row("NOSIZE_PERP", "1"),
        cm_row("OTHER", "0")
    ]);
    let all = coinm(rows, risk);
    let [coins, positions] = all.as_slice() else {
        panic!();
    };
    // A coin that is missing proves nothing. Every contract that exists is listed.
    assert_eq!(coins.unproven, Unproven::All);
    assert!(positions.is_whole);
    assert_eq!(states(coins)[0].0, "CASH_COINM_BTC");
    let found = states(positions);
    assert_eq!(found[0].0, "POS_BTCUSD_PERP");
    let btc = found[0].1;
    for (key, value) in [
        (KEY_POS_CURRENT, 40 * UNIT),
        (KEY_POS_AVG_PRICE, 100_000 * UNIT),
        (KEY_POS_VM, 10_000),
        (KEY_POS_IM, 80_000),
        (KEY_POS_MM, 4_000),
        (KEY_POS_LEVERAGE, 5),
        (KEY_MARK_PRICE, 101_000 * UNIT),
        (KEY_POS_LIQ_PRICE, 0),
    ] {
        assert_eq!(get(btc, key), Some(value), "{key}");
    }
    let names = hw_crypto_priv::Holding::names(&positions.rows[0].holding);
    assert_eq!(
        (names.currency.as_str(), names.unit.as_str()),
        ("BTC", "contract")
    );
    // Without a row of `positionRisk` only the two prices are not given.
    let eth = found[1].1;
    assert_eq!(get(eth, KEY_POS_CURRENT), Some(-3 * UNIT));
    assert_eq!(get(eth, KEY_MARK_PRICE), None);
    assert_eq!(found[2].1, &State::Unclear);
    assert_eq!(found[3].1, &State::Closed);
}

/// Binance writes the largest number of 64 bits where it means that there is no end.
#[test]
fn an_endless_margin_is_no_amount_and_a_missing_setting_clears() {
    let endless = "92233720368.54775807";
    let mut row = json!({
        "symbol": "ETHUSDT", "positionSide": "BOTH", "positionAmt": "-1", "entryPrice": "1",
        "markPrice": "1", "unRealizedProfit": "0", "liquidationPrice": "0", "notional": "-1",
        "marginAsset": "USDT", "positionInitialMargin": endless, "maintMargin": "1",
    });
    let modes = Modes {
        hedge: false,
        multi_assets: false,
    };
    let account = json!({"assets": []});
    let read = |row: &Value, symbols: Value| {
        let positions = json!([row]);
        let answers = Usdm {
            account: &account,
            positions: &positions,
            symbols: &symbols,
            modes,
        };
        let mut all = answers.read(&|_| 8);
        let limits = all.pop().unwrap();
        let positions = all.pop().unwrap();
        (
            positions.rows[0].state.clone(),
            limits.rows[0].state.clone(),
        )
    };
    let tags = |state: &State| match state {
        State::Open(values) => values.clone(),
        other => panic!("{other:?}"),
    };
    let endless_leverage = json!([{"symbol": "ETHUSDT", "leverage": 0}]);
    let (position, _) = read(&row, endless_leverage);
    assert!(tags(&position).contains(&(KEY_POS_IM, None)));
    assert!(tags(&position).contains(&(KEY_POS_LEVERAGE, None)));
    // The symbol is not in the settings: what was said before must go.
    row["positionInitialMargin"] = json!("1");
    let (position, limit) = read(&row, json!([]));
    assert!(tags(&position).contains(&(KEY_POS_LEVERAGE, None)));
    assert!(tags(&limit).contains(&(KEY_LIMIT_VALUE, None)));
}
