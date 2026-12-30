use std::collections::BTreeMap;

use hw_crypto_priv::Holding as _;
use serde_json::json;

use super::*;

const UNIT: i64 = 100_000_000;

fn with_lookup<T>(work: impl FnOnce(&Lookup<'_>) -> T) -> T {
    work(&Lookup {
        price_places: &|_, symbol| (symbol != "NEWUSDT").then_some(8),
        category: &|symbol| match symbol {
            "ACMEUSDT" => Some(Category::Usdt),
            "ACMEUSD_CM" => Some(Category::Coin),
            _ => None,
        },
        places: &|coin| if coin == "PEPE" { 2 } else { 8 },
    })
}

fn position() -> Value {
    json!({
        "category": "USDT-FUTURES", "symbol": "ACMEUSDT", "marginCoin": "USDT",
        "holdMode": "hedge_mode", "posSide": "short", "marginMode": "crossed",
        "positionBalance": "25", "available": "2.5", "frozen": "0", "total": "2.5",
        "leverage": "10", "avgPrice": "101.2", "positionStatus": "normal", "unrealisedPnl": "3",
        "liquidationPrice": "0", "mmr": "0.004", "markPrice": "100",
        "createdTime": "1798540000000", "updatedTime": "1798549990000",
    })
}

fn stream_position() -> Value {
    json!({
        "symbol": "ACMEUSDT", "marginCoin": "USDT", "marginMode": "crossed",
        "holdMode": "hedge_mode", "posSide": "short", "positionStatus": "opening", "size": "2.5",
        "available": "2.5", "frozen": "0", "avgPrice": "101.2", "leverage": "10",
        "marginSize": "26", "unrealisedPnl": "4", "liqPrice": "", "mmr": "0.004",
        "markPrice": "99", "updatedTime": "1798550000900",
    })
}

fn one(row: Value, source: Source) -> Row<Holding> {
    let listed = with_lookup(|lookup| positions(&[row], source, lookup));
    assert!(listed.is_whole, "{listed:?}");
    listed.rows.into_iter().next().unwrap()
}

fn loaded(change: &[(&str, Value)]) -> Row<Holding> {
    let mut row = position();
    for (name, value) in change {
        row[*name] = value.clone();
    }
    one(row, Source::Load(Category::Usdt))
}

fn values(row: &Row<Holding>) -> BTreeMap<KeyId, Option<i64>> {
    let State::Open(values) = &row.state else {
        panic!("{row:?}");
    };
    values.iter().copied().collect()
}

#[test]
fn every_field_of_a_position_has_its_tag() {
    let row = loaded(&[]);
    assert_eq!(row.holding.item(), "POS_ACMEUSDT_S");
    assert_eq!(row.mark, Some(1_798_549_990_000));
    let seen = values(&row);
    for (key, value) in [
        (KEY_POS_CURRENT, -25 * UNIT / 10),
        (KEY_POS_AVG_PRICE, 1012 * UNIT / 10),
        (KEY_POS_VM, 3 * UNIT),
        (KEY_POS_LIQ_PRICE, 0),
        (KEY_POS_LEVERAGE, 10 * UNIT),
        (KEY_POS_IM, 25 * UNIT),
        (KEY_MARK_PRICE, 100 * UNIT),
        (KEY_DECIMALS, 8),
        (KEY_QTY_DECIMALS, 8),
        (KEY_AMT_DECIMALS, 8),
    ] {
        assert_eq!(seen.get(&key), Some(&Some(value)), "{key:?}");
    }
    // A rate, not an amount.
    assert!(!seen.contains_key(&KEY_POS_MM));
}

#[test]
fn sides_modes_and_margins_decide_the_item() {
    let item = |change: &[(&str, Value)]| loaded(change).holding.item();
    assert_eq!(item(&[("posSide", json!("long"))]), "POS_ACMEUSDT_L");
    assert_eq!(
        item(&[("marginMode", json!("isolated"))]),
        "POS_ACMEUSDT_S_I"
    );
    let one_way = loaded(&[("holdMode", json!("one_way_mode"))]);
    assert_eq!(one_way.holding.item(), "POS_ACMEUSDT");
    // Short is negative in one-way mode too.
    assert_eq!(values(&one_way)[&KEY_POS_CURRENT], Some(-25 * UNIT / 10));
}

#[test]
fn a_row_whose_position_is_not_certain_makes_the_list_incomplete() {
    for change in [
        ("marginMode", json!("portfolio")),
        ("holdMode", json!("both")),
        ("posSide", json!("net")),
        ("symbol", json!("")),
        ("category", json!("USDC-FUTURES")),
        ("category", Value::Null),
    ] {
        let mut row = position();
        row[change.0] = change.1.clone();
        let source = Source::Load(Category::Usdt);
        let listed = with_lookup(|lookup| positions(&[row], source, lookup));
        assert!(!listed.is_whole && listed.rows.is_empty(), "{change:?}");
    }
}

#[test]
fn a_row_that_is_not_understood_makes_only_its_item_stale() {
    for change in [
        ("total", json!("-2.5")),
        ("total", json!("2.500000001")),
        ("total", json!("")),
        ("total", json!(2.5)),
        ("available", json!("2")),
        ("frozen", Value::Null),
        ("positionStatus", json!("liquidating")),
        ("positionStatus", json!("ended")),
        ("marginCoin", json!("USDC")),
        ("symbol", json!("NEWUSDT")),
        ("avgPrice", json!("1,5")),
        ("markPrice", json!("93000000000")),
        ("updatedTime", json!("")),
    ] {
        let row = loaded(std::slice::from_ref(&(change.0, change.1.clone())));
        assert_eq!(row.state, State::Unclear, "{change:?}");
    }
    // One-way mode: the item is certain, the sign is not.
    let row = loaded(&[
        ("holdMode", json!("one_way_mode")),
        ("posSide", json!("net")),
    ]);
    assert_eq!(row.state, State::Unclear);
}

#[test]
fn empty_texts_leave_tags_out_and_no_price_of_liquidation_is_zero() {
    let row = loaded(&[
        ("avgPrice", json!("")),
        ("leverage", json!("")),
        ("positionBalance", json!("")),
        ("liquidationPrice", json!("-5")),
    ]);
    let seen = values(&row);
    for key in [KEY_POS_AVG_PRICE, KEY_POS_LEVERAGE, KEY_POS_IM] {
        assert_eq!(seen[&key], None);
    }
    assert_eq!(seen[&KEY_POS_LIQ_PRICE], Some(0));
    let row = loaded(&[("liquidationPrice", json!(""))]);
    assert_eq!(values(&row)[&KEY_POS_LIQ_PRICE], None);
}

// ASSUMED: a row of size 0 with isolated margin left is a position that is still there.
#[test]
fn a_size_of_zero_closes_unless_isolated_margin_is_left() {
    let zero = [("total", json!("0")), ("available", json!("0"))];
    assert_eq!(loaded(&zero).state, State::Closed);
    let mut isolated = zero.to_vec();
    isolated.push(("marginMode", json!("isolated")));
    assert_eq!(values(&loaded(&isolated))[&KEY_POS_CURRENT], Some(0));
    isolated.push(("positionBalance", json!("0")));
    assert_eq!(loaded(&isolated).state, State::Closed);
}

#[test]
fn a_coin_margined_position_has_no_size() {
    let mut row = position();
    row["category"] = json!("COIN-FUTURES");
    row["symbol"] = json!("ACMEUSD_CM");
    row["marginCoin"] = json!("ACME");
    let row = one(row, Source::Load(Category::Coin));
    assert_eq!(row.holding.item(), "POS_ACMEUSD_CM_S");
    assert_eq!(row.state, State::Unclear);
}

// ASSUMED: `ended` comes with size 0, `opening` with another size, and no other status.
#[test]
fn stream_rows_have_other_names_and_no_category() {
    let row = one(stream_position(), Source::Stream);
    assert_eq!(row.holding.item(), "POS_ACMEUSDT_S");
    let seen = values(&row);
    assert_eq!(seen[&KEY_POS_CURRENT], Some(-25 * UNIT / 10));
    assert_eq!(seen[&KEY_POS_VM], Some(4 * UNIT));
    assert_eq!(seen[&KEY_POS_LIQ_PRICE], Some(0));
    // Computed in another way than in the lists.
    assert!(!seen.contains_key(&KEY_POS_IM));

    let ended = |status: &str, size: &str| {
        let mut row = stream_position();
        row["positionStatus"] = json!(status);
        row["size"] = json!(size);
        row["available"] = json!(size);
        one(row, Source::Stream).state
    };
    assert_eq!(ended("ended", "0"), State::Closed);
    assert_eq!(ended("ended", "2.5"), State::Unclear);
    assert_eq!(ended("opening", "0"), State::Unclear);
    assert_eq!(ended("normal", "2.5"), State::Unclear);

    let mut unknown = stream_position();
    unknown["symbol"] = json!("OTHERUSDT");
    let listed = with_lookup(|lookup| positions(&[unknown], Source::Stream, lookup));
    assert!(!listed.is_whole && listed.rows.is_empty());
}

fn assets() -> Value {
    json!({
        "accountEquity": "1010", "effEquity": "1003", "unrealisedPnl": "3", "imr": "25",
        "mmr": "1", "assets": [
            {"coin": "USDT", "equity": "1003", "usdValue": "1003", "balance": "1000",
             "balanceOriginal": "1100", "loan": "100", "debt": "1000", "available": "978",
             "locked": "0", "bonus": "0"},
            {"coin": "rACME", "equity": "0.07", "usdValue": "7", "balance": "0.07",
             "balanceOriginal": "0.07", "loan": "0", "debt": "0", "available": "0.07",
             "locked": "0"},
        ],
    })
}

fn read_account(data: &Value, level: Level) -> Listed {
    with_lookup(|lookup| account(data, level, 7, lookup)).unwrap()
}

fn row_of<'a>(listed: &'a Listed, item: &str) -> &'a Row<Holding> {
    let found = listed.rows.iter().find(|row| row.holding.item() == item);
    found.unwrap_or_else(|| panic!("{item}: {listed:?}"))
}

#[test]
fn totals_are_amounts_in_usd() {
    let listed = read_account(&assets(), Level::Advanced);
    assert!(listed.is_whole, "{listed:?}");
    let total = values(row_of(&listed, "CASH_TOTAL_UTA_USD"));
    for (key, value) in [
        (KEY_CASH_EQUITY, 1010),
        (KEY_CASH_COLLATERAL, 1003),
        (KEY_POS_VM, 3),
        (KEY_POS_IM, 25),
        (KEY_POS_MM, 1),
    ] {
        assert_eq!(total[&key], Some(value * UNIT), "{key:?}");
    }
    for key in [KEY_CASH_CURRENT, KEY_CASH_AVAIL] {
        assert!(!total.contains_key(&key));
    }
    let isolated = values(row_of(
        &read_account(&assets(), Level::Isolated),
        "CASH_TOTAL_UTA_USD",
    ));
    assert_eq!(isolated[&KEY_CASH_EQUITY], Some(1010 * UNIT));
    assert!(!isolated.contains_key(&KEY_POS_MM));
    let mut missing = assets();
    missing["accountEquity"] = json!("");
    let listed = read_account(&missing, Level::Basic);
    assert_eq!(row_of(&listed, "CASH_TOTAL_UTA_USD").state, State::Unclear);
    assert!(!listed.is_whole);
}

#[test]
fn coins_have_the_balance_without_loans_taken_off() {
    let listed = read_account(&assets(), Level::Advanced);
    let usdt = values(row_of(&listed, "CASH_UTA_USDT"));
    for (key, value) in [
        (KEY_CASH_CURRENT, 1100),
        (KEY_CASH_EQUITY, 1003),
        (KEY_CASH_AVAIL, 978),
        (KEY_CASH_BLOCKED, 0),
        // `debt` is not used.
        (KEY_CASH_DEBT, 100),
    ] {
        assert_eq!(usdt[&key], Some(value * UNIT), "{key:?}");
    }
    assert!(listed.notes.is_empty(), "{:?}", listed.notes);
    assert_eq!(
        listed.loans,
        [
            (Holding::Trading("USDT".into()), true),
            (Holding::Trading("rACME".into()), false)
        ]
    );
}

fn changed_coin(changes: &[(&str, &str)]) -> Listed {
    let mut data = assets();
    for (name, value) in changes {
        data["assets"][0][*name] = json!(value);
    }
    read_account(&data, Level::Advanced)
}

// ASSUMED: `balanceOriginal` below 0, or a loan smaller than what is missing in the equity,
// means that more than the loan is owed.
#[test]
fn no_debt_is_published_when_more_may_be_owed_than_the_loans() {
    for changes in [
        &[("balanceOriginal", "-5"), ("loan", "0"), ("balance", "-5")][..],
        &[("equity", "-101")],
        &[("equity", "")],
    ] {
        let listed = changed_coin(changes);
        let usdt = values(row_of(&listed, "CASH_UTA_USDT"));
        assert_eq!(usdt[&KEY_CASH_DEBT], None, "{changes:?}");
    }
    let listed = changed_coin(&[("balance", "999")]);
    assert!(
        listed.notes[0].contains("less the loans"),
        "{:?}",
        listed.notes
    );
}

#[test]
fn coins_that_are_empty_wrong_or_too_large() {
    let empty = [
        ("balanceOriginal", "0"),
        ("balance", "0"),
        ("equity", "0"),
        ("loan", "0"),
        ("available", "0"),
    ];
    assert_eq!(
        row_of(&changed_coin(&empty), "CASH_UTA_USDT").state,
        State::Closed
    );
    for changes in [
        [("balanceOriginal", "")],
        [("balanceOriginal", "93000000000")],
        [("loan", "-1")],
        [("locked", "-1")],
        [("available", "x")],
    ] {
        let listed = changed_coin(&changes);
        let state = &row_of(&listed, "CASH_UTA_USDT").state;
        assert_eq!(state, &State::Unclear, "{changes:?}");
    }
    let rounded = changed_coin(&[("available", "1.000000005")]);
    let usdt = values(row_of(&rounded, "CASH_UTA_USDT"));
    assert_eq!(usdt[&KEY_CASH_AVAIL], Some(UNIT + 1));
}

// ASSUMED: `accountEquity` is the sum of `usdValue` within a thousandth, or 1 USD.
#[test]
fn coins_that_do_not_add_up_to_the_total_hide_something() {
    let mut data = assets();
    data["accountEquity"] = json!("1011");
    // Within the thousandth part.
    assert!(read_account(&data, Level::Basic).is_whole);
    data["accountEquity"] = json!("1012");
    assert!(!read_account(&data, Level::Basic).is_whole);
    data["accountEquity"] = json!("1010");
    data["assets"][1]["usdValue"] = json!("");
    assert!(!read_account(&data, Level::Basic).is_whole);
    let empty = json!({"accountEquity": "0", "assets": []});
    let listed = read_account(&empty, Level::Basic);
    assert!(listed.is_whole);
    assert_eq!(
        values(row_of(&listed, "CASH_TOTAL_UTA_USD"))[&KEY_CASH_EQUITY],
        Some(0)
    );
    assert!(
        with_lookup(|lookup| account(&json!({"assets": null}), Level::Basic, 1, lookup)).is_none()
    );
}

#[test]
fn a_streamed_account_has_no_debt() {
    let data = json!({
        "totalEquity": "1009", "effEquity": "1002", "unrealisedPnL": "4", "imr": "0", "mmr": "0",
        "coin": [{"coin": "USDT", "equity": "1002", "balance": "1002",
                  "balanceOriginal": "1102", "borrow": "100", "debts": "0",
                  "available": "1002", "locked": "0", "usdValue": "1002"}],
    });
    let listed = with_lookup(|lookup| streamed_account(&data, Level::Basic, 9, lookup)).unwrap();
    let total = values(row_of(&listed, "CASH_TOTAL_UTA_USD"));
    assert_eq!(total[&KEY_POS_VM], Some(4 * UNIT));
    let usdt = values(row_of(&listed, "CASH_UTA_USDT"));
    assert_eq!(usdt[&KEY_CASH_CURRENT], Some(1102 * UNIT));
    assert!(!usdt.contains_key(&KEY_CASH_DEBT));
    assert_eq!(row_of(&listed, "CASH_UTA_USDT").mark, Some(9));
}

#[test]
fn coins_of_the_funding_account() {
    let rows = [
        json!({"coin": "USDC", "balance": "12.5", "available": "10", "frozen": "2.5"}),
        json!({"coin": "PEPE", "balance": "1.005", "available": "", "frozen": "0"}),
        json!({"coin": "ZERO", "balance": "0", "available": "0", "frozen": "0"}),
        json!({"coin": "BAD", "balance": "-1"}),
    ];
    let listed = with_lookup(|lookup| funding(&rows, 7, lookup));
    assert!(listed.is_whole);
    let usdc = values(row_of(&listed, "CASH_FUND_USDC"));
    assert_eq!(usdc[&KEY_CASH_CURRENT], Some(125 * UNIT / 10));
    assert_eq!(usdc[&KEY_CASH_AVAIL], Some(10 * UNIT));
    assert_eq!(usdc[&KEY_CASH_BLOCKED], Some(25 * UNIT / 10));
    let pepe = values(row_of(&listed, "CASH_FUND_PEPE"));
    assert_eq!(pepe[&KEY_CASH_CURRENT], Some(101));
    assert_eq!(pepe[&KEY_CASH_AVAIL], None);
    assert_eq!(row_of(&listed, "CASH_FUND_ZERO").state, State::Closed);
    assert_eq!(row_of(&listed, "CASH_FUND_BAD").state, State::Unclear);
    let listed = with_lookup(|lookup| funding(&[json!({"balance": "1"})], 7, lookup));
    assert!(!listed.is_whole);
}
