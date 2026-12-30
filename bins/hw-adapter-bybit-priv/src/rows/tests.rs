use serde_json::json;

use super::*;

const UNIT: i64 = 100_000_000;
const ASKED: u64 = 1_798_550_000_000;

fn places(coin: &str) -> u8 {
    if coin == "PEPE" {
        2
    } else {
        PLACES
    }
}

fn read<T>(work: impl FnOnce(&Lookup<'_>) -> T) -> T {
    work(&Lookup {
        price_places: &|symbol| if symbol == "TINYUSDT" { 10 } else { PLACES },
        places: &places,
        settle: &|symbol| symbol.ends_with("USDT").then(|| "USDT".to_string()),
    })
}

fn value(row: &Row<Holding>, key: KeyId) -> Option<i64> {
    let State::Open(values) = &row.state else {
        panic!("{:?} is {:?}", row.holding, row.state);
    };
    values.iter().find(|(name, _)| *name == key).unwrap().1
}

fn short() -> Value {
    json!({
        "positionIdx": 0, "symbol": "ACMEUSDT", "side": "Sell", "size": "2.5",
        "avgPrice": "101.25", "markPrice": "100.05", "unrealisedPnl": "3", "liqPrice": "",
        "leverage": "10", "positionIM": "25.15", "positionMM": "1.4", "positionStatus": "Normal",
        "delta": "", "seq": 9_000_000_001_u64, "updatedTime": "1798550000200",
    })
}

fn linear(row: Value) -> Listed {
    read(|lookup| positions(Category::Linear, "USDT", &[row], lookup))
}

fn with(name: &str, value: Value) -> Listed {
    let mut row = short();
    row[name] = value;
    linear(row)
}

/// As a message has it.
fn news(category: &str, size: &str, time: &str) -> Value {
    let mut row = short();
    let average = row["avgPrice"].take();
    row.as_object_mut().unwrap().remove("avgPrice");
    row["entryPrice"] = average;
    row["category"] = json!(category);
    row["size"] = json!(size);
    row["updatedTime"] = json!(time);
    row
}

#[test]
fn a_message_about_a_position_is_like_an_answer() {
    let changed = |rows: &[Value]| read(|lookup| changed_positions(rows, lookup));
    assert_eq!(
        changed(&[news("linear", "2.5", "1798550000200")]),
        linear(short())
    );
    // Of two about the same position the newer one counts.
    let (old, new) = (news("linear", "1", "7"), news("linear", "0", "8"));
    for rows in [[old.clone(), new.clone()], [new, old]] {
        let listed = changed(&rows);
        assert_eq!(listed.rows.len(), 1);
        assert_eq!(listed.rows[0].state, State::Closed);
        assert_eq!(listed.rows[0].mark, Some(8));
    }
    let mut inverse = news("inverse", "300", "9");
    inverse["symbol"] = json!("ACMEUSD");
    let row = &changed(&[inverse]).rows[0];
    assert_eq!(row.holding.names().currency, "ACME");
    let mut unknown = news("linear", "1", "9");
    unknown["symbol"] = json!("ACMEPERP");
    for row in [unknown, news("spot", "1", "9"), short()] {
        let listed = changed(&[row]);
        assert!(!listed.is_whole && listed.rows.is_empty());
    }
}

#[test]
fn a_position_has_the_sign_of_its_side() {
    let listed = linear(short());
    assert!(listed.is_whole && listed.notes.is_empty());
    let row = &listed.rows[0];
    assert_eq!(row.mark, Some(1_798_550_000_200));
    assert_eq!(row.holding.item(), "POS_ACMEUSDT");
    for (key, expected) in [
        (KEY_POS_CURRENT, Some(-250_000_000)),
        (KEY_POS_AVG_PRICE, Some(10_125_000_000)),
        (KEY_MARK_PRICE, Some(10_005_000_000)),
        (KEY_POS_VM, Some(3 * UNIT)),
        (KEY_POS_IM, Some(2_515_000_000)),
        (KEY_POS_MM, Some(140_000_000)),
        (KEY_POS_LEVERAGE, Some(10 * UNIT)),
        // No value, and not a price of zero.
        (KEY_POS_LIQ_PRICE, None),
        (KEY_DECIMALS, Some(8)),
    ] {
        assert_eq!(value(row, key), expected, "{key:?}");
    }
}

#[test]
fn both_sides_of_a_hedge_are_separate() {
    let mut row = short();
    row["positionIdx"] = json!(2);
    let listed = linear(row.clone());
    assert_eq!(listed.rows[0].holding.item(), "POS_ACMEUSDT_S");
    assert_eq!(value(&listed.rows[0], KEY_POS_CURRENT), Some(-250_000_000));
    // The long side cannot be sold.
    row["positionIdx"] = json!(1);
    assert_eq!(linear(row.clone()).rows[0].state, State::Unclear);
    row["side"] = json!("Buy");
    let listed = linear(row);
    assert_eq!(listed.rows[0].holding.item(), "POS_ACMEUSDT_L");
    assert_eq!(value(&listed.rows[0], KEY_POS_CURRENT), Some(250_000_000));
}

#[test]
fn a_value_that_is_not_understood_makes_only_its_position_stale() {
    for (name, wrong) in [
        ("size", json!("")),
        ("size", json!("-1")),
        ("size", json!("0.000000001")),
        ("size", json!(2.5)),
        ("side", json!("")),
        ("side", json!("None")),
        ("avgPrice", json!("")),
        ("unrealisedPnl", json!("92233720369")),
        ("positionStatus", json!("New")),
        ("positionStatus", Value::Null),
    ] {
        let listed = with(name, wrong.clone());
        assert_eq!(listed.rows[0].state, State::Unclear, "{name} {wrong}");
        assert!(listed.is_whole);
    }
    assert_eq!(with("updatedTime", json!("")).rows[0].mark, None);
    // Any other position could be this one.
    for (name, wrong) in [
        ("positionIdx", json!(3)),
        ("positionIdx", Value::Null),
        ("symbol", json!(" ")),
    ] {
        let listed = with(name, wrong);
        assert!(!listed.is_whole && listed.rows.is_empty(), "{name}");
        assert_eq!(listed.notes.len(), 1);
    }
}

#[test]
fn a_position_without_a_size_is_closed() {
    let mut row = short();
    row["size"] = json!("0");
    for side in ["", "Buy"] {
        row["side"] = json!(side);
        row["avgPrice"] = json!("");
        assert_eq!(linear(row.clone()).rows[0].state, State::Closed);
    }
}

#[test]
fn a_forced_close_is_logged_without_amounts() {
    let listed = with("positionStatus", json!("Liq"));
    assert_eq!(value(&listed.rows[0], KEY_POS_CURRENT), Some(-250_000_000));
    let expected = "POS_ACMEUSDT: the exchange is closing this position by force";
    assert_eq!(listed.notes, [expected]);
}

#[test]
fn inverse_contracts_and_options_have_other_units() {
    let inverse = json!({
        "positionIdx": 0, "symbol": "PEPEUSD", "side": "Buy", "size": "300",
        "avgPrice": "19000", "markPrice": "20000", "unrealisedPnl": "0.126", "liqPrice": "9500.5",
        "leverage": "2", "positionIM": "0.0076", "positionMM": "0.00012",
        "positionStatus": "Normal", "updatedTime": "1",
    });
    let listed = read(|lookup| positions(Category::Inverse, "", &[inverse], lookup));
    let row = &listed.rows[0];
    assert_eq!(value(row, KEY_POS_CURRENT), Some(300 * UNIT));
    // Money is in the coin, with its places.
    assert_eq!(row.holding.names().currency, "PEPE");
    assert_eq!(
        (value(row, KEY_POS_VM), value(row, KEY_AMT_DECIMALS)),
        (Some(13), Some(2))
    );

    let option = json!({
        "positionIdx": 0, "symbol": "ACME-29JAN27-537.5-P-USDT", "side": "Sell", "size": "3",
        "avgPrice": "12.5", "markPrice": "12", "unrealisedPnl": "1.5", "liqPrice": "",
        "leverage": "", "positionIM": "", "positionMM": "", "positionStatus": "Normal",
        "updatedTime": "1",
    });
    let listed = read(|lookup| positions(Category::Option, "", &[option], lookup));
    let row = &listed.rows[0];
    assert_eq!(value(row, KEY_POS_CURRENT), Some(-3 * UNIT));
    for key in [KEY_POS_IM, KEY_POS_MM, KEY_POS_LEVERAGE, KEY_POS_LIQ_PRICE] {
        assert_eq!(value(row, key), None);
    }
}

#[test]
fn a_very_small_price_keeps_its_digits() {
    let mut row = short();
    row["symbol"] = json!("TINYUSDT");
    row["avgPrice"] = json!("0.0000000012");
    let listed = linear(row);
    assert_eq!(value(&listed.rows[0], KEY_POS_AVG_PRICE), Some(12));
    assert_eq!(value(&listed.rows[0], KEY_DECIMALS), Some(10));
}

#[test]
fn a_row_that_moves_between_two_pages_counts_once() {
    let page = |size: &str, time: &str| {
        let mut row = short();
        row["size"] = json!(size);
        row["updatedTime"] = json!(time);
        linear(row)
    };
    for (second, expected) in [("3", -4), ("1", -5), ("2", -4)] {
        let mut listed = page("5", "2");
        listed.add(page("4", second));
        assert_eq!(listed.rows.len(), 1);
        let size = value(&listed.rows[0], KEY_POS_CURRENT);
        assert_eq!(size, Some(expected * UNIT), "{second}");
    }
    let mut listed = Listed::empty();
    listed.add(with("symbol", json!("")));
    listed.add(linear(short()));
    assert_eq!((listed.rows.len(), listed.is_whole), (1, false));
}

fn usdt() -> Value {
    json!({
        "coin": "USDT", "walletBalance": "1100", "equity": "1003", "spotBorrow": "100",
        "borrowAmount": "100", "accruedInterest": "0.01", "locked": "7", "bonus": "1",
        "totalOrderIM": "2", "totalPositionIM": "25", "totalPositionMM": "1.4",
        "unrealisedPnl": "3", "availableToWithdraw": "999",
    })
}

fn account(coins: &Value) -> Value {
    json!({"list": [{
        "accountType": "UNIFIED", "totalEquity": "1003", "totalWalletBalance": "1000",
        "totalMarginBalance": "1002", "totalAvailableBalance": "975", "totalPerpUPL": "3",
        "totalInitialMargin": "25.15", "totalMaintenanceMargin": "1.4", "coin": coins,
    }]})
}

fn balance(coins: &Value, is_isolated: bool) -> Listed {
    read(|lookup| unified(&account(coins), is_isolated, ASKED, lookup))
}

#[test]
fn a_borrowed_coin_is_seen_as_a_debt() {
    let listed = balance(&json!([usdt()]), false);
    let [total, coin] = listed.rows.as_slice() else {
        panic!("{listed:?}");
    };
    assert_eq!((coin.mark, listed.is_whole), (Some(ASKED), true));
    for (key, expected) in [
        (KEY_CASH_CURRENT, Some(1_100)),
        (KEY_CASH_EQUITY, Some(1_003)),
        (KEY_CASH_DEBT, Some(100)),
        (KEY_CASH_BLOCKED, Some(7)),
        (KEY_POS_IM, Some(27)),
        // The exchange has it only for the whole account.
        (KEY_CASH_AVAIL, None),
    ] {
        assert_eq!(value(coin, key), expected.map(|v| v * UNIT), "{key:?}");
    }
    assert_eq!(total.holding, Holding::Total);
    for (key, expected) in [
        (KEY_CASH_CURRENT, 1_000),
        (KEY_CASH_EQUITY, 1_003),
        (KEY_CASH_COLLATERAL, 1_002),
        (KEY_CASH_AVAIL, 975),
        (KEY_POS_VM, 3),
    ] {
        assert_eq!(value(total, key), Some(expected * UNIT), "{key:?}");
    }
}

#[test]
fn a_message_about_coins_proves_nothing_about_the_others() {
    let changed = |rows: &Value, is_isolated| {
        let rows = rows["list"].as_array().unwrap();
        read(|lookup| changed_balances(rows, is_isolated, ASKED, lookup))
    };
    let mut message = account(&json!([usdt()]));
    let same = balance(&json!([usdt()]), false);
    assert_eq!(changed(&message, false), same);
    // A total with a gap is not better than the last one.
    message["list"][0]["totalMarginBalance"] = json!("");
    let listed = changed(&message, false);
    assert_eq!((listed.rows.len(), listed.is_whole), (1, true));
    assert_eq!(listed.rows[0].holding, Holding::Unified("USDT".into()));
    // Dollars that are missing here are not 0, but those that are 0 stay.
    let nothing = account(&json!([]));
    assert_eq!(changed(&nothing, true).rows, []);
    let empty = json!({
        "coin": "USDT", "walletBalance": "0", "equity": "0", "borrowAmount": "0",
    });
    let listed = changed(&account(&json!([empty])), true);
    assert_eq!(value(&listed.rows[0], KEY_CASH_CURRENT), Some(0));
    let mut other = account(&json!([usdt()]));
    other["list"][0]["accountType"] = json!("CONTRACT");
    let listed = changed(&other, false);
    assert!(!listed.is_whole && listed.rows.is_empty());
}

#[test]
fn an_isolated_account_has_free_coins_and_no_total() {
    let listed = balance(&json!([usdt()]), true);
    assert_eq!(listed.rows.len(), 1);
    // 1100 - 25 - 2 - 7 - 1
    assert_eq!(value(&listed.rows[0], KEY_CASH_AVAIL), Some(1_065 * UNIT));
    let mut lacking = usdt();
    lacking["bonus"] = json!("");
    let listed = balance(&json!([lacking]), true);
    assert_eq!(value(&listed.rows[0], KEY_CASH_AVAIL), None);

    // One coin is always there.
    let empty = json!({
        "coin": "USDT", "walletBalance": "0", "equity": "0", "borrowAmount": "0", "locked": "0",
        "bonus": "0", "totalOrderIM": "0", "totalPositionIM": "0", "totalPositionMM": "0",
    });
    let listed = balance(&json!([empty]), true);
    assert_eq!(listed.rows, [read(|lookup| no_dollars(ASKED, lookup))]);
    assert_eq!(value(&listed.rows[0], KEY_CASH_CURRENT), Some(0));
    // An answer without it says nothing.
    assert_eq!(balance(&json!([]), true).rows, []);
    let listed = balance(&json!([empty]), false);
    assert_eq!(listed.rows[1].state, State::Closed);
}

#[test]
fn only_the_newest_word_about_dollars_counts() {
    let mut dollars = Dollars::default();
    let mut note = |balance: Option<Value>, mark| {
        let coins = balance.map_or(json!([]), |coin| json!([coin]));
        let listed = read(|lookup| unified(&account(&coins), true, mark, lookup));
        for row in &listed.rows {
            read(|lookup| dollars.note(row, lookup));
        }
        dollars.are_there()
    };
    let mut empty = usdt();
    for name in ["walletBalance", "equity", "borrowAmount", "locked"] {
        empty[name] = json!("0");
    }
    for name in ["totalOrderIM", "totalPositionIM", "totalPositionMM"] {
        empty[name] = json!("0");
    }
    assert!(!note(None, 1));
    assert!(note(Some(usdt()), 5));
    assert!(note(None, 6));
    // An older answer.
    assert!(note(Some(empty.clone()), 4));
    assert!(!note(Some(empty), 7));
    // One that nobody understands is no zero.
    let mut odd = usdt();
    odd["equity"] = json!(1);
    assert!(note(Some(odd), 8));
}

#[test]
fn an_empty_text_in_a_balance_is_not_zero() {
    let mut portfolio = usdt();
    for name in ["totalOrderIM", "totalPositionIM", "totalPositionMM"] {
        portfolio[name] = json!("");
    }
    let listed = balance(&json!([portfolio]), false);
    assert_eq!(value(&listed.rows[1], KEY_POS_IM), None);
    assert_eq!(value(&listed.rows[1], KEY_POS_MM), None);
    for (name, wrong) in [
        ("walletBalance", json!("")),
        ("totalOrderIM", json!("")),
        ("borrowAmount", json!("-1")),
        ("equity", json!(1)),
    ] {
        let mut coin = usdt();
        coin[name] = wrong;
        let listed = balance(&json!([coin]), false);
        assert_eq!(listed.rows[1].state, State::Unclear, "{name}");
        assert!(listed.is_whole);
    }
    // Nobody knows what it still has.
    let nothing = json!({"coin": "ACME", "walletBalance": "0", "equity": "", "borrowAmount": "0"});
    let listed = balance(&json!([nothing]), false);
    assert_eq!(value(&listed.rows[1], KEY_CASH_EQUITY), None);
    assert!(!balance(&json!([{"walletBalance": "1"}]), false).is_whole);
}

/// The real answer for a symbol without a position.
#[test]
fn a_size_of_zero_is_closed_whatever_the_status() {
    let row = json!({
        "positionIdx": 0, "symbol": "ACMEUSDT", "side": "", "size": "0", "avgPrice": "",
        "positionStatus": "", "seq": -1, "updatedTime": "", "unrealisedPnl": "", "liqPrice": "",
    });
    let listed = linear(row);
    assert_eq!(
        (&listed.rows[0].state, listed.rows[0].mark),
        (&State::Closed, None)
    );
    assert_eq!(linear(with_status("")).rows[0].state, State::Unclear);
}

fn with_status(status: &str) -> Value {
    let mut row = short();
    row["positionStatus"] = json!(status);
    row
}

/// The real answer to a question for a coin that the account does not have.
#[test]
fn only_a_question_for_one_coin_tells_that_there_is_none() {
    let nothing = json!({
        "coin": "ACME", "walletBalance": "", "equity": "", "borrowAmount": "",
        "accruedInterest": "", "locked": "", "usdValue": "", "spotBorrow": "0",
    });
    let unified_of = |coin: &Value| account(&json!([coin]));
    // In the whole wallet it is not understood.
    let listed = balance(&json!([nothing]), false);
    assert_eq!(listed.rows[1].state, State::Unclear);
    let mut answer = unified_of(&nothing);
    drop_empty_coins(&mut answer);
    assert_eq!(answer["list"][0]["coin"], json!([]));
    for (name, value) in [
        ("equity", "1"),
        ("locked", "0"),
        ("spotBorrow", "1"),
        ("accruedInterest", "x"),
    ] {
        let mut odd = nothing.clone();
        odd[name] = json!(value);
        let mut answer = unified_of(&odd);
        drop_empty_coins(&mut answer);
        let listed = read(|lookup| unified(&answer, false, ASKED, lookup));
        assert_eq!(listed.rows[1].state, State::Unclear, "{name}");
    }
    let mut wallet = json!({"accountType": "FUND", "balance": [
        {"coin": "ACME", "walletBalance": "", "transferBalance": ""},
        {"coin": "BTC", "walletBalance": "1", "transferBalance": ""},
    ]});
    drop_empty_coins(&mut wallet);
    assert_eq!(wallet["balance"].as_array().unwrap().len(), 1);
}

#[test]
fn a_foreign_answer_says_nothing() {
    for wrong in [
        json!({}),
        json!({"list": []}),
        json!({"list": [{"accountType": "UNIFIED"}, {"accountType": "UNIFIED"}]}),
        json!({"list": [{"accountType": "CONTRACT", "coin": []}]}),
    ] {
        let listed = read(|lookup| unified(&wrong, false, ASKED, lookup));
        assert!(!listed.is_whole && listed.rows.is_empty(), "{wrong}");
    }
}

#[test]
fn the_funding_wallet_must_be_ours() {
    let wallet = |kind: &str, uid: &str| {
        json!({"accountType": kind, "memberId": uid, "balance": [
            {"coin": "USDC", "walletBalance": "12.5", "transferBalance": "12", "bonus": ""},
            {"coin": "ACME", "walletBalance": "0", "transferBalance": "0"},
            {"coin": "PEPE", "walletBalance": "100000000000", "transferBalance": ""},
        ]})
    };
    let of = |result: &Value| read(|lookup| funding(result, "70000001", ASKED, lookup));
    let listed = of(&wallet("FUND", "70000001"));
    assert!(listed.is_whole);
    assert_eq!(
        value(&listed.rows[0], KEY_CASH_CURRENT),
        Some(1_250_000_000)
    );
    assert_eq!(value(&listed.rows[0], KEY_CASH_AVAIL), Some(12 * UNIT));
    assert_eq!(listed.rows[1].state, State::Closed);
    let many = Some(10_000_000_000_000);
    assert_eq!(value(&listed.rows[2], KEY_CASH_CURRENT), many);
    assert_eq!(value(&listed.rows[2], KEY_CASH_AVAIL), None);
    for wrong in [
        wallet("FUND", "70000002"),
        wallet("UNIFIED", "70000001"),
        json!({}),
    ] {
        let listed = of(&wrong);
        assert!(!listed.is_whole && listed.rows.is_empty(), "{wrong}");
    }
}
