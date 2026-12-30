use hw_crypto_priv::Holding as _;
use serde_json::json;

use super::*;

const UNIT: i64 = 100_000_000;

fn lookup<T>(work: impl FnOnce(&Lookup<'_>) -> T) -> T {
    let instrument = |id: &InstrumentId| {
        let pair = |base: &str, quote: &str| Instrument {
            places: 8,
            base: base.into(),
            quote: quote.into(),
        };
        match id.1.as_str() {
            "UNKNOWN-USDT-SWAP" => None,
            "CHEAP-USDT-SWAP" => Some(Instrument {
                places: 12,
                ..pair("", "")
            }),
            "BTC-USDT" => Some(pair("BTC", "USDT")),
            _ => Some(pair("", "")),
        }
    };
    work(&Lookup {
        instrument: &instrument,
        places: &|coin| if coin == "PEPE" { 2 } else { 8 },
    })
}

/// An invented short of 3.5 contracts, with `changes`.
fn swap(changes: Value) -> Value {
    let mut row = json!({
        "instType": "SWAP", "instId": "BTC-USDT-SWAP", "mgnMode": "cross", "posSide": "short",
        "pos": "3.5", "ccy": "USDT", "posId": "900001", "avgPx": "90000", "markPx": "90100",
        "upl": "-3.5", "liqPx": "", "lever": "5", "imr": "630.7", "margin": "", "mmr": "12.6",
        "uTime": "1798545600100",
    });
    for (name, value) in changes.as_object().unwrap() {
        row[name] = value.clone();
    }
    row
}

fn option(id: &str, currency: &str) -> Value {
    swap(json!({
        "instType": "OPTION", "instId": id, "ccy": currency, "posSide": "net", "pos": "10",
        "mgnMode": "isolated", "avgPx": "0.02", "lever": "", "imr": "", "margin": "0",
    }))
}

fn margin(currency: &str, position: &str) -> Value {
    swap(json!({
        "instType": "MARGIN", "instId": "BTC-USDT", "ccy": currency, "posCcy": position,
        "posSide": "net", "pos": "1.23456789012", "mgnMode": "isolated", "margin": "100",
    }))
}

fn read(rows: &[Value]) -> Listed {
    lookup(|lookup| positions(rows, lookup))
}

/// The item and state of a single row.
fn one(row: Value) -> (String, State) {
    let mut listed = read(&[row]);
    assert!(listed.is_whole);
    assert_eq!(listed.rows.len(), 1);
    let row = listed.rows.remove(0);
    (row.holding.item(), row.state)
}

fn value(state: &State, key: KeyId) -> Option<i64> {
    let State::Open(values) = state else {
        panic!("{state:?}");
    };
    let mut found = values.iter().filter(|(other, _)| *other == key);
    let value = found.next().and_then(|(_, value)| *value);
    assert!(found.next().is_none(), "key {key} twice");
    value
}

#[test]
fn a_short_is_negative_in_both_position_modes() {
    let (item, hedged) = one(swap(json!({})));
    assert_eq!(item, "POS_BTC-USDT-SWAP_S");
    let (item, net) = one(swap(json!({"posSide": "net", "pos": "-3.5"})));
    assert_eq!(item, "POS_BTC-USDT-SWAP");
    for state in [hedged, net] {
        assert_eq!(value(&state, KEY_POS_CURRENT), Some(-350_000_000));
        assert_eq!(value(&state, KEY_POS_AVG_PRICE), Some(90_000 * UNIT));
        assert_eq!(value(&state, KEY_MARK_PRICE), Some(90_100 * UNIT));
        assert_eq!(value(&state, KEY_POS_VM), Some(-350_000_000));
        assert_eq!(value(&state, KEY_POS_LEVERAGE), Some(5 * UNIT));
        // Not given is not 0, and the unit of these two is not known.
        for key in [KEY_POS_LIQ_PRICE, KEY_POS_IM, KEY_POS_MM] {
            assert_eq!(value(&state, key), None);
        }
        for key in [KEY_DECIMALS, KEY_QTY_DECIMALS, KEY_AMT_DECIMALS] {
            assert_eq!(value(&state, key), Some(8));
        }
    }
}

#[test]
fn two_kinds_of_options_with_one_strike_are_two_holdings() {
    let (coin, _) = one(option("BTC-USD-270129-100000-C", "BTC"));
    let (dollar, state) = one(option("BTC-USD_UM-270129-100000-C", "USD"));
    assert_eq!(coin, "POS_BTC-USD-270129-100000-C_I");
    assert_eq!(dollar, "POS_BTC-USD_UM-270129-100000-C_I");
    assert_eq!(value(&state, KEY_POS_AVG_PRICE), Some(2_000_000));
}

#[test]
fn spot_with_margin_has_one_holding_for_each_currency_and_no_shorts() {
    for currency in ["BTC", "USDT"] {
        let (item, state) = one(margin(currency, "BTC"));
        assert_eq!(item, format!("POS_BTC-USDT_{currency}_I"));
        assert_eq!(value(&state, KEY_POS_CURRENT), Some(123_456_789));
    }
    for other in ["USDT", "ETH", ""] {
        assert_eq!(one(margin("USDT", other)).1, State::Unclear, "{other}");
    }
}

#[test]
fn a_number_that_does_not_fit_makes_only_its_holding_unclear() {
    for change in [
        json!({"pos": ""}),
        json!({"pos": "-3.5"}),
        json!({"pos": "0.000000001"}),
        json!({"pos": 3.5}),
        json!({"pos": null}),
        json!({"avgPx": "100000000000"}),
        json!({"upl": "much"}),
        json!({"instId": "UNKNOWN-USDT-SWAP"}),
    ] {
        let mut listed = read(&[swap(change.clone()), option("X-USD-1-1-C", "X")]);
        assert!(listed.is_whole);
        assert_eq!(listed.rows.remove(0).state, State::Unclear, "{change}");
        assert!(matches!(listed.rows.remove(0).state, State::Open(_)));
    }
    let late = read(&[swap(json!({"uTime": ""}))]);
    assert_eq!(late.rows[0].mark, None);
    let cheap = json!({"instId": "CHEAP-USDT-SWAP", "avgPx": "0.000000000123"});
    let (_, state) = one(swap(cheap));
    let price = [KEY_POS_AVG_PRICE, KEY_DECIMALS].map(|key| value(&state, key));
    // The mark price of 90100 fits too.
    assert_eq!(price, [Some(123), Some(12)]);
}

#[test]
fn a_row_that_could_be_any_holding_makes_the_answer_incomplete() {
    for change in [
        json!({"instType": "SOMETHING"}),
        json!({"mgnMode": "both"}),
        json!({"posSide": "up"}),
        json!({"instId": ""}),
        json!({"ccy": ""}),
    ] {
        let listed = read(&[swap(change.clone()), swap(json!({}))]);
        assert!(!listed.is_whole, "{change}");
        assert_eq!((listed.rows.len(), listed.notes.len()), (1, 1), "{change}");
    }
    // These were never published, so nothing of them can be missing.
    let events = read(&[swap(json!({"instType": "EVENTS"}))]);
    assert!(events.is_whole && events.rows.is_empty());
    assert_eq!(events.notes.len(), 1);
}

#[test]
fn a_position_without_size_is_closed_unless_margin_is_left() {
    for left in ["", "0"] {
        let empty = json!({"pos": "0", "margin": left, "avgPx": ""});
        assert_eq!(one(swap(empty)).1, State::Closed);
    }
    let (_, state) = one(swap(
        json!({"pos": "0", "margin": "7", "mgnMode": "isolated"}),
    ));
    assert_eq!(value(&state, KEY_POS_CURRENT), Some(0));
}

fn account(coins: Value) -> Value {
    json!({
        "uTime": "1798545601000", "totalEq": "12000", "adjEq": "", "availEq": "", "imr": "",
        "mmr": "", "upl": "", "details": coins,
    })
}

fn usdt(changes: Value) -> Value {
    let mut row = json!({
        "ccy": "USDT", "cashBal": "12003.5", "availBal": "11000", "frozenBal": "1003.5",
        "eq": "12000", "availEq": "11000", "liab": "", "interest": "", "imr": "", "mmr": "",
        "upl": "-3.5", "stgyEq": "0", "uTime": "1798545600100",
    });
    for (name, value) in changes.as_object().unwrap() {
        row[name] = value.clone();
    }
    row
}

fn read_balance(coins: Value) -> Listed {
    lookup(|lookup| balance(&[account(coins)], Source::Load, lookup)).unwrap()
}

#[test]
fn a_balance_has_its_coins_and_totals() {
    let futures = json!({"imr": "630.7", "mmr": "12.6"});
    let listed = read_balance(json!([usdt(futures), usdt(json!({"ccy": "ETH"}))]));
    let items: Vec<String> = listed.rows.iter().map(|row| row.holding.item()).collect();
    let expected = [
        "CASH_TOTAL_UTA_USD",
        "CASH_UTA_USDT",
        "CASH_TOTAL_UTACCY_USDT",
        "CASH_UTA_ETH",
    ];
    assert_eq!(items, expected);
    let of = |index: usize, key| value(&listed.rows[index].state, key);
    assert_eq!(of(0, KEY_CASH_EQUITY), Some(12_000 * UNIT));
    assert_eq!(of(0, KEY_CASH_COLLATERAL), None);
    assert_eq!(of(1, KEY_CASH_CURRENT), Some(1_200_350_000_000));
    assert_eq!(of(1, KEY_CASH_AVAIL), Some(11_000 * UNIT));
    assert_eq!(of(1, KEY_CASH_BLOCKED), Some(100_350_000_000));
    assert_eq!(of(1, KEY_CASH_DEBT), None);
    assert_eq!(of(2, KEY_POS_IM), Some(63_070_000_000));
    assert_eq!(of(2, KEY_POS_VM), Some(-350_000_000));
    // The mark of the account is when it was read, that of a coin when it changed.
    assert_eq!(listed.rows[0].mark, Some(1_798_545_601_000));
    assert_eq!(listed.rows[1].mark, Some(1_798_545_600_100));
}

#[test]
fn debt_is_the_loan_with_its_interest() {
    let debt = |loan: &str, interest: &str| {
        let row = usdt(json!({"cashBal": "-0.5", "liab": loan, "interest": interest}));
        read_balance(json!([row])).rows.remove(1).state
    };
    assert_eq!(value(&debt("0.5", "0.01"), KEY_CASH_DEBT), Some(51_000_000));
    assert_eq!(
        value(&debt("0.5", "0.01"), KEY_CASH_CURRENT),
        Some(-50_000_000)
    );
    assert_eq!(value(&debt("0.5", ""), KEY_CASH_DEBT), None);
    assert_eq!(debt("-0.5", "0"), State::Unclear);
}

#[test]
fn a_coin_is_gone_only_if_nothing_of_it_is_left() {
    let state = |changes| read_balance(json!([usdt(changes)])).rows.remove(1).state;
    assert_eq!(state(json!({"cashBal": "0", "eq": "0"})), State::Closed);
    // The profit has just used it up.
    let used = state(json!({"cashBal": "5", "eq": "0", "availBal": "0"}));
    assert_eq!(value(&used, KEY_CASH_CURRENT), Some(5 * UNIT));
    assert_eq!(state(json!({"cashBal": ""})), State::Unclear);
    assert_eq!(state(json!({"cashBal": "100000000000"})), State::Unclear);
    let cheap = json!({"ccy": "PEPE", "cashBal": "100000000000", "eq": "1", "availBal": "1"});
    let cheap = state(cheap);
    assert_eq!(value(&cheap, KEY_CASH_CURRENT), Some(10_000_000_000_000));
    assert_eq!(value(&cheap, KEY_AMT_DECIMALS), Some(2));
}

#[test]
fn an_answer_without_an_account_is_no_balance() {
    let none = |data: &[Value]| lookup(|lookup| balance(data, Source::Load, lookup)).is_none();
    assert!(none(&[]));
    assert!(none(&[json!({"totalEq": "0"})]));
    assert!(none(&[account(json!([])), account(json!([]))]));
    let mut damaged = account(json!([]));
    damaged["totalEq"] = json!("");
    let listed = lookup(|lookup| balance(&[damaged.clone()], Source::Load, lookup)).unwrap();
    assert_eq!(listed.rows[0].state, State::Unclear);
    let listed = lookup(|lookup| balance(&[damaged], Source::Message, lookup)).unwrap();
    assert!(listed.rows.is_empty());
    assert!(!read_balance(json!([usdt(json!({"ccy": ""}))])).is_whole);
}

#[test]
fn hidden_money_is_reported_without_its_amount() {
    let row = usdt(json!({"stgyEq": "77", "spotIsoBal": "88"}));
    let notes = read_balance(json!([row])).notes;
    assert_eq!(notes.len(), 2);
    assert!(notes
        .iter()
        .all(|note| !note.contains("77") && !note.contains("88")));
}

#[test]
fn funding_has_the_time_when_it_was_asked() {
    let row = json!({"ccy": "ETH", "bal": "2.5", "availBal": "2", "frozenBal": "0.5"});
    let listed = lookup(|lookup| funding(&[row], 77, lookup));
    assert_eq!(listed.rows[0].holding.item(), "CASH_FUND_ETH");
    assert_eq!(listed.rows[0].mark, Some(77));
    let state = &listed.rows[0].state;
    assert_eq!(value(state, KEY_CASH_CURRENT), Some(250_000_000));
    assert_eq!(value(state, KEY_CASH_BLOCKED), Some(50_000_000));
}

#[test]
fn a_margin_row_without_size_is_closed_whatever_its_currency() {
    for position in ["", "USDT", "BTC", "ETH"] {
        let mut row = margin("USDT", position);
        row["pos"] = json!("0");
        row["margin"] = json!("");
        assert_eq!(one(row).1, State::Closed, "{position}");
    }
}

#[test]
fn a_message_leaves_out_what_it_does_not_have() {
    let message = json!({"uTime": "1798545601000", "totalEq": "12000", "upl": "", "details": []});
    let keys = |source| {
        let listed =
            lookup(|lookup| balance(std::slice::from_ref(&message), source, lookup)).unwrap();
        let State::Open(values) = &listed.rows[0].state else {
            panic!("{:?}", listed.rows[0].state);
        };
        values.iter().map(|(key, _)| *key).collect::<Vec<_>>()
    };
    let collateral = [KEY_CASH_COLLATERAL, KEY_POS_VM, KEY_POS_IM];
    assert!(collateral
        .iter()
        .all(|key| !keys(Source::Message).contains(key)));
    assert!(collateral
        .iter()
        .all(|key| keys(Source::Load).contains(key)));
}
