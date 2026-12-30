use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_EQUITY,
    KEY_MARK_PRICE, KEY_POS_AVG_PRICE, KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_LEVERAGE,
    KEY_POS_LIQ_PRICE, KEY_POS_MM, KEY_POS_VM,
};
use hw_types::KeyId;
use serde_json::value::RawValue;

use super::*;
use crate::instruments::Contracts;

const UNIT: i64 = 100_000_000;

fn instrument_of(name: &str) -> Option<Instrument> {
    let (kind, is_linear, settlement) = match name {
        "BTC-PERPETUAL" => (Contracts::Future, false, "BTC"),
        "ETH_USDC-PERPETUAL" => (Contracts::Future, true, "USDC"),
        "BTC-26MAR27-60000-C" => (Contracts::Option, false, "BTC"),
        "SOL_USDC-26MAR27-150-P" => (Contracts::Option, true, "USDC"),
        _ => return None,
    };
    Some(Instrument {
        kind,
        is_linear,
        base: name.split(['-', '_']).next()?.to_string(),
        settlement: settlement.to_string(),
        price_places: 8,
        min_trade: UNIT / 1_000,
    })
}

fn lookup() -> Lookup<'static> {
    Lookup {
        instrument: &instrument_of,
        places: &|_| 8,
    }
}

/// The answer as the exchange sends it, so that its numbers keep their text.
fn raws(rows: &[String]) -> Vec<Box<RawValue>> {
    let parsed = rows.iter();
    parsed
        .map(|row| RawValue::from_string(row.clone()).unwrap())
        .collect()
}

fn read_positions(rows: &[String]) -> Positions {
    let owned = raws(rows);
    let refs: Vec<&RawValue> = owned.iter().map(|raw| &**raw).collect();
    positions(&refs, "700001", &lookup()).unwrap()
}

/// A position, with the rest of the fields of an answer. The values are invented.
fn position(name: &str, kind: &str, direction: &str, size: &str) -> String {
    format!(
        r#"{{"instrument_name":"{name}","kind":"{kind}","user_id":700001,"direction":"{direction}",
        "size":{size},"size_currency":{size},"average_price":49000.0,"mark_price":50000.0,
        "index_price":49990.0,"settlement_price":49500.0,"total_profit_loss":0.002,
        "floating_profit_loss":-0.0016,"realized_profit_loss":-1e-08,"initial_margin":1e-05,
        "maintenance_margin":0.00035000000000000005,"delta":0.1,"leverage":50,
        "estimated_liquidation_price":null,"new_field":{{}}}}"#
    )
}

fn value(found: &Found, key: KeyId) -> Option<Option<i64>> {
    let (Found::Open(values) | Found::Flat(values)) = found else {
        panic!("{found:?}");
    };
    values.iter().find(|(k, _)| *k == key).map(|(_, v)| *v)
}

fn only(row: String) -> Found {
    let mut all = read_positions(&[row]);
    assert_eq!(all.rows.len(), 1, "{:?}", all.notes);
    all.rows.remove(0).found
}

#[test]
fn every_field_of_a_position_with_the_units_of_each_kind() {
    let inverse = only(position("BTC-PERPETUAL", "future", "sell", "-5000.0"));
    for (key, expected) in [
        (KEY_POS_CURRENT, -5_000 * UNIT),
        (KEY_POS_AVG_PRICE, 49_000 * UNIT),
        (KEY_MARK_PRICE, 50_000 * UNIT),
        // Futures: the profit since the last settlement.
        (KEY_POS_VM, -160_000),
        (KEY_POS_IM, 1_000),
        (KEY_POS_MM, 35_000),
    ] {
        assert_eq!(value(&inverse, key), Some(Some(expected)), "{key}");
    }
    // Never published: the exchange does not give them.
    assert_eq!(value(&inverse, KEY_POS_LIQ_PRICE), None);
    assert_eq!(value(&inverse, KEY_POS_LEVERAGE), None);

    let linear = only(position("ETH_USDC-PERPETUAL", "future", "buy", "3.5"));
    assert_eq!(value(&linear, KEY_POS_CURRENT), Some(Some(350_000_000)));
    // Options: the profit since the opening.
    for name in ["BTC-26MAR27-60000-C", "SOL_USDC-26MAR27-150-P"] {
        let option = only(position(name, "option", "buy", "0.4"));
        assert_eq!(value(&option, KEY_POS_VM), Some(Some(200_000)), "{name}");
    }
    let all = read_positions(&[
        position("BTC-PERPETUAL", "future", "sell", "-10"),
        position("ETH_USDC-PERPETUAL", "future", "buy", "3.5"),
        position("BTC-26MAR27-60000-C", "option", "sell", "-0.4"),
    ]);
    let names = all.rows.iter().map(|row| {
        let c = &row.contract;
        (c.unit.as_str(), c.currency.as_str())
    });
    assert_eq!(
        names.collect::<Vec<_>>(),
        [("USD", "BTC"), ("ETH", "USDC"), ("BTC", "BTC")]
    );
}

#[test]
fn a_missing_number_is_not_zero() {
    for missing in ["null", "\"\""] {
        let row = position("BTC-PERPETUAL", "future", "buy", "10").replace(
            "\"average_price\":49000.0",
            &format!("\"average_price\":{missing}"),
        );
        assert_eq!(
            value(&only(row), KEY_POS_AVG_PRICE),
            Some(None),
            "{missing}"
        );
    }
    let without =
        position("BTC-PERPETUAL", "future", "buy", "10").replace("\"mark_price\":50000.0,", "");
    assert_eq!(value(&only(without), KEY_MARK_PRICE), Some(None));
}

#[test]
fn a_size_of_zero_is_flat_with_any_direction() {
    for direction in ["zero", "buy", "sell"] {
        let flat = only(position("BTC-PERPETUAL", "future", direction, "0.0"));
        assert!(matches!(flat, Found::Flat(_)));
        for key in [KEY_POS_CURRENT, KEY_POS_VM, KEY_POS_IM, KEY_POS_MM] {
            assert_eq!(value(&flat, key), Some(Some(0)), "{key}");
        }
    }
}

#[test]
fn what_is_not_understood_is_unclear() {
    let perpetual =
        |direction: &str, size: &str| position("BTC-PERPETUAL", "future", direction, size);
    for row in [
        perpetual("sell", "10"),
        perpetual("buy", "-10"),
        perpetual("zero", "10"),
        perpetual("up", "10"),
        // Not exact, too large, not a number.
        perpetual("buy", "0.000000001"),
        perpetual("buy", "1e12"),
        perpetual("buy", "\"10\""),
        perpetual("buy", "null"),
        perpetual("buy", "10").replace("49000.0", "1e12"),
        perpetual("buy", "10").replace("\"kind\":\"future\"", "\"kind\":\"swap\""),
        position("BTC-PERPETUAL", "option", "buy", "10"),
        position("BTC-PERPETUAL", "future_combo", "buy", "10"),
        position("BTC-PERPETUAL", "option_combo", "buy", "10"),
        position("INVENTED-1JAN27", "future", "buy", "10"),
        // The two sizes of a linear future differ by more than the smallest trade.
        position("ETH_USDC-PERPETUAL", "future", "buy", "3.5")
            .replace("\"size_currency\":3.5", "\"size_currency\":3.502"),
        position("ETH_USDC-PERPETUAL", "future", "buy", "3.5")
            .replace("\"size_currency\":3.5", "\"size_currency\":null"),
    ] {
        assert_eq!(only(row.clone()), Found::Unclear, "{row}");
    }
    let close = position("ETH_USDC-PERPETUAL", "future", "buy", "3.5")
        .replace("\"size_currency\":3.5", "\"size_currency\":3.5004");
    assert!(matches!(only(close), Found::Open(_)));
    let unknown = read_positions(&[position("INVENTED-1JAN27", "future", "buy", "10")]);
    assert!(unknown.has_unknown && !unknown.is_partial);
}

#[test]
fn rows_without_an_item_and_rows_of_spot() {
    for row in [
        position("BTC-PERPETUAL", "future", "buy", "1")
            .replace("\"instrument_name\":\"BTC-PERPETUAL\",", ""),
        position("", "future", "buy", "1"),
        r#"{"instrument_name":7,"user_id":700001}"#.to_string(),
    ] {
        let all = read_positions(std::slice::from_ref(&row));
        assert!(all.is_partial || all.rows.is_empty(), "{row}");
    }
    let spot = read_positions(&[position("BTC_USDC", "spot", "buy", "1")]);
    assert!(spot.has_spot && spot.rows.is_empty() && !spot.is_partial);
}

#[test]
fn another_account_in_a_row_spoils_the_whole_message() {
    for user in ["700002", "\"700001\"", "null"] {
        let other = position("BTC-PERPETUAL", "future", "buy", "1")
            .replace("\"user_id\":700001", &format!("\"user_id\":{user}"));
        let rows = [position("BTC-PERPETUAL", "future", "buy", "1"), other];
        let owned = raws(&rows);
        let refs: Vec<&RawValue> = owned.iter().map(|raw| &**raw).collect();
        assert_eq!(
            positions(&refs, "700001", &lookup()),
            Err(position::Foreign)
        );
    }
}

/// A row of a segregated account. The values are invented.
fn segregated(currency: &str) -> String {
    format!(
        r#"{{"currency":"{currency}","balance":2.5,"equity":2.51234567,"margin_balance":2.50234567,
        "available_funds":2.40234567,"available_withdrawal_funds":2.4,"initial_margin":0.1,
        "maintenance_margin":8e-2,"options_value":0.01,"locked_balance":0.5,"spot_reserve":0.25,
        "additional_reserve":1e-8,"margin_model":"segregated_sm",
        "cross_collateral_enabled":false,"portfolio_margining_enabled":false}}"#
    )
}

fn cross(currency: &str, equity: &str) -> String {
    format!(
        r#"{{"currency":"{currency}","balance":1,"equity":1,"available_withdrawal_funds":1,
        "margin_balance":99,"initial_margin":99,"margin_model":"cross_pm",
        "cross_collateral_enabled":true,"portfolio_margining_enabled":true,
        "total_equity_usd":{equity},"total_margin_balance_usd":125900.5,
        "total_initial_margin_usd":210.75,"total_maintenance_margin_usd":120.25}}"#
    )
}

fn read_summaries(rows: &[String]) -> Summaries {
    let owned = raws(rows);
    let refs: Vec<&RawValue> = owned.iter().map(|raw| &**raw).collect();
    summaries(&refs, &lookup())
}

fn of(values: &Option<Values>, key: KeyId) -> Option<i64> {
    let values = values.as_ref().unwrap();
    values.iter().find(|(k, _)| *k == key).unwrap().1
}

#[test]
fn every_field_of_a_balance_and_its_own_total() {
    let all = read_summaries(&[segregated("BTC")]);
    let coin = &all.coins[0];
    assert_eq!(coin.family, Some(Family::Segregated));
    assert!(!coin.is_nothing && !coin.is_empty);
    for (key, expected) in [
        (KEY_CASH_CURRENT, 250_000_000),
        (KEY_CASH_EQUITY, 251_234_567),
        (KEY_CASH_AVAIL, 240_000_000),
        (KEY_CASH_BLOCKED, 75_000_001),
    ] {
        assert_eq!(of(&coin.values, key), Some(expected), "{key}");
    }
    assert_eq!(coin.blocked, Some(75_000_001));
    for (key, expected) in [
        (KEY_CASH_EQUITY, 251_234_567),
        (KEY_CASH_COLLATERAL, 250_234_567),
        (KEY_CASH_AVAIL, 240_234_567),
        (KEY_POS_IM, 10_000_000),
        (KEY_POS_MM, 8_000_000),
    ] {
        assert_eq!(of(&coin.own_total, key), Some(expected), "{key}");
    }
    assert_eq!(cross_total(&all.coins), None);
}

#[test]
fn blocked_money_needs_all_three_parts() {
    let row = segregated("BTC").replace("\"spot_reserve\":0.25,", "");
    let all = read_summaries(&[row]);
    let coin = &all.coins[0];
    assert_eq!(coin.blocked, None);
    assert!(coin
        .values
        .as_ref()
        .unwrap()
        .iter()
        .all(|(k, _)| *k != KEY_CASH_BLOCKED));
}

#[test]
fn a_cross_account_has_one_total_and_it_is_never_a_sum() {
    let all = read_summaries(&[
        cross("BTC", "126000.5"),
        cross("USDC", "126000.5"),
        cross("ETH", "126000.5"),
        cross("SOL", "126000.5"),
    ]);
    assert!(all.coins.iter().all(|coin| coin.own_total.is_none()));
    let (values, differs) = cross_total(&all.coins).unwrap();
    assert!(!differs);
    assert_eq!(of(&values, KEY_CASH_EQUITY), Some(12_600_050_000_000));
    assert_eq!(of(&values, KEY_CASH_COLLATERAL), Some(12_590_050_000_000));
    assert_eq!(of(&values, KEY_POS_IM), Some(21_075_000_000));
    assert_eq!(of(&values, KEY_POS_MM), Some(12_025_000_000));
    // Not computed: the exchange has no field for it.
    assert!(values.unwrap().iter().all(|(k, _)| *k != KEY_CASH_AVAIL));
    // The row of USDC, and without it the first by name.
    let chosen = |rows: &[String]| {
        let all = read_summaries(rows);
        let (values, differs) = cross_total(&all.coins).unwrap();
        (of(&values, KEY_CASH_EQUITY), differs)
    };
    let rows = [cross("ETH", "200"), cross("USDC", "100")];
    assert_eq!(chosen(&rows), (Some(100 * UNIT), true));
    let rows = [cross("SOL", "200"), cross("ETH", "200.01")];
    assert_eq!(chosen(&rows), (Some(20_001_000_000), false));
}

#[test]
fn an_unclear_margin_model_has_no_total() {
    let row = segregated("BTC");
    for bad in [
        row.replace("segregated_sm", "isolated"),
        row.replace("\"margin_model\":\"segregated_sm\",", ""),
        row.replace(
            "\"cross_collateral_enabled\":false",
            "\"cross_collateral_enabled\":true",
        ),
        row.replace(
            "\"portfolio_margining_enabled\":false",
            "\"portfolio_margining_enabled\":true",
        ),
    ] {
        let all = read_summaries(&[bad]);
        assert_eq!(all.coins[0].family, None);
        assert_eq!(all.coins[0].own_total, None);
        assert!(!all.notes.is_empty());
    }
}

#[test]
fn numbers_of_balances() {
    let with = |balance: &str| {
        let row = segregated("BTC").replace("\"balance\":2.5", &format!("\"balance\":{balance}"));
        read_summaries(&[row]).coins.remove(0)
    };
    for (text, expected) in [
        ("1e-05", 1_000),
        ("-1e-08", -1),
        ("200.0", 200 * UNIT),
        ("200", 200 * UNIT),
        ("0.00035000000000000005", 35_000),
        ("0.000000005", 1),
        ("90000000000.00000001", 9_000_000_000_000_000_000 + 1),
        ("-0.0", 0),
    ] {
        assert_eq!(
            of(&with(text).values, KEY_CASH_CURRENT),
            Some(expected),
            "{text}"
        );
    }
    // Too large, not a number, missing: the coin is stale, and it is known which one.
    for bad in ["1e12", "92233720369", "\"2.5\"", "null", "true", "{}"] {
        let coin = with(bad);
        assert_eq!((coin.name.as_str(), &coin.values), ("BTC", &None), "{bad}");
    }
}

#[test]
fn a_row_without_a_plain_currency_is_not_one() {
    for row in [
        segregated("BT C"),
        segregated(""),
        segregated("$X"),
        r#"{"balance":1}"#.to_string(),
        "7".to_string(),
    ] {
        let all = read_summaries(std::slice::from_ref(&row));
        assert!(all.is_partial && all.coins.is_empty(), "{row}");
    }
}

/// The size that is published for this text; `None` if it is not understood.
fn size(text: &str) -> Option<i64> {
    let direction = if text.starts_with('-') { "sell" } else { "buy" };
    let found = only(position("BTC-PERPETUAL", "future", direction, text));
    match found {
        Found::Unclear => None,
        Found::Open(_) | Found::Flat(_) => value(&found, KEY_POS_CURRENT).flatten(),
    }
}

/// The noise grows with the size: 1e-10 up to 25,000, then 4e-15 of the size, up to 4e-9.
#[test]
fn the_allowed_noise_grows_with_the_size() {
    for (text, expected) in [
        ("1234567.7999999998", 123_456_780_000_000),
        ("-1234567.7999999998", -123_456_780_000_000),
        // Small, middle and large, just inside.
        ("2.0000000001", 200_000_000),
        ("250000.000000001", 25_000_000_000_000),
        ("-249999.999999999", -25_000_000_000_000),
        ("5000000.000000004", 500_000_000_000_000),
        ("4999999.999999996", 500_000_000_000_000),
        ("90000000000.000000004", 9_000_000_000_000_000_000),
    ] {
        assert_eq!(size(text), Some(expected), "{text}");
    }
    for text in [
        "2.00000000011",
        "250000.0000000011",
        "-249999.9999999989",
        "5000000.0000000040001",
        "4999999.9999999959999",
        "-90000000000.0000000041",
        "1.5e-10",
    ] {
        assert_eq!(size(text), None, "{text}");
    }
}

/// What an exchange prints that adds 1234.1 again and again in binary. The error of such a sum
/// grows with every step. Up to 317 steps it is within the noise. Near 1,000 it is up to
/// 1.4e-8, more than the last decimal place, and then no rule can tell the sum that was meant
/// from its neighbour: such a size is stale, or one unit of the 8th place off.
#[test]
fn running_sums_are_read_as_what_they_mean() {
    let mut sum = 0.0_f64;
    for times in 1..=1_000_i64 {
        sum += 1234.1;
        let text = serde_json::to_string(&sum).unwrap();
        let expected = times * 123_410_000_000;
        let read = size(&text);
        let negative = size(&format!("-{text}"));
        assert_eq!(negative, read.map(|size| -size), "{text}");
        if times <= 317 {
            assert_eq!(read, Some(expected), "{times}: {text}");
        } else {
            let off = read.map_or(0, |size| (size - expected).abs());
            assert!(off <= 1, "{times}: {text}");
        }
    }
}

#[test]
fn a_size_with_the_noise_of_binary_sums() {
    for (text, expected) in [
        ("0.30000000000000004", 30_000_000),
        ("-0.30000000000000004", -30_000_000),
        ("0.29999999999999998", 30_000_000),
        ("5.551115123125783e-17", 0),
        ("-5.551115123125783e-17", 0),
        ("1e-100000", 0),
        // Just inside 1e-10, on both sides.
        ("0.3000000001", 30_000_000),
        ("0.2999999999", 30_000_000),
        ("-2.0000000001", -200_000_000),
        ("1e-10", 0),
        ("3.0000000000000004e2", 30_000_000_000),
        ("30000000000000.004e-15", 3_000_000),
        // A large size.
        ("90000000000.000000000001", 9_000_000_000_000_000_000),
        ("89999999999.99999999999999", 9_000_000_000_000_000_000),
        ("90000000000.0000000002", 9_000_000_000_000_000_000),
    ] {
        assert_eq!(size(text), Some(expected), "{text}");
    }
    for text in [
        "0.30000000011",
        "0.29999999989",
        "-0.30000000011",
        "1.1e-10",
        "0.0000000002",
        "2e-9",
        "0.000000005",
        "1.00000000010000000001",
    ] {
        assert_eq!(size(text), None, "{text}");
    }
}

#[test]
fn nothing_and_empty() {
    let zero = r#"{"currency":"BTC","balance":0,"equity":0.0,"available_withdrawal_funds":0,
        "locked_balance":0,"spot_reserve":0,"additional_reserve":0}"#;
    let coin = read_summaries(&[zero.to_string()]).coins.remove(0);
    assert!(coin.is_nothing && coin.is_empty);
    // Money in options only: no balance, but not nothing.
    let option = zero.replace("\"equity\":0.0", "\"equity\":0.5");
    let coin = read_summaries(&[option]).coins.remove(0);
    assert!(!coin.is_nothing && !coin.is_empty);
}
