//! What a review and a demo account have shown to be wrong.

use std::time::Duration;

use hw_crypto_priv::test_support::Seen;
use hw_types::complete_load::{CASH, LIMITS, POSITIONS};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_POS_CURRENT};
use serde_json::{json, Value};
use tokio::time::Instant;

use super::fake::{
    cm_position, reply, um_position, Bench, Setup, SELDOM_CHECKED, SHORT_TRUST, UIDS,
};
use super::{deadline, live, stale, LONG, UNIT};
use crate::api::{PERMISSIONS, SPOT, UM_CONFIG, UM_POSITIONS};

fn modes(hedge: bool, multi_assets: bool) -> Value {
    json!({"dualSidePosition": hedge, "multiAssetsMargin": multi_assets})
}

#[tokio::test(flavor = "multi_thread")]
async fn dollar_totals_never_stand_as_usdt_after_the_mode_changes() {
    let setup = Setup {
        pace: &SELDOM_CHECKED,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    let (usdt, usd) = ("CASH_TOTAL_USDM_USDT", "CASH_TOTAL_USDM_USD");
    bench.wait(0, usdt, KEY_CASH_EQUITY, live(500 * UNIT)).await;
    bench.change(|state| {
        state.accounts[0].config = modes(false, true);
        state.accounts[0].um_equity = "777";
    });
    let end = deadline();
    while bench.see(0, usd, KEY_CASH_EQUITY) != live(777 * UNIT) {
        assert_ne!(bench.see(0, usdt, KEY_CASH_EQUITY), live(777 * UNIT));
        assert!(Instant::now() < end, "no totals in USD");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    bench
        .wait(0, usdt, KEY_CASH_EQUITY, Some(Seen::Closed))
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_hedge_mode_is_seen_by_the_next_load() {
    for is_portfolio in [false, true] {
        let mut setup = Setup {
            pace: &SELDOM_CHECKED,
            ..Setup::default()
        };
        if is_portfolio {
            setup.accounts[0].info["isPortfolioMarginRetailEnabled"] = json!(true);
            setup.accounts[0].portfolio = json!({"accountType": "PM_2"});
        }
        let mut bench = Bench::start(setup).await;
        bench
            .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(-250_000_000))
            .await;
        bench.change(|state| {
            state.accounts[0].config = modes(true, false);
            state.accounts[0].um_positions = vec![um_position("ETHUSDT", "LONG", "1")];
            state.accounts[0].cm_positions.clear();
        });
        bench
            .wait(0, "POS_ETHUSDT_L", KEY_POS_CURRENT, live(UNIT))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_usdt_balance_that_goes_missing_is_stale_and_not_zero() {
    let mut bench = Bench::start(Setup::default()).await;
    bench
        .wait(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT, live(150 * UNIT))
        .await;
    bench.change(|state| {
        state.accounts[0].spot.remove(1);
    });
    bench
        .wait(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT, stale(150 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(
        bench.see(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT),
        stale(150 * UNIT)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unread_options_of_portfolio_margin_are_never_complete() {
    let mut setup = Setup::default();
    setup.accounts[0].info["isPortfolioMarginRetailEnabled"] = json!(true);
    setup.accounts[0].info["isOptionsEnabled"] = json!(true);
    setup.accounts[0].portfolio = json!({"accountType": "PM_2"});
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_PM_USDT", KEY_CASH_CURRENT, live(120 * UNIT))
        .await;
    bench.wait_complete(0, LIMITS).await;
    bench.settle(LONG).await;
    assert_eq!(
        bench.hubs[0].complete().map(|c| c & (CASH | POSITIONS)),
        Some(0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_futures_setting_stops_only_the_futures() {
    let mut setup = Setup::default();
    let broken = reply(503, &json!({"code": -1007}));
    setup.instead.push((UM_CONFIG.call.path, 0, broken));
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(2 * UNIT)
    );
    assert_eq!(bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT), None);
    bench.change(|state| state.instead.clear());
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(-250_000_000))
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_failing_wallet_does_not_hurry_the_others() {
    let mut setup = Setup::default();
    let broken = reply(503, &json!({"code": -1007}));
    setup.instead.push((UM_POSITIONS.call.path, 0, broken));
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    let before = bench.count(SPOT.call.path);
    let began = Instant::now();
    bench.settle(LONG).await;
    // Every 500 ms, and the checks every 700 ms; a hurried one would come every 50 ms.
    let loads = bench.count(SPOT.call.path) - before;
    let most = usize::try_from(began.elapsed().as_millis() / 160).unwrap();
    assert!(loads <= most, "{loads} loads of spot, not {most}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_option_closes_and_an_unexpired_one_is_stale() {
    let mut setup = Setup::default();
    setup.accounts[0].info["isOptionsEnabled"] = json!(true);
    let option = |symbol: &str| {
        json!({"symbol": symbol, "side": "LONG", "quantity": "1", "entryPrice": "1",
               "markPrice": "1", "unrealizedPNL": "0"})
    };
    let (old, new) = ("BTC-200101-100000-C", "BTC-991231-100000-C");
    setup.accounts[0].option_positions = json!([option(old), option(new)]);
    let mut bench = Bench::start(setup).await;
    let (old, new) = (format!("POS_{old}"), format!("POS_{new}"));
    bench.wait(0, &old, KEY_POS_CURRENT, live(UNIT)).await;
    bench.wait(0, &new, KEY_POS_CURRENT, live(UNIT)).await;
    bench.change(|state| state.accounts[0].option_positions = json!([]));
    bench
        .wait(0, &old, KEY_POS_CURRENT, Some(Seen::Closed))
        .await;
    bench.wait(0, &new, KEY_POS_CURRENT, stale(UNIT)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn coin_m_is_complete_and_a_delivered_contract_closes() {
    let mut setup = Setup {
        contracts: vec!["BTCUSD_PERP", "BTCUSD_261225", "ETHUSD_PERP"],
        ..Setup::default()
    };
    setup.accounts[0].cm_positions = vec![
        cm_position("BTCUSD_PERP", "0"),
        cm_position("BTCUSD_261225", "3"),
        cm_position("ETHUSD_PERP", "0"),
    ];
    let mut bench = Bench::start(setup).await;
    let item = "POS_BTCUSD_261225";
    bench.wait(0, item, KEY_POS_CURRENT, live(3 * UNIT)).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    // Missing while it still exists: nothing is known.
    bench.change(|state| {
        state.accounts[0].cm_positions.remove(1);
    });
    bench.wait(0, item, KEY_POS_CURRENT, stale(3 * UNIT)).await;
    // Delivered.
    bench.change(|state| state.contracts.retain(|c| *c != "BTCUSD_261225"));
    bench
        .wait(0, item, KEY_POS_CURRENT, Some(Seen::Closed))
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn too_many_requests_stop_the_pool_and_close_nothing() {
    let mut bench = Bench::start(Setup::default()).await;
    let size = -250_000_000;
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(size))
        .await;
    let limited = reply(429, &json!({"code": -1003, "msg": "HIDDEN text"}));
    bench.change(|state| state.instead.push((UM_POSITIONS.call.path, 0, limited)));
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, stale(size))
        .await;
    let asked = bench.count(UM_POSITIONS.call.path);
    bench.settle(Duration::from_secs(2)).await;
    assert_eq!(bench.count(UM_POSITIONS.call.path), asked);
    // The other pools go on.
    bench.change(|state| state.accounts[0].spot[0]["free"] = json!("9.5"));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(10 * UNIT))
        .await;
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_that_shows_another_account_stops() {
    let mut bench = Bench::start(Setup::default()).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.change(|state| {
        state.accounts[0].uid = UIDS[2];
        state.accounts[0].spot[0]["free"] = json!("9.5");
    });
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, stale(2 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        stale(2 * UNIT)
    );
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_cannot_be_checked_for_too_long_is_not_trusted() {
    let setup = Setup {
        pace: &SHORT_TRUST,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    let broken = reply(503, &json!({"code": -1007}));
    bench.change(|state| state.instead.push((PERMISSIONS.call.path, 0, broken)));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, stale(2 * UNIT))
        .await;
    let loads = bench.count(SPOT.call.path);
    bench.settle(LONG).await;
    assert_eq!(bench.count(SPOT.call.path), loads);
}
