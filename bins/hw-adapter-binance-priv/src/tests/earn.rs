//! Simple Earn, whose answers come in pages.

use std::time::Duration;

use hw_crypto_priv::test_support::Seen;
use hw_types::complete_load::{CASH, POSITIONS};
use hw_types::keys::{KEY_CASH_BLOCKED, KEY_CASH_CURRENT};
use serde_json::json;
use tokio::time::Instant;

use super::fake::{reply, Bench, Setup};
use super::{live, stale, LONG, UNIT};
use crate::api::{EARN_FLEXIBLE, EARN_LOCKED};

fn earning() -> Setup {
    let mut setup = Setup::default();
    setup.accounts[0].earn_flexible = vec![
        json!({"asset": "BTC", "totalAmount": "1.25"}),
        json!({"asset": "ETH", "totalAmount": "3"}),
        json!({"asset": "BTC", "totalAmount": "0.75"}),
    ];
    setup.accounts[0].earn_locked = vec![json!({"asset": "BNB", "amount": "4"})];
    setup
}

#[tokio::test(flavor = "multi_thread")]
async fn every_page_is_read_and_each_coin_is_summed() {
    let mut bench = Bench::start(earning()).await;
    let items = [
        ("CASH_EARNF_BTC", KEY_CASH_CURRENT, 2 * UNIT),
        ("CASH_EARNF_ETH", KEY_CASH_CURRENT, 3 * UNIT),
        ("CASH_EARNL_BNB", KEY_CASH_CURRENT, 4 * UNIT),
        ("CASH_EARNL_BNB", KEY_CASH_BLOCKED, 4 * UNIT),
    ];
    for (item, key, value) in items {
        bench.wait(0, item, key, live(value)).await;
    }
    bench
        .wait_complete(0, POSITIONS | CASH | hw_types::complete_load::LIMITS)
        .await;
    // Redeemed: two whole answers without the coin close it.
    bench.change(|state| {
        state.accounts[0].earn_flexible.remove(1);
    });
    bench
        .wait(0, "CASH_EARNF_ETH", KEY_CASH_CURRENT, Some(Seen::Closed))
        .await;
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_total_that_changes_between_the_pages_closes_nothing() {
    let mut bench = Bench::start(earning()).await;
    bench
        .wait(0, "CASH_EARNF_ETH", KEY_CASH_CURRENT, live(3 * UNIT))
        .await;
    bench.change(|state| {
        state.accounts[0].earn_flexible.remove(1);
        state.accounts[0].earn_total_grows = true;
    });
    bench
        .wait(0, "CASH_EARNF_ETH", KEY_CASH_CURRENT, stale(3 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(
        bench.see(0, "CASH_EARNF_ETH", KEY_CASH_CURRENT),
        stale(3 * UNIT)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn earn_that_the_key_may_not_read_is_left_out_and_not_complete() {
    let mut setup = earning();
    let refused = reply(401, &json!({"code": -2015, "msg": "HIDDEN text"}));
    setup.instead.push((EARN_FLEXIBLE.call.path, 0, refused));
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_EARNL_BNB", KEY_CASH_CURRENT, live(4 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(bench.hubs[0].complete().map(|c| c & CASH), Some(0));
    assert_eq!(bench.see(0, "CASH_EARNF_BTC", KEY_CASH_CURRENT), None);
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(2 * UNIT)
    );
    assert_eq!(bench.count(EARN_FLEXIBLE.call.path), 1);
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn demo_has_no_earn_to_ask_for() {
    let setup = Setup {
        is_demo: true,
        ..earning()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(bench.count(EARN_FLEXIBLE.call.path), 0);
    assert_eq!(bench.count(EARN_LOCKED.call.path), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_position_that_two_pages_list_is_not_counted_twice() {
    let mut setup = Setup::default();
    let btc = json!({"asset": "BTC", "totalAmount": "1", "productId": "BTC001"});
    let eth = json!({"asset": "ETH", "totalAmount": "3", "productId": "ETH001"});
    setup.accounts[0].earn_flexible = vec![btc.clone(), eth];
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_EARNF_BTC", KEY_CASH_CURRENT, live(UNIT))
        .await;
    bench.change(|state| state.accounts[0].earn_flexible = vec![btc.clone(), btc]);
    bench
        .wait(0, "CASH_EARNF_ETH", KEY_CASH_CURRENT, stale(3 * UNIT))
        .await;
    // Nothing of such an answer is shown, and it is asked for again at once.
    assert_eq!(
        bench.see(0, "CASH_EARNF_BTC", KEY_CASH_CURRENT),
        stale(UNIT)
    );
    let asked = bench.count(EARN_FLEXIBLE.call.path);
    let began = Instant::now();
    bench.wait_asked(EARN_FLEXIBLE.call.path, asked + 2).await;
    // The regular loads are 5 s apart.
    assert!(began.elapsed() < Duration::from_secs(5));
}
