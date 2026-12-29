//! The stream of the spot wallet: it only makes the loads faster.

use std::time::Duration;

use hw_crypto_priv::test_support::Seen;
use hw_types::complete_load::CASH;
use hw_types::keys::KEY_CASH_CURRENT;
use serde_json::{json, Value};

use super::fake::{
    reply, Bench, Setup, StreamAnswer, SELDOM_LOADED, SELDOM_LOADED_WITH_AGE, SHORT_SILENCE,
};
use super::{live, stale, LONG, UNIT};
use crate::api::{CM_ACCOUNT, SPOT};

/// Longer than every interval, age and retry of these tests.
const LONGER: Duration = Duration::from_secs(8);

fn position(coin: &str, free: &str) -> Value {
    json!({"e": "outboundAccountPosition", "u": Bench::now_ms(),
           "B": [{"a": coin, "f": free, "l": "0"}]})
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_is_published_at_once_and_orders_are_dropped() {
    let mut bench = Bench::start(Setup::default()).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.wait_subscriptions(1).await;
    let (_, request) = bench.subscriptions();
    let filter = &request.unwrap()["params"]["filter"];
    assert_eq!(
        filter["e"],
        json!([
            "balanceUpdate",
            "externalLockUpdate",
            "outboundAccountPosition"
        ])
    );
    bench.settle(Duration::from_millis(300)).await;
    bench.send(&json!({"e": "executionReport", "s": "HIDDENSYMBOL", "c": "HIDDEN"}));
    bench.change(|state| state.accounts[0].spot[0]["free"] = json!("8.5"));
    bench.send(&position("BTC", "8.5"));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(17 * UNIT / 2))
        .await;
    assert_eq!(bench.subscriptions().0, 1);
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_difference_only_causes_a_load() {
    // No regular load can bring the new balance.
    let setup = Setup {
        pace: &SELDOM_LOADED,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.wait_subscriptions(1).await;
    bench.settle(Duration::from_millis(300)).await;
    let loads = bench.count(SPOT.call.path);
    bench.change(|state| state.accounts[0].spot[0]["free"] = json!("3.5"));
    bench.send(&json!({"e": "balanceUpdate", "a": "BTC", "d": "100", "T": Bench::now_ms()}));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(4 * UNIT))
        .await;
    assert!(bench.count(SPOT.call.path) > loads);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_or_a_missed_event_ends_in_a_new_subscription() {
    let mut bench = Bench::start(Setup::default()).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.wait_subscriptions(1).await;
    bench.settle(Duration::from_millis(300)).await;
    bench.cut();
    bench.wait_subscriptions(2).await;
    // Two loads later, a change that no event told shows that the stream lost something.
    bench.settle(LONG).await;
    bench.change(|state| state.accounts[0].spot[0]["free"] = json!("9.5"));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(10 * UNIT))
        .await;
    bench.wait_subscriptions(3).await;
    bench.send(&json!({"e": "eventStreamTerminated"}));
    bench.wait_subscriptions(4).await;
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn everything_is_right_with_the_stream_refused() {
    let setup = Setup {
        stream: StreamAnswer::Refused,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.wait_subscriptions(1).await;
    bench.change(|state| state.accounts[0].spot[0]["free"] = json!("5.5"));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(6 * UNIT))
        .await;
    let loads = bench.count(SPOT.call.path);
    bench.settle(LONG).await;
    assert!(bench.count(SPOT.call.path) >= loads + 5);
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(6 * UNIT)
    );
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_without_the_filter_is_asked_again_without_it() {
    let setup = Setup {
        stream: StreamAnswer::NoFilter,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench.wait_subscriptions(2).await;
    let (_, request) = bench.subscriptions();
    assert_eq!(request.unwrap()["params"].get("filter"), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_stream_of_an_empty_account_is_no_fault() {
    // Several times as long as the silence that would end a connection without pongs.
    let setup = Setup {
        pace: &SHORT_SILENCE,
        ..Setup::empty()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT, live(0))
        .await;
    bench.wait_subscriptions(1).await;
    bench.settle(LONGER).await;
    assert_eq!(bench.subscriptions().0, 1);
    assert_eq!(bench.see(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT), live(0));
    assert_eq!(bench.hubs[0].complete().map(|c| c & CASH), Some(CASH));
    assert_eq!(bench.count(CM_ACCOUNT.call.path), 0);
}

/// A stream event that claims to be newer than anything a load can say.
fn from_the_future(free: &str) -> Value {
    json!({"e": "outboundAccountPosition", "u": Bench::now_ms() + 3_600_000,
           "B": [{"a": "BTC", "f": free, "l": "0"}]})
}

#[tokio::test(flavor = "multi_thread")]
async fn loads_win_over_a_message_that_they_contradict_three_times() {
    for claimed in ["9", "0"] {
        let mut bench = Bench::start(Setup::default()).await;
        bench
            .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
            .await;
        bench.wait_subscriptions(1).await;
        bench.settle(Duration::from_millis(300)).await;
        bench.send(&from_the_future(claimed));
        let told = match claimed {
            "0" => Some(Seen::Closed),
            _ => live(9 * UNIT),
        };
        bench.wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, told).await;
        bench
            .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
            .await;
        bench.wait_subscriptions(2).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_does_not_keep_old_balances_live_while_the_loads_fail() {
    let setup = Setup {
        pace: &SELDOM_LOADED_WITH_AGE,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.wait_subscriptions(1).await;
    bench.settle(Duration::from_millis(300)).await;
    let broken = reply(503, &json!({"code": -1007}));
    bench.change(|state| state.instead.push((SPOT.call.path, 0, broken)));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, stale(2 * UNIT))
        .await;
}
