//! The funding wallet, the P2P wallet and the overview of all wallets.

use hw_crypto_priv::test_support::Seen;
use hw_types::complete_load::{CASH, LIMITS, POSITIONS};
use hw_types::keys::{KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_CURRENT};
use serde_json::{json, Value};

use super::fake::{reply, Bench, Setup, RENEWING};
use super::{live, LONG, UNIT};
use crate::api::{FUNDING, P2P, PERMISSIONS};
use hw_crypto_priv::test_support::Reply;

pub(super) fn row(asset: &str, amounts: [&str; 4]) -> Value {
    let [free, locked, freeze, withdrawing] = amounts;
    json!({"asset": asset, "free": free, "locked": locked, "freeze": freeze,
           "withdrawing": withdrawing, "btcValuation": "0.1"})
}

fn funded() -> Setup {
    let mut setup = Setup::default();
    // ASSUMED: a share has the same fields as a coin, and `stockTicker`.
    let mut share = row("EQ_AAPL", ["2.5", "1", "0", "0"]);
    share["stockTicker"] = json!("AAPL");
    setup.accounts[0].funding = json!([row("USDT", ["10", "1", "2", "3"]), share]);
    setup
}

#[tokio::test(flavor = "multi_thread")]
async fn coins_and_shares_of_the_funding_wallet_are_read_with_post() {
    let mut bench = Bench::start(funded()).await;
    let items = [
        ("CASH_FUND_USDT", KEY_CASH_CURRENT, 16 * UNIT),
        ("CASH_FUND_USDT", KEY_CASH_AVAIL, 10 * UNIT),
        ("CASH_FUND_USDT", KEY_CASH_BLOCKED, 6 * UNIT),
        ("CASH_FUND_EQ_AAPL", KEY_CASH_CURRENT, 7 * UNIT / 2),
    ];
    for (item, key, value) in items {
        bench.wait(0, item, key, live(value)).await;
    }
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    // Two whole answers without the row close it.
    bench.change(|state| state.accounts[0].funding = json!([]));
    bench
        .wait(0, "CASH_FUND_USDT", KEY_CASH_CURRENT, Some(Seen::Closed))
        .await;
    bench.assert_no_violations();
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_that_no_item_can_carry_is_not_bent() {
    let mut setup = funded();
    let odd = row("EQ_A.B", ["1", "0", "0", "0"]);
    setup.accounts[0].funding.as_array_mut().unwrap().push(odd);
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_FUND_USDT", KEY_CASH_CURRENT, live(16 * UNIT))
        .await;
    bench.settle(LONG).await;
    let holdings: Vec<&str> = bench.hubs[0].holdings().collect();
    assert!(
        !holdings.iter().any(|path| path.contains("FUND_EQ_A_")),
        "{holdings:?}"
    );
    assert_eq!(bench.hubs[0].complete().map(|c| c & CASH), Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn no_post_after_a_check_that_fails_and_none_on_demo() {
    let setup = Setup {
        pace: &RENEWING,
        ..funded()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_FUND_USDT", KEY_CASH_CURRENT, live(16 * UNIT))
        .await;
    bench.change(|state| {
        let down = reply(500, &json!({"code": -1000}));
        state.instead.push((PERMISSIONS.call.path, 0, down));
    });
    bench.settle(LONG).await;
    let asked = bench.count(FUNDING.path);
    bench.settle(LONG).await;
    assert_eq!(bench.count(FUNDING.path), asked);
    bench.assert_no_violations();

    let demo = Setup {
        is_demo: true,
        ..funded()
    };
    let mut demo = Bench::start(demo).await;
    demo.wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    demo.settle(LONG).await;
    assert_eq!(demo.count(FUNDING.path), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_p2p_wallet_that_binance_does_not_have_yet_is_no_fault() {
    let mut setup = funded();
    let absent = Reply {
        status: 404,
        body: "<html>HIDDEN</html>".to_string(),
    };
    setup.instead.push((P2P.call.path, 0, absent));
    let mut bench = Bench::start(setup).await;
    bench.wait_asked(P2P.call.path, 1).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.settle(LONG).await;
    // Asked again rarely, and everything else stays complete and live.
    assert_eq!(bench.count(P2P.call.path), 1);
    assert_eq!(bench.hubs[0].complete(), Some(POSITIONS | CASH | LIMITS));
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(2 * UNIT)
    );
    let holdings: Vec<&str> = bench.hubs[0].holdings().collect();
    assert!(
        !holdings.iter().any(|path| path.contains("P2P")),
        "{holdings:?}"
    );
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_p2p_wallet_is_published_like_the_funding_wallet() {
    let mut setup = funded();
    setup.accounts[0].p2p = json!([row("USDT", ["150", "25", "0", "0"])]);
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_P2P_USDT", KEY_CASH_CURRENT, live(175 * UNIT))
        .await;
    bench
        .wait(0, "CASH_P2P_USDT", KEY_CASH_BLOCKED, live(25 * UNIT))
        .await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.assert_no_violations();
}
