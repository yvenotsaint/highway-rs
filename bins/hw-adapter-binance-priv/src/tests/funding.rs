//! The funding wallet, the P2P wallet and the overview of all wallets.

use hw_crypto_priv::test_support::Seen;
use hw_types::account::account_status;
use hw_types::complete_load::{CASH, LIMITS, POSITIONS};
use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_CURRENT, KEY_POS_CURRENT, KEY_STATUS,
};
use serde_json::{json, Value};

use super::fake::{reply, Bench, Setup, OFTEN_LOOKED, RENEWING};
use super::{live, LONG, UNIT};
use crate::api::{FUNDING, OVERVIEW, P2P, PERMISSIONS, UM_POSITIONS};
use hw_crypto_priv::test_support::Reply;
use std::time::Duration;
use tokio::time::Instant;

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

fn wallet(name: &str, balance: &str) -> Value {
    json!({"activate": true, "walletName": name, "balance": balance})
}

#[tokio::test(flavor = "multi_thread")]
async fn money_in_a_wallet_that_is_not_read_makes_cash_incomplete() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    setup.accounts[0].overview = json!([
        wallet("Spot", "1.5"),
        wallet("Funding", "0.2"),
        wallet("Copy Trading", "0.00000001"),
        wallet("Trading Bots", "0"),
        wallet("Something New", "7"),
    ]);
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    bench.settle(LONG).await;
    assert_eq!(bench.hubs[0].complete(), Some(POSITIONS | LIMITS));
    assert!(bench.logged("Copy Trading"));
    assert!(bench.logged("Something New"));
    assert!(!bench.logged("Trading Bots has"));
    assert!(!bench.logged("Funding has"));
    assert!(!bench.logged("0.00000001"));
    bench.change(|state| state.accounts[0].overview = json!([wallet("Spot", "1.5")]));
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.assert_no_secrets();
}

async fn an_overview_that_fails(status: u16, code: i64) {
    let mut setup = funded();
    let down = reply(status, &json!({"code": code, "msg": "HIDDEN text"}));
    setup.instead.push((OVERVIEW.call.path, 0, down));
    let mut bench = Bench::start(setup).await;
    bench.wait_asked(OVERVIEW.call.path, 1).await;
    // Nobody knows whether there is money elsewhere.
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    bench.settle(LONG).await;
    assert_eq!(bench.hubs[0].complete(), Some(POSITIONS | LIMITS));
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(2 * UNIT)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_good_overview_makes_the_cash_complete() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    let down = reply(500, &json!({"code": -1000, "msg": "HIDDEN text"}));
    setup.instead.push((OVERVIEW.call.path, 0, down));
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    bench.change(|state| state.instead.clear());
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overview_that_is_down_disturbs_nothing() {
    an_overview_that_fails(500, -1000).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overview_that_the_key_may_not_read_disturbs_nothing() {
    an_overview_that_fails(401, -2015).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn money_that_comes_later_into_an_unread_wallet_takes_complete_back() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.change(|state| {
        state.accounts[0].overview = json!([wallet("Late Money", "1")]);
    });
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    bench.settle(LONG).await;
    assert_eq!(bench.hubs[0].complete(), Some(POSITIONS | LIMITS));
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(2 * UNIT)
    );
}

fn copying() -> Value {
    json!([wallet("Copy Trading", "1")])
}

/// Money that is not read, then loaded anew, and the overview is down.
#[tokio::test(flavor = "multi_thread")]
async fn unread_money_stays_incomplete_while_the_overview_fails() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    setup.accounts[0].overview_once = true;
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.change(|state| state.accounts[0].overview = copying());
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    bench.settle(LONG).await;
    assert_eq!(bench.hubs[0].complete(), Some(POSITIONS | LIMITS));
}

#[tokio::test(flavor = "multi_thread")]
async fn unread_is_taken_back_only_after_three_empty_overviews() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    setup.accounts[0].overview = copying();
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    let asked = |bench: &Bench| bench.count(OVERVIEW.call.path);
    for empty in [1, 2] {
        let before = asked(&bench);
        // Then the wallet is there again, however long the test takes to look.
        bench.change(|state| state.accounts[0].empty_overviews = empty);
        bench.wait_asked(OVERVIEW.call.path, before + empty).await;
        bench.settle(Duration::from_millis(200)).await;
        assert_eq!(
            bench.hubs[0].complete(),
            Some(POSITIONS | LIMITS),
            "{empty}"
        );
        bench
            .wait_asked(OVERVIEW.call.path, before + empty + 1)
            .await;
    }
    let before = asked(&bench);
    bench.change(|state| state.accounts[0].overview = json!([]));
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    assert!(asked(&bench) >= before + 3, "{}", asked(&bench) - before);
}

#[tokio::test(flavor = "multi_thread")]
async fn wallets_are_known_by_their_names_of_after_the_changes() {
    let mut setup = funded();
    setup.accounts[0].p2p = json!([row("USDT", ["1", "0", "0", "0"])]);
    setup.accounts[0].overview = json!([
        wallet("stocks  account", "1"),
        wallet("P2P", "1"),
        wallet(" SPOT", "1"),
    ]);
    let mut bench = Bench::start(setup).await;
    bench.wait_asked(OVERVIEW.call.path, 1).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.settle(LONG).await;
    assert_eq!(bench.hubs[0].complete(), Some(POSITIONS | CASH | LIMITS));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_that_nobody_knows_is_called_unknown() {
    let mut setup = funded();
    setup.accounts[0].overview = json!([wallet("Moon Vault", "1")]);
    let mut bench = Bench::start(setup).await;
    bench.wait_asked(OVERVIEW.call.path, 1).await;
    bench.wait_complete(0, POSITIONS | LIMITS).await;
    assert!(bench.logged("the wallet name Moon Vault is unknown"));
    assert!(!bench.logged("Moon Vault has money that is not read"));
}

#[tokio::test(flavor = "multi_thread")]
async fn money_that_is_only_locked_frozen_or_leaving_stays_open() {
    let mut setup = funded();
    setup.accounts[0].funding = json!([
        row("BNB", ["0", "1", "0", "0"]),
        row("ETH", ["0", "0", "2", "0"]),
        row("BTC", ["0", "0", "0", "4"]),
    ]);
    let mut bench = Bench::start(setup).await;
    for (item, sum) in [
        ("CASH_FUND_BNB", 1),
        ("CASH_FUND_ETH", 2),
        ("CASH_FUND_BTC", 4),
    ] {
        let held = live(sum * UNIT);
        bench.wait(0, item, KEY_CASH_CURRENT, held).await;
        bench.wait(0, item, KEY_CASH_BLOCKED, held).await;
    }
}

/// One answer without a row closes nothing: the second one does.
#[tokio::test(flavor = "multi_thread")]
async fn one_answer_without_a_row_does_not_close_it() {
    let mut bench = Bench::start(funded()).await;
    let item = "CASH_FUND_USDT";
    let size = -250_000_000;
    bench.wait(0, item, KEY_CASH_CURRENT, live(16 * UNIT)).await;
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(size))
        .await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.change(|state| {
        state.accounts[0].funding = json!([]);
        state.accounts[0]
            .um_positions
            .retain(|p| p["symbol"] != "ETHUSDT");
        state.then_down.push((FUNDING.path, 0));
        state.then_down.push((UM_POSITIONS.call.path, 0));
    });
    bench.settle(LONG).await;
    assert_ne!(
        bench.see(0, item, KEY_CASH_CURRENT),
        Some(Seen::Closed),
        "funding"
    );
    assert_ne!(
        bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT),
        Some(Seen::Closed),
        "positions"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_p2p_wallet_that_goes_away_empty_does_not_go_stale_later() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    bench.wait_asked(P2P.call.path, 2).await;
    let absent = Reply {
        status: 404,
        body: "<html></html>".to_string(),
    };
    bench.change(|state| state.instead.push((P2P.call.path, 0, absent)));
    let asked = bench.count(P2P.call.path);
    bench.wait_asked(P2P.call.path, asked + 1).await;
    // Longer than its age limit of three loads.
    bench.settle(LONG).await;
    bench.settle(LONG).await;
    // The log is that of all tests, and on a busy computer the news can be late before that.
    let complete = Some(Seen::Live(account_status::COMPLETE));
    assert_eq!(bench.see(0, "ACCOUNT", KEY_STATUS), complete);
}

fn down_overview(bench: &Bench) {
    let down = reply(500, &json!({"code": -1000, "msg": "HIDDEN text"}));
    bench.change(|state| state.instead.push((OVERVIEW.call.path, 0, down)));
}

async fn wait_status(bench: &mut Bench, want: i64) {
    let seen = Some(Seen::Live(want));
    bench.wait(0, "ACCOUNT", KEY_STATUS, seen).await;
}

/// Money moved into a wallet that is not read would be noticed by no load.
#[tokio::test(flavor = "multi_thread")]
async fn an_overview_that_stops_working_makes_the_account_incomplete_after_three_intervals() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    wait_status(&mut bench, account_status::COMPLETE).await;
    let failed = Instant::now();
    down_overview(&bench);
    let incomplete = Some(Seen::Live(account_status::INCOMPLETE));
    // On a busy computer the other wallets, loaded ten times a second, can be late too. Only the
    // overview keeps the account incomplete.
    let since = loop {
        wait_status(&mut bench, account_status::INCOMPLETE).await;
        let since = failed.elapsed();
        bench.settle(Duration::from_secs(1)).await;
        if bench.see(0, "ACCOUNT", KEY_STATUS) == incomplete {
            break since;
        }
    };
    // An interval is 2 seconds here, and the last good one can be one interval old.
    assert!(since >= Duration::from_secs(3), "{since:?}");
    bench.change(|state| state.instead.clear());
    wait_status(&mut bench, account_status::COMPLETE).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_overview_grows_old_also_after_the_account_is_loaded_anew() {
    let mut setup = funded();
    setup.pace = &OFTEN_LOOKED;
    setup.accounts[0].info["isFutureEnabled"] = json!(false);
    let mut bench = Bench::start(setup).await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    down_overview(&bench);
    bench.change(|state| state.accounts[0].info["isFutureEnabled"] = json!(true));
    bench.wait_asked(UM_POSITIONS.call.path, 1).await;
    wait_status(&mut bench, account_status::INCOMPLETE).await;
}
