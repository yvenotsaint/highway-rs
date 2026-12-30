//! The whole program against an invented Binance on this computer.

mod earn;
mod fake;
mod faults;
mod funding;
mod keys;
mod stream;

use std::time::Duration;

use hw_crypto_priv::test_support::Seen;
use hw_types::complete_load::{CASH, LIMITS, POSITIONS};
use hw_types::keys::{
    KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_DEBT, KEY_CASH_EQUITY, KEY_LIMIT_VALUE,
    KEY_POS_CURRENT, KEY_POS_LEVERAGE,
};
use hw_types::Names;
use serde_json::{json, Value};
use tokio::time::Instant;

use self::fake::{reply, um_position, Bench, Setup, UIDS};
use crate::api::{
    CM_ACCOUNT, CROSS, INFO, ISOLATED, PERMISSIONS, PORTFOLIO, SPOT, UM_ACCOUNT, UM_CONFIG,
    UM_POSITIONS,
};

const UNIT: i64 = 100_000_000;
/// Longer than every limit of age in these tests.
const LONG: Duration = Duration::from_secs(4);

fn live(size: i64) -> Option<Seen> {
    Some(Seen::Live(size))
}

fn stale(size: i64) -> Option<Seen> {
    Some(Seen::Stale(Some(size)))
}

#[tokio::test(flavor = "multi_thread")]
async fn every_wallet_is_published_with_its_items() {
    let mut bench = Bench::start(Setup::default()).await;
    let items = [
        ("CASH_SPOT_USDT", KEY_CASH_CURRENT, 150 * UNIT),
        ("CASH_SPOT_BTC", KEY_CASH_CURRENT, 2 * UNIT),
        ("CASH_USDM_USDT", KEY_CASH_CURRENT, 500 * UNIT),
        ("CASH_TOTAL_USDM_USDT", KEY_CASH_EQUITY, 500 * UNIT),
        ("CASH_COINM_BTC", KEY_CASH_CURRENT, UNIT / 2),
        ("POS_ETHUSDT", KEY_POS_CURRENT, -250_000_000),
        ("POS_ETHUSDT", KEY_POS_LEVERAGE, 20),
        ("LIMIT_POS_ETHUSDT", KEY_LIMIT_VALUE, 1_000_000 * UNIT),
        ("POS_BTCUSD_PERP", KEY_POS_CURRENT, 40 * UNIT),
    ];
    for (item, key, value) in items {
        bench.wait(0, item, key, live(value)).await;
    }
    // Every contract that exists is listed, so everything of the futures is complete.
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    let names = bench.hubs[0].names("PRIV.C001.BN_1.POS_BTCUSD_PERP");
    let expected = Names {
        code: "BTCUSD_PERP".into(),
        name: String::new(),
        currency: "BTC".into(),
        unit: "contract".into(),
    };
    assert_eq!(names, Some(&expected));
    // A coin with nothing in it is not a holding.
    let holdings: Vec<&str> = bench.hubs[0].holdings().collect();
    assert!(
        !holdings.iter().any(|path| path.ends_with("_LDO")),
        "{holdings:?}"
    );
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_account_stays_live_with_one_cash_item() {
    let mut bench = Bench::start(Setup::empty()).await;
    bench
        .wait(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT, live(0))
        .await;
    bench.wait_complete(0, POSITIONS | CASH | LIMITS).await;
    let checks = bench.count(PERMISSIONS.call.path);
    bench.settle(LONG).await;
    assert_eq!(bench.see(0, "CASH_SPOT_USDT", KEY_CASH_CURRENT), live(0));
    assert_eq!(bench.hubs[0].holdings().count(), 1);
    assert!(bench.count(PERMISSIONS.call.path) > checks);
    // No futures wallet, so nothing of them is asked.
    assert_eq!(bench.count(UM_POSITIONS.call.path), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_with_a_further_right_reads_nothing_else() {
    for right in ["enableFutures", "enableWithdrawals", "enableSomethingNew"] {
        let mut setup = Setup::default();
        setup.accounts[0].rights[right] = json!(true);
        let mut bench = Bench::start(setup).await;
        bench.wait_asked(PERMISSIONS.call.path, 1).await;
        bench.settle(Duration::from_millis(500)).await;
        assert_eq!(bench.hubs[0].holdings().count(), 0, "{right}");
        assert_eq!(bench.count(INFO.call.path), 0, "{right}");
        assert_eq!(bench.count(SPOT.call.path), 0, "{right}");
        bench.assert_no_secrets();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_gets_a_right_stops_and_the_other_login_goes_on() {
    let mut bench = Bench::start(Setup::two_logins()).await;
    for login in 0..2 {
        bench
            .wait(login, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
            .await;
    }
    bench.change(|state| state.accounts[0].rights["enableMargin"] = json!(true));
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, stale(2 * UNIT))
        .await;
    bench.change(|state| state.accounts[1].spot[0]["free"] = json!("7"));
    bench
        .wait(1, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(15 * UNIT / 2))
        .await;
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        stale(2 * UNIT)
    );
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_that_the_file_lacks_is_not_published() {
    let mut setup = Setup::two_logins();
    setup.accounts[0].uid = UIDS[2];
    let mut bench = Bench::start(setup).await;
    bench
        .wait(1, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.settle(Duration::from_millis(500)).await;
    assert_eq!(bench.hubs[0].holdings().count(), 0);
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn positions_close_only_with_proof() {
    let mut bench = Bench::start(Setup::default()).await;
    let um = |bench: &mut Bench, item: &str| bench.see(0, item, KEY_POS_CURRENT);
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(-250_000_000))
        .await;
    bench
        .wait(0, "POS_BTCUSD_PERP", KEY_POS_CURRENT, live(40 * UNIT))
        .await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    bench.change(|state| {
        state.accounts[0].um_positions.clear();
        state.accounts[0].cm_positions.clear();
        state.accounts[0].spot.remove(0);
    });
    // USD-M lists only what is open: two answers without it prove that it is closed.
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, Some(Seen::Closed))
        .await;
    // For COIN-M and for a coin of the spot wallet a missing row proves nothing.
    bench
        .wait(0, "POS_BTCUSD_PERP", KEY_POS_CURRENT, stale(40 * UNIT))
        .await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, stale(2 * UNIT))
        .await;
    assert_eq!(um(&mut bench, "POS_ETHUSDT"), Some(Seen::Closed));
    // A zero row is a proof.
    bench.change(|state| {
        state.accounts[0].cm_positions = vec![fake::cm_position("BTCUSD_PERP", "0")];
        state.accounts[0]
            .spot
            .insert(0, fake::spot("BTC", "0", "0"));
    });
    bench
        .wait(0, "POS_BTCUSD_PERP", KEY_POS_CURRENT, Some(Seen::Closed))
        .await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, Some(Seen::Closed))
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_side_that_is_missing_beside_a_listed_symbol_is_stale() {
    let mut setup = Setup::default();
    setup.accounts[0].config = json!({"dualSidePosition": true, "multiAssetsMargin": false});
    setup.accounts[0].um_positions = vec![
        um_position("ETHUSDT", "LONG", "1"),
        um_position("ETHUSDT", "SHORT", "-2"),
    ];
    setup.accounts[0].cm_positions.clear();
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "POS_ETHUSDT_S", KEY_POS_CURRENT, live(-2 * UNIT))
        .await;
    bench
        .wait(0, "POS_ETHUSDT_L", KEY_POS_CURRENT, live(UNIT))
        .await;
    // The zero row of the other mode is no close of anything.
    bench.change(|state| {
        state.accounts[0].um_positions = vec![
            um_position("ETHUSDT", "BOTH", "0"),
            um_position("ETHUSDT", "LONG", "1"),
        ];
    });
    bench
        .wait(0, "POS_ETHUSDT_S", KEY_POS_CURRENT, stale(-2 * UNIT))
        .await;
    bench.settle(LONG).await;
    assert_eq!(
        bench.see(0, "POS_ETHUSDT_S", KEY_POS_CURRENT),
        stale(-2 * UNIT)
    );
    assert_eq!(bench.see(0, "POS_ETHUSDT_L", KEY_POS_CURRENT), live(UNIT));
    assert_eq!(bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wallet_that_the_key_may_not_read_is_left_out() {
    let mut setup = Setup::default();
    let refused = reply(401, &json!({"code": -2015, "msg": "HIDDEN text"}));
    setup.instead.push((UM_CONFIG.call.path, 0, refused));
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    // The account is loaded, without the futures.
    bench.wait_complete(0, 0).await;
    assert_eq!(bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT), None);
    assert_eq!(bench.count(UM_POSITIONS.call.path), 0);
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_load_never_closes_and_grows_stale() {
    let mut bench = Bench::start(Setup::default()).await;
    let size = -250_000_000;
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(size))
        .await;
    let broken = reply(503, &json!({"code": -1007, "msg": "HIDDEN text"}));
    bench.change(|state| state.instead.push((UM_POSITIONS.call.path, 0, broken)));
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, stale(size))
        .await;
    assert_eq!(
        bench.see(0, "CASH_SPOT_BTC", KEY_CASH_CURRENT),
        live(2 * UNIT)
    );
    bench.change(|state| state.instead.clear());
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(size))
        .await;
    // An answer that has not the known form closes nothing either.
    let odd = reply(200, &json!({"rows": []}));
    bench.change(|state| state.instead.push((UM_POSITIONS.call.path, 0, odd)));
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, stale(size))
        .await;
    bench.settle(LONG).await;
    assert_eq!(bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT), stale(size));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ban_stops_the_requests_of_all_logins() {
    let mut bench = Bench::start(Setup::two_logins()).await;
    bench
        .wait(1, "CASH_SPOT_BTC", KEY_CASH_CURRENT, live(2 * UNIT))
        .await;
    let banned = reply(418, &json!({"code": -1003, "msg": "HIDDEN text"}));
    bench.change(|state| state.instead.push((SPOT.call.path, 0, banned)));
    // The loads of the other login stop with them, and it grows stale.
    bench
        .wait(1, "CASH_SPOT_BTC", KEY_CASH_CURRENT, stale(2 * UNIT))
        .await;
    let asked = bench.asked();
    bench.settle(Duration::from_secs(1)).await;
    assert_eq!(bench.asked(), asked);
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_key_signs_and_demo_keys_skip_only_the_rights() {
    let setup = Setup {
        is_demo: true,
        is_ed25519: true,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(-250_000_000))
        .await;
    for path in [PERMISSIONS.call.path, INFO.call.path] {
        assert_eq!(bench.count(path), 0, "{path}");
    }
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_hub_gets_everything_again() {
    let mut bench = Bench::start(Setup::default()).await;
    bench
        .wait(0, "POS_BTCUSD_PERP", KEY_POS_CURRENT, live(40 * UNIT))
        .await;
    bench.hubs[0].restart().unwrap();
    bench
        .wait(0, "POS_BTCUSD_PERP", KEY_POS_CURRENT, live(40 * UNIT))
        .await;
}

fn deadline() -> Instant {
    // Generous, for a busy computer.
    Instant::now() + Duration::from_secs(30)
}

fn values(rows: &[Value]) -> Value {
    Value::Array(rows.to_vec())
}

#[tokio::test(flavor = "multi_thread")]
async fn margin_and_options_are_published_and_never_complete() {
    let mut setup = Setup::default();
    setup.accounts[0].info["isMarginEnabled"] = json!(true);
    setup.accounts[0].info["isOptionsEnabled"] = json!(true);
    let mut bench = Bench::start(setup).await;
    let option = "POS_BTC-270326-100000-C";
    let items = [
        ("CASH_CROSS_BNB", KEY_CASH_DEBT, UNIT),
        ("CASH_TOTAL_CROSS_BTC", KEY_CASH_EQUITY, UNIT / 2),
        ("CASH_TOTAL_CROSS_USDT", KEY_CASH_COLLATERAL, 900 * UNIT),
        ("CASH_ISO_ETHBTC_ETH", KEY_CASH_CURRENT, 2 * UNIT),
        ("CASH_OPT_USDT", KEY_CASH_CURRENT, 70 * UNIT),
        ("CASH_TOTAL_OPT_USDT", KEY_CASH_EQUITY, 71 * UNIT),
        (option, KEY_POS_CURRENT, 3 * UNIT / 10),
    ];
    for (item, key, value) in items {
        bench.wait(0, item, key, live(value)).await;
    }
    bench.wait_complete(0, LIMITS).await;
    bench.change(|state| {
        state.accounts[0].cross["userAssets"] = json!([]);
        state.accounts[0].option_positions = json!([]);
    });
    // A missing row proves nothing here.
    bench
        .wait(0, "CASH_CROSS_BNB", KEY_CASH_DEBT, stale(UNIT))
        .await;
    bench
        .wait(0, option, KEY_POS_CURRENT, stale(3 * UNIT / 10))
        .await;
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn portfolio_margin_is_read_by_its_own_calls_only() {
    let mut setup = Setup::default();
    setup.accounts[0].info["isPortfolioMarginRetailEnabled"] = json!(true);
    setup.accounts[0].info["isMarginEnabled"] = json!(true);
    setup.accounts[0].portfolio = json!({"accountType": "PM_2"});
    let mut bench = Bench::start(setup).await;
    let items = [
        ("CASH_PM_USDT", KEY_CASH_CURRENT, 120 * UNIT),
        ("CASH_TOTAL_PM_USD", KEY_CASH_EQUITY, 1_000 * UNIT),
        ("CASH_SPOT_BTC", KEY_CASH_CURRENT, 2 * UNIT),
        ("POS_ETHUSDT", KEY_POS_CURRENT, -250_000_000),
    ];
    for (item, key, value) in items {
        bench.wait(0, item, key, live(value)).await;
    }
    bench.settle(LONG).await;
    assert_eq!(
        bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT),
        live(-250_000_000)
    );
    for path in [UM_ACCOUNT, UM_POSITIONS, CM_ACCOUNT, CROSS, ISOLATED] {
        assert_eq!(bench.count(path.call.path), 0, "{}", path.call.path);
    }
    // Both answers lack it: after two of them it is closed.
    bench.change(|state| state.accounts[0].um_positions.clear());
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, Some(Seen::Closed))
        .await;
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn pm_pro_and_span_accounts_are_refused() {
    for kind in ["PM_1", "PM_3"] {
        let mut setup = Setup::default();
        setup.accounts[0].info["isPortfolioMarginRetailEnabled"] = json!(false);
        setup.accounts[0].portfolio = json!({"accountType": kind});
        let mut bench = Bench::start(setup).await;
        bench.wait_asked(PORTFOLIO.call.path, 1).await;
        bench.settle(Duration::from_millis(500)).await;
        assert_eq!(bench.hubs[0].holdings().count(), 0, "{kind}");
        assert_eq!(bench.count(SPOT.call.path), 0, "{kind}");
    }
}
