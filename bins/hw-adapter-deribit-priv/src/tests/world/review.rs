//! Cases that a review of the program has asked for.

use hw_crypto_priv::Credentials;
use hw_types::keys::KEY_CASH_BLOCKED;

use super::*;
use crate::login::{dial, Api};

const CHANGES: &str = "user.changes.any.any.100ms";
const PORTFOLIO: &str = "user.portfolio.any";

const SLOW_BALANCES: Pace = Pace {
    balances: Duration::from_secs(100),
    ..FAST
};
const ACCEPT_SOON: Pace = Pace {
    accept_anyway: Duration::from_secs(1),
    ..FAST
};
const SHORT_SILENCE: Pace = Pace {
    silence: Duration::from_secs(1),
    ..FAST
};
const SHORT_TRUST: Pace = Pace {
    longest_trust: Duration::from_secs(1),
    ..FAST
};

/// A row of BTC with this balance and this much blocked.
fn blocked(balance: i64, blocked: i64) -> Value {
    let mut row = coin("BTC", balance, "segregated_sm");
    row["locked_balance"] = json!(blocked);
    row
}

#[tokio::test(flavor = "multi_thread")]
async fn too_many_requests_of_one_login_leave_the_others() {
    let mut world = World::started().await;
    world.instead("private/get_positions", 0, Instead::Error(10_028));
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.usual();
    // The first wait is 5 s. The other login must not feel it.
    let began = tokio::time::Instant::now();
    world.wait_asked(1, "private/get_positions", 5).await;
    assert!(began.elapsed() < Duration::from_secs(3));
    assert_eq!(world.see(1, "POS_BTC-PERPETUAL"), live(-5_000));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_waits_for_too_many_requests_begin_again_after_calm() {
    let mut world = World::started().await;
    world.instead("private/get_positions", 0, Instead::Error(10_028));
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.usual();
    world.wait(0, "POS_BTC-PERPETUAL", live(-5_000)).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    world.instead("private/get_positions", 0, Instead::Error(10_028));
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.usual();
    let began = tokio::time::Instant::now();
    world.wait(0, "POS_BTC-PERPETUAL", live(-5_000)).await;
    // 5 s again, not 10 s.
    assert!(began.elapsed() < Duration::from_secs(8));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_list_for_an_account_with_money_proves_nothing() {
    let mut world = World::started().await;
    world.instead("private/get_account_summary", 0, Instead::Error(10_040));
    world.change(|fake| fake.clients[0].summaries.clear());
    world.wait(0, "CASH_MAIN_BTC", stale(2)).await;
    world
        .wait_asked(0, "private/get_account_summaries", 3)
        .await;
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), stale(1_000));
    world.change(|fake| {
        fake.instead.clear();
        let row = coin("USDC", 1_000, "segregated_sm");
        fake.clients[0].single.insert("USDC".into(), row);
    });
    world.wait(0, "CASH_MAIN_USDC", live(1_000)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_currency_whose_answer_cannot_be_read_is_asked_for_less_often() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].summaries.remove(0);
        let mut row = coin("BTC", 7, "segregated_sm");
        row["balance"] = json!("many");
        fake.clients[0].single.insert("BTC".into(), row);
    });
    world.wait(0, "CASH_MAIN_BTC", stale(2)).await;
    let proofs = world.asked(0, "private/get_account_summary");
    world
        .wait_asked(0, "private/get_account_summaries", 8)
        .await;
    assert!(world.asked(0, "private/get_account_summary") <= proofs + 6);
    assert_eq!(world.asked(0, "public/auth"), 1);
}

/// A row as a message can have it, without `margin_model`. `dollars` is the total of a cross
/// account.
fn bare(balance: i64, dollars: Option<i64>) -> Value {
    let mut row = coin("BTC", balance, "segregated_sm");
    let fields = row.as_object_mut().unwrap();
    fields.remove("margin_model");
    fields.remove("cross_collateral_enabled");
    if let Some(dollars) = dollars {
        fields.insert("total_equity_usd".into(), json!(dollars));
    }
    row
}

/// Keep every answer of balances of a login back until a message has overtaken it.
async fn overtaken(world: &World, number: usize, message: Value) {
    world.instead("private/get_account_summaries", number, Instead::Hold);
    // Not one of the other login, from a round before.
    let connection = world.connection(number).unwrap();
    until("a kept answer of this login", || {
        let fake = world.exchange.lock().unwrap();
        fake.held.iter().any(|(of, _)| *of == connection)
    })
    .await;
    world.tell(number, PORTFOLIO, message);
    tokio::time::sleep(Duration::from_millis(100)).await;
    world.release();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_without_a_margin_model_during_every_poll_keep_the_totals_live() {
    let mut world = World::started().await;
    for round in 0..4 {
        overtaken(&world, 0, bare(55 + round, None)).await;
        world.wait(0, "CASH_TOTAL_SEG_BTC", live(55 + round)).await;
    }
    world.usual();
    for round in 0..4 {
        overtaken(&world, 1, bare(2, Some(130_000 + round))).await;
        world
            .wait(1, "CASH_TOTAL_CROSS_USD", live(130_000 + round))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_whose_shape_contradicts_the_model_makes_the_total_stale() {
    let mut world = World::started().await;
    for (number, item, message, before) in [
        (0, "CASH_TOTAL_SEG_BTC", bare(55, Some(1)), 2),
        (1, "CASH_TOTAL_CROSS_USD", bare(55, None), 126_000),
    ] {
        world.instead("private/get_account_summaries", number, Instead::Silence);
        world.tell(number, PORTFOLIO, message);
        world.wait(number, item, stale(before)).await;
        world.usual();
        world.wait(number, item, live(before)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn contradicting_messages_that_never_stop_do_not_keep_a_total_stale_for_ever() {
    let mut world = World::new().await;
    world.pace = &ACCEPT_SOON;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let began = tokio::time::Instant::now();
    let mut was_live = false;
    let mut was_stale = false;
    while !was_live && began.elapsed() < Duration::from_secs(8) {
        overtaken(&world, 0, bare(55, Some(1))).await;
        let total = world.see(0, "CASH_TOTAL_SEG_BTC");
        was_live |= was_stale && total == live(2);
        was_stale |= matches!(total, Some(Seen::Stale(_)));
    }
    assert!(was_stale && was_live, "{was_stale} {was_live}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_that_is_not_authorized_again_and_again_waits_longer_each_time() {
    let world = World::started().await;
    world.instead("private/get_account_summary", 0, Instead::Error(13_009));
    world.change(|fake| {
        fake.clients[0].summaries.remove(0);
    });
    tokio::time::sleep(Duration::from_secs(4)).await;
    let logins = world.asked(0, "public/auth");
    assert!((3..=10).contains(&logins), "{logins} logins");
}

#[tokio::test(flavor = "multi_thread")]
async fn no_connection_is_opened_while_the_limit_of_the_login_is_held() {
    let mut world = World::new().await;
    let shared = std::sync::Arc::new(world.shared("mainnet", [true, true]));
    let login = &shared.settings.logins[0];
    let api = std::sync::Arc::new(Api {
        name: login.name.clone(),
        credentials: Credentials::load(&login.key, &EXCHANGE).unwrap(),
        budget: shared.login_budget(),
        shared: std::sync::Arc::clone(&shared),
    });
    api.budget
        .pause(tokio::time::Instant::now(), Duration::from_secs(2));
    let dialing = tokio::spawn(dial(api, Duration::from_secs(5)));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.socket.count(), 0);
    assert!(dialing.await.unwrap().is_ok());
    assert_eq!(world.socket.count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn blocked_money_of_an_answer_that_is_older_than_a_message() {
    let mut world = World::new().await;
    world.is_limited = true;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|fake| {
        fake.clients[0].summaries[0] = blocked(2, 5);
        fake.instead
            .insert(("private/get_account_summaries", 0), Instead::Hold);
    });
    world.wait_held().await;
    world.instead("private/get_account_summaries", 0, Instead::Silence);
    world.tell(0, PORTFOLIO, blocked(55, 0));
    world.wait(0, "CASH_MAIN_BTC", live(55)).await;
    world.release();
    for _ in 0..LOOKS {
        if world.value(0, "CASH_MAIN_BTC", KEY_CASH_BLOCKED) == live(5) {
            break;
        }
        tokio::time::sleep(LOOK).await;
    }
    assert_eq!(world.value(0, "CASH_MAIN_BTC", KEY_CASH_BLOCKED), live(5));
    assert_eq!(world.see(0, "CASH_MAIN_BTC"), live(55));
}

/// Every answer is older than a message: after a while one is taken all the same.
#[tokio::test(flavor = "multi_thread")]
async fn messages_that_never_stop_do_not_hold_off_the_answers_for_ever() {
    let mut world = World::new().await;
    world.pace = &ACCEPT_SOON;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|fake| {
        fake.clients[0].summaries[0] = blocked(9, 5);
        fake.instead
            .insert(("private/get_account_summaries", 0), Instead::Hold);
    });
    let began = tokio::time::Instant::now();
    let mut was_taken = false;
    while !was_taken && began.elapsed() < Duration::from_secs(8) {
        world.wait_held().await;
        world.tell(0, PORTFOLIO, blocked(55, 0));
        world.wait(0, "CASH_MAIN_BTC", live(55)).await;
        world.release();
        for _ in 0..10 {
            tokio::time::sleep(LOOK).await;
            was_taken |= world.see(0, "CASH_MAIN_BTC") == live(9);
        }
    }
    assert!(was_taken, "no answer was ever taken");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_message_stays_stale_until_a_newer_answer() {
    let mut world = World::new().await;
    world.pace = &ACCEPT_SOON;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|fake| {
        fake.clients[0].summaries[1] = coin("USDC", 9, "segregated_sm");
        fake.instead
            .insert(("private/get_account_summaries", 0), Instead::Hold);
    });
    world.wait_held().await;
    world.instead("private/get_account_summaries", 0, Instead::Silence);
    let mut unreadable = blocked(55, 0);
    // Neither the balance nor the total of the coin can be read.
    unreadable["balance"] = json!("many");
    unreadable["equity"] = json!("many");
    world.tell(0, PORTFOLIO, unreadable);
    world.wait(0, "CASH_MAIN_BTC", stale(2)).await;
    // Also not when answers have been held off for longer than usual.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    world.release();
    world.wait(0, "CASH_MAIN_USDC", live(9)).await;
    assert_eq!(world.see(0, "CASH_MAIN_BTC"), stale(2));
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_BTC"), stale(2));
    world.usual();
    world.wait(0, "CASH_MAIN_BTC", live(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_good_login_forgets_that_one_was_not_authorized() {
    let mut world = World::started().await;
    for _ in 0..2 {
        let logins = world.asked(0, "public/auth");
        // The new login waits until the error is over. A second error in a row is another case.
        world.instead("public/auth", 0, Instead::Hold);
        world.instead("private/get_positions", 0, Instead::Error(13_009));
        world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
        until("a quick new login", || {
            world.asked(0, "public/auth") > logins
        })
        .await;
        world.wait_held().await;
        world.usual();
        world.release();
        world.wait(0, "POS_BTC-PERPETUAL", live(-5_000)).await;
        world.wait(0, "CASH_MAIN_USDC", live(1_000)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_at_the_renewal_stops_the_login() {
    let mut world = World::new().await;
    world.change(|fake| fake.lifetime = 2);
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // The key of the first login now belongs to another account.
    world.change(|fake| fake.clients[0].uid = UIDS[2]);
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.wait(0, "CASH_MAIN_USDC", stale(1_000)).await;
    let logins = world.asked(0, "public/auth");
    world.wait_asked(1, "private/get_positions", 8).await;
    assert_eq!(world.asked(0, "public/auth"), logins);
    assert_eq!(world.see(1, "POS_BTC-PERPETUAL"), live(-5_000));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_before_the_first_load_brings_a_new_load() {
    let mut world = World::new().await;
    // No regular load follows for a long time.
    world.pace = &SLOW_BALANCES;
    world.instead("private/get_account_summaries", 0, Instead::Hold);
    world.start("mainnet", [true, true]).await;
    world.wait_held().await;
    world.usual();
    world.change(|fake| fake.clients[0].summaries[0] = coin("BTC", 55, "segregated_sm"));
    world.tell(0, PORTFOLIO, coin("BTC", 55, "segregated_sm"));
    world.release();
    world.wait(0, "CASH_MAIN_BTC", live(55)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_used_up_limit_does_not_keep_the_heartbeat_answer() {
    let mut world = World::new().await;
    // Ten calls in ten seconds.
    world.credits = Some(5_000);
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Longer than the regular calls take: nothing goes out any more.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let polls = world.asked(0, "private/get_positions");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.asked(0, "private/get_positions"), polls);
    let question = json!({"jsonrpc": "2.0", "method": "heartbeat",
        "params": {"type": "test_request"}});
    // Counted before the question: the answer can come at once.
    let before = world.asked(0, "public/test");
    world
        .socket
        .send(world.connection(0).unwrap(), &question.to_string());
    let began = tokio::time::Instant::now();
    until("public/test", || world.asked(0, "public/test") > before).await;
    assert!(began.elapsed() < Duration::from_secs(3));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_position_that_a_message_opened_stays_although_an_older_answer_lacks_it() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].positions[1]["size"] = json!(9.0);
        fake.clients[0].positions[1]["size_currency"] = json!(9.0);
        fake.instead
            .insert(("private/get_positions", 0), Instead::Hold);
    });
    world.wait_held().await;
    world.instead("private/get_positions", 0, Instead::Silence);
    let opened = position("SOL-PERPETUAL", "future", 40.0, UIDS[0]);
    world.tell(0, CHANGES, json!({"positions": [opened]}));
    world.wait(0, "POS_SOL-PERPETUAL", live(40)).await;
    world.release();
    world.wait(0, "POS_ETH_USDC-PERPETUAL", live(9)).await;
    assert_eq!(world.see(0, "POS_SOL-PERPETUAL"), live(40));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_connection_is_given_up() {
    let mut world = World::new().await;
    world.pace = &SHORT_SILENCE;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    for method in [
        "private/get_positions",
        "private/get_account_summaries",
        "private/list_api_keys",
        "public/get_time",
    ] {
        world.instead(method, 0, Instead::Silence);
    }
    world.wait(0, "CASH_MAIN_USDC", stale(1_000)).await;
    until("the reason", || logged("nothing has come for too long")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_cannot_be_checked_is_not_trusted_for_ever() {
    let mut world = World::new().await;
    world.pace = &SHORT_TRUST;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.instead("private/list_api_keys", 0, Instead::Silence);
    until("the reason", || {
        logged("the key could not be checked for too long")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_without_a_margin_model_makes_only_its_own_total_stale() {
    let mut world = World::started().await;
    let without = |model: &str| {
        let mut row = coin("BTC", 2, model);
        row.as_object_mut().unwrap().remove("margin_model");
        row.as_object_mut()
            .unwrap()
            .remove("cross_collateral_enabled");
        row
    };
    world.change(|fake| fake.clients[0].summaries[0] = without("segregated_sm"));
    world.change(|fake| fake.clients[1].summaries[0] = without("cross_sm"));
    world.wait(0, "CASH_TOTAL_SEG_BTC", stale(2)).await;
    world
        .wait_asked(0, "private/get_account_summaries", 3)
        .await;
    world
        .wait_asked(1, "private/get_account_summaries", 3)
        .await;
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_USDC"), live(1_000));
    assert_eq!(world.see(0, "CASH_MAIN_BTC"), live(2));
    assert_eq!(world.see(1, "CASH_TOTAL_CROSS_USD"), live(126_000));
}
