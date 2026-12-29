//! What the stream changes, and that the program is right without it.

use super::*;

const CHANGES: &str = "user.changes.any.any.100ms";

/// Only the positions are read; the rest of a message is never looked at.
fn changes(positions: Vec<Value>) -> Value {
    json!({"instrument_name": "BTC-PERPETUAL", "orders": "HIDDEN",
        "trades": [{"order_id": "HIDDEN"}], "positions": positions})
}

#[tokio::test(flavor = "multi_thread")]
async fn the_channels_follow_the_account() {
    let mut world = World::new().await;
    world.is_limited = true;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    until("both subscriptions", || {
        world.exchange.lock().unwrap().channels.len() == 2
    })
    .await;
    let fake = world.exchange.lock().unwrap();
    let has = |number: usize, name: &str| fake.channels[&number].iter().any(|c| c == name);
    for name in [
        "user.portfolio.any",
        "user.lock",
        "user.liquidation",
        "platform_state",
    ] {
        assert!(has(0, name) && has(1, name), "{name}");
    }
    assert!(!has(0, CHANGES) && has(1, CHANGES));
    // Both are sub accounts.
    assert!(!has(0, "user.isolated.liquidation"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_stream_or_channel_leaves_the_loads() {
    let mut world = World::new().await;
    world.instead("private/subscribe", 0, Instead::Error(13_021));
    world.change(|fake| fake.refused_channel = Some(CHANGES));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.change(|fake| {
        let bought = position("BTC-PERPETUAL", "future", 70.0, UIDS[0]);
        fake.clients[0].positions[0] = bought;
    });
    world.wait(0, "POS_BTC-PERPETUAL", live(70)).await;
    until("the line about the channel", || {
        logged("is refused; the loads go on")
    })
    .await;
    assert_eq!(world.asked(0, "public/auth"), 1);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_about_a_position_is_shown_at_once() {
    let mut world = World::started().await;
    let uid = UIDS[0];
    // No load answers any more, so only the message can change anything.
    world.instead("private/get_positions", 0, Instead::Silence);
    let flat = position("BTC-PERPETUAL", "future", 0.0, uid);
    let more = position("ETH_USDC-PERPETUAL", "future", 8.0, uid);
    world.tell(0, CHANGES, changes(vec![flat, more]));
    world.wait(0, "POS_ETH_USDC-PERPETUAL", live(8)).await;
    // Zero, not yet closed: the message has no order mark.
    assert_eq!(world.see(0, "POS_BTC-PERPETUAL"), live(0));
    world.change(|fake| {
        fake.clients[0].positions.remove(0);
        fake.clients[0].positions[0]["size"] = json!(8.0);
        fake.clients[0].positions[0]["size_currency"] = json!(8.0);
    });
    world.usual();
    world.wait(0, "POS_BTC-PERPETUAL", CLOSED).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_asked_before_a_message_does_not_undo_it() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].positions[1]["size"] = json!(9.0);
        fake.clients[0].positions[1]["size_currency"] = json!(9.0);
        fake.instead
            .insert(("private/get_positions", 0), Instead::Hold);
    });
    world.wait_held().await;
    world.instead("private/get_positions", 0, Instead::Silence);
    let told = position("BTC-PERPETUAL", "future", 70.0, UIDS[0]);
    world.tell(0, CHANGES, changes(vec![told]));
    world.wait(0, "POS_BTC-PERPETUAL", live(70)).await;
    world.release();
    // The answer has arrived: it brings the other position.
    world.wait(0, "POS_ETH_USDC-PERPETUAL", live(9)).await;
    assert_eq!(world.see(0, "POS_BTC-PERPETUAL"), live(70));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_balance_of_a_message_stays_over_an_older_answer() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].summaries[1] = coin("USDC", 9, "segregated_sm");
        fake.instead
            .insert(("private/get_account_summaries", 0), Instead::Hold);
    });
    world.wait_held().await;
    world.instead("private/get_account_summaries", 0, Instead::Silence);
    world.tell(0, "user.portfolio.any", coin("BTC", 55, "segregated_sm"));
    world.wait(0, "CASH_MAIN_BTC", live(55)).await;
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_BTC"), live(55));
    world.release();
    world.wait(0, "CASH_MAIN_USDC", live(9)).await;
    assert_eq!(world.see(0, "CASH_MAIN_BTC"), live(55));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_before_the_first_load_is_loaded_again() {
    let mut world = World::new().await;
    world.instead("private/get_account_summaries", 0, Instead::Hold);
    world.start("mainnet", [true, true]).await;
    world.wait_held().await;
    world.usual();
    world.tell(0, "user.portfolio.any", coin("BTC", 55, "segregated_sm"));
    world.release();
    world.wait_loaded(0).await;
    world.wait(0, "CASH_MAIN_BTC", live(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_and_other_messages() {
    let mut world = World::started().await;
    world.tell(0, "user.isolated.liquidation", json!({}));
    until("the line about isolated positions", || {
        logged("isolated positions that this program cannot see")
    })
    .await;
    world.tell(0, "platform_state", json!({"maintenance": false}));
    let loads = world.asked(0, "private/get_positions");
    world.tell(0, "user.lock", json!({"currency": "BTC", "locked": true}));
    until("a new load", || {
        world.asked(0, "private/get_positions") > loads
    })
    .await;
    assert_eq!(world.see(0, "POS_BTC-PERPETUAL"), live(-5_000));
    world.tell(0, "platform_state", json!({"maintenance": true}));
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    assert_eq!(world.see(1, "POS_BTC-PERPETUAL"), live(-5_000));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_about_another_account_is_not_published() {
    let mut world = World::started().await;
    let other = position("BTC-PERPETUAL", "future", 123.0, UIDS[1]);
    world.instead("private/get_positions", 0, Instead::Silence);
    world.tell(0, CHANGES, changes(vec![other]));
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_is_renewed_before_it_ends_and_nothing_gets_stale() {
    let mut world = World::new().await;
    world.change(|fake| fake.lifetime = 2);
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    // Twice, so that the second connection has been used and replaced.
    world.wait_asked(0, "public/auth", 2).await;
    for number in [0, 1] {
        assert_eq!(world.see(number, "POS_BTC-PERPETUAL"), live(-5_000));
        assert_eq!(world.hubs[number].complete(), Some(POSITIONS | CASH));
    }
    assert!(!logged("no new connection"));
    world.check_log();
}
