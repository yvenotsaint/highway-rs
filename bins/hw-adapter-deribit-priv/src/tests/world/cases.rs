use std::fs;
use std::path::PathBuf;

use hw_crypto_priv::{Credentials, KeySource};

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn two_accounts_are_loaded_with_their_items() {
    let mut world = World::started().await;
    for number in [0, 1] {
        assert_eq!(world.see(number, "POS_BTC-PERPETUAL"), live(-5_000));
        assert_eq!(world.see(number, "POS_ETH_USDC-PERPETUAL"), live(3));
        let option = world.see(number, "POS_BTC-26MAR27-60000-C");
        assert_eq!(option, Some(Seen::Live(40_000_000)));
        // Futures and options take their profit from different fields.
        let profit = world.value(number, "POS_BTC-PERPETUAL", KEY_POS_VM);
        assert_eq!(profit, live(1));
        let profit = world.value(number, "POS_BTC-26MAR27-60000-C", KEY_POS_VM);
        assert_eq!(profit, live(2));
        assert_eq!(world.see(number, "CASH_MAIN_BTC"), live(2));
        assert_eq!(world.see(number, "CASH_MAIN_USDC"), live(1_000));
    }
    // Segregated: a total for each coin. Cross: one in dollars, never a sum.
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_BTC"), live(2));
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_USDC"), live(1_000));
    assert_eq!(world.see(0, "CASH_TOTAL_CROSS_USD"), None);
    assert_eq!(world.see(1, "CASH_TOTAL_CROSS_USD"), live(126_000));
    assert_eq!(world.see(1, "CASH_TOTAL_SEG_BTC"), None);
    let names = world.hubs[0].names(&World::path(0, "POS_BTC-PERPETUAL"));
    let names = names.map(|n| (n.code.as_str(), n.currency.as_str(), n.unit.as_str()));
    assert_eq!(names, Some(("BTC-PERPETUAL", "BTC", "USD")));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_key_or_an_unknown_account_does_not_disturb_the_other_login() {
    let mut world = World::new().await;
    world.start("mainnet", [false, true]).await;
    world.wait_loaded(1).await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);

    world.change(|fake| fake.clients[0].uid = UIDS[2]);
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(1).await;
    until("the lookup of the account", || {
        logged("the accounts file lacks the account of this key")
    })
    .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_with_any_right_to_change_is_refused() {
    let read = "account:read trade:read";
    for (scope, max_scope) in [
        (format!("{read} trade:read_write"), read.to_string()),
        (format!("{read} something:new"), read.to_string()),
        ("trade:read".to_string(), read.to_string()),
        // The token is read only, but the key is not.
        (
            read.to_string(),
            "account:read trade:read_write".to_string(),
        ),
        (read.to_string(), format!("{read} something:new")),
    ] {
        let mut world = World::new().await;
        world.change(|fake| {
            fake.clients[0].scope = scope;
            fake.clients[0].max_scope = max_scope;
        });
        world.start("mainnet", [true, true]).await;
        world.wait_loaded(1).await;
        until("the check", || world.asked(0, "public/auth") > 0).await;
        world.wait_asked(1, "private/get_positions", 3).await;
        world.hubs[0].drain();
        assert_eq!(world.hubs[0].holdings().count(), 0);
        assert_eq!(world.asked(0, "private/get_positions"), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_gets_more_rights_is_not_used_any_more() {
    let mut world = World::started().await;
    world.change(|fake| fake.clients[0].max_scope = "account:read trade:read_write".into());
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), stale(1_000));
    assert_eq!(world.see(1, "POS_BTC-PERPETUAL"), live(-5_000));
    assert_eq!(world.hubs[0].complete(), None);
    // A refused key is not tried again soon.
    let logins = world.asked(0, "public/auth");
    world.wait_asked(1, "private/get_positions", 5).await;
    assert_eq!(world.asked(0, "public/auth"), logins);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_never_closes_anything() {
    let mut world = World::started().await;
    world.change(|fake| fake.clients[0].positions.clear());
    world.instead("private/get_positions", 0, Instead::Error(10_040));
    // Three in a row: the connection is given up, and all is stale.
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.wait(0, "CASH_MAIN_USDC", live(1_000)).await;
    assert_ne!(world.see(0, "POS_BTC-PERPETUAL"), CLOSED);
    assert_eq!(world.see(1, "POS_BTC-PERPETUAL"), live(-5_000));
    // Really empty: gone after two answers.
    world.usual();
    world.wait(0, "POS_BTC-PERPETUAL", CLOSED).await;
    world.wait(0, "POS_ETH_USDC-PERPETUAL", CLOSED).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_position_is_not_closed_if_the_second_answer_fails() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].positions.remove(0);
        fake.instead
            .insert(("private/get_positions", 0), Instead::After(1, 10_040));
    });
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.usual();
    world.wait(0, "POS_BTC-PERPETUAL", CLOSED).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_and_a_reopening_while_it_runs() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].positions.remove(1);
        fake.clients[0].positions[0]["size"] = json!(0);
        fake.clients[0].positions[0]["direction"] = json!("zero");
    });
    world.wait(0, "POS_BTC-PERPETUAL", CLOSED).await;
    world.wait(0, "POS_ETH_USDC-PERPETUAL", CLOSED).await;
    world.change(|fake| {
        let uid = fake.clients[0].uid;
        fake.clients[0].positions = vec![position("BTC-PERPETUAL", "future", 70.0, uid)];
    });
    world.wait(0, "POS_BTC-PERPETUAL", live(70)).await;
}

/// Nothing open and nothing held, for longer than every time limit of the program.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_account_stays_connected_and_live() {
    let mut world = World::new().await;
    world.change(|fake| {
        for client in &mut fake.clients {
            client.positions.clear();
        }
        fake.clients[0].summaries = vec![coin("BTC", 0, "segregated_sm")];
        fake.clients[1].summaries = vec![coin("USDC", 0, "cross_sm")];
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.wait(0, "CASH_MAIN_USDC", live(0)).await;
    world.wait(1, "CASH_MAIN_USDC", live(0)).await;
    // The longest limit is the age of balances, 35 s.
    tokio::time::sleep(Duration::from_secs(37)).await;
    for number in [0, 1] {
        assert_eq!(world.see(number, "CASH_MAIN_USDC"), live(0));
        assert_eq!(world.asked(number, "public/auth"), 1);
        assert_eq!(world.hubs[number].complete(), Some(POSITIONS | CASH));
    }
    assert_eq!(world.see(0, "CASH_MAIN_BTC"), None);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_currency_that_disappears_is_asked_for() {
    let mut world = World::started().await;
    // It is stale first, and stays so while the question fails.
    world.instead("private/get_account_summary", 0, Instead::Error(10_040));
    world.change(|fake| {
        fake.clients[0].summaries.remove(0);
    });
    world.wait(0, "CASH_MAIN_BTC", stale(2)).await;
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_BTC"), stale(2));
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), live(1_000));
    // Asked again with growing waits, over the same connection.
    let proofs = world.asked(0, "private/get_account_summary");
    world
        .wait_asked(0, "private/get_account_summaries", 8)
        .await;
    assert!(world.asked(0, "private/get_account_summary") <= proofs + 6);
    assert_eq!(world.asked(0, "public/auth"), 1);
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), live(1_000));
    // Money is left in it.
    world.change(|fake| {
        fake.instead.clear();
        let row = coin("BTC", 7, "segregated_sm");
        fake.clients[0].single.insert("BTC".into(), row);
    });
    world.wait(0, "CASH_MAIN_BTC", live(7)).await;
    world
        .wait_asked(0, "private/get_account_summaries", 3)
        .await;
    assert_eq!(world.see(0, "CASH_MAIN_BTC"), live(7));
    // Now it is empty.
    world.change(|fake| fake.clients[0].single.clear());
    world.wait(0, "CASH_MAIN_BTC", CLOSED).await;
    world.wait(0, "CASH_TOTAL_SEG_BTC", CLOSED).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_margin_model_replaces_the_totals() {
    let mut world = World::started().await;
    world.change(|fake| {
        fake.clients[0].summaries = vec![coin("BTC", 2, "cross_sm"), coin("USDC", 9, "cross_sm")];
    });
    world.wait(0, "CASH_TOTAL_CROSS_USD", live(126_000)).await;
    world.wait(0, "CASH_TOTAL_SEG_BTC", stale(2)).await;
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), live(9));
    assert_eq!(world.see(0, "CASH_TOTAL_SEG_USDC"), stale(1_000));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_connection_makes_the_account_stale_at_once_and_a_new_one_loads_it() {
    let mut world = World::started().await;
    let first = world.connection(0).unwrap();
    // The next login gets no answer, so the stale state can be seen.
    world.instead("public/auth", usize::MAX, Instead::Silence);
    world.socket.cut(first);
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), stale(1_000));
    assert_eq!(world.see(1, "POS_BTC-PERPETUAL"), live(-5_000));
    world.usual();
    world.wait(0, "POS_BTC-PERPETUAL", live(-5_000)).await;
    assert!(world.connection(0) > Some(first));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_heartbeat_question_is_answered() {
    let mut world = World::started().await;
    let connection = world.connection(0).unwrap();
    let question = json!({"jsonrpc": "2.0", "method": "heartbeat",
        "params": {"type": "test_request"}});
    // Counted before the question: the answer can come at once.
    let before = world.asked(0, "public/test");
    world.socket.send(connection, &question.to_string());
    until("public/test", || world.asked(0, "public/test") > before).await;
    // An answer that nobody waits for changes nothing.
    let answer = json!({"jsonrpc": "2.0", "id": 999_999, "result": [], "testnet": false});
    world.socket.send(connection, &answer.to_string());
    until("the line about the answer", || {
        logged("an answer without a waiting request")
    })
    .await;
    assert_eq!(world.see(0, "POS_BTC-PERPETUAL"), live(-5_000));
}

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_and_too_many_requests_make_all_stale_and_wait() {
    for code in [11_051, 10_028, 13_025] {
        let mut world = World::started().await;
        world.instead("private/get_positions", 0, Instead::Error(code));
        world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
        world.usual();
        let logins = world.asked(0, "public/auth");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(world.asked(0, "public/auth"), logins, "{code}");
        assert_eq!(world.see(0, "CASH_MAIN_USDC"), stale(1_000));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_of_another_account_is_never_published() {
    let mut world = World::started().await;
    world.change(|fake| {
        let other = position("BTC-PERPETUAL", "future", 123.0, UIDS[1]);
        fake.clients[0].positions = vec![other];
    });
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    until("the log", || logged("a position is about another account")).await;
    assert_eq!(world.see(0, "CASH_MAIN_USDC"), stale(1_000));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_holding_that_is_not_understood_is_stale_and_the_others_go_on() {
    let mut world = World::started().await;
    world.change(|fake| {
        let uid = fake.clients[0].uid;
        let positions = &mut fake.clients[0].positions;
        // Not exact, and too far from a size with 8 places to be noise.
        positions[0]["size"] = json!(1e-9);
        positions.push(position("INVENTED-1JAN27", "future", 1.0, uid));
        positions[1]["size"] = json!(4.0);
        positions[1]["size_currency"] = json!(4.0);
    });
    world.wait(0, "POS_BTC-PERPETUAL", stale(-5_000)).await;
    world.wait(0, "POS_ETH_USDC-PERPETUAL", live(4)).await;
    // Registered without any value, so that it counts as there.
    let path = World::path(0, "POS_INVENTED-1JAN27");
    until("the registration", || {
        world.hubs[0].drain();
        world.hubs[0].holdings().any(|holding| holding == path)
    })
    .await;
    assert!(!matches!(
        world.see(0, "POS_INVENTED-1JAN27"),
        Some(Seen::Live(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_either_side_loses_nothing() {
    let mut world = World::started().await;
    world.hubs[0].restart().unwrap();
    world.wait(0, "POS_BTC-PERPETUAL", live(-5_000)).await;

    world.stop().await;
    world.change(|fake| {
        fake.clients[0].positions.remove(0);
    });
    world.hubs[0].restart().unwrap();
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Not mentioned, so `hw-core` closes what it has from before.
    assert_eq!(world.see(0, "POS_BTC-PERPETUAL"), None);
    assert_eq!(world.see(0, "POS_ETH_USDC-PERPETUAL"), live(3));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_for_limits_asks_for_no_positions() {
    let mut world = World::new().await;
    world.is_limited = true;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world
        .wait_asked(0, "private/get_account_summaries", 3)
        .await;
    assert_eq!(world.see(0, "POS_BTC-PERPETUAL"), None);
    assert_eq!(world.asked(0, "private/get_positions"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_answer_of_the_other_network_is_refused() {
    let mut world = World::new().await;
    world.change(|fake| fake.testnet = true);
    world.start("mainnet", [true, true]).await;
    until("the refusal", || {
        logged("the exchange is not the network of the settings")
    })
    .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);
    world.start("testnet", [true, true]).await;
    world.wait_loaded(0).await;
}

#[test]
fn there_is_no_demo_network_and_the_examples_can_be_read() {
    let deploy = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
    let file = |name: &str| deploy.join(format!("hw-adapter-deribit-priv{name}.toml"));
    let mut settings = Settings::load(&file(".example"), &EXCHANGE).unwrap();
    assert_eq!(settings.logins.len(), 1);
    let accounts = file(".accounts.example");
    let directory = || Directory::load(&accounts, &EXCHANGE).unwrap();
    assert!(Shared::new(settings.clone(), directory()).is_ok());
    let folder = Folder::new();
    let demo = fs::read_to_string(file(".example"))
        .unwrap()
        .replace("network = \"testnet\"", "network = \"demo\"");
    settings = Settings::load(&folder.write("demo.toml", &demo), &EXCHANGE).unwrap();
    let refused = Shared::new(settings, directory()).err().unwrap();
    assert!(refused.to_string().contains("no demo network"));
    // A copy, because git does not keep who may read a file.
    let key = fs::read_to_string(file(".key.example")).unwrap();
    let source = KeySource::File(folder.write("key.toml", &key));
    Credentials::load(&source, &EXCHANGE).unwrap();
}
