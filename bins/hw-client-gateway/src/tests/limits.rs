//! What one client, user or address can take from the others, and how long a login lasts.

use std::net::{IpAddr, Ipv4Addr};

use hw_access::AccessPolicy;
use hw_proto::encode_subscribe_classes;
use hw_types::stream_class::CLASS_KV;

use super::access::{until_answer, user, File};
use super::clients::Ws;
use super::*;
use crate::auth::Verdict;

const SPOT: &str = "SIM.SPOT.DEMO";
const ALL: &str = "show = ['*', 'PRIV.*']";

fn ask(ws: &mut Ws, id: u32, pattern: &str) {
    ws.send(|b| encode_subscribe_classes(b, id, 0, u128::MAX, CLASS_KV, pattern));
}

fn has_private(ws: &mut Ws) {
    ask(ws, 1, "PRIV.*");
    ws.find(|msg| matches!(msg, ServerMsg::SubAck { .. }).then_some(()));
}

fn rules(file: &File) -> RbacPolicy {
    let text = std::fs::read_to_string(&file.0).unwrap();
    RbacPolicy::from_access(Arc::new(AccessPolicy::from_text(&text).unwrap()))
}

fn close_code_of(program: &Program, token: &str) -> u16 {
    let mut ws = Ws::connect(program);
    ws.login(token);
    ws.close_code()
}

#[test]
fn one_user_cannot_take_all_connections_to_the_hub() {
    let file = File::with(&[
        ("public", ALL),
        ("alice", ALL),
        ("bob", ALL),
        ("carol", ALL),
    ]);
    for has_file in [true, false] {
        let hub = Hub::with_rules("127.0.0.1:0", &[SPOT], rules(&file));
        let settings = Settings {
            private: true,
            max_private: 3,
            max_private_per_user: 2,
            ..settings()
        };
        let watcher = has_file.then(|| Watcher::open(file.0.clone()).unwrap());
        let program = Program::launch(hub.addr, "public", settings, watcher);
        wait_for("ready", || program.shared.is_ready());
        let mut alice: Vec<_> = (0..2).map(|_| user(&program, "alice")).collect();
        alice.iter_mut().for_each(has_private);
        let mut third = user(&program, "alice");
        ask(&mut third, 1, "PRIV.*");
        assert_eq!(third.close_code(), 4011);
        // Without private data there is no such limit.
        let mut public = user(&program, "alice");
        assert_eq!(public.subscribe(1, CLASS_KV, SPOT), 1);

        let mut bob = user(&program, "bob");
        has_private(&mut bob);
        let mut carol = user(&program, "carol");
        ask(&mut carol, 1, "PRIV.*");
        assert_eq!(carol.close_code(), 4013);

        // Who goes makes room.
        drop(alice);
        wait_for("room", || program.shared.places.total() == 2);
        has_private(&mut user(&program, "carol"));
    }
}

#[test]
fn a_user_removed_at_the_hub_is_disconnected_without_an_access_file() {
    let file = File::with(&[("public", ALL), ("alice", ALL), ("carol", ALL)]);
    let hub = Hub::with_rules("127.0.0.1:0", &[SPOT], rules(&file));
    let settings = Settings {
        recheck: Duration::from_millis(100),
        ..settings()
    };
    let program = Program::with(hub.addr, "public", settings);
    wait_for("ready", || program.shared.is_ready());
    let mut alice = user(&program, "alice");
    let mut carol = user(&program, "carol");
    std::thread::sleep(Duration::from_millis(500));
    until_answer(&mut alice, 1);
    file.write(&[("public", ALL), ("carol", ALL)]);
    hub.rules.send(rules(&file)).unwrap();
    assert_eq!(alice.close_code(), 4001);
    until_answer(&mut carol, 2);
    // Nobody can say anything about the token now.
    drop(hub);
    std::thread::sleep(Duration::from_millis(500));
    until_answer(&mut carol, 3);
}

#[test]
fn a_token_the_hub_lets_in_without_knowing_it_is_refused() {
    let hub = Hub::with_rules(
        "127.0.0.1:0",
        &[SPOT],
        RbacPolicy::from_config(&RbacConfig {
            mode: RbacMode::Enforced,
            allow_anonymous_market_data: true,
            scope_contrib_reads: true,
            access_file: None,
            roles: vec![],
            tokens: vec![TokenConfig {
                token: Some("public".into()),
                token_sha256: None,
                principal: "public".into(),
                roles: vec![],
            }],
        })
        .unwrap(),
    );
    let program = Program::start(hub.addr, "public");
    wait_for("ready", || program.shared.is_ready());
    user(&program, "public");
    for token in ["wrong", ""] {
        assert_eq!(close_code_of(&program, token), 4001, "{token:?}");
    }
}

#[test]
fn patterns_are_limited_in_length_and_together() {
    let file = File::with(&[("public", ALL), ("alice", ALL)]);
    let hub = Hub::with_rules("127.0.0.1:0", &[SPOT], rules(&file));
    let settings = Settings {
        private: true,
        ..settings()
    };
    let watcher = Watcher::open(file.0.clone()).unwrap();
    let program = Program::launch(hub.addr, "public", settings, Some(watcher));
    wait_for("ready", || program.shared.is_ready());
    for start in ["SIM.", "PRIV."] {
        let mut long = user(&program, "alice");
        ask(&mut long, 1, &format!("{start}{}", "A".repeat(300)));
        assert_eq!(long.close_code(), 1009, "{start}");

        let mut many = user(&program, "alice");
        for id in 0..300 {
            ask(&mut many, id, &format!("{start}{id}.{}", "A".repeat(240)));
        }
        assert_eq!(many.close_code(), 4010, "{start}");
    }
    assert_eq!(close_code_of(&program, &"a".repeat(5_000)), 1009);
}

#[test]
fn wrong_tokens_use_up_the_logins_of_an_address() {
    let file = File::with(&[("public", ALL), ("alice", ALL)]);
    for has_file in [true, false] {
        let hub = Hub::with_rules("127.0.0.1:0", &[SPOT], rules(&file));
        let settings = Settings {
            max_failed_logins: 3,
            ..settings()
        };
        let watcher = has_file.then(|| Watcher::open(file.0.clone()).unwrap());
        let program = Program::launch(hub.addr, "public", settings, watcher);
        wait_for("ready", || program.shared.is_ready());
        let mut early = user(&program, "alice");
        for _ in 0..3 {
            assert_eq!(close_code_of(&program, "wrong"), 4001);
        }
        assert_eq!(close_code_of(&program, "wrong"), 4015);
        assert_eq!(close_code_of(&program, "alice"), 4015);
        // Those who are in stay.
        until_answer(&mut early, 1);
    }
}

#[test]
fn wrong_tokens_are_counted_also_where_anonymous_clients_may_log_in() {
    let file = File::with(&[("public", ALL), ("alice", ALL)]);
    let mut text = std::fs::read_to_string(&file.0).unwrap();
    text.push_str("[anonymous]\nshow = ['SIM.*']\n");
    file.replace(&text);
    let hub = Hub::with_rules("127.0.0.1:0", &[SPOT], rules(&file));
    let settings = Settings {
        max_failed_logins: 3,
        ..settings()
    };
    let watcher = Watcher::open(file.0.clone()).unwrap();
    let program = Program::launch(hub.addr, "public", settings, Some(watcher));
    wait_for("ready", || program.shared.is_ready());
    // Neither those without a token nor good ones count.
    for _ in 0..5 {
        user(&program, "");
        user(&program, "alice");
    }
    for _ in 0..3 {
        // As before, somebody with an unknown token is anonymous.
        user(&program, "wrong");
    }
    assert_eq!(close_code_of(&program, "wrong"), 4015);
    assert_eq!(close_code_of(&program, "alice"), 4015);
    let mut nobody = user(&program, "");
    assert_eq!(nobody.subscribe(1, CLASS_KV, SPOT), 1);
}

#[test]
fn a_flood_of_wrong_tokens_does_not_hold_up_others() {
    let file = File::with(&[("public", ALL), ("alice", ALL)]);
    let hub = Hub::with_rules("127.0.0.1:0", &[SPOT], rules(&file));
    let failed = crate::quota::FailedLogins::default();
    let (ask, asked) = crate::auth::channel();
    let (answer, verdicts) = mpsc::sync_channel(1024);
    let check = |client, address, token: &str| crate::auth::Check {
        client,
        address,
        token: token.into(),
        since: Instant::now(),
        answer: answer.clone(),
    };
    // One computer that uses several addresses of its network.
    for number in 0..500_u16 {
        let address = v6(&format!("2001:db8:1:2::{number:x}"));
        let wrong = check(usize::from(number), address, "wrong");
        ask.logins.try_send(wrong).ok().unwrap();
        ask.again.try_send(check(1_000, V4, "alice")).ok().unwrap();
    }
    ask.logins.try_send(check(500, V4, "alice")).ok().unwrap();
    let stop = AtomicBool::new(false);
    let mut answers = Vec::new();
    std::thread::scope(|scope| {
        let hub = hub.addr.to_string();
        let (failed, stop) = (&failed, &stop);
        scope.spawn(move || {
            let auth = crate::auth::Auth {
                hub: &hub,
                failed,
                max_failed: 20,
            };
            auth.run(&asked, stop);
        });
        while answers.last() != Some(&(500, Verdict::Known)) {
            let answer = verdicts.recv_timeout(Duration::from_secs(20));
            // CANCEL-SAFE: a wait that times out fails the test.
            answers.push(answer.unwrap());
        }
        // ORDERING: a plain stop flag; the end of the scope synchronizes with the thread.
        stop.store(true, Ordering::Relaxed);
    });
    let count = |wanted| answers.iter().filter(|(_, v)| *v == wanted).count();
    assert_eq!(
        (count(Verdict::Unknown), count(Verdict::Blocked)),
        (20, 480)
    );
}

const V4: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));

fn v6(text: &str) -> IpAddr {
    text.parse().unwrap()
}

#[test]
fn addresses_of_one_network_share_their_places() {
    let places = crate::accept::Places::default();
    let settings = Settings {
        max_per_address: 2,
        ..settings()
    };
    let mapped = v6("::ffff:192.0.2.1");
    let first = v6("2001:db8:1:2::1");
    let second = v6("2001:db8:1:2:ffff::9");
    for (one, same) in [(V4, mapped), (first, second)] {
        let thread = places.take(one, &settings).unwrap();
        assert!(places.take(same, &settings).is_some());
        assert_eq!(places.take(one, &settings), None);
        places.release(same, thread);
        assert!(places.take(one, &settings).is_some());
    }
    assert!(places.take(v6("2001:db8:1:3::1"), &settings).is_some());
}
