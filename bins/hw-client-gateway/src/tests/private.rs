//! Private data over websockets. The users and accounts are invented.

use std::collections::BTreeMap;

use hw_access::{AccessPolicy, TokenHash, View};
use hw_proto::{
    encode_heartbeat, encode_kv_batch, encode_login_ack_with_hub, encode_path_info, encode_status,
    encode_sub_ack, encode_subscribe_classes, encode_unsubscribe, HubInfo,
};
use hw_types::keys::{KEY_COUNT, KEY_POS_CURRENT, KEY_SRC_STATUS, KEY_UPDATE_NO};
use hw_types::stream_class::{CLASS_ALL, CLASS_KV, CLASS_NAMES};
use hw_types::Names;

use super::access::{changes, instrument, lose, until_answer, user, wait_for_change, File};
use super::clients::Ws;
use super::*;
use crate::private::{HubRun, Private, PrivateError};
use crate::wire::Output;

const SPOT: &str = "SIM.SPOT.DEMO";
const ALICE: &str = "PRIV.ALICE.A1.POS_X";
const BOB: &str = "PRIV.BOB.B1.POS_X";
const OPS: &str = "PRIV.OPS.SOURCE_9.FEED";
const PATHS: [&str; 4] = [SPOT, ALICE, BOB, OPS];

const ALICE_SEES: &str = "show = ['SIM.*', 'PRIV.ALICE.*']";
const BOB_SEES: &str = "show = ['SIM.*', 'PRIV.BOB.*']";
const NO_ACCOUNT: &str = "show = ['SIM.*']";
/// The gateway's own token.
const PUBLIC: (&str, &str) = ("public", "show = ['*']");

fn hub_rules(file: &File) -> RbacPolicy {
    let text = std::fs::read_to_string(&file.0).unwrap();
    RbacPolicy::from_access(Arc::new(AccessPolicy::from_text(&text).unwrap()))
}

/// A hub and a gateway that begin with the same rules. Later each has to be told.
fn started(paths: &[&str], users: &[(&str, &str)]) -> (Hub, Program, File) {
    let users = [&[PUBLIC], users].concat();
    let file = File::with(&users);
    let hub = Hub::with_rules("127.0.0.1:0", paths, hub_rules(&file));
    let settings = Settings {
        private: true,
        ..settings()
    };
    let watcher = Watcher::open(file.0.clone()).unwrap();
    let program = Program::launch(hub.addr, "public", settings, Some(watcher));
    wait_for("ready", || program.shared.is_ready());
    (hub, program, file)
}

fn ask(ws: &mut Ws, id: u32, classes: u8, pattern: &str) {
    ws.send(|b| encode_subscribe_classes(b, id, 0, u128::MAX, classes, pattern));
}

/// Subscribe, and return how many instruments there are.
fn count_of(ws: &mut Ws, id: u32, classes: u8, pattern: &str) -> u32 {
    ask(ws, id, classes, pattern);
    ws.find(|msg| match msg {
        ServerMsg::SubAck {
            req_id,
            resolved_count,
            ..
        } if *req_id == id => Some(*resolved_count),
        _ => None,
    })
}

#[test]
fn two_users_never_get_each_others_data_while_both_flow() {
    let users = [
        ("alice", ALICE_SEES),
        ("bob", BOB_SEES),
        ("ops", "show = ['PRIV.OPS.*']"),
    ];
    let (hub, program, _file) = started(&PATHS, &users);
    let own = [("alice", 2, ALICE), ("bob", 3, BOB), ("ops", 4, OPS)];
    let mut clients = own.map(|(name, inst, path)| {
        let mut ws = user(&program, name);
        // The pattern of everybody, and the exact name of somebody else.
        assert_eq!(count_of(&mut ws, 1, CLASS_ALL, "priv.*"), 1, "{name}");
        assert!(
            matches!(ws.next(), ServerMsg::PathInfo { inst: i, path: p } if i == inst && p == path)
        );
        for other in [ALICE, BOB, OPS].into_iter().filter(|other| *other != path) {
            assert_eq!(count_of(&mut ws, 2, CLASS_ALL, other), 0, "{name} {other}");
        }
        // `*` never means private data.
        assert_eq!(
            count_of(&mut ws, 3, CLASS_ALL, "*"),
            u32::from(name != "ops")
        );
        (ws, inst)
    });
    // New accounts of each come while the data flows.
    for round in 0..200 {
        for (_, _, path) in own {
            hub.value(path, KEY_POS_CURRENT, round);
        }
        hub.value(SPOT, KEY_BID, round);
        if round == 100 {
            hub.value("PRIV.ALICE.A2.POS_X", KEY_POS_CURRENT, 5);
            hub.value("PRIV.BOB.B2.POS_X", KEY_POS_CURRENT, 6);
        }
    }
    let new = [5, 6];
    for ((ws, inst), new) in clients.iter_mut().zip([Some(new[0]), Some(new[1]), None]) {
        let mut last = None;
        let allowed = [Some(0), Some(1), Some(*inst), new];
        while last != Some(199) {
            let msg = ws.next();
            let about = instrument(&msg);
            assert!(
                about.is_none() || allowed.contains(&about),
                "{inst}: {msg:?}"
            );
            if let ServerMsg::KvBatch { inst: i, pairs, .. } = &msg {
                let size = pairs.iter().find(|(key, _)| *key == KEY_POS_CURRENT);
                last = size.filter(|_| i == inst).map(|(_, size)| *size).or(last);
            }
        }
    }
    // Nothing of it is in the store that all share.
    assert_eq!(program.shared.store().instrument_count(), 1);
    assert_eq!(program.shared.counters.private_sessions.get(), 3);
    assert_eq!(program.shared.counters.private_failures.get(), 0);
}

#[test]
fn names_pass_and_an_ended_subscription_is_silent() {
    let (hub, program, _file) = started(&PATHS, &[("alice", ALICE_SEES)]);
    let mut alice = user(&program, "alice");
    ask(&mut alice, 1, CLASS_KV | CLASS_NAMES, "PRIV.ALICE.*");
    alice.find(|msg| matches!(msg, ServerMsg::PathInfo { inst: 2, .. }).then_some(()));
    let names = Names {
        code: "X/1".into(),
        ..Names::default()
    };
    hub.registry.set_names(2, names.clone());
    hub.publish(BusSlot::name_info(SourceId::System, 2, &names, 6).unwrap());
    let found = alice.find(|msg| match msg {
        ServerMsg::NameInfo { inst: 2, names } => Some(names.clone()),
        _ => None,
    });
    assert_eq!(found, names);
    alice.send(|b| encode_unsubscribe(b, 1));
    // The hub answers in order, so with this answer the end has reached it.
    assert_eq!(count_of(&mut alice, 2, CLASS_KV, "PRIV.NOBODY.*"), 0);
    hub.value(ALICE, KEY_POS_CURRENT, 1);
    std::thread::sleep(Duration::from_millis(200));
    alice.send(|b| encode_heartbeat(b, 9));
    alice.find(|msg| match msg {
        ServerMsg::Heartbeat { ts_ns: 9 } => Some(()),
        other => {
            assert_ne!(instrument(other), Some(2), "{other:?}");
            None
        }
    });
}

#[test]
fn a_right_ends_while_data_flows_whoever_reads_the_new_rules_first() {
    for hub_is_first in [true, false] {
        let users = [("alice", ALICE_SEES), ("bob", BOB_SEES)];
        let (hub, program, file) = started(&PATHS, &users);
        let mut alice = user(&program, "alice");
        let mut bob = user(&program, "bob");
        for ws in [&mut alice, &mut bob] {
            assert_eq!(count_of(ws, 1, CLASS_KV, "PRIV.*"), 1);
            count_of(ws, 2, CLASS_KV, SPOT);
        }
        hub.value(ALICE, KEY_POS_CURRENT, 1);
        alice.wait_for_value(2, KEY_POS_CURRENT, 1);

        let old = std::fs::read_to_string(&file.0).unwrap();
        file.write(&[PUBLIC, ("alice", NO_ACCOUNT), ("bob", BOB_SEES)]);
        let new = hub_rules(&file);
        if hub_is_first {
            // The gateway never hears of the change here, so all is up to the hub.
            file.replace(&old);
            hub.rules.send(new).unwrap();
        } else {
            wait_for_change(&program, 1);
        }
        lose(&mut alice, 2);
        for size in 2..50 {
            hub.value(ALICE, KEY_POS_CURRENT, size);
            hub.value(BOB, KEY_POS_CURRENT, size);
        }
        bob.wait_for_value(3, KEY_POS_CURRENT, 49);
        // It comes with the public data, which goes on.
        hub.value(SPOT, KEY_BID, 7);
        alice.find(|msg| match msg {
            ServerMsg::KvBatch { inst: 1, pairs, .. } => {
                pairs.contains(&(KEY_BID, 7)).then_some(())
            }
            other => {
                assert_ne!(instrument(other), Some(2), "{other:?}");
                None
            }
        });
        let seen = until_answer(&mut alice, 5);
        assert!(
            seen.iter().all(|msg| instrument(msg) != Some(2)),
            "{seen:?}"
        );
    }
}

#[test]
fn a_new_right_needs_both_and_loses_nothing() {
    let (hub, program, file) = started(&PATHS, &[("alice", NO_ACCOUNT)]);
    let mut alice = user(&program, "alice");
    assert_eq!(count_of(&mut alice, 1, CLASS_KV, "PRIV.ALICE.*"), 0);
    hub.value(ALICE, KEY_POS_CURRENT, 1);
    // The hub alone allows it, and its values are dropped.
    let old = std::fs::read_to_string(&file.0).unwrap();
    file.write(&[PUBLIC, ("alice", ALICE_SEES)]);
    let new = hub_rules(&file);
    file.replace(&old);
    hub.rules.send(new).unwrap();
    std::thread::sleep(Duration::from_millis(600));
    let seen = until_answer(&mut alice, 1);
    assert!(
        seen.iter().all(|msg| instrument(msg) != Some(2)),
        "{seen:?}"
    );
    let before = changes(&program);
    file.write(&[PUBLIC, ("alice", ALICE_SEES)]);
    wait_for_change(&program, before + 1);
    // So the client has to begin again, and then has them.
    assert_eq!(alice.close_code(), 4014);
    let mut again = user(&program, "alice");
    assert_eq!(count_of(&mut again, 1, CLASS_KV, "PRIV.ALICE.*"), 1);
    again.wait_for_value(2, KEY_POS_CURRENT, 1);

    // If the gateway knows first, the data simply begins.
    let (hub, program, file) = started(&PATHS, &[("alice", NO_ACCOUNT)]);
    let mut alice = user(&program, "alice");
    assert_eq!(count_of(&mut alice, 1, CLASS_KV, "PRIV.ALICE.*"), 0);
    file.write(&[PUBLIC, ("alice", ALICE_SEES)]);
    wait_for_change(&program, 1);
    hub.rules.send(hub_rules(&file)).unwrap();
    hub.value(ALICE, KEY_POS_CURRENT, 3);
    alice.wait_for_value(2, KEY_POS_CURRENT, 3);
}

#[test]
fn output_that_waits_is_not_sent_after_a_right_ends() {
    let (hub, program, file) = started(&PATHS, &[("alice", ALICE_SEES)]);
    let mut alice = user(&program, "alice");
    count_of(&mut alice, 1, CLASS_ALL, "PRIV.*");
    // Trades, because the hub sends every one of them. The client reads none.
    let taken = || program.shared.counters.client_bytes.get();
    let mut before = u64::MAX;
    let mut id = 0;
    wait_for("output that waits", || {
        for _ in 0..500 {
            hub.publish(BusSlot::trade(SourceId::System, 2, 5, 6, 100, 1, id, 1, 2));
            id += 1;
        }
        std::thread::sleep(Duration::from_millis(20));
        std::mem::replace(&mut before, taken()) == taken() && id > 20_000
    });
    let begun = Instant::now();
    file.write(&[PUBLIC, ("alice", NO_ACCOUNT)]);
    wait_for("its end", || program.shared.places.total() == 0);
    // Well before the gateway gives up on a client that takes nothing.
    assert!(begun.elapsed() < Duration::from_secs(8));
}

#[test]
fn a_hub_without_rules_gives_nobody_more() {
    let users = [PUBLIC, ("alice", ALICE_SEES)];
    let file = File::with(&users);
    let mut text = std::fs::read_to_string(&file.0).unwrap();
    text.push_str("[anonymous]\nshow = ['SIM.*']\n");
    file.replace(&text);
    // This hub shows everything to everybody, and has no list of tokens.
    let hub = Hub::with_rules("127.0.0.1:0", &PATHS, RbacPolicy::open());
    let private = Settings {
        private: true,
        ..settings()
    };
    let watcher = Watcher::open(file.0.clone()).unwrap();
    let program = Program::launch(hub.addr, "public", private, Some(watcher));
    wait_for("ready", || program.shared.is_ready());
    let mut nobody = user(&program, "somebody");
    assert_eq!(count_of(&mut nobody, 1, CLASS_KV, "PRIV.*"), 0);
    assert_eq!(program.shared.counters.private_sessions.get(), 0);
    // The rules of the gateway hold also when the hub has none.
    let mut alice = user(&program, "alice");
    count_of(&mut alice, 1, CLASS_KV, "PRIV.*");
    for path in [BOB, OPS, ALICE] {
        hub.value(path, KEY_POS_CURRENT, 8);
    }
    alice.find(|msg| match msg {
        ServerMsg::KvBatch { inst: 2, .. } => Some(()),
        other => {
            let about = instrument(other);
            assert!(about.is_none_or(|inst| inst == 0 || inst == 2), "{other:?}");
            None
        }
    });
}

#[test]
fn without_an_access_file_the_roles_of_the_hub_decide() {
    let hub = Hub::start("127.0.0.1:0", &PATHS);
    let private = Settings {
        private: true,
        ..settings()
    };
    let program = Program::with(hub.addr, "public", private);
    wait_for("ready", || program.shared.is_ready());
    for (token, count) in [("all", 3), ("public", 0)] {
        let mut ws = user(&program, token);
        assert_eq!(count_of(&mut ws, 1, CLASS_KV, "PRIV.*"), count, "{token}");
    }
    let mut unknown = Ws::connect(&program);
    unknown.login("unknown");
    assert_eq!(unknown.close_code(), 4001);
}

#[test]
fn a_client_without_its_hub_connection_is_closed() {
    let (hub, program, _file) = started(&PATHS, &[("alice", ALICE_SEES)]);
    // The hub in the tests takes 8 connections. One is that of the gateway.
    let mut clients: Vec<_> = (0..7)
        .map(|_| {
            let mut ws = user(&program, "alice");
            assert_eq!(count_of(&mut ws, 1, CLASS_KV, "PRIV.*"), 1);
            ws
        })
        .collect();
    let mut one_more = user(&program, "alice");
    ask(&mut one_more, 1, CLASS_KV, "PRIV.*");
    assert_eq!(one_more.close_code(), 4013);

    // A client that goes makes room at the hub.
    drop(clients.pop());
    wait_for("room", || {
        let mut ws = user(&program, "alice");
        ask(&mut ws, 1, CLASS_KV, "PRIV.*");
        std::thread::sleep(Duration::from_millis(100));
        program.shared.places.total() == 7
    });

    let addr = hub.addr.to_string();
    let rules = hub.rules.clone();
    drop((hub, rules));
    let first = clients.first_mut().unwrap();
    assert_eq!(first.close_code(), 4013);
    let mut early = user(&program, "alice");
    ask(&mut early, 1, CLASS_KV, "PRIV.*");
    assert_eq!(early.close_code(), 4013);

    // The numbers of the instruments are others now.
    let users = File::with(&[PUBLIC, ("alice", ALICE_SEES)]);
    let paths = [BOB, ALICE, SPOT];
    let hub = Hub::with_rules(&addr, &paths, hub_rules(&users));
    hub.value(BOB, KEY_POS_CURRENT, 66);
    hub.value(ALICE, KEY_POS_CURRENT, 77);
    wait_for("ready again", || program.shared.is_ready());
    let mut ws = user(&program, "alice");
    assert_eq!(count_of(&mut ws, 1, CLASS_KV, "PRIV.*"), 1);
    assert!(matches!(ws.next(), ServerMsg::PathInfo { inst: 2, path } if path == ALICE));
    ws.wait_for_value(2, KEY_POS_CURRENT, 77);
}

/// What a client knows of an account, and the rules of chapter 4 of the book.
#[derive(Default)]
struct Account {
    snapshot_seq: u64,
    /// By instrument: the last sequence number, whether that was a snapshot, and the values.
    seen: BTreeMap<InstrumentId, (u64, bool, BTreeMap<u16, i64>)>,
}

impl Account {
    const RECORD: InstrumentId = 1;

    fn take(&mut self, msg: &ServerMsg, frame_flags: u8) {
        match msg {
            ServerMsg::SubAck { snapshot_seq, .. } => self.snapshot_seq = *snapshot_seq,
            ServerMsg::KvBatch {
                inst, seq, pairs, ..
            } => {
                let seen = self.seen.entry(*inst).or_default();
                (seen.0, seen.1) = (*seq, frame_flags & flags::SNAPSHOT != 0);
                seen.2.extend(pairs.iter().copied());
            }
            _ => {}
        }
    }

    fn sizes(&self) -> Vec<i64> {
        let holdings = self.seen.range(Self::RECORD + 1..);
        let sizes = holdings.filter_map(|(_, seen)| seen.2.get(&KEY_POS_CURRENT));
        sizes.copied().collect()
    }

    fn is_one_moment(&self) -> bool {
        let Some((record_seq, is_snapshot, record)) = self.seen.get(&Self::RECORD) else {
            return false;
        };
        let count = i64::try_from(self.sizes().len()).unwrap();
        record
            .get(&KEY_UPDATE_NO)
            .is_some_and(|number| number % 2 == 0)
            && self.seen.values().all(|seen| seen.0 <= *record_seq)
            && (!is_snapshot || *record_seq <= self.snapshot_seq)
            && record.get(&KEY_COUNT) == Some(&count)
    }
}

#[test]
fn a_client_can_tell_when_all_holdings_are_from_one_moment() {
    const RECORD: &str = "PRIV.ALICE.A1.ACCOUNT";
    let holdings = [
        "PRIV.ALICE.A1.POS_1",
        "PRIV.ALICE.A1.POS_2",
        "PRIV.ALICE.A1.POS_3",
    ];
    let paths = [&[RECORD], holdings.as_slice()].concat();
    let (hub, program, _file) = started(&paths, &[("alice", ALICE_SEES)]);
    let stop = AtomicBool::new(false);
    let (mut certain, mut mixed) = (0, 0);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut number = 0;
            hub.value(RECORD, KEY_COUNT, 3);
            // ORDERING: a plain stop flag.
            while !stop.load(Ordering::Relaxed) {
                hub.value(RECORD, KEY_UPDATE_NO, number * 2 + 1);
                for path in holdings {
                    hub.value(path, KEY_POS_CURRENT, number);
                }
                hub.value(RECORD, KEY_UPDATE_NO, number * 2 + 2);
                number += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        // Also after a failure, or the test would never end.
        let _stop = crate::StopAtEnd(&stop);
        // Several connections, because the beginning is the difficult part.
        for _ in 0..10 {
            let mut alice = user(&program, "alice");
            ask(&mut alice, 1, CLASS_KV, "PRIV.ALICE.A1.*");
            let mut account = Account::default();
            for _ in 0..400 {
                let msg = alice.next();
                let frame_flags = match &msg {
                    ServerMsg::KvBatch { flags, .. } => *flags,
                    _ => 0,
                };
                account.take(&msg, frame_flags);
                let sizes = account.sizes();
                let is_same = sizes.windows(2).all(|pair| pair[0] == pair[1]);
                if account.is_one_moment() {
                    assert!(is_same, "{sizes:?}");
                    certain += 1;
                } else {
                    mixed += usize::from(!is_same);
                }
            }
        }
    });
    assert!(certain > 100 && mixed > 100, "{certain} {mixed}");
}

#[test]
fn public_data_gets_its_turn_while_private_data_fills_the_line() {
    let (hub, program, _file) = started(&PATHS, &[("alice", ALICE_SEES)]);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut alice = user(&program, "alice");
        ask(&mut alice, 1, CLASS_ALL, "PRIV.ALICE.*");
        ask(&mut alice, 2, CLASS_KV, SPOT);
        scope.spawn(|| {
            // ORDERING: a plain stop flag.
            for number in (1..).take_while(|_| !stop.load(Ordering::Relaxed)) {
                hub.value(SPOT, KEY_POS_CURRENT, number);
                for id in 0..30 {
                    let slot = BusSlot::trade(SourceId::System, 2, 5, 6, 100, 1, id, 1, 2);
                    hub.publish(slot);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        // Also after a failure, or the test would never end.
        let _stop = crate::StopAtEnd(&stop);
        let deadline = Instant::now() + Duration::from_secs(60);
        let (mut private, mut newest) = (0, 0);
        // By then more waits than the system keeps for a connection.
        while newest < 1_500 {
            assert!(Instant::now() < deadline, "stuck at {newest}");
            match alice.next() {
                ServerMsg::KvBatch { inst: 1, pairs, .. } => {
                    let value = pairs.iter().find(|(key, _)| *key == KEY_POS_CURRENT);
                    newest = value.map_or(newest, |&(_, value)| value);
                }
                ServerMsg::Trade { .. } => private += 1,
                _ => {}
            }
            // Fewer than come.
            if private % 100 == 0 {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(private > 1_000, "{private} private records");
    });
}

/// A fault in an earlier version: the system kept megabytes between hub and gateway, all of which
/// the client had to read before a new value.
#[test]
fn a_client_that_does_not_read_gets_no_long_past_private_data() {
    const VALUES: i64 = 100_000;
    // More than all systems on the way keep, so after a pause the client counts as behind.
    const FIRST: i64 = 45_000;
    const MOST: usize = 52_000;
    let (hub, program, _file) = started(&PATHS, &[("alice", ALICE_SEES)]);
    let mut alice = user(&program, "alice");
    count_of(&mut alice, 1, CLASS_KV, "PRIV.ALICE.*");
    for number in 1..=VALUES {
        let class = InstrumentClass::Unknown;
        let pairs = [(KEY_POS_CURRENT, number)];
        let slot = BusSlot::kv_update(SourceId::System, 2, class, 5, 6, 0, &pairs);
        hub.publish(slot);
        // The hub keeps up, and all of it takes less than the 10 seconds that a client may wait.
        if number % 200 == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        if number == FIRST {
            std::thread::sleep(Duration::from_millis(500));
        }
    }
    let (mut newest, mut count) = (0, 0);
    while newest < VALUES {
        let ServerMsg::KvBatch { inst: 2, pairs, .. } = alice.next() else {
            continue;
        };
        if let Some(&(_, value)) = pairs.iter().find(|(key, _)| *key == KEY_POS_CURRENT) {
            assert!(value >= newest, "{value} after {newest}");
            newest = value;
            count += 1;
        }
    }
    assert!(count < MOST, "{count} of {VALUES} values");
}

#[test]
fn the_last_word_about_a_stale_account_passes() {
    let (hub, program, _file) = started(&PATHS, &[("alice", ALICE_SEES)]);
    let mut alice = user(&program, "alice");
    count_of(&mut alice, 1, CLASS_KV, "PRIV.*");
    let class = InstrumentClass::Unknown;
    let pairs = [(KEY_SRC_STATUS, 1)];
    let source = SourceId::System;
    hub.publish(BusSlot::kv_update(
        source,
        2,
        class,
        5,
        6,
        flags::STALE,
        &pairs,
    ));
    alice.wait_for_value(2, KEY_SRC_STATUS, 1);
}

/// What a client gets when the hub sends `frames` to it, or how its connection ends.
fn passed_on(frames: &[u8]) -> Result<Vec<u8>, String> {
    passed_on_with(None, frames)
}

fn passed_on_with(view: Option<&View>, frames: &[u8]) -> Result<Vec<u8>, String> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let poll = mio::Poll::new().unwrap();
    let mut private = Private::new("alice", Instant::now());
    let run = HubRun { address, id: 7 };
    let places = crate::quota::PrivatePlaces::default();
    let owner = crate::quota::Owner::User("alice".into());
    let place = places.take(owner, &settings()).ok().unwrap();
    private
        .connect(Some(run), place, poll.registry(), 1)
        .unwrap();
    let (mut hub, _) = listener.accept().unwrap();
    hub.write_all(frames).unwrap();
    hub.shutdown(std::net::Shutdown::Write).unwrap();
    let mut output = Output::default();
    loop {
        private.wake();
        match private.serve(&mut output, usize::MAX, view, Instant::now()) {
            Ok(()) => std::thread::sleep(Duration::from_millis(1)),
            // The hub has sent everything, or the login was not right.
            Err(PrivateError::Closed) => return Ok(output.batch),
            Err(e) => return Err(format!("{:?}", e.reason())),
        }
    }
}

#[test]
fn only_private_data_of_the_same_run_of_a_checked_hub_passes() {
    let frames = |run_id, known_token, ok| {
        let hub = HubInfo {
            run_id,
            known_token,
        };
        let mut all = Vec::new();
        encode_path_info(&mut all, 2, ALICE);
        encode_login_ack_with_hub(&mut all, 1, 1, ok, hub);
        encode_path_info(&mut all, 1, SPOT);
        encode_kv_batch(&mut all, 1, 5, 0, &[(KEY_BID, 1)]);
        encode_kv_batch(&mut all, 2, 6, 0, &[(KEY_BID, 2)]);
        let begin = all.len();
        encode_path_info(&mut all, 2, ALICE);
        encode_kv_batch(&mut all, 2, 7, 0, &[(KEY_BID, 3)]);
        let good = all[begin..].to_vec();
        encode_status(&mut all, 9, 0, SourceStatus::Online);
        encode_kv_batch(&mut all, 3, 8, 0, &[(KEY_BID, 4)]);
        (all, good)
    };
    let (all, good) = frames(7, true, true);
    assert_eq!(passed_on(&all), Ok(good), "what was named, after the login");
    for (hub, expected) in [
        ((8, true, true), "HubRestarted"),
        ((7, false, true), "HubUnavailable"),
        ((7, true, false), "HubUnavailable"),
    ] {
        let (all, _) = frames(hub.0, hub.1, hub.2);
        assert_eq!(passed_on(&all), Err(expected.into()), "{hub:?}");
    }
    assert_eq!(passed_on(&[1, 0, 0, 0, 0, 0]), Err("HubUnavailable".into()));
}

/// A hub that shows more than the gateway: everything.
fn started_with_an_open_hub(paths: &[&str], file: &File) -> (Hub, Program) {
    let hub = Hub::with_rules("127.0.0.1:0", paths, RbacPolicy::open());
    let private = Settings {
        private: true,
        ..settings()
    };
    let watcher = Watcher::open(file.0.clone()).unwrap();
    let program = Program::launch(hub.addr, "public", private, Some(watcher));
    wait_for("ready", || program.shared.is_ready());
    (hub, program)
}

#[test]
fn counts_leave_out_what_the_gateway_hides() {
    let file = File::with(&[PUBLIC, ("alice", ALICE_SEES)]);
    let (hub, program) = started_with_an_open_hub(&PATHS, &file);
    for path in [ALICE, BOB, OPS] {
        hub.value(path, KEY_POS_CURRENT, 1);
    }
    let mut alice = user(&program, "alice");
    let missing = "PRIV.BOB.B1.POS_NONE";
    for (pattern, count) in [(BOB, 0), (missing, 0), ("PRIV.BOB.*", 0), (ALICE, 1)] {
        assert_eq!(
            count_of(&mut alice, 1, CLASS_KV, pattern),
            count,
            "{pattern}"
        );
    }
    until_answer(&mut alice, 1);
    // The answer comes before what it counts.
    ask(&mut alice, 2, CLASS_KV, "PRIV.*");
    assert!(matches!(
        alice.next(),
        ServerMsg::SubAck {
            req_id: 2,
            resolved_count: 1,
            ..
        }
    ));
    assert!(matches!(alice.next(), ServerMsg::PathInfo { inst: 2, .. }));
    alice.wait_for_value(2, KEY_POS_CURRENT, 1);
    // One that comes later follows without being counted, and counts from then on.
    hub.value("PRIV.BOB.B2.POS_X", KEY_POS_CURRENT, 6);
    hub.value("PRIV.ALICE.A2.POS_X", KEY_POS_CURRENT, 5);
    let seen: Vec<_> = std::iter::from_fn(|| Some(alice.next()))
        .take_while(|msg| !matches!(msg, ServerMsg::KvBatch { inst: 6, .. }))
        .collect();
    assert!(
        seen.iter().all(|msg| instrument(msg) != Some(5)),
        "{seen:?}"
    );
    assert_eq!(count_of(&mut alice, 3, CLASS_KV, "PRIV.*"), 2);
}

#[test]
fn hidden_instruments_do_not_count_against_the_limit() {
    let file = File::with(&[PUBLIC, ("alice", ALICE_SEES)]);
    let text = std::fs::read_to_string(&file.0).unwrap();
    let policy = AccessPolicy::from_text(&text).unwrap();
    let view = policy.login(&TokenHash::of("alice")).unwrap().view;
    let hub = HubInfo {
        run_id: 7,
        known_token: true,
    };
    let mut frames = Vec::new();
    encode_login_ack_with_hub(&mut frames, 1, 1, true, hub);
    encode_sub_ack(&mut frames, 1, 2_501, 9);
    for inst in 1..=2_500 {
        encode_path_info(&mut frames, inst, &format!("PRIV.BOB.B1.POS_{inst}"));
        encode_kv_batch(&mut frames, inst, 5, 0, &[(KEY_BID, 1)]);
    }
    encode_path_info(&mut frames, 3_000, ALICE);
    let mut expected = Vec::new();
    encode_sub_ack(&mut expected, 1, 1, 9);
    encode_path_info(&mut expected, 3_000, ALICE);
    assert_eq!(passed_on_with(Some(&view), &frames), Ok(expected));
}

#[test]
fn private_data_ends_when_the_token_is_no_longer_that_of_the_user() {
    let hash = hw_gateway::rbac::sha256_hex(b"alice");
    let gateway = hw_gateway::rbac::sha256_hex(b"public");
    // Both see exactly what the user saw.
    let nobody = format!("[anonymous]\n{ALICE_SEES}\n");
    let other = format!("[[user]]\nname = 'carol'\ntoken_sha256 = ['{hash}']\n{ALICE_SEES}\n");
    for rest in [nobody, other] {
        let file = File::with(&[PUBLIC, ("alice", ALICE_SEES)]);
        let (hub, program) = started_with_an_open_hub(&PATHS, &file);
        let mut alice = user(&program, "alice");
        assert!(count_of(&mut alice, 1, CLASS_KV, ALICE) == 1);
        hub.value(ALICE, KEY_POS_CURRENT, 1);
        alice.wait_for_value(2, KEY_POS_CURRENT, 1);
        file.replace(&format!(
            "version = 1\ndefault = 'hide'\n[[user]]\nname = 'public'\n\
             token_sha256 = ['{gateway}']\nshow = ['*']\n{rest}"
        ));
        wait_for_change(&program, 1);
        assert_eq!(alice.close_code(), 4014, "{rest}");
    }
}
