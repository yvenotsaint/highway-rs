//! Clients of a program with an access file, whose rules change while they are connected.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;

use clap::Parser;
use hw_gateway::rbac::sha256_hex;
use hw_proto::{encode_heartbeat, encode_subscribe_classes};
use hw_types::keys::{KEY_LAST, KEY_SRC_STATUS};
use hw_types::stream_class::{CLASS_ALL, CLASS_KV, CLASS_TRADE};

use super::clients::Ws;
use super::*;

const SPOT: &str = "SIM.SPOT.DEMO";
const FUT: &str = "SIM.FUT.DEMO";
const PRIVATE: &str = "PRIV.C001.A1.CASH_USD";
const MISSING: &str = "SIM.FUT.NONE";

const GROUP: &str = "[[group]]\nname = 'desk'\nshow = ['SIM.*']\nhide = ['SIM.FUT.*']\n";
const ALL_SIM: &str = "show = ['SIM.*']";
const SPOT_ONLY: &str = "show = ['SIM.SPOT.*']";
const IN_GROUP: &str = "groups = ['desk']";

/// An access file of its own, in which the token of user `name` is `name`.
pub(super) struct File(pub(super) PathBuf);

impl File {
    pub(super) fn with(users: &[(&str, &str)]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        // ORDERING: a counter for file names that guards no other data.
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("hw-access-ws-{}-{number}.toml", std::process::id());
        let file = Self(std::env::temp_dir().join(name));
        file.write(users);
        file
    }

    pub(super) fn write(&self, users: &[(&str, &str)]) {
        let mut text = format!("version = 1\ndefault = 'hide'\n{GROUP}");
        for (name, settings) in users {
            let hash = sha256_hex(name.as_bytes());
            text.push_str(&format!(
                "[[user]]\nname = '{name}'\ntoken_sha256 = ['{hash}']\n{settings}\n"
            ));
        }
        self.replace(&text);
    }

    /// In one step, as an administrator's program writes it.
    pub(super) fn replace(&self, text: &str) {
        let new = self.0.with_extension("new");
        fs::write(&new, text).unwrap();
        fs::rename(&new, &self.0).unwrap();
    }
}

impl Drop for File {
    fn drop(&mut self) {
        // Only tidiness in the directory for temporary files.
        if fs::remove_file(&self.0).is_err() {
            eprintln!("left {}", self.0.display());
        }
    }
}

fn started(paths: &[&str], users: &[(&str, &str)]) -> (Hub, Program, File) {
    let hub = Hub::start("127.0.0.1:0", paths);
    let file = File::with(users);
    let watcher = Watcher::open(file.0.clone()).unwrap();
    let program = Program::launch(hub.addr, "public", settings(), Some(watcher));
    wait_for("ready", || program.shared.is_ready());
    (hub, program, file)
}

pub(super) fn user(program: &Program, name: &str) -> Ws {
    let mut ws = Ws::connect(program);
    ws.login(name);
    assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: true, .. }));
    ws
}

fn refused(program: &Program, name: &str) {
    let mut ws = Ws::connect(program);
    ws.login(name);
    assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: false, .. }));
    assert_eq!(ws.close_code(), 4001);
}

/// Everything that comes before the answer to a heartbeat.
pub(super) fn until_answer(ws: &mut Ws, mark: u64) -> Vec<ServerMsg> {
    ws.send(|b| encode_heartbeat(b, mark));
    let mut before = Vec::new();
    loop {
        match ws.next() {
            ServerMsg::Heartbeat { ts_ns } if ts_ns == mark => return before,
            other => before.push(other),
        }
    }
}

pub(super) fn instrument(msg: &ServerMsg) -> Option<InstrumentId> {
    match msg {
        ServerMsg::PathInfo { inst, .. }
        | ServerMsg::NameInfo { inst, .. }
        | ServerMsg::KvBatch { inst, .. }
        | ServerMsg::BookSnap { inst, .. }
        | ServerMsg::BookDelta { inst, .. }
        | ServerMsg::Trade { inst, .. }
        | ServerMsg::Status { inst, .. } => Some(*inst),
        ServerMsg::LoginAck { .. } | ServerMsg::SubAck { .. } | ServerMsg::Heartbeat { .. } => None,
    }
}

/// A value, a book change and a trade.
fn tick(hub: &Hub, inst: InstrumentId, price: i64) {
    let (source, class) = (SourceId::System, InstrumentClass::Unknown);
    let pairs = [(KEY_LAST, price)];
    hub.publish(BusSlot::kv_update(source, inst, class, 5, 6, 0, &pairs));
    let op = level(book_action::NEW, 0, price);
    let last = flags::LAST_IN_TXN;
    hub.publish(BusSlot::book_delta(source, inst, 5, 6, last, 2, 1, &[op]));
    let id = u64::try_from(price).unwrap();
    hub.publish(BusSlot::trade(source, inst, 5, 6, price, 1, id, 1, 2));
}

fn status(hub: &Hub, source: SourceId, inst: InstrumentId, status: SourceStatus) {
    let scope = u8::from(inst != 0);
    hub.publish(BusSlot::status(source, inst, status, scope, 0, 6));
}

/// Wait for the last word about `inst`: the value that says it is stale, then the status.
pub(super) fn lose(ws: &mut Ws, inst: InstrumentId) {
    ws.find(|msg| match msg {
        ServerMsg::KvBatch {
            inst: i,
            flags: f,
            pairs,
            ..
        } => (*i == inst && *f == flags::STALE && *pairs == [(KEY_SRC_STATUS, 1)]).then_some(()),
        _ => None,
    });
    let stale = ServerMsg::Status {
        source: SourceId::System.as_u16(),
        inst,
        status: SourceStatus::Stale,
    };
    assert_eq!(ws.next(), stale);
}

pub(super) fn changes(program: &Program) -> u64 {
    program.shared.counters.access_changes.get()
}

pub(super) fn wait_for_change(program: &Program, number: u64) {
    wait_for("the new rules", || changes(program) == number);
}

#[test]
fn each_user_sees_and_counts_only_what_the_rules_show() {
    let users = [("alice", ALL_SIM), ("bob", IN_GROUP)];
    let (hub, program, _file) = started(&[SPOT, FUT, PRIVATE], &users);
    hub.value(SPOT, KEY_LAST, 1);
    hub.value(FUT, KEY_LAST, 2);
    wait_for("values", || program.value(2, KEY_LAST) == Some(2));
    let mut alice = user(&program, "alice");
    assert_eq!(alice.subscribe(1, CLASS_KV, "*"), 2);
    let mut bob = user(&program, "bob");
    assert_eq!(bob.subscribe(1, CLASS_KV, "*"), 1);
    bob.wait_for_value(1, KEY_LAST, 1);
    hub.value(FUT, KEY_LAST, 3);
    alice.wait_for_value(2, KEY_LAST, 3);
    let seen = until_answer(&mut bob, 1);
    assert!(
        seen.iter().all(|msg| instrument(msg) == Some(1)),
        "{seen:?}"
    );

    // A hidden path is answered like one that does not exist.
    let answer = |ws: &mut Ws, classes, pattern: &str| {
        let count = ws.subscribe(9, classes, pattern);
        (count, until_answer(ws, 2))
    };
    for pattern in [FUT, "SIM.FUT.*", "OB.SIM.FUT.DEMO", PRIVATE] {
        assert_eq!(
            answer(&mut bob, CLASS_ALL, pattern),
            (0, vec![]),
            "{pattern}"
        );
    }
    assert_eq!(answer(&mut bob, CLASS_ALL, MISSING), (0, vec![]));
}

#[test]
fn a_private_path_stays_dropped_whatever_the_file_says() {
    let users = [("alice", "show = ['PRIV.C001.*', 'SIM.*']")];
    let (_hub, program, _file) = started(&[SPOT, PRIVATE], &users);
    let mut alice = user(&program, "alice");
    assert_eq!(alice.subscribe(1, CLASS_ALL, "PRIV.C001.*"), 0);
    assert_eq!(alice.subscribe(2, CLASS_ALL, PRIVATE), 0);
}

#[test]
fn a_right_that_is_taken_away_ends_values_books_and_trades_and_can_come_back() {
    let (hub, program, file) = started(&[SPOT, FUT], &[("alice", ALL_SIM)]);
    tick(&hub, 2, 10);
    wait_for("values", || program.value(2, KEY_LAST) == Some(10));
    let mut alice = user(&program, "alice");
    assert_eq!(alice.subscribe(1, CLASS_ALL, "SIM.*"), 2);
    alice.wait_for_value(2, KEY_LAST, 10);
    tick(&hub, 2, 11);
    alice.find(|msg| matches!(msg, ServerMsg::Trade { inst: 2, .. }).then_some(()));
    until_answer(&mut alice, 1);

    file.write(&[("alice", SPOT_ONLY)]);
    lose(&mut alice, 2);
    for price in 12..15 {
        tick(&hub, 2, price);
    }
    tick(&hub, 1, 20);
    alice.wait_for_value(1, KEY_LAST, 20);
    let after = until_answer(&mut alice, 2);
    assert!(
        after.iter().all(|msg| instrument(msg) == Some(1)),
        "{after:?}"
    );

    // The old subscription gets it again, without a new request.
    file.write(&[("alice", ALL_SIM)]);
    let name = alice.find(|msg| match msg {
        ServerMsg::PathInfo { inst: 2, path } => Some(path.clone()),
        _ => None,
    });
    assert_eq!(name, FUT);
    alice.wait_for_value(2, KEY_LAST, 14);
    alice.find(|msg| matches!(msg, ServerMsg::BookSnap { inst: 2, .. }).then_some(()));
    until_answer(&mut alice, 3);
    // Everything comes once, also after a right was gone for a while.
    tick(&hub, 2, 15);
    tick(&hub, 1, 30);
    let mut trades = 0;
    loop {
        match alice.next() {
            ServerMsg::Trade { inst: 2, .. } => trades += 1,
            ServerMsg::Trade { inst: 1, .. } => break,
            _ => {}
        }
    }
    assert_eq!(trades, 1);
}

#[test]
fn a_removed_or_disabled_user_is_disconnected_and_others_stay() {
    let users = [("alice", ALL_SIM), ("bob", IN_GROUP), ("carol", ALL_SIM)];
    let (hub, program, file) = started(&[SPOT], &users);
    let mut alice = user(&program, "alice");
    let mut bob = user(&program, "bob");
    let mut carol = user(&program, "carol");
    carol.subscribe(1, CLASS_KV, SPOT);
    // Connected, but not logged in while the rules change.
    let mut late = Ws::connect(&program);
    file.write(&[
        ("alice", "show = ['SIM.*']\ndisabled = true"),
        ("carol", ALL_SIM),
    ]);
    assert_eq!(alice.close_code(), 4001);
    assert_eq!(bob.close_code(), 4001);
    late.login("bob");
    assert!(matches!(late.next(), ServerMsg::LoginAck { ok: false, .. }));
    refused(&program, "alice");
    refused(&program, "nobody");
    hub.value(SPOT, KEY_LAST, 4);
    carol.wait_for_value(1, KEY_LAST, 4);
}

#[test]
fn a_client_that_does_not_read_is_closed_when_a_right_goes() {
    let (hub, program, file) = started(&[SPOT, FUT], &[("alice", ALL_SIM)]);
    let mut alice = user(&program, "alice");
    alice.subscribe(1, CLASS_TRADE, "SIM.*");
    let mut id = 0;
    wait_for("output that waits", || {
        for _ in 0..500 {
            hub.publish(BusSlot::trade(SourceId::System, 2, 5, 6, 100, 1, id, 1, 2));
            id += 1;
        }
        program.shared.counters.lost_trades.get() > 0
    });
    let begun = Instant::now();
    file.write(&[("alice", SPOT_ONLY)]);
    wait_for("its end", || program.shared.places.total() == 0);
    // Well before the gateway gives up on a client that takes nothing.
    assert!(begun.elapsed() < Duration::from_secs(8));
    assert_eq!(program.shared.counters.closed_by_gateway.get(), 1);
    assert_eq!(changes(&program), 1);
}

#[test]
fn an_instrument_registered_later_on_a_hidden_topic_stays_unknown() {
    let (hub, program, _file) = started(&[SPOT], &[("bob", IN_GROUP)]);
    let mut bob = user(&program, "bob");
    assert_eq!(bob.subscribe(1, CLASS_ALL, "SIM.*"), 1);
    hub.value(FUT, KEY_LAST, 1);
    wait_for("it", || program.value(2, KEY_LAST) == Some(1));
    hub.value("SIM.SPOT.NEW", KEY_LAST, 2);
    let mut seen = Vec::new();
    // Also what comes before the value of the later one.
    while !matches!(seen.last(), Some(ServerMsg::KvBatch { inst: 3, .. })) {
        seen.push(bob.next());
    }
    seen.extend(until_answer(&mut bob, 1));
    assert!(
        seen.iter().all(|msg| instrument(msg) != Some(2)),
        "{seen:?}"
    );
    assert_eq!(bob.subscribe(2, CLASS_ALL, "SIM.*"), 2);
}

#[test]
fn a_client_with_a_view_hears_only_of_the_hub_as_a_whole_source() {
    let (hub, program, _file) = started(&[SPOT], &[("alice", ALL_SIM)]);
    let mut alice = user(&program, "alice");
    alice.subscribe(1, CLASS_KV, SPOT);
    hub.value(SPOT, KEY_LAST, 1);
    alice.wait_for_value(1, KEY_LAST, 1);
    until_answer(&mut alice, 1);
    status(&hub, SourceId::AstsEq, 0, SourceStatus::Stale);
    status(&hub, SourceId::System, 0, SourceStatus::Online);
    let told = alice.find(|msg| match msg {
        ServerMsg::Status { source, inst, .. } => Some((*source, *inst)),
        _ => None,
    });
    assert_eq!(told, (SourceId::System.as_u16(), 0));
}

#[test]
fn a_broken_file_keeps_the_rules_and_shows_in_the_metrics() {
    let (hub, program, file) = started(&[SPOT, FUT], &[("bob", IN_GROUP)]);
    let has = |line: &str| {
        let row = format!("\nhw_client_gateway_{line}\n");
        program.get("/metrics").contains(&row)
    };
    assert!(has("access_file_ok 1"));
    assert!(has("access_changes_total 0"));
    let mut bob = user(&program, "bob");
    assert_eq!(bob.subscribe(1, CLASS_KV, "*"), 1);
    file.replace("version = ");
    wait_for("the problem", || has("access_file_ok 0"));
    hub.value(SPOT, KEY_LAST, 1);
    bob.wait_for_value(1, KEY_LAST, 1);
    assert_eq!(user(&program, "bob").subscribe(1, CLASS_KV, "*"), 1);
    file.write(&[("bob", ALL_SIM)]);
    wait_for_change(&program, 1);
    assert!(has("access_file_ok 1"));
    assert!(has("access_changes_total 1"));
    assert_eq!(user(&program, "bob").subscribe(1, CLASS_KV, "*"), 2);
}

#[test]
fn without_an_access_file_the_metrics_do_not_name_one() {
    let hub = Hub::start("127.0.0.1:0", &[SPOT]);
    let program = Program::start(hub.addr, "public");
    assert!(!program.get("/metrics").contains("access_"));
}

#[test]
fn an_access_file_and_anonymous_clients_exclude_each_other() {
    let parse = |args: &[&str]| crate::Cli::try_parse_from(args).map(|_| ());
    let both = ["x", "--access-file", "a.toml", "--allow-anonymous"];
    assert!(parse(&both).is_err());
    assert!(parse(&both[..3]).is_ok());
    let file = File::with(&[]);
    file.replace("version = ");
    assert!(crate::open_access(&file.0).is_err());
}

#[test]
fn output_that_is_dropped_leaves_whole_frames_only() {
    /// Takes this many bytes and no more.
    struct Takes(usize, Vec<u8>);
    impl Write for Takes {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let count = bytes.len().min(self.0 - self.1.len());
            if count == 0 {
                return Err(std::io::ErrorKind::WouldBlock.into());
            }
            self.1.extend_from_slice(&bytes[..count]);
            Ok(count)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    // Two messages of 100 bytes, each with a header of 2.
    for (taken, is_whole) in [(0, true), (50, false), (102, true), (150, false)] {
        let mut output = crate::wire::Output::default();
        for _ in 0..2 {
            encode_heartbeat(&mut output.batch, 0);
            output.batch.resize(100, 0);
            output.seal();
        }
        let mut stream = Takes(taken, Vec::new());
        output.write_to(&mut stream).unwrap();
        assert_eq!(output.drop_unsent(), is_whole, "{taken}");
        assert_eq!(output.pending(), 0);
        // Nothing of the second message follows.
        output.ping();
        stream.0 = 1_000;
        output.write_to(&mut stream).unwrap();
        assert_eq!(stream.1.len(), taken + 2);
    }
}

#[test]
fn clients_of_all_threads_get_the_same_and_only_named_users_get_it_fast() {
    let users = [("fast", ALL_SIM), ("slow", ALL_SIM)];
    let (hub, program, _file) = started(&[SPOT], &users);
    let mut clients = ["fast", "slow", "fast", "slow"].map(|name| {
        let mut ws = Ws::connect(&program);
        ws.login(name);
        let ServerMsg::LoginAck { session_id, .. } = ws.next() else {
            panic!("not the answer to the login");
        };
        ws.send(|b| encode_subscribe_classes(b, 1, 1, u128::MAX, CLASS_ALL, SPOT));
        ws.find(|msg| matches!(msg, ServerMsg::SubAck { .. }).then_some(()));
        (ws, session_id)
    });
    let mut ids = clients.each_ref().map(|(_, id)| *id);
    ids.sort_unstable();
    assert!(ids.windows(2).all(|pair| pair[0] != pair[1]), "{ids:?}");

    // The time between two values, the shortest of several.
    let mut shortest = [Duration::MAX; 4];
    let mut last = [Instant::now(); 4];
    for price in 1..=10 {
        tick(&hub, 1, price);
        for (at, (ws, _)) in clients.iter_mut().enumerate() {
            ws.wait_for_value(1, KEY_LAST, price);
            if price > 1 {
                shortest[at] = shortest[at].min(last[at].elapsed());
            }
            last[at] = Instant::now();
        }
    }
    // The fast ones wait for the slow ones here, so only the slow ones say something.
    assert!(shortest[1] >= Duration::from_millis(30), "{shortest:?}");
    let fast = &mut clients[0].0;
    let quickest = (11..=30).map(|price| {
        let sent = Instant::now();
        tick(&hub, 1, price);
        fast.wait_for_value(1, KEY_LAST, price);
        sent.elapsed()
    });
    let quickest = quickest.skip(1).min().unwrap();
    assert!(quickest < Duration::from_millis(45), "{quickest:?}");
}
