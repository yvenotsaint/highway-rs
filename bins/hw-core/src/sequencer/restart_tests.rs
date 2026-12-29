//! Holdings that are closed while their adapter is down. The real publisher of the ASTS
//! adapters feeds the real hub.

use std::path::PathBuf;

use hw_lvc::{load_snapshot, save_snapshot, KvRecord};
use hw_publisher::{Absent, Publisher};
use hw_ring::{BroadcastReader, ReadOutcome};
use hw_types::account::account_status::{COMPLETE as IS_COMPLETE, INCOMPLETE, LOADING};
use hw_types::complete_load::{self, CASH, POSITIONS};
use hw_types::keys::{
    KEY_CASH_CURRENT, KEY_CASH_DEBT, KEY_COUNT, KEY_DECIMALS, KEY_POS_CURRENT, KEY_STATUS,
    KEY_UPDATE_NO,
};

use super::*;

const SOURCE: u16 = 200;
const KEPT: &str = "PRIV.DEMO.A1.POS_KEPT_T0";
const SOLD: &str = "PRIV.DEMO.A1.POS_SOLD_T0";
const NEW: &str = "PRIV.DEMO.A1.POS_NEW_T0";
const MONEY: &str = "PRIV.DEMO.A1.CASH_RUB_T0";
const COMPLETE: Absent = Absent::AreDeleted {
    complete: POSITIONS | CASH,
};

struct Hub {
    sequencer: Sequencer,
    link: AdapterLink,
    output: BroadcastReader,
    dir: PathBuf,
}

fn sequencer() -> Sequencer {
    Sequencer {
        registry: InstrumentRegistry::new(64),
        lvc: Lvc::new(64),
        bcast: BroadcastRing::new(1024),
        busy_spin: false,
    }
}

impl Hub {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("hw-restart-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sequencer = sequencer();
        Self {
            link: Self::ring(&dir),
            output: sequencer.bcast.reader(),
            sequencer,
            dir,
        }
    }

    fn ring(dir: &std::path::Path) -> AdapterLink {
        let ring = ShmSpscConsumer::create(dir.join("new"), 1024, SOURCE).unwrap();
        std::fs::rename(dir.join("new"), dir.join("ring")).unwrap();
        AdapterLink::new("private".into(), SOURCE, ring)
    }

    /// End the hub in order and start it again.
    fn restart(&mut self) {
        let old = &self.sequencer;
        save_snapshot(&self.dir, &old.registry, &old.lvc, 1).unwrap();
        self.sequencer = sequencer();
        let new = &self.sequencer;
        load_snapshot(&self.dir, &new.registry, &new.lvc).unwrap();
        self.output = new.bcast.reader();
        self.link = Self::ring(&self.dir);
    }

    /// A new adapter process.
    fn adapter(&self) -> Publisher {
        Publisher::new(self.dir.join("ring"), SOURCE)
    }

    /// Let the adapter send, and take it in.
    fn pass(&mut self, adapter: &mut Publisher) {
        assert!(adapter.service());
        while self.sequencer.drain(&mut self.link) {}
    }

    /// A load that brings `holdings`.
    fn load(&mut self, adapter: &mut Publisher, holdings: &[(&str, i64)], absent: Absent) {
        adapter.begin_load();
        set(adapter, holdings);
        adapter.end_load(absent);
        self.pass(adapter);
    }

    fn record(&self, path: &str) -> KvRecord {
        let id = self.sequencer.registry.resolve(path).unwrap();
        self.sequencer.lvc.read(id).unwrap()
    }

    /// The size, whether it is stale, and whether it is closed.
    fn state(&self, path: &str) -> (i64, bool, bool) {
        let record = self.record(path);
        let key = if path == MONEY {
            KEY_CASH_CURRENT
        } else {
            KEY_POS_CURRENT
        };
        let is_stale = record.source_status() == SourceStatus::Stale;
        (record.get_slot(key).unwrap(), is_stale, record.is_closed())
    }

    /// The state and count of the account, and whether an update is going on.
    fn account(&self) -> (i64, i64, bool) {
        let record = self.record("PRIV.DEMO.A1.ACCOUNT");
        assert_ne!(record.source_status(), SourceStatus::Stale);
        let of = |key| record.get_slot(key).unwrap();
        (of(KEY_STATUS), of(KEY_COUNT), of(KEY_UPDATE_NO) % 2 == 1)
    }

    fn sent(&mut self) -> Vec<BusSlot> {
        std::iter::from_fn(|| match self.output.try_read() {
            ReadOutcome::Record(slot) => Some(slot),
            _ => None,
        })
        .collect()
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.dir));
    }
}

fn set(adapter: &mut Publisher, holdings: &[(&str, i64)]) {
    for (path, size) in holdings {
        let instrument = adapter.instrument(path, InstrumentClass::Unknown).unwrap();
        let key = if path.contains(".CASH_") {
            KEY_CASH_CURRENT
        } else {
            KEY_POS_CURRENT
        };
        adapter.set(instrument, &[(key, Some(*size)), (KEY_DECIMALS, Some(2))]);
    }
}

const LIVE: (bool, bool) = (false, false);
const STALE: (bool, bool) = (true, false);
const CLOSED: (bool, bool) = (false, true);

fn is(size: i64, (stale, closed): (bool, bool)) -> (i64, bool, bool) {
    (size, stale, closed)
}

/// A hub with three holdings whose adapter has just crashed.
fn after_a_crash(name: &str) -> Hub {
    let mut hub = Hub::new(name);
    let mut adapter = hub.adapter();
    let all = [(KEPT, 5), (SOLD, 7), (MONEY, 100)];
    hub.load(&mut adapter, &all, COMPLETE);
    for (path, size) in all {
        assert_eq!(hub.state(path), is(size, LIVE), "{path}");
    }
    hub.sent();
    hub
}

#[test]
fn a_holding_sold_during_a_short_crash_is_closed_after_the_load() {
    let mut hub = after_a_crash("short");
    let mut adapter = hub.adapter();
    adapter.begin_load();
    hub.pass(&mut adapter);
    // No heartbeat was missed, but the old values are no longer known to be true.
    for (path, size) in [(KEPT, 5), (SOLD, 7), (MONEY, 100)] {
        assert_eq!(hub.state(path), is(size, STALE), "{path}");
    }
    let status = hub.sent()[0].as_status().unwrap();
    assert_eq!((status.status, status.scope), (1, 0), "clients hear of it");

    set(&mut adapter, &[(KEPT, 6), (MONEY, 90)]);
    adapter.end_load(COMPLETE);
    hub.pass(&mut adapter);
    assert_eq!(hub.state(KEPT), is(6, LIVE));
    assert_eq!(hub.state(MONEY), is(90, LIVE));
    assert_eq!(hub.state(SOLD), is(0, CLOSED));
    assert_eq!(hub.record(SOLD).get_slot(KEY_DECIMALS), Some(2));

    let sold = hub.record(SOLD).inst;
    let of_sold = |slot: &BusSlot| slot.hdr.inst == sold && slot.as_kv_update().is_some();
    let sent: Vec<BusSlot> = hub.sent().into_iter().filter(of_sold).collect();
    assert_eq!(sent.len(), 1);
    assert_ne!(sent[0].hdr.flags & flags::DELETED, 0);

    // It is bought again.
    set(&mut adapter, &[(SOLD, 3)]);
    hub.pass(&mut adapter);
    assert_eq!(hub.state(SOLD), is(3, LIVE));
}

#[test]
fn a_closed_holding_has_no_debt_left() {
    let mut hub = Hub::new("debt");
    let mut adapter = hub.adapter();
    adapter.begin_load();
    set(&mut adapter, &[(KEPT, 5), (MONEY, 100)]);
    let money = adapter.instrument(MONEY, InstrumentClass::Unknown).unwrap();
    adapter.set(money, &[(KEY_CASH_DEBT, Some(40))]);
    adapter.end_load(COMPLETE);
    hub.pass(&mut adapter);
    assert_eq!(hub.record(MONEY).get_slot(KEY_CASH_DEBT), Some(40));

    // The loan is paid back and the balance is gone while the adapter is down.
    drop(adapter);
    let mut adapter = hub.adapter();
    hub.load(&mut adapter, &[(KEPT, 5)], COMPLETE);
    assert_eq!(hub.state(MONEY), is(0, CLOSED));
    assert_eq!(hub.record(MONEY).get_slot(KEY_CASH_DEBT), Some(0));
}

#[test]
fn the_record_of_an_account_follows_a_load() {
    let mut hub = after_a_crash("record");
    assert_eq!(hub.account(), (IS_COMPLETE, 3, false));
    let mut adapter = hub.adapter();
    adapter.begin_load();
    set(&mut adapter, &[(KEPT, 6)]);
    hub.pass(&mut adapter);
    // The count is still that of before.
    assert_eq!(hub.account(), (LOADING, 3, true));
    set(&mut adapter, &[(MONEY, 90)]);
    adapter.end_load(COMPLETE);
    hub.pass(&mut adapter);
    assert_eq!(hub.account(), (IS_COMPLETE, 2, false));

    // `hw-core` closes the sold holding before it hears that the account is complete.
    let id = |path: &str| hub.sequencer.registry.resolve(path).unwrap();
    let (sold, record) = (id(SOLD), id("PRIV.DEMO.A1.ACCOUNT"));
    let sent = hub.sent();
    let last = |inst| sent.iter().rposition(|slot| slot.hdr.inst == inst);
    assert!(last(sold).is_some() && last(record) > last(sold));

    // A holding that cannot be read, and one that could belong to any account.
    let kept = adapter.instrument(KEPT, InstrumentClass::Unknown).unwrap();
    adapter.set_stale(kept);
    hub.pass(&mut adapter);
    assert_eq!(hub.account(), (INCOMPLETE, 1, false));
    set(&mut adapter, &[(KEPT, 6)]);
    adapter.set_unsure(true);
    hub.pass(&mut adapter);
    assert_eq!(hub.account(), (INCOMPLETE, 2, false));
    adapter.set_unsure(false);
    hub.pass(&mut adapter);
    assert_eq!(hub.account(), (IS_COMPLETE, 2, false));

    // A hub that lost everything gets it again.
    hub.sequencer = sequencer();
    hub.link = Hub::ring(&hub.dir);
    hub.pass(&mut adapter);
    assert_eq!(hub.account(), (IS_COMPLETE, 2, false));
}

#[test]
fn a_holding_sold_during_an_ordered_stop_is_closed_after_the_load() {
    let mut hub = Hub::new("ordered");
    let mut adapter = hub.adapter();
    hub.load(&mut adapter, &[(KEPT, 5), (SOLD, 7)], COMPLETE);
    adapter.lost();
    hub.pass(&mut adapter);
    drop(adapter);
    assert_eq!(hub.state(SOLD), is(7, STALE));

    let mut adapter = hub.adapter();
    hub.load(&mut adapter, &[(KEPT, 5)], COMPLETE);
    assert_eq!(hub.state(SOLD), is(0, CLOSED));
}

#[test]
fn a_restart_of_the_hub_in_between_changes_nothing() {
    let mut hub = after_a_crash("hub");
    hub.restart();
    let mut adapter = hub.adapter();
    hub.load(&mut adapter, &[(KEPT, 5), (MONEY, 100)], COMPLETE);
    assert_eq!(hub.state(KEPT), is(5, LIVE));
    assert_eq!(hub.state(SOLD), is(0, CLOSED));

    // The adapter goes on, and the hub starts once more. It keeps what is closed.
    hub.restart();
    assert_eq!(hub.state(SOLD), is(0, (true, true)));
    hub.pass(&mut adapter);
    assert_eq!(hub.state(KEPT), is(5, LIVE));
    assert_eq!(hub.state(SOLD), is(0, CLOSED));
}

#[test]
fn only_a_complete_load_of_that_kind_closes_a_holding() {
    let mut hub = after_a_crash("kind");
    let mut adapter = hub.adapter();
    // The load breaks off.
    adapter.begin_load();
    set(&mut adapter, &[(KEPT, 5)]);
    hub.pass(&mut adapter);
    adapter.lost();
    hub.pass(&mut adapter);
    assert_eq!(hub.state(SOLD), is(7, STALE));
    // The adapter cannot vouch for it, for example after an unreadable row.
    hub.load(&mut adapter, &[(KEPT, 5)], Absent::StayStale);
    assert_eq!(hub.state(SOLD), is(7, STALE));
    // Only the positions were complete.
    let positions = Absent::AreDeleted {
        complete: POSITIONS,
    };
    hub.load(&mut adapter, &[(KEPT, 5)], positions);
    assert_eq!(hub.state(SOLD), is(0, CLOSED));
    assert_eq!(hub.state(MONEY), is(100, STALE));
}

/// Every kind of item has a bit of its own.
#[test]
fn amounts_that_are_due_and_limits_are_closed_only_by_a_load_of_their_kind() {
    const DUE: &str = "PRIV.C001.A1.DUE_T1_RUB";
    const LIMIT: &str = "PRIV.C001.A1.LIMIT_RUB";
    let mut hub = Hub::new("due");
    let mut adapter = hub.adapter();
    let other = ("PRIV.C001.A1.POS_DEMO", 1);
    hub.load(&mut adapter, &[other, (DUE, 3), (LIMIT, 4)], COMPLETE);
    drop(adapter);
    let mut adapter = hub.adapter();
    let old = Absent::AreDeleted {
        complete: POSITIONS | CASH,
    };
    hub.load(&mut adapter, &[other], old);
    assert_eq!(hub.state(DUE), is(3, STALE));
    assert_eq!(hub.state(LIMIT), is(4, STALE));
    let due = Absent::AreDeleted {
        complete: complete_load::DUE,
    };
    hub.load(&mut adapter, &[other], due);
    assert_eq!(hub.state(DUE), is(0, CLOSED));
    assert_eq!(hub.state(LIMIT), is(4, STALE));
    let limits = Absent::AreDeleted {
        complete: complete_load::LIMITS,
    };
    hub.load(&mut adapter, &[other], limits);
    assert_eq!(hub.state(LIMIT), is(0, CLOSED));
}

/// The adapter registers an instrument before it says that it is stale, or without that.
#[test]
fn a_holding_with_an_unreadable_value_is_not_closed() {
    let mut hub = after_a_crash("unreadable");
    let mut adapter = hub.adapter();
    adapter.begin_load();
    set(&mut adapter, &[(KEPT, 5)]);
    let broken = adapter.instrument(SOLD, InstrumentClass::Unknown).unwrap();
    adapter.set_stale(broken);
    adapter.end_load(COMPLETE);
    hub.pass(&mut adapter);
    assert_eq!(hub.state(SOLD), is(7, STALE));
}

#[test]
fn holdings_of_an_owner_that_the_load_does_not_mention_stay() {
    let mut hub = after_a_crash("owner");
    let mut adapter = hub.adapter();
    hub.load(&mut adapter, &[("PRIV.OTHER.A1.POS_KEPT_T0", 1)], COMPLETE);
    assert_eq!(hub.state(SOLD), is(7, STALE));
}

#[test]
fn rings_with_the_same_source_leave_the_holdings_of_each_other_alone() {
    let mut hub = after_a_crash("shared");
    let mut links = [
        std::mem::replace(&mut hub.link, Hub::ring(&hub.dir)),
        Hub::ring(&hub.dir),
        AdapterLink::new("market".into(), 1, {
            ShmSpscConsumer::create(hub.dir.join("market"), 1024, 1).unwrap()
        }),
    ];
    find_shared_sources(&mut links);
    assert_eq!(
        links.each_ref().map(|l| l.shares_source),
        [true, true, false]
    );
    let warnings = shared_source_warnings(&links);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains(&format!("source_id {SOURCE}:")));
    assert!(!warnings[0].contains("market"));
    let [_, second, _] = links;
    hub.link = second;
    let mut adapter = hub.adapter();
    hub.load(&mut adapter, &[(KEPT, 5)], COMPLETE);
    assert_eq!(hub.state(SOLD), is(7, LIVE));
}

#[test]
fn a_second_adapter_stays_out_of_a_ring_that_is_taken() {
    let hub = Hub::new("taken");
    let (mut first, mut second) = (hub.adapter(), hub.adapter());
    first.service();
    assert!(first.is_attached() && !second.service());
    assert_eq!((first.ring_user(), second.is_attached()), (None, false));
    assert_eq!(second.ring_user(), Some(std::process::id()));
    drop(first);
    second.service();
    assert_eq!((second.ring_user(), second.is_attached()), (None, true));
}

/// It attaches only after it has lost the exchange again, and then loads once more.
#[test]
fn a_hub_that_comes_late_does_not_close_what_the_adapter_has() {
    let mut hub = after_a_crash("late");
    let mut adapter = Publisher::new(hub.dir.join("later"), SOURCE);
    adapter.begin_load();
    set(&mut adapter, &[(KEPT, 5), (SOLD, 7)]);
    adapter.end_load(COMPLETE);
    adapter.lost();
    assert!(!adapter.service());
    std::fs::rename(hub.dir.join("ring"), hub.dir.join("later")).unwrap();
    hub.pass(&mut adapter);
    // The second load has a value for it that cannot be read.
    adapter.begin_load();
    set(&mut adapter, &[(KEPT, 5), (NEW, 1)]);
    let broken = adapter.instrument(SOLD, InstrumentClass::Unknown).unwrap();
    adapter.set_stale(broken);
    adapter.end_load(COMPLETE);
    hub.pass(&mut adapter);
    assert!(!hub.record(SOLD).is_closed());
}
