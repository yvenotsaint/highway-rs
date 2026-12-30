//! What the threads share: the current store and the counters.

use std::fmt::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use log::warn;

use crate::accept::Places;
use crate::private::HubRun;
use crate::quota::{FailedLogins, PrivatePlaces};
use crate::store::{Applied, Limits, Store};

/// A number that only grows and that nothing but `/metrics` reads.
#[derive(Default)]
pub(crate) struct Counter(AtomicU64);

impl Counter {
    pub(crate) fn add(&self, more: u64) {
        // ORDERING: a statistic that guards no other data.
        self.0.fetch_add(more, Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> u64 {
        // ORDERING: a statistic that guards no other data.
        self.0.load(Ordering::Relaxed)
    }
}

/// The last value of something that nothing but `/metrics` reads.
#[derive(Default)]
pub(crate) struct Gauge(AtomicU64);

impl Gauge {
    /// A gauge of something that is good or not, which starts as good.
    pub(crate) fn healthy() -> Self {
        Self(AtomicU64::new(1))
    }

    pub(crate) fn set(&self, value: usize) {
        let value = u64::try_from(value).unwrap_or(u64::MAX);
        // ORDERING: a statistic that guards no other data.
        self.0.store(value, Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> u64 {
        // ORDERING: a statistic that guards no other data.
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) hub_bytes: Counter,
    pub(crate) hub_frames: Counter,
    pub(crate) hub_connections: Counter,
    pub(crate) losses: Counter,
    unnamed: Counter,
    private: Counter,
    no_room: Counter,
    pub(crate) accepted: Counter,
    pub(crate) refused: Counter,
    pub(crate) closed_by_gateway: Counter,
    pub(crate) client_bytes: Counter,
    pub(crate) lost_trades: Counter,
    pub(crate) overruns: Counter,
    /// Connections to the hub for private data, and those that ended with an error.
    pub(crate) private_sessions: Counter,
    pub(crate) private_failures: Counter,
    /// Set only if there is an access file: whether the last thing read of it was good.
    pub(crate) access_file_ok: OnceLock<Gauge>,
    pub(crate) access_changes: Counter,
}

impl Counters {
    pub(crate) fn count(&self, applied: Applied) {
        match applied {
            Applied::Stored | Applied::Nothing => {}
            Applied::Loss => self.losses.add(1),
            Applied::Unnamed => self.unnamed.add(1),
            Applied::Private => {
                if self.private.get() == 0 {
                    warn!("the hub sends private data; it is dropped. Use a token without access to it");
                }
                self.private.add(1);
            }
            Applied::NoRoom => {
                if self.no_room.get() == 0 {
                    warn!("an instrument is beyond --instrument-capacity and is left out");
                }
                self.no_room.add(1);
            }
        }
    }
}

pub(crate) struct Shared {
    limits: Limits,
    store: RwLock<Arc<Store>>,
    /// While the hub is connected. The store is that of this run.
    hub: RwLock<Option<HubRun>>,
    connected: AtomicBool,
    ready: AtomicBool,
    pub(crate) places: Places,
    pub(crate) private_places: PrivatePlaces,
    pub(crate) failed_logins: FailedLogins,
    pub(crate) counters: Counters,
}

impl Shared {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            limits,
            store: RwLock::new(Arc::new(Store::new(limits))),
            hub: RwLock::new(None),
            connected: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            places: Places::default(),
            private_places: PrivatePlaces::default(),
            failed_logins: FailedLogins::default(),
            counters: Counters::default(),
        }
    }

    /// The store of the current run of the hub.
    pub(crate) fn store(&self) -> Arc<Store> {
        // A panic elsewhere leaves it usable: it is replaced in one step.
        Arc::clone(&self.store.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Start over with an empty store.
    pub(crate) fn replace_store(&self) -> Arc<Store> {
        let store = Arc::new(Store::new(self.limits));
        let mut current = self.store.write().unwrap_or_else(PoisonError::into_inner);
        *current = Arc::clone(&store);
        store
    }

    /// The hub, while it is connected and says which run it is.
    pub(crate) fn hub(&self) -> Option<HubRun> {
        *self.hub.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set_hub(&self, hub: Option<HubRun>) {
        *self.hub.write().unwrap_or_else(PoisonError::into_inner) = hub;
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    /// Returns whether the hub was connected before.
    pub(crate) fn set_connected(&self, connected: bool) -> bool {
        let before = self.connected.swap(connected, Ordering::AcqRel);
        if !connected {
            self.set_hub(None);
            self.set_ready(false);
        }
        before
    }

    /// Whether the hub is connected and has sent its state.
    pub(crate) fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    /// The text of `/metrics`.
    pub(crate) fn metrics(&self) -> String {
        let store = self.store();
        let c = &self.counters;
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let connected = u64::from(self.is_connected());
        let rows = [
            ("hub_connected", "gauge", connected),
            ("ready", "gauge", u64::from(self.is_ready())),
            ("instruments", "gauge", count(store.instrument_count())),
            ("books", "gauge", count(store.lvc.active_book_count())),
            ("records_stored", "gauge", store.ring.latest_seq()),
            ("hub_bytes_total", "counter", c.hub_bytes.get()),
            ("hub_frames_total", "counter", c.hub_frames.get()),
            ("hub_connections_total", "counter", c.hub_connections.get()),
            ("hub_losses_total", "counter", c.losses.get()),
            ("dropped_unnamed_total", "counter", c.unnamed.get()),
            ("dropped_private_paths_total", "counter", c.private.get()),
            ("dropped_no_room_paths_total", "counter", c.no_room.get()),
            ("clients", "gauge", count(self.places.total())),
            ("connections_accepted_total", "counter", c.accepted.get()),
            ("connections_refused_total", "counter", c.refused.get()),
            (
                "connections_closed_total",
                "counter",
                c.closed_by_gateway.get(),
            ),
            ("client_bytes_total", "counter", c.client_bytes.get()),
            ("lost_trades_total", "counter", c.lost_trades.get()),
            ("ring_overruns_total", "counter", c.overruns.get()),
        ];
        let private = [
            ("private_sessions_total", "counter", &c.private_sessions),
            ("private_failures_total", "counter", &c.private_failures),
        ]
        .map(|(name, kind, counter)| (name, kind, counter.get()));
        let access = c.access_file_ok.get().map(|ok| {
            [
                ("access_file_ok", "gauge", ok.get()),
                ("access_changes_total", "counter", c.access_changes.get()),
            ]
        });
        text(rows.iter().chain(&private).chain(access.iter().flatten()))
    }
}

type Row = (&'static str, &'static str, u64);

fn text<'a>(rows: impl Iterator<Item = &'a Row>) -> String {
    rows.fold(String::new(), |mut text, (name, kind, value)| {
        let row = format_args!(
            "# TYPE hw_client_gateway_{name} {kind}\nhw_client_gateway_{name} {value}\n"
        );
        // Writing to a `String` cannot fail.
        if text.write_fmt(row).is_err() {
            warn!("cannot write the metric {name}");
        }
        text
    })
}
