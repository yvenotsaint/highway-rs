//! Whether MOEX's feed is connected to its trading system (`TradSesStatus`, User Guide 5.1.1).

/// The feed has lost the trading system. Every other status comes from a feed that has it.
const LOST: i64 = 101;
/// The trading system has started again. Everything from before is to be removed.
const RESTARTED: i64 = 103;

/// Data can still be on its way on one channel when another one says that the connection is lost.
const LATE_DATA_NS: u64 = 1_000_000_000;

/// The state after the newest status message. Every channel sends its own copy, so an older one
/// can arrive later.
#[derive(Default)]
pub(super) struct Connection {
    changed_ns: u64,
    is_lost: bool,
}

impl Connection {
    pub(super) fn is_lost(&self) -> bool {
        self.is_lost
    }

    /// Take a status message. Returns whether the trading system has started again.
    pub(super) fn on_status(&mut self, status: i64, sent_ns: u64) -> bool {
        if sent_ns >= self.changed_ns {
            self.set(status == LOST, sent_ns);
        }
        status == RESTARTED
    }

    /// Without a connection there is no new data. So data ends the state too, in case the
    /// message that ends it is lost.
    pub(super) fn on_data(&mut self, sent_ns: u64) {
        if self.is_lost && sent_ns > self.changed_ns.saturating_add(LATE_DATA_NS) {
            self.set(false, sent_ns);
        }
    }

    fn set(&mut self, is_lost: bool, sent_ns: u64) {
        self.changed_ns = sent_ns;
        if is_lost != self.is_lost {
            self.is_lost = is_lost;
            eprintln!(
                "[hw-adapter-moex-fast] {}",
                if is_lost {
                    "MOEX lost the connection to the trading system; all instruments are STALE"
                } else {
                    "MOEX is connected to the trading system again"
                }
            );
        }
    }
}
