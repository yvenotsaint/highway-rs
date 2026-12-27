//! The mapper of the configured market.

use hw_fast::DecodedFastMsg;
use hw_types::SourceStatus;

use crate::asts::AstsFastMapper;
use crate::channel::Role;
use crate::clock::now_ns;
use crate::hub::{HubRing, RingFull};
use crate::recovery::{Origin, Signal};
use crate::spectra::SpectraFastMapper;

/// SPECTRA templates that nearly all packets of a channel have.
const INCREMENTS: u32 = 31;
pub(crate) const SNAPSHOTS: u32 = 32;
const DEFINITIONS: u32 = 47;

/// What a message was about, as far as it matters for its channel.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Content {
    pub(crate) books: bool,
    /// The trading system has started again. Nothing from this channel is valid any more.
    pub(crate) restart: bool,
}

pub(crate) enum Mapper {
    Asts(AstsFastMapper),
    Spectra(SpectraFastMapper),
}

impl Mapper {
    pub(crate) fn ring(&self) -> &HubRing {
        match self {
            Self::Asts(m) => m.ring(),
            Self::Spectra(m) => m.ring(),
        }
    }

    pub(crate) fn ring_mut(&mut self) -> &mut HubRing {
        match self {
            Self::Asts(m) => m.ring_mut(),
            Self::Spectra(m) => m.ring_mut(),
        }
    }

    pub(crate) fn on_message(&mut self, msg: &DecodedFastMsg, origin: Origin) -> Content {
        match self {
            Self::Asts(m) => m.on_message(msg, origin),
            Self::Spectra(m) => m.on_message(msg, origin),
        }
    }

    /// Whether a message changes statistics, which hold until its channel starts a new numbering.
    pub(crate) fn changes_statistics(&self, msg: &DecodedFastMsg) -> bool {
        match self {
            Self::Asts(_) => AstsFastMapper::changes_statistics(msg),
            Self::Spectra(_) => SpectraFastMapper::changes_statistics(msg),
        }
    }

    /// The channel of the statistics has started a new numbering with a message from `sent_ns`.
    pub(crate) fn restart_statistics(&mut self, sent_ns: u64) {
        match self {
            Self::Asts(m) => m.restart_statistics(sent_ns),
            Self::Spectra(m) => m.restart_statistics(sent_ns),
        }
    }

    pub(crate) fn on_signal(&mut self, signal: Signal) {
        match self {
            Self::Asts(m) => m.on_signal(signal),
            Self::Spectra(m) => m.on_signal(signal),
        }
    }

    /// Packets are lost on a channel that no snapshot channel completes.
    pub(crate) fn on_other_gap(&mut self) {
        let recovers_books = self.recovers_books();
        let status = if recovers_books {
            SourceStatus::Gap
        } else {
            SourceStatus::ResyncBegin
        };
        self.ring_mut().push_status(status);
        if let (Self::Spectra(m), false) = (self, recovers_books) {
            m.end_series(now_ns());
        }
    }

    pub(crate) fn enable_recovery(&mut self) {
        match self {
            Self::Asts(m) => m.enable_recovery(),
            Self::Spectra(m) => m.enable_recovery(),
        }
    }

    pub(crate) fn recovers_books(&self) -> bool {
        match self {
            Self::Asts(m) => m.recovers_books(),
            Self::Spectra(m) => m.recovers_books(),
        }
    }

    /// Whether books wait for the snapshot channel.
    pub(crate) fn needs_snapshot(&self) -> bool {
        match self {
            Self::Asts(m) => m.needs_snapshot(),
            Self::Spectra(m) => m.needs_snapshot(),
        }
    }

    pub(crate) fn clear_books(&mut self) {
        match self {
            Self::Asts(m) => m.clear_books(),
            Self::Spectra(m) => m.clear_books(),
        }
    }

    /// Send everything again to a `hw-core` that does not have it.
    pub(crate) fn resend(&mut self) -> Result<(), RingFull> {
        match self {
            Self::Asts(m) => m.resend(),
            Self::Spectra(m) => m.resend(),
        }
    }

    /// SPECTRA announces every new numbering with a message. ASTS just starts again at 1.
    pub(crate) fn resets_by_message(&self) -> bool {
        matches!(self, Self::Spectra(_))
    }

    /// The template that nearly all packets of a channel have, if the exchange can leave out
    /// the template id.
    pub(crate) fn usual_template(&self, role: Role) -> Option<u32> {
        match (self, role) {
            (Self::Asts(_), _) => None,
            (Self::Spectra(_), Role::Book | Role::Other) => Some(INCREMENTS),
            (Self::Spectra(_), Role::Snapshot) => Some(SNAPSHOTS),
            (Self::Spectra(_), Role::Replay) => Some(DEFINITIONS),
        }
    }
}
