//! Follows `hw-core` to its new ring after a restart, and repairs what it missed.

use std::path::{Path, PathBuf};

use hw_ring::ShmSpscProducer;

use crate::hub::RingFull;
use crate::mapper::Mapper;

pub(crate) struct HubLink {
    shm_path: PathBuf,
    /// The last resend failed. Kept to report it only once.
    failing: bool,
}

impl HubLink {
    pub(crate) fn new(shm_path: &Path) -> Self {
        Self {
            shm_path: shm_path.to_path_buf(),
            failing: false,
        }
    }

    /// Call this after each heartbeat. The multicast session goes on: what arrives during the
    /// resend waits in the socket. If anything fails, the next call tries again, because
    /// giving up would lose the books. Until it succeeds, live data only updates the memory.
    pub(crate) fn check(&mut self, mapper: &mut Mapper) {
        let replaced = mapper.ring().ring_replaced();
        if replaced {
            match ShmSpscProducer::open(&self.shm_path) {
                Ok(ring) => mapper.ring_mut().attach(ring),
                Err(e) => {
                    self.report_failure(&format!("cannot open the new ring: {e}"));
                    return;
                }
            }
        }
        if mapper.ring().in_sync() {
            return;
        }
        let reason = if replaced {
            "hw-core restarted"
        } else {
            "hw-core missed data"
        };
        match mapper.resend() {
            Ok(()) => {
                eprintln!("[hw-adapter-moex-fast] {reason}; sent everything again");
                self.failing = false;
            }
            Err(RingFull) => self.report_failure(&format!("{reason}; its ring is full")),
        }
    }

    fn report_failure(&mut self, problem: &str) {
        if !self.failing {
            eprintln!("[hw-adapter-moex-fast] {problem}; trying again until everything is sent");
        }
        self.failing = true;
    }
}
