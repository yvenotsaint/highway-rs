#![forbid(unsafe_code)]

//! A clean end on Ctrl-C or SIGTERM. The exchange allows one session per login, so the
//! program must log out instead of just disappearing.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::{io, process, thread};

/// Exit code after a second signal, when the program does not end by itself.
const EXIT_FORCED: i32 = 130;

/// Whether the program has been asked to end.
#[derive(Debug, Clone, Default)]
pub struct Stop(Arc<AtomicBool>);

impl Stop {
    /// Listen for signals on a thread of its own, because a call of the exchange's library
    /// can block for a long time. A second signal ends the program at once.
    pub fn on_signals() -> io::Result<Self> {
        let stop = Self::default();
        let listener = stop.clone();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?;
        thread::Builder::new()
            .name("signals".into())
            .spawn(move || {
                if runtime.block_on(signal()).is_ok() {
                    listener.set();
                    if runtime.block_on(signal()).is_ok() {
                        process::exit(EXIT_FORCED);
                    }
                }
            })?;
        Ok(stop)
    }

    pub fn set(&self) {
        self.0.store(true, Ordering::Release);
    }

    #[must_use]
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[cfg(unix)]
async fn signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        // CANCEL-SAFE: a signal that comes for the other branch is all that is lost.
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}
