//! Accepts clients, counts them, and gives each to the client thread that has the fewest.

use std::io::{self, Write};
use std::net::{IpAddr, TcpListener as StdListener};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::SyncSender;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use ahash::RandomState;
use hashbrown::HashMap;
use log::warn;
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};

use crate::feed::is_set;
use crate::quota::network_of;
use crate::server::Settings;
use crate::shared::Shared;
use crate::wire::Refusal;

/// How often the stop flag is looked at.
const TICK: Duration = Duration::from_millis(50);

/// Wait after a failed accept, which usually means that no more files can be opened.
const PAUSE: Duration = Duration::from_secs(1);

/// A connection on its way to its client thread, which has to give its place back.
pub(crate) struct Newcomer {
    pub(crate) stream: TcpStream,
    pub(crate) address: IpAddr,
}

// INVARIANT: both count the same clients.
#[derive(Default)]
struct Taken {
    /// By what `network_of` makes of the address.
    per_address: HashMap<IpAddr, usize, RandomState>,
    /// One entry for each client thread.
    per_thread: Vec<usize>,
}

/// The clients there are.
#[derive(Default)]
pub(crate) struct Places(Mutex<Taken>);

impl Places {
    /// A panic elsewhere leaves the counts usable: at worst a place stays taken.
    fn taken(&self) -> MutexGuard<'_, Taken> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take a place for a client from `address`. Returns its thread, or nothing if the
    /// gateway or the address is full.
    pub(crate) fn take(&self, address: IpAddr, settings: &Settings) -> Option<usize> {
        let address = network_of(address);
        let mut taken = self.taken();
        let Taken {
            per_address,
            per_thread,
        } = &mut *taken;
        per_thread.resize(settings.threads, 0);
        let total = per_thread
            .iter()
            .fold(0, |all: usize, n| all.saturating_add(*n));
        let from_address = per_address.get(&address).copied().unwrap_or(0);
        if total >= settings.max_clients || from_address >= settings.max_per_address {
            return None;
        }
        let (thread, count) = per_thread.iter_mut().enumerate().min_by_key(|(_, n)| **n)?;
        *count = count.saturating_add(1);
        per_address.insert(address, from_address.saturating_add(1));
        Some(thread)
    }

    pub(crate) fn release(&self, address: IpAddr, thread: usize) {
        let mut taken = self.taken();
        if let Some(count) = taken.per_thread.get_mut(thread) {
            *count = count.saturating_sub(1);
        }
        if let Some(count) = taken.per_address.get_mut(&network_of(address)) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                taken.per_address.remove(&network_of(address));
            }
        }
    }

    pub(crate) fn total(&self) -> usize {
        let taken = self.taken();
        taken
            .per_thread
            .iter()
            .fold(0, |all, n| all.saturating_add(*n))
    }
}

/// Accept clients until `stop` is set. `doors` lead to the client threads.
pub(crate) fn run(
    listener: StdListener,
    settings: &Settings,
    shared: &Shared,
    doors: &[SyncSender<Newcomer>],
    stop: &AtomicBool,
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let mut listener = TcpListener::from_std(listener);
    let mut poll = Poll::new()?;
    poll.registry()
        .register(&mut listener, Token(0), Interest::READABLE)?;
    let mut events = Events::with_capacity(8);
    while !is_set(stop) {
        match poll.poll(&mut events, Some(TICK)) {
            // A signal: look at the stop flag again.
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            polled => polled?,
        }
        loop {
            match listener.accept() {
                Ok((stream, peer)) => admit(stream, peer.ip(), settings, shared, doors),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    warn!("cannot accept a client: {e}");
                    thread::sleep(PAUSE);
                    break;
                }
            }
        }
    }
    Ok(())
}

fn admit(
    mut stream: TcpStream,
    address: IpAddr,
    settings: &Settings,
    shared: &Shared,
    doors: &[SyncSender<Newcomer>],
) {
    let Some(thread) = shared.places.take(address, settings) else {
        shared.counters.refused.add(1);
        // As far as possible without waiting: the connection ends in any case.
        if let Err(e) = stream.write(Refusal::Full.response().as_bytes()) {
            warn!("no room for a client, and it cannot be told: {e}");
        }
        return;
    };
    let door = doors.get(thread);
    // Waits while the thread is busy. Fails only when it has ended, and the program with it.
    let is_in = door.is_some_and(|door| door.send(Newcomer { stream, address }).is_ok());
    if is_in {
        shared.counters.accepted.add(1);
    } else {
        shared.places.release(address, thread);
    }
}
