//! What one user or one address can take: connections to the hub, and failed logins.

use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_access::TokenHash;

use crate::server::Settings;
use crate::wire::CloseReason;

/// How long failed logins of an address count, from the first of them.
const FAILURES_KEPT: Duration = Duration::from_secs(60);

/// What the clients with this address share. A computer usually has all addresses of an IPv6
/// network of 64 bits, so these count as one.
pub(crate) fn network_of(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V4(address) => address.into(),
        IpAddr::V6(address) => {
            let [a, b, c, d, ..] = address.segments();
            Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0).into()
        }
    }
}

/// Whom a connection for private data counts for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Owner {
    /// By the name in the access file.
    User(Arc<str>),
    /// Without an access file.
    Token(TokenHash),
}

type Taken = Mutex<HashMap<Owner, usize, RandomState>>;

/// The connections to the hub for private data. The hub has room for a limited number of them.
#[derive(Default)]
pub(crate) struct PrivatePlaces(Arc<Taken>);

/// The place of one connection, which is free again when this is dropped.
#[must_use]
pub(crate) struct PrivatePlace {
    owner: Owner,
    taken: Arc<Taken>,
}

/// A panic elsewhere leaves the map usable: at worst a place stays taken.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl PrivatePlaces {
    pub(crate) fn take(
        &self,
        owner: Owner,
        settings: &Settings,
    ) -> Result<PrivatePlace, CloseReason> {
        let mut taken = lock(&self.0);
        let of_owner = taken.get(&owner).copied().unwrap_or(0);
        if of_owner >= settings.max_private_per_user {
            return Err(CloseReason::TooManyConnections);
        }
        let total = taken
            .values()
            .fold(0_usize, |all, n| all.saturating_add(*n));
        if total >= settings.max_private {
            return Err(CloseReason::PrivateFull);
        }
        taken.insert(owner.clone(), of_owner.saturating_add(1));
        drop(taken);
        Ok(PrivatePlace {
            owner,
            taken: Arc::clone(&self.0),
        })
    }
}

impl Drop for PrivatePlace {
    fn drop(&mut self) {
        let mut taken = lock(&self.taken);
        if let Some(count) = taken.get_mut(&self.owner) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                taken.remove(&self.owner);
            }
        }
    }
}

struct Failures {
    count: u32,
    since: Instant,
}

impl Failures {
    fn is_over(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.since) >= FAILURES_KEPT
    }
}

#[derive(Default)]
struct Failed {
    /// Those that are over go once in each `FAILURES_KEPT`.
    by_network: HashMap<IpAddr, Failures, RandomState>,
    cleaned: Option<Instant>,
}

/// The failed logins of each network, for all client threads.
#[derive(Default)]
pub(crate) struct FailedLogins(Mutex<Failed>);

impl FailedLogins {
    /// Whether `address` has used up the `limit`. 0 means no limit.
    pub(crate) fn is_blocked(&self, address: IpAddr, limit: u32, now: Instant) -> bool {
        let failed = lock(&self.0);
        let failures = failed.by_network.get(&network_of(address));
        limit > 0 && failures.is_some_and(|f| f.count >= limit && !f.is_over(now))
    }

    /// Count a failed login. Returns whether it is the one that uses up the `limit`.
    pub(crate) fn add(&self, address: IpAddr, limit: u32, now: Instant) -> bool {
        if limit == 0 {
            return false;
        }
        let mut failed = lock(&self.0);
        let cleaned = *failed.cleaned.get_or_insert(now);
        if now.saturating_duration_since(cleaned) >= FAILURES_KEPT {
            failed
                .by_network
                .retain(|_, failures| !failures.is_over(now));
            failed.cleaned = Some(now);
        }
        let new = || Failures {
            count: 0,
            since: now,
        };
        let network = network_of(address);
        let failures = failed.by_network.entry(network).or_insert_with(new);
        if failures.is_over(now) {
            *failures = new();
        }
        failures.count = failures.count.saturating_add(1);
        failures.count == limit
    }
}
