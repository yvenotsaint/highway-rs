//! Who may see what: the single `--api-token`, or the users of `--access-file`.

use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};
use std::thread;

use hw_access::{AccessPolicy, Change, Identity, TokenHash, Watcher, POLL_INTERVAL};

/// How requests are let in.
pub(crate) enum Gate {
    /// The token that requests need, empty for none. Whoever passes sees everything.
    Token(String),
    /// Each user of the access file has a view of their own.
    Rules(Arc<SharedPolicy>),
}

/// Who a request comes from.
pub(crate) enum Caller {
    /// Passed `--api-token`, or none is needed.
    All,
    User(Identity),
}

impl Caller {
    pub(crate) fn shows(&self, path: &str) -> bool {
        match self {
            Self::All => true,
            Self::User(identity) => identity.view.shows(path),
        }
    }
}

/// The user of the first of `tokens` that names one, otherwise `[anonymous]`. `None` refuses:
/// without `[anonymous]`, and for the token of a disabled user, who is never anonymous.
pub(crate) fn identify<'a>(
    policy: &AccessPolicy,
    tokens: impl Iterator<Item = &'a str>,
) -> Option<Identity> {
    let mut is_refused = false;
    for token in tokens {
        match policy.login(&TokenHash::of(token)) {
            Some(identity) if identity.user.is_some() => return Some(identity),
            Some(_anonymous) => {}
            None => is_refused = true,
        }
    }
    if is_refused {
        return None;
    }
    // No request can name a user with a blank token.
    policy.login(&TokenHash::of(""))
}

/// The rules in use. The thread that follows the file replaces them.
pub(crate) struct SharedPolicy(RwLock<Arc<AccessPolicy>>);

impl SharedPolicy {
    /// The rules of this moment. A panic elsewhere cannot leave them half replaced.
    pub(crate) fn current(&self) -> Arc<AccessPolicy> {
        Arc::clone(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn replace(&self, policy: Arc<AccessPolicy>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = policy;
    }
}

/// Read the access file, and follow its changes on a thread of its own.
pub(crate) fn follow(path: &Path) -> Result<Arc<SharedPolicy>, hw_access::AccessError> {
    let watcher = Watcher::open(path.to_path_buf())?;
    let shared = Arc::new(SharedPolicy(RwLock::new(watcher.policy())));
    let updated = Arc::clone(&shared);
    thread::spawn(move || watch(watcher, &updated));
    Ok(shared)
}

/// The log says when the file stops being usable and when it is usable again, once each. The
/// errors of `hw-access` carry no token and no hash.
fn watch(mut watcher: Watcher, shared: &SharedPolicy) {
    loop {
        thread::sleep(POLL_INTERVAL);
        let was_healthy = watcher.is_healthy();
        let change = watcher.poll();
        let is_healthy = watcher.is_healthy();
        match change {
            Change::New(policy) => {
                shared.replace(policy);
                if was_healthy {
                    eprintln!("[hw-http-gateway] new access rules are in use");
                }
            }
            Change::Broken(error) if was_healthy => {
                eprintln!(
                    "[hw-http-gateway] the access file cannot be used, the old rules stay: {error}"
                );
            }
            Change::Broken(_) | Change::None => {}
        }
        if is_healthy && !was_healthy {
            eprintln!("[hw-http-gateway] the access file is usable again");
        }
    }
}
