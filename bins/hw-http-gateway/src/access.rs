//! Who may see what: the single `--api-token`, or the users of `--access-file`.

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::thread;

use hw_access::{AccessPolicy, Change, Identity, Revision, TokenHash, Watcher, POLL_INTERVAL};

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
/// without `[anonymous]`, and for the token of a disabled user or of an admin, who are never
/// anonymous.
pub(crate) fn identify<'a>(
    policy: &AccessPolicy,
    tokens: impl Iterator<Item = &'a str>,
) -> Option<Identity> {
    let mut is_refused = false;
    for token in tokens {
        let hash = TokenHash::of(token);
        if policy.admin(&hash).is_some() {
            is_refused = true;
            continue;
        }
        match policy.login(&hash) {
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

/// The rules in use, and the follower of the file that replaces them.
pub(crate) struct SharedPolicy {
    rules: RwLock<Arc<AccessPolicy>>,
    /// Held while the rules are replaced, so that they change in the order of the file.
    watcher: Mutex<Watcher>,
}

impl SharedPolicy {
    /// The rules of this moment. A panic elsewhere cannot leave them half replaced.
    pub(crate) fn current(&self) -> Arc<AccessPolicy> {
        Arc::clone(&self.rules.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Use the file that this program has just written, without waiting for the next polls.
    pub(crate) fn apply_written(&self, revision: &Revision) {
        self.update(|watcher| watcher.poll_written(revision));
    }

    /// The log says when the file stops being usable and when it is usable again, once each.
    /// The errors of `hw-access` carry no token and no hash.
    fn update(&self, look: impl FnOnce(&mut Watcher) -> Change) {
        let mut watcher = self.watcher.lock().unwrap_or_else(PoisonError::into_inner);
        let was_healthy = watcher.is_healthy();
        let change = look(&mut watcher);
        let is_healthy = watcher.is_healthy();
        match change {
            Change::New(policy) => {
                *self.rules.write().unwrap_or_else(PoisonError::into_inner) = policy;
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

fn warn_if_exposed(watcher: &Watcher) {
    if let Some(exposure) = watcher.exposure() {
        eprintln!("[hw-http-gateway] WARNING: the access file: {exposure}");
    }
}

/// Read the access file, and follow its changes on a thread of its own.
pub(crate) fn follow(path: &Path) -> Result<Arc<SharedPolicy>, hw_access::AccessError> {
    let watcher = Watcher::open(path.to_path_buf())?;
    warn_if_exposed(&watcher);
    let shared = Arc::new(SharedPolicy {
        rules: RwLock::new(watcher.policy()),
        watcher: Mutex::new(watcher),
    });
    let followed = Arc::clone(&shared);
    thread::spawn(move || loop {
        thread::sleep(POLL_INTERVAL);
        followed.update(Watcher::poll);
    });
    Ok(shared)
}
