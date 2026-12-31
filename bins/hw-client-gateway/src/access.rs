//! The access file: following it, and applying new rules to the clients that are connected.

use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use hw_access::{AccessPolicy, Change as FileChange, Differences, View, Watcher, POLL_INTERVAL};
use hw_types::InstrumentId;
use log::{info, warn};

use crate::client::Client;
use crate::feed::is_set;
use crate::server::{unindex, Clients, Index};
use crate::shared::Shared;
use crate::store::Store;
use crate::wire::CloseReason;

/// Warn if others than the owner can change the rules.
pub(crate) fn warn_if_exposed(watcher: &Watcher) {
    if let Some(exposure) = watcher.exposure() {
        warn!("the access file: {exposure}");
    }
}

/// The rules in force, and those that wait to be applied.
pub(crate) struct Access {
    pub(crate) policy: Arc<AccessPolicy>,
    updates: Receiver<Arc<AccessPolicy>>,
}

/// What the thread that follows the file needs.
pub(crate) struct Follower {
    watcher: Watcher,
    senders: Vec<SyncSender<Arc<AccessPolicy>>>,
}

impl Access {
    /// The rules of `watcher` for each client thread, and what follows the file.
    pub(crate) fn follow(watcher: Watcher, threads: usize) -> (Vec<Self>, Follower) {
        // When one is full the follower waits. A client thread takes from it in every pass, and
        // the wait ends with an error if the thread ends.
        let lines = (0..threads).map(|_| mpsc::sync_channel(1));
        let (senders, updates): (Vec<_>, Vec<_>) = lines.unzip();
        let access = updates.into_iter().map(|updates| Self {
            policy: watcher.policy(),
            updates,
        });
        (access.collect(), Follower { senders, watcher })
    }

    /// Take over the newest of the rules that wait, if any.
    pub(crate) fn take_newest(&mut self) -> Option<Arc<AccessPolicy>> {
        // An error is also a sender that is gone: the program is ending then.
        let first = self.updates.try_recv().ok()?;
        self.policy = self.updates.try_iter().last().unwrap_or(first);
        Some(Arc::clone(&self.policy))
    }
}

impl Follower {
    /// Follow the file until `stop` is set or nobody listens any more.
    pub(crate) fn run(mut self, shared: &Shared, stop: &AtomicBool) {
        while !is_set(stop) {
            thread::sleep(POLL_INTERVAL);
            if !self.poll(shared) {
                return;
            }
        }
    }

    /// Read the file once. `false` if nobody listens any more.
    fn poll(&mut self, shared: &Shared) -> bool {
        let change = self.watcher.poll();
        if let Some(ok) = shared.counters.access_file_ok.get() {
            ok.set(usize::from(self.watcher.is_healthy()));
        }
        match change {
            FileChange::None => true,
            FileChange::New(policy) => {
                info!("the access file changed; applying the new rules");
                warn_if_exposed(&self.watcher);
                shared.counters.access_changes.add(1);
                let mut senders = self.senders.iter();
                senders.all(|sender| sender.send(Arc::clone(&policy)).is_ok())
            }
            FileChange::Broken(error) => {
                warn!("the access file is broken, the old rules stay in force, also for users it no longer has: {error}");
                true
            }
        }
    }
}

/// What new rules did to one client.
enum Outcome {
    Unchanged,
    Changed { removed: usize, added: usize },
    Closed(CloseReason),
}

type Names = Rc<[(InstrumentId, Arc<str>)]>;

/// What a change from one view to another does to the instruments there are.
struct Difference {
    old: Arc<View>,
    new: Arc<View>,
    /// Whether anything is hidden that was shown.
    loses: bool,
    gained: Vec<(InstrumentId, Arc<str>)>,
}

/// New rules on their way to the clients.
pub(crate) struct Change {
    policy: Arc<AccessPolicy>,
    /// All instruments there are. One that comes later is announced by its own record.
    names: Vec<(InstrumentId, Arc<str>)>,
    /// Those that a change can concern at all. A change of one group is the same for all its
    /// members, also if each has rules of their own.
    concerned: Vec<(Differences, Names)>,
    /// Found once for each pair of old and new view, not for each client.
    differences: Vec<Difference>,
    /// The last record that the clients may have values of.
    seq: u64,
    now: Instant,
}

impl Change {
    pub(crate) fn new(policy: Arc<AccessPolicy>, store: &Store, seq: u64, now: Instant) -> Self {
        Self {
            policy,
            names: store.resolve("*"),
            concerned: Vec::new(),
            differences: Vec::new(),
            seq,
            now,
        }
    }

    /// Log every client in again and bring its subscriptions in line.
    #[cold]
    pub(crate) fn apply(mut self, clients: &mut Clients, index: &mut Index) {
        let mut changed = 0_usize;
        for (&token, client) in clients {
            let outcome = self.reassess(token, client, index);
            let user = client.user().unwrap_or("anonymous");
            match outcome {
                Outcome::Unchanged => continue,
                Outcome::Changed { removed, added } => info!(
                    "audit access changed client={token} user={user} removed={removed} added={added}"
                ),
                Outcome::Closed(reason) => info!(
                    "audit access changed client={token} user={user} closed: {}",
                    reason.text()
                ),
            }
            changed = changed.saturating_add(1);
        }
        info!("audit access rules changed clients={changed}");
    }

    fn reassess(&mut self, token: usize, client: &mut Client, index: &mut Index) -> Outcome {
        let Some(login) = &mut client.login else {
            return Outcome::Unchanged;
        };
        let Some(identity) = self.policy.login(&login.token) else {
            let instruments: Vec<_> = client.subs.instruments().collect();
            unindex(index, token, &instruments);
            client.expel(CloseReason::LoginRefused, self.now);
            return Outcome::Closed(CloseReason::LoginRefused);
        };
        let old = std::mem::replace(&mut login.identity, identity);
        let new = Arc::clone(&login.identity.view);
        let is_other_user = old.user != login.identity.user;
        // The hub was asked in the name of the old user.
        if is_other_user && client.has_private() {
            client.expel(CloseReason::AccessChanged, self.now);
            return Outcome::Closed(CloseReason::AccessChanged);
        }
        if old.view == new {
            return Outcome::Unchanged;
        }
        if client.is_closing() {
            // What it still has to take may hold what is hidden now.
            if !client.flush_all() {
                client.cut(CloseReason::AccessChanged, self.now);
            }
            return Outcome::Unchanged;
        }
        self.resubscribe(token, client, index, (old.view, new))
    }

    /// Take away what the new view hides and add what it newly shows.
    fn resubscribe(
        &mut self,
        token: usize,
        client: &mut Client,
        index: &mut Index,
        (old, new): (Arc<View>, Arc<View>),
    ) -> Outcome {
        let hidden = client.hide_instruments();
        let private = client.apply_to_private();
        let ended: Vec<_> = hidden.iter().map(|&(inst, _)| inst).collect();
        unindex(index, token, &ended);
        let seq = self.seq;
        let now = self.now;
        let Some(difference) = self.difference(old, new) else {
            // Cannot happen; closing shows the client nothing it may not see.
            client.cut(CloseReason::AccessChanged, now);
            return Outcome::Closed(CloseReason::AccessChanged);
        };
        // Output that waits may hold what is hidden now, also of an instrument that the
        // client has unsubscribed meanwhile.
        let loses = difference.loses || !private.hidden.is_empty();
        if loses && !client.flush_all() {
            client.cut(CloseReason::AccessChanged, now);
            return Outcome::Closed(CloseReason::AccessChanged);
        }
        for (inst, wanted) in hidden {
            client.tell_hidden(inst, wanted.wants_status(), seq);
        }
        client.tell_private_hidden(&private.hidden);
        // The hub has sent its values already, and they were dropped here.
        if private.has_missed {
            client.close(CloseReason::AccessChanged, now);
            return Outcome::Closed(CloseReason::AccessChanged);
        }
        let mut added = 0_usize;
        for (inst, path) in &difference.gained {
            // A client with too many instruments is closed and takes no more.
            if client.is_open() && client.registered(*inst, path, now) {
                index.entry(*inst).or_default().push(token);
                added = added.saturating_add(1);
            }
        }
        Outcome::Changed {
            removed: ended.len().saturating_add(private.hidden.len()),
            added,
        }
    }

    /// The difference of two views, as found before or now.
    fn difference(&mut self, old: Arc<View>, new: Arc<View>) -> Option<&Difference> {
        let known = self.differences.iter();
        let found = known.clone().position(|d| d.old == old && d.new == new);
        let at = match found {
            Some(at) => at,
            None => {
                let names = self.concerned_by(old.differences(&new));
                self.differences.push(between(&names, old, new));
                self.differences.len().saturating_sub(1)
            }
        };
        self.differences.get(at)
    }

    fn concerned_by(&mut self, differences: Differences) -> Names {
        let found = self.concerned.iter().find(|(d, _)| *d == differences);
        if let Some((_, names)) = found {
            return Rc::clone(names);
        }
        let names = self.names.iter();
        let names = names.filter(|(_, path)| differences.may_concern(path));
        let names: Names = names.cloned().collect();
        self.concerned.push((differences, Rc::clone(&names)));
        names
    }
}

fn between(names: &[(InstrumentId, Arc<str>)], old: Arc<View>, new: Arc<View>) -> Difference {
    let loses = names
        .iter()
        .any(|(_, path)| old.shows(path) && !new.shows(path));
    let gained = names.iter();
    let gained = gained.filter(|(_, path)| new.shows(path) && !old.shows(path));
    let gained = gained.map(|(inst, path)| (*inst, Arc::clone(path)));
    Difference {
        gained: gained.collect(),
        loses,
        old,
        new,
    }
}
