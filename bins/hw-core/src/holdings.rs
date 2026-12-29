//! Which holdings of an adapter are left over from its earlier runs.
//!
//! An adapter knows only what the exchange lists now. A position that was closed while the
//! adapter was down is not listed, so the adapter cannot say that it is gone. The hub still has
//! it, and works that out here.

use std::collections::BTreeSet;

use hw_lvc::{InstrumentRegistry, KvRecord};
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_DECIMALS, KEY_QTY_DECIMALS, KEY_SEQ, KEY_SRC_STATUS, KEY_UPDATETIME,
};
use hw_types::{complete_load, is_private_path, InstrumentId, KeyId};

/// Keys that say nothing about the size of a holding. The hub sets most of them itself.
const NOT_CLEARED: [KeyId; 6] = [
    KEY_AMT_DECIMALS,
    KEY_DECIMALS,
    KEY_QTY_DECIMALS,
    KEY_SEQ,
    KEY_SRC_STATUS,
    KEY_UPDATETIME,
];

/// `<OWNER>` and `<ITEM>` of `PRIV.<OWNER>.<ACCOUNT>.<ITEM>`.
fn owner_and_item(path: &str) -> Option<(&str, &str)> {
    if !is_private_path(path) {
        return None;
    }
    let mut parts = path.split('.').skip(1);
    let owner = parts.next()?;
    Some((owner, parts.nth(1)?))
}

/// The bit of [`complete_load`] for an item. 0 for one that no load can speak for.
fn kind_of(item: &str) -> u64 {
    if item.starts_with("POS_") {
        complete_load::POSITIONS
    } else if item.starts_with("CASH_") {
        complete_load::CASH
    } else if item.starts_with("DUE_") {
        complete_load::DUE
    } else if item.starts_with("LIMIT_") {
        complete_load::LIMITS
    } else {
        0
    }
}

/// The keys of a closed holding, which all become 0.
pub(crate) fn cleared_values(record: &KvRecord) -> Vec<(KeyId, i64)> {
    (0..)
        .zip(&record.slots)
        .map(|(key, _)| key)
        .filter(|key| record.get_slot(*key).is_some() && !NOT_CLEARED.contains(key))
        .map(|key| (key, 0))
        .collect()
}

/// The private instruments of one adapter.
#[derive(Default)]
pub(crate) struct Holdings {
    /// The number of the adapter's run, once it has said so.
    run: Option<u64>,
    /// Left over from earlier runs, and not registered in this one.
    unseen: BTreeSet<InstrumentId>,
    /// The owners that this run has registered something for.
    owners: BTreeSet<String>,
}

impl Holdings {
    pub(crate) fn is_new_run(&self, run: u64) -> bool {
        self.run != Some(run)
    }

    /// A new run begins, and `left_over` is what the hub has from earlier ones.
    pub(crate) fn begin_run(&mut self, run: u64, left_over: BTreeSet<InstrumentId>) {
        self.run = Some(run);
        self.unseen = left_over;
        self.owners.clear();
    }

    /// The adapter has registered `path`, so it speaks for this instrument itself.
    pub(crate) fn registered(&mut self, id: InstrumentId, path: &str) {
        if let Some((owner, _)) = owner_and_item(path) {
            self.unseen.remove(&id);
            if !self.owners.contains(owner) {
                self.owners.insert(owner.to_owned());
            }
        }
    }

    /// Take out the holdings that a load without gaps would have mentioned. `complete` has the
    /// bits of [`complete_load`].
    ///
    /// An owner that the load does not mention at all is left out: more likely the adapter has
    /// another login or config now than that every account of the owner is empty.
    pub(crate) fn take_gone(
        &mut self,
        complete: u64,
        registry: &InstrumentRegistry,
    ) -> Vec<InstrumentId> {
        let is_gone = |id: &InstrumentId| {
            let meta = registry.meta_for(*id);
            let parts = meta.as_ref().and_then(|meta| owner_and_item(&meta.path));
            parts.is_some_and(|(owner, item)| {
                kind_of(item) & complete != 0 && self.owners.contains(owner)
            })
        };
        let gone: Vec<InstrumentId> = self.unseen.iter().copied().filter(is_gone).collect();
        for id in &gone {
            self.unseen.remove(id);
        }
        gone
    }
}
