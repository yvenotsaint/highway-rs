#![forbid(unsafe_code)]

//! Cold-path `InstrumentRegistry` mapping `EXCHANGE.BOARD.SYMBOL` paths and
//! aliases to dense `InstrumentId`s, plus interned string storage.

use std::sync::{Arc, LockResult, PoisonError, RwLock};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_types::{InstrumentClass, InstrumentId, InstrumentPath, Names, SourceId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::table_index;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentMeta {
    pub id: InstrumentId,
    pub path: String,
    pub source: u16,
    pub class: u8,
}

#[derive(Default)]
struct Inner {
    max_capacity: usize,
    by_path: HashMap<String, InstrumentId, RandomState>,
    aliases: HashMap<String, InstrumentId, RandomState>,
    meta: Vec<InstrumentMeta>,
    /// Only for instruments in `meta`, so it does not grow beyond the capacity.
    names: BTreeMap<InstrumentId, Names>,
    /// Interned string table (index 0 reserved for empty string).
    strings: Vec<String>,
    string_to_id: HashMap<String, u32, RandomState>,
}

/// Take the lock even if a thread panicked while holding it. The registry is still usable
/// then: the code under the lock only inserts entries, and none of it panics by itself.
fn ignore_poison<Guard>(lock: LockResult<Guard>) -> Guard {
    lock.unwrap_or_else(PoisonError::into_inner)
}

/// Thread-safe instrument & string registry (never accessed on the sequencer tick hot path
/// once instruments are registered).
pub struct InstrumentRegistry {
    inner: RwLock<Inner>,
}

impl InstrumentRegistry {
    pub fn new(max_capacity: usize) -> Arc<Self> {
        let mut strings = Vec::with_capacity(1024);
        strings.push(String::new());
        let mut string_to_id = HashMap::with_hasher(RandomState::new());
        string_to_id.insert(String::new(), 0);
        Arc::new(Self {
            inner: RwLock::new(Inner {
                max_capacity,
                by_path: HashMap::with_hasher(RandomState::new()),
                aliases: HashMap::with_hasher(RandomState::new()),
                meta: Vec::new(),
                names: BTreeMap::new(),
                strings,
                string_to_id,
            }),
        })
    }

    /// Register or look up a canonical `EXCHANGE.BOARD.SYMBOL` path.
    /// Automatically registers `MOEX.ROPD.<SYM>` as an alias when `MOEX.ROPT.<SYM>` is registered.
    pub fn get_or_register(
        &self,
        raw_path: &str,
        source: SourceId,
        class: InstrumentClass,
    ) -> Option<InstrumentId> {
        let parsed = InstrumentPath::parse(raw_path).ok()?;
        let canonical = parsed.as_str();

        // Fast read path.
        {
            let g = self.inner.read().ok()?;
            if let Some(&id) = g
                .by_path
                .get(canonical)
                .or_else(|| g.aliases.get(canonical))
            {
                return Some(id);
            }
        }

        let mut g = self.inner.write().ok()?;
        if let Some(&id) = g
            .by_path
            .get(canonical)
            .or_else(|| g.aliases.get(canonical))
        {
            return Some(id);
        }
        // Reserve id 0 as invalid/unassigned so real instruments start at 1.
        let next_id = InstrumentId::try_from(g.meta.len()).ok()?.checked_add(1)?;
        if table_index(next_id) >= g.max_capacity {
            return None;
        }
        let path_owned = canonical.to_string();
        g.by_path.insert(path_owned.clone(), next_id);
        if parsed.exchange() == "MOEX" && parsed.board() == "ROPT" {
            let alias = format!("MOEX.ROPD.{}", parsed.symbol());
            g.aliases.insert(alias, next_id);
        }
        g.meta.push(InstrumentMeta {
            id: next_id,
            path: path_owned,
            source: source.as_u16(),
            class: class.as_u8(),
        });
        Some(next_id)
    }

    /// Register an explicit alias (e.g. `ISIN.RU0009029540` -> `MOEX.TQBR.SBER`).
    pub fn add_alias(&self, alias: &str, id: InstrumentId) {
        if let Ok(mut g) = self.inner.write() {
            g.aliases.insert(alias.trim().to_ascii_uppercase(), id);
        }
    }

    /// Resolve a path or alias to its `InstrumentId`.
    pub fn resolve(&self, raw_path: &str) -> Option<InstrumentId> {
        let key = raw_path.trim().to_ascii_uppercase();
        let g = self.inner.read().ok()?;
        g.by_path.get(&key).or_else(|| g.aliases.get(&key)).copied()
    }

    /// Return all instruments matching a simple prefix or `*` pattern.
    pub fn match_pattern(&self, pattern: &str) -> Vec<InstrumentId> {
        let pat = pattern.trim().to_ascii_uppercase();
        let Ok(g) = self.inner.read() else {
            return Vec::new();
        };
        if pat == "*" {
            return g.meta.iter().map(|m| m.id).collect();
        }
        if let Some(prefix) = pat.strip_suffix('*') {
            return g
                .meta
                .iter()
                .filter(|m| m.path.starts_with(prefix))
                .map(|m| m.id)
                .collect();
        }
        if let Some(&id) = g.by_path.get(&pat).or_else(|| g.aliases.get(&pat)) {
            return vec![id];
        }
        Vec::new()
    }

    pub fn meta_for(&self, id: InstrumentId) -> Option<InstrumentMeta> {
        let g = self.inner.read().ok()?;
        // Ids start at 1.
        g.meta.get(table_index(id).checked_sub(1)?).cloned()
    }

    /// Store what the exchange calls the instrument. Returns whether that is new.
    pub fn set_names(&self, id: InstrumentId, names: Names) -> bool {
        let is_known = |g: &Inner| {
            let index = table_index(id).checked_sub(1);
            index.is_some_and(|index| index < g.meta.len())
        };
        let mut g = ignore_poison(self.inner.write());
        if !is_known(&g) || g.names.get(&id) == Some(&names) {
            return false;
        }
        if names.is_empty() {
            return g.names.remove(&id).is_some();
        }
        g.names.insert(id, names);
        true
    }

    pub fn names_for(&self, id: InstrumentId) -> Option<Names> {
        ignore_poison(self.inner.read()).names.get(&id).cloned()
    }

    pub fn intern_string(&self, s: &str) -> u32 {
        if let Ok(g) = self.inner.read() {
            if let Some(&id) = g.string_to_id.get(s) {
                return id;
            }
        }
        let mut g = ignore_poison(self.inner.write());
        if let Some(&id) = g.string_to_id.get(s) {
            return id;
        }
        // A table of 2^32 strings does not fit in memory; 0 is the empty string.
        let Ok(id) = u32::try_from(g.strings.len()) else {
            return 0;
        };
        g.strings.push(s.to_string());
        g.string_to_id.insert(s.to_string(), id);
        id
    }

    pub fn get_string(&self, id: u32) -> Option<String> {
        self.inner
            .read()
            .ok()?
            .strings
            .get(table_index(id))
            .cloned()
    }

    pub fn len(&self) -> usize {
        self.inner.read().map(|g| g.meta.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Export full registry state for atomic snapshot persistence.
    pub(crate) fn export(&self) -> RegistrySnapshot {
        let g = ignore_poison(self.inner.read());
        RegistrySnapshot {
            instruments: g.meta.clone(),
            aliases: g.aliases.iter().map(|(k, &v)| (k.clone(), v)).collect(),
            strings: g.strings.clone(),
            names: g
                .names
                .iter()
                .map(|(&id, names)| NamesEntry {
                    id,
                    names: names.clone(),
                })
                .collect(),
        }
    }

    /// Restore registry state from snapshot (preserving exact `InstrumentId`s).
    pub(crate) fn import(&self, snap: RegistrySnapshot) {
        let mut g = ignore_poison(self.inner.write());
        let inner = &mut *g;
        inner.by_path.clear();
        inner.aliases.clear();
        inner.meta = snap.instruments;
        for m in &inner.meta {
            inner.by_path.insert(m.path.clone(), m.id);
        }
        for (k, v) in snap.aliases {
            inner.aliases.insert(k, v);
        }
        inner.names.clear();
        for NamesEntry { id, names } in snap.names {
            inner.names.insert(id, names);
        }
        inner.strings = if snap.strings.is_empty() {
            vec![String::new()]
        } else {
            snap.strings
        };
        inner.string_to_id.clear();
        for (id, s) in (0..).zip(&inner.strings) {
            inner.string_to_id.insert(s.clone(), id);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RegistrySnapshot {
    pub instruments: Vec<InstrumentMeta>,
    pub aliases: Vec<(String, InstrumentId)>,
    pub strings: Vec<String>,
    /// Missing in the file of an older version, which in turn ignores it.
    #[serde(default)]
    pub names: Vec<NamesEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NamesEntry {
    id: InstrumentId,
    #[serde(flatten)]
    names: Names,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_start_at_one_and_stop_below_the_capacity() {
        let reg = InstrumentRegistry::new(3);
        let add = |path| reg.get_or_register(path, SourceId::AstsEq, InstrumentClass::Equity);
        assert_eq!(add("MOEX.TQBR.SBER"), Some(1));
        assert_eq!(add("MOEX.ROPT.X"), Some(2));
        assert_eq!(add("MOEX.TQBR.GAZP"), None);
        assert_eq!(reg.resolve("MOEX.ROPD.X"), Some(2));
        let meta = reg.meta_for(1).unwrap();
        assert_eq!((meta.source, meta.class), (1, 1));
        for id in [0, 3, u32::MAX] {
            assert!(reg.meta_for(id).is_none(), "{id}");
        }
    }

    #[test]
    fn strings_survive_export_and_import() {
        let reg = InstrumentRegistry::new(8);
        assert_eq!(reg.intern_string(""), 0);
        assert_eq!(reg.intern_string("RUB"), 1);
        assert_eq!(reg.intern_string("USD"), 2);
        let copy = InstrumentRegistry::new(8);
        copy.import(reg.export());
        assert_eq!(copy.intern_string("USD"), 2);
        assert_eq!(copy.intern_string("EUR"), 3);
        assert_eq!(copy.get_string(1).as_deref(), Some("RUB"));
        assert_eq!(copy.get_string(4), None);
    }

    #[test]
    fn names_are_kept_in_the_snapshot_and_only_for_known_instruments() {
        let reg = InstrumentRegistry::new(4);
        let id = reg.get_or_register("TEST.MAIN.A", SourceId::AstsEq, InstrumentClass::Unknown);
        let id = id.unwrap();
        let names = |code: &str| Names {
            code: code.into(),
            name: "\u{416} \"x\"".into(),
            ..Names::default()
        };
        assert!(!reg.set_names(0, names("a")) && !reg.set_names(id + 1, names("a")));
        assert!(!reg.set_names(id, Names::default()));
        assert!(reg.set_names(id, names("a")) && !reg.set_names(id, names("a")));
        assert!(reg.set_names(id, names("b")));

        let text = toml::to_string(&reg.export()).unwrap();
        let copy = InstrumentRegistry::new(4);
        copy.import(toml::from_str(&text).unwrap());
        assert_eq!(copy.names_for(id), Some(names("b")));
        // The file of an older version.
        let (old, _) = text.split_once("[[names]]").unwrap();
        copy.import(toml::from_str(old).unwrap());
        assert_eq!((copy.len(), copy.names_for(id)), (1, None));

        assert!(reg.set_names(id, Names::default()));
        assert_eq!(reg.names_for(id), None);
    }

    #[test]
    fn a_poisoned_lock_still_interns() {
        let reg = InstrumentRegistry::new(8);
        let other = reg.clone();
        let thread = std::thread::spawn(move || {
            let _guard = other.inner.write().unwrap();
            panic!("poisons the lock on purpose");
        });
        assert!(thread.join().is_err());
        assert_eq!(reg.intern_string("RUB"), 1);
    }
}
