#![forbid(unsafe_code)]

//! Cold-path `InstrumentRegistry` mapping `EXCHANGE.BOARD.SYMBOL` paths and
//! aliases to dense `InstrumentId`s, plus interned string storage.

use std::sync::{Arc, RwLock};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_types::{InstrumentClass, InstrumentId, InstrumentPath, SourceId};
use serde::{Deserialize, Serialize};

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
    /// Interned string table (index 0 reserved for empty string).
    strings: Vec<String>,
    string_to_id: HashMap<String, u32, RandomState>,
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
            if let Some(&id) = g.by_path.get(canonical).or_else(|| g.aliases.get(canonical)) {
                return Some(id);
            }
        }

        let mut g = self.inner.write().ok()?;
        if let Some(&id) = g.by_path.get(canonical).or_else(|| g.aliases.get(canonical)) {
            return Some(id);
        }
        // Reserve id 0 as invalid/unassigned so real instruments start at 1.
        let next_id = (g.meta.len() + 1) as InstrumentId;
        if (next_id as usize) >= g.max_capacity {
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
            source: source as u16,
            class: class as u8,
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
        g.by_path
            .get(&key)
            .or_else(|| g.aliases.get(&key))
            .copied()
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
        if id == 0 {
            return None;
        }
        g.meta.get((id - 1) as usize).cloned()
    }

    pub fn intern_string(&self, s: &str) -> u32 {
        {
            if let Ok(g) = self.inner.read() {
                if let Some(&id) = g.string_to_id.get(s) {
                    return id;
                }
            }
        }
        let mut g = self.inner.write().expect("registry lock");
        if let Some(&id) = g.string_to_id.get(s) {
            return id;
        }
        let id = g.strings.len() as u32;
        g.strings.push(s.to_string());
        g.string_to_id.insert(s.to_string(), id);
        id
    }

    pub fn get_string(&self, id: u32) -> Option<String> {
        self.inner.read().ok()?.strings.get(id as usize).cloned()
    }

    pub fn len(&self) -> usize {
        self.inner.read().map(|g| g.meta.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Export full registry state for atomic snapshot persistence.
    pub(crate) fn export(&self) -> RegistrySnapshot {
        let g = self.inner.read().expect("registry lock");
        RegistrySnapshot {
            instruments: g.meta.clone(),
            aliases: g.aliases.iter().map(|(k, &v)| (k.clone(), v)).collect(),
            strings: g.strings.clone(),
        }
    }

    /// Restore registry state from snapshot (preserving exact `InstrumentId`s).
    pub(crate) fn import(&self, snap: RegistrySnapshot) {
        let mut g = self.inner.write().expect("registry lock");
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
        inner.strings = if snap.strings.is_empty() {
            vec![String::new()]
        } else {
            snap.strings
        };
        inner.string_to_id.clear();
        for (i, s) in inner.strings.iter().enumerate() {
            inner.string_to_id.insert(s.clone(), i as u32);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RegistrySnapshot {
    pub instruments: Vec<InstrumentMeta>,
    pub aliases: Vec<(String, InstrumentId)>,
    pub strings: Vec<String>,
}
