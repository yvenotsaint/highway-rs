#![forbid(unsafe_code)]

//! RBAC policy engine for Highway private data (`PRIV.*`).
//!
//! Design:
//! - Market data (all paths outside `PRIV.*`, e.g. `MOEX.*`, `OB.*`, `DB.*`, `ACME.*`)
//!   is ALWAYS open to authenticated sessions — zero RBAC overhead on market-data ticks.
//! - Private paths (`PRIV.<ENTITY>.<ACCOUNT>.<ITEM>`) are authorized once at `SUBSCRIBE`
//!   using `SessionAcl::allows_path`, with explicit denies taking precedence over allows.
//! - Unauthorized paths are silently excluded from `SubAck`, `PathInfo`, and `sub_index`
//!   so there is zero existence leakage and zero per-tick RBAC cost during live fan-out.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_types::is_private_path;
use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RbacMode {
    /// Dev / open mode: all authenticated clients can read all paths (including `PRIV.*`).
    #[default]
    Open,
    /// Production enforced mode: market data stays open; `PRIV.*` requires explicit role allow.
    Enforced,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct RbacConfig {
    #[serde(default)]
    pub mode: RbacMode,
    /// When `true` (default), unrecognized tokens in `Enforced` mode still connect with
    /// a `market_only` ACL (full market data, zero `PRIV.*` access). When `false`, unknown
    /// tokens are rejected at `LOGIN`.
    #[serde(default = "default_true")]
    pub allow_anonymous_market_data: bool,
    /// Optional: also apply RBAC scoping to user-contributed `PRIVATE.*` paths.
    #[serde(default)]
    pub scope_contrib_reads: bool,
    #[serde(default)]
    pub roles: Vec<RoleConfig>,
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct RoleConfig {
    pub name: String,
    #[serde(default)]
    pub allow: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TokenConfig {
    /// Plaintext bearer token (dev convenience). Prefer `token_sha256` in production.
    #[serde(default)]
    pub token: Option<String>,
    /// Lowercase hex SHA-256 of the bearer token (production recommended).
    #[serde(default)]
    pub token_sha256: Option<String>,
    pub principal: String,
    #[serde(default)]
    pub roles: Vec<String>,
}

/// A mistake in the access rules. The hub must not start with one, because it would let in too
/// many clients or too few.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RbacConfigError {
    #[error("the token of {principal:?} is empty, so everybody who logs in without one has it")]
    EmptyToken { principal: String },
    #[error("{principal:?} has neither a token nor a token_sha256")]
    MissingToken { principal: String },
    #[error("the token_sha256 of {principal:?} is not a SHA-256 hash of 64 hexadecimal digits")]
    InvalidHash { principal: String },
    #[error("{principal:?} has the role {role:?}, which does not exist")]
    UnknownRole { principal: String, role: String },
}

impl TokenConfig {
    /// The hash that the tokens of clients are compared with.
    fn hash(&self) -> Result<String, RbacConfigError> {
        let principal = || self.principal.clone();
        let hash = match (&self.token_sha256, &self.token) {
            (Some(hash), _) => hash.trim().to_ascii_lowercase(),
            (None, Some(token)) if token.trim().is_empty() => String::new(),
            (None, Some(token)) => sha256_hex(token.as_bytes()),
            (None, None) => {
                return Err(RbacConfigError::MissingToken {
                    principal: principal(),
                })
            }
        };
        if hash.is_empty() || hash == sha256_hex(b"") {
            return Err(RbacConfigError::EmptyToken {
                principal: principal(),
            });
        }
        if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(RbacConfigError::InvalidHash {
                principal: principal(),
            });
        }
        Ok(hash)
    }
}

/// Per-session resolved ACL bound at `LOGIN`.
#[derive(Debug, Clone)]
pub struct SessionAcl {
    pub principal: String,
    pub mode: RbacMode,
    pub scope_contrib_reads: bool,
    pub allow: Vec<String>,
    pub deny: Vec<String>,
}

impl SessionAcl {
    pub fn open(principal: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
            mode: RbacMode::Open,
            scope_contrib_reads: false,
            allow: Vec::new(),
            deny: Vec::new(),
        }
    }

    pub fn market_only(principal: impl Into<String>, scope_contrib_reads: bool) -> Self {
        Self {
            principal: principal.into(),
            mode: RbacMode::Enforced,
            scope_contrib_reads,
            allow: Vec::new(),
            deny: Vec::new(),
        }
    }

    #[inline]
    pub fn is_protected(&self, path: &str) -> bool {
        if is_private_path(path) {
            return true;
        }
        self.scope_contrib_reads
            // As bytes, because byte 8 may lie inside a multi-byte character.
            && path
                .as_bytes()
                .get(..8)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"PRIVATE."))
    }

    /// Returns `true` if this session is authorized to read `path`.
    #[inline]
    pub fn allows_path(&self, path: &str) -> bool {
        if self.mode == RbacMode::Open || !self.is_protected(path) {
            return true;
        }
        let upper = path.to_ascii_uppercase();
        if self.deny.iter().any(|p| glob_match(p, &upper)) {
            return false;
        }
        self.allow.iter().any(|p| glob_match(p, &upper))
    }
}

/// Compiled RBAC policy store held by `GatewayServer`.
#[derive(Debug, Clone)]
pub struct RbacPolicy {
    mode: RbacMode,
    allow_anonymous_market_data: bool,
    scope_contrib_reads: bool,
    /// `sha256_hex(token) -> SessionAcl`
    by_token_hash: HashMap<String, SessionAcl, RandomState>,
}

impl Default for RbacPolicy {
    fn default() -> Self {
        Self::open()
    }
}

impl RbacPolicy {
    pub fn open() -> Self {
        Self {
            mode: RbacMode::Open,
            allow_anonymous_market_data: true,
            scope_contrib_reads: false,
            by_token_hash: HashMap::with_hasher(RandomState::new()),
        }
    }

    /// Check the access rules and prepare them for logins.
    ///
    /// # Errors
    /// If a token is empty or missing, a hash is not one, or a token has a role that does not
    /// exist. This does not depend on the mode.
    pub fn from_config(cfg: &RbacConfig) -> Result<Self, RbacConfigError> {
        let mut roles: HashMap<String, (&[String], &[String]), RandomState> =
            HashMap::with_hasher(RandomState::new());
        for r in &cfg.roles {
            roles.insert(r.name.clone(), (r.allow.as_slice(), r.deny.as_slice()));
        }

        let mut by_token_hash = HashMap::with_hasher(RandomState::new());
        for t in &cfg.tokens {
            let hash = t.hash()?;
            let mut allow = Vec::new();
            let mut deny = Vec::new();
            for role_name in &t.roles {
                let Some(&(a, d)) = roles.get(role_name) else {
                    return Err(RbacConfigError::UnknownRole {
                        principal: t.principal.clone(),
                        role: role_name.clone(),
                    });
                };
                allow.extend(a.iter().map(|s| s.trim().to_ascii_uppercase()));
                deny.extend(d.iter().map(|s| s.trim().to_ascii_uppercase()));
            }
            by_token_hash.insert(
                hash,
                SessionAcl {
                    principal: t.principal.clone(),
                    mode: cfg.mode,
                    scope_contrib_reads: cfg.scope_contrib_reads,
                    allow,
                    deny,
                },
            );
        }

        Ok(Self {
            mode: cfg.mode,
            allow_anonymous_market_data: cfg.allow_anonymous_market_data,
            scope_contrib_reads: cfg.scope_contrib_reads,
            by_token_hash,
        })
    }

    /// Whether `token` is one of the configured tokens. Always `false` in open mode, where no
    /// token means anything.
    pub fn knows_token(&self, token: &str) -> bool {
        self.mode == RbacMode::Enforced
            && self
                .by_token_hash
                .contains_key(&sha256_hex(token.as_bytes()))
    }

    /// Authenticate a bearer token at `LOGIN`, returning `Some(SessionAcl)` or `None` (reject).
    pub fn authenticate(&self, token: &str, client_name: &str) -> Option<SessionAcl> {
        if self.mode == RbacMode::Open {
            return Some(SessionAcl::open(client_name));
        }
        let hash = sha256_hex(token.as_bytes());
        if let Some(acl) = self.by_token_hash.get(&hash) {
            return Some(acl.clone());
        }
        if self.allow_anonymous_market_data {
            return Some(SessionAcl::market_only(
                format!("anon:{client_name}"),
                self.scope_contrib_reads,
            ));
        }
        None
    }
}

/// Wildcard glob matcher supporting `*` (matches zero or more characters).
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let mut pattern = pattern.as_bytes();
    let mut text = text.as_bytes();
    // What follows the last `*`, and the text it was last tried on.
    let mut retry: Option<(&[u8], &[u8])> = None;

    while let Some((byte, text_rest)) = text.split_first() {
        match (pattern.split_first(), retry) {
            (Some((expected, rest)), _) if expected == byte => {
                pattern = rest;
                text = text_rest;
            }
            (Some((b'*', rest)), _) => {
                retry = Some((rest, text));
                pattern = rest;
            }
            (_, Some((after_star, tried))) => {
                // Let the `*` take one more byte.
                let shorter = tried.get(1..).unwrap_or_default();
                retry = Some((after_star, shorter));
                pattern = after_star;
                text = shorter;
            }
            (_, None) => return false,
        }
    }
    pattern.iter().all(|&b| b == b'*')
}

const SHA256_ROUND_CONSTANTS: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

const SHA256_INITIAL_STATE: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

/// Pure-Rust SHA-256 returning lowercase 64-char hex digest (zero external deps).
pub fn sha256_hex(data: &[u8]) -> String {
    let byte_len = u64::try_from(data.len()).unwrap_or(u64::MAX);
    let mut msg = Vec::with_capacity(data.len().saturating_add(72));
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&byte_len.wrapping_mul(8).to_be_bytes());

    let mut state = SHA256_INITIAL_STATE;
    for block in msg.as_chunks::<64>().0 {
        sha256_compress(&mut state, block);
    }
    state.iter().map(|word| format!("{word:08x}")).collect()
}

fn sha256_compress(state: &mut [u32; 8], block: &[u8; 64]) {
    // The next 16 words of the message schedule.
    let mut window = [0u32; 16];
    for (word, bytes) in window.iter_mut().zip(block.as_chunks::<4>().0) {
        *word = u32::from_be_bytes(*bytes);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for k in SHA256_ROUND_CONSTANTS {
        let [word, w1, .., w9, _, _, _, _, w14, _] = window;
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ ((!e) & g);
        let t1 = h
            .wrapping_add(s1)
            .wrapping_add(ch)
            .wrapping_add(k)
            .wrapping_add(word);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let t2 = s0.wrapping_add(maj);
        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(t1);
        d = c;
        c = b;
        b = a;
        a = t1.wrapping_add(t2);

        window.rotate_left(1);
        window[15] = word
            .wrapping_add(w1.rotate_right(7) ^ w1.rotate_right(18) ^ (w1 >> 3))
            .wrapping_add(w9)
            .wrapping_add(w14.rotate_right(17) ^ w14.rotate_right(19) ^ (w14 >> 10));
    }
    for (slot, delta) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
        *slot = slot.wrapping_add(delta);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_rfc6234_vector() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn sha256_pads_messages_of_every_length() {
        let two_blocks = b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
        for (message, digest) in [
            (
                &b""[..],
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                two_blocks,
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
            (
                &[b'a'; 1_000_000],
                "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
            ),
        ] {
            assert_eq!(sha256_hex(message), digest);
        }
    }

    #[test]
    fn glob_backtracks_over_repeated_text() {
        for (pattern, text, expected) in [
            ("", "", true),
            ("", "A", false),
            ("*", "", true),
            ("A", "", false),
            ("A*", "A", true),
            ("*AB", "AAAB", true),
            ("*AB*AC", "ABABAAC", true),
            ("*AB*AC", "ACAB", false),
            ("PRIV.*.CASH_*", "PRIV.D.A.CASH_RUB", true),
            ("PRIV.*.CASH_*", "PRIV.D.A.POS_RUB", false),
            ("A**B", "AB", true),
        ] {
            assert_eq!(glob_match(pattern, text), expected, "{pattern} {text}");
        }
    }

    #[test]
    fn protected_prefixes_are_checked_on_any_text() {
        let acl = SessionAcl::market_only("test", true);
        assert!(acl.is_protected("PRIVATE.X"));
        assert!(acl.is_protected("private.x"));
        assert!(!acl.is_protected("PRIVATE"));
        // Byte 8 lies inside a multi-byte character.
        assert!(!acl.is_protected("PRIVATE\u{20ac}X"));
        assert!(!SessionAcl::market_only("test", false).is_protected("PRIVATE.X"));
    }

    #[test]
    fn rbac_keeps_market_data_open_and_scopes_private_paths() {
        let cfg = RbacConfig {
            mode: RbacMode::Enforced,
            allow_anonymous_market_data: true,
            scope_contrib_reads: false,
            roles: vec![
                RoleConfig {
                    name: "treasury_desk1".into(),
                    allow: vec!["PRIV.DESK1.*.CASH_*".into()],
                    deny: vec![],
                },
                RoleConfig {
                    name: "desk_acc01".into(),
                    allow: vec!["PRIV.DESK1.ACC01.*".into()],
                    deny: vec!["PRIV.DESK1.ACC01.CASH_SECRET_*".into()],
                },
                RoleConfig {
                    name: "risk_all".into(),
                    allow: vec!["PRIV.*".into()],
                    deny: vec![],
                },
            ],
            tokens: vec![
                TokenConfig {
                    token: None,
                    token_sha256: Some(sha256_hex(b"treasury-secret")),
                    principal: "treasury".into(),
                    roles: vec!["treasury_desk1".into()],
                },
                TokenConfig {
                    token: Some("desk-token".into()),
                    token_sha256: None,
                    principal: "desk1".into(),
                    roles: vec!["desk_acc01".into()],
                },
                TokenConfig {
                    token: Some("risk-token".into()),
                    token_sha256: None,
                    principal: "risk".into(),
                    roles: vec!["risk_all".into()],
                },
            ],
        };
        let policy = RbacPolicy::from_config(&cfg).unwrap();

        // 1. Anonymous user: full market data, zero private data.
        let anon = policy.authenticate("random-token", "excel").unwrap();
        assert!(anon.allows_path("MOEX.TQBR.LKOH"));
        assert!(anon.allows_path("MOEX.RFUD.SIH7"));
        assert!(!anon.allows_path("PRIV.DESK1.ACC01.CASH_RUB_T0"));

        // 2. Treasury: market data + DESK1 cash only (no positions, no FUND2).
        let tr = policy.authenticate("treasury-secret", "excel").unwrap();
        assert!(tr.allows_path("MOEX.TQBR.SBER"));
        assert!(tr.allows_path("PRIV.DESK1.ACC01.CASH_RUB_T0"));
        assert!(tr.allows_path("PRIV.DESK1.77001.CASH_RUB"));
        assert!(!tr.allows_path("PRIV.DESK1.ACC01.POS_SBER_T1"));
        assert!(!tr.allows_path("PRIV.FUND2.ACC01.CASH_RUB_T0"));

        // 3. Desk ACC01: ACC01 cash + pos, explicit deny wins.
        let desk = policy.authenticate("desk-token", "excel").unwrap();
        assert!(desk.allows_path("PRIV.DESK1.ACC01.CASH_RUB_T0"));
        assert!(desk.allows_path("PRIV.DESK1.ACC01.POS_SBER_T1"));
        assert!(!desk.allows_path("PRIV.DESK1.ACC01.CASH_SECRET_T0"));
        assert!(!desk.allows_path("PRIV.DESK1.ACC02.CASH_RUB_T0"));

        // 4. Risk: all entities & tables.
        let risk = policy.authenticate("risk-token", "risk-ui").unwrap();
        assert!(risk.allows_path("PRIV.FUND2.ACC99.POS_LKOH_T1"));
    }

    fn error_of(token: Option<&str>, token_sha256: Option<&str>, role: &str) -> String {
        let cfg = RbacConfig {
            roles: vec![RoleConfig {
                name: "desk".into(),
                allow: vec!["PRIV.DESK1.*".into()],
                deny: vec![],
            }],
            tokens: vec![TokenConfig {
                token: token.map(Into::into),
                token_sha256: token_sha256.map(Into::into),
                principal: "demo".into(),
                roles: vec![role.into()],
            }],
            ..RbacConfig::default()
        };
        RbacPolicy::from_config(&cfg).map_or_else(|e| e.to_string(), |_| "none".into())
    }

    #[test]
    fn mistakes_in_the_access_rules_are_refused() {
        let good = sha256_hex(b"example");
        let empty = sha256_hex(b"");
        for (token, hash, role, expected) in [
            (Some("example"), None, "desk", "none"),
            (None, Some(good.as_str()), "desk", "none"),
            (
                None,
                Some(&*format!(" {} ", good.to_uppercase())),
                "desk",
                "none",
            ),
            (Some(""), None, "desk", "is empty"),
            (Some("  "), None, "desk", "is empty"),
            (None, Some(""), "desk", "is empty"),
            (None, Some(empty.as_str()), "desk", "is empty"),
            (None, Some(&*empty.to_uppercase()), "desk", "is empty"),
            (None, None, "desk", "neither"),
            (None, Some("REPLACE_ME"), "desk", "not a SHA-256"),
            (
                None,
                Some(&*format!("{}x", &good[1..])),
                "desk",
                "not a SHA-256",
            ),
            (Some("example"), None, "dsek", "does not exist"),
        ] {
            let error = error_of(token, hash, role);
            assert!(
                error.contains(expected),
                "{token:?} {hash:?} {role}: {error}"
            );
        }
    }

    #[test]
    fn an_error_does_not_show_the_token() {
        let hash = "my-secret-by-mistake";
        assert!(!error_of(None, Some(hash), "desk").contains(hash));
    }
}
