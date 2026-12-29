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

pub use hw_access::sha256_hex;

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

#[cfg(test)]
mod tests {
    use super::*;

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
