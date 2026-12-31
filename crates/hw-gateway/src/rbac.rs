#![forbid(unsafe_code)]

//! RBAC policy engine: who may read which paths.
//!
//! The rules come either from `[rbac]` in the config, described here, or from an access file
//! (`hw-access`), where each user has a view that also covers market data.
//!
//! Design of `[rbac]`:
//! - Market data (all paths outside `PRIV.*`, e.g. `MOEX.*`, `OB.*`, `DB.*`, `ACME.*`)
//!   is ALWAYS open to authenticated sessions — zero RBAC overhead on market-data ticks.
//! - Private paths (`PRIV.<ENTITY>.<ACCOUNT>.<ITEM>`) are authorized once at `SUBSCRIBE`
//!   using `SessionAcl::allows_path`, with explicit denies taking precedence over allows.
//! - Unauthorized paths are silently excluded from `SubAck`, `PathInfo`, and `sub_index`
//!   so there is zero existence leakage and zero per-tick RBAC cost during live fan-out.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_access::{is_protected_path, AccessPolicy, Differences, TokenHash, View};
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
    /// A file with users, groups and rules, which replaces the settings above.
    #[serde(default)]
    pub access_file: Option<PathBuf>,
}

impl RbacConfig {
    /// The access file, if one is named.
    ///
    /// # Errors
    /// If it is named together with a setting that it replaces.
    pub fn access_file(&self) -> Result<Option<&Path>, RbacConfigError> {
        let Some(path) = &self.access_file else {
            return Ok(None);
        };
        let conflicts = [
            (self.mode == RbacMode::Open, "mode = \"open\""),
            (!self.roles.is_empty(), "roles"),
            (!self.tokens.is_empty(), "tokens"),
            (self.scope_contrib_reads, "scope_contrib_reads = true"),
            (
                !self.allow_anonymous_market_data,
                "allow_anonymous_market_data = false",
            ),
        ];
        match conflicts.iter().find(|(is_set, _)| *is_set) {
            Some(&(_, setting)) => Err(RbacConfigError::AccessFileConflict { setting }),
            None => Ok(Some(path)),
        }
    }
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
    #[error("{first:?} and {second:?} have the same token")]
    DuplicateToken { first: String, second: String },
    #[error("{principal:?} has the role {role:?}, which does not exist")]
    UnknownRole { principal: String, role: String },
    #[error("access_file is set, so the rules come from that file and not from these settings")]
    AccessFileSet,
    #[error("access_file cannot be used together with {setting}")]
    AccessFileConflict { setting: &'static str },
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

/// A token as the rules look it up. The token itself is not kept.
#[derive(Debug, Clone)]
pub(crate) struct Credential {
    /// Of the exact text, as `[rbac]` hashes it.
    hash: TokenHash,
    is_blank: bool,
}

impl Credential {
    pub(crate) fn of(token: &str) -> Self {
        // `parse` refuses only the hash of the empty text, which `of` gives.
        let hash =
            TokenHash::parse(&sha256_hex(token.as_bytes())).unwrap_or_else(|_| TokenHash::of(""));
        Self {
            hash,
            is_blank: token.trim().is_empty(),
        }
    }
}

/// What a session may read.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Rights {
    /// Everything.
    Open,
    /// Market data, and private paths as the roles say.
    Roles(RoleRights),
    /// What the view of the access file shows.
    View(Arc<View>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RoleRights {
    scope_contrib_reads: bool,
    allow: Vec<String>,
    deny: Vec<String>,
}

impl RoleRights {
    fn is_protected(&self, path: &str) -> bool {
        if self.scope_contrib_reads {
            is_protected_path(path)
        } else {
            is_private_path(path)
        }
    }

    fn allows_path(&self, path: &str) -> bool {
        if !self.is_protected(path) {
            return true;
        }
        let upper = path.to_ascii_uppercase();
        if self.deny.iter().any(|p| glob_match(p, &upper)) {
            return false;
        }
        self.allow.iter().any(|p| glob_match(p, &upper))
    }
}

/// Per-session resolved ACL bound at `LOGIN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionAcl {
    pub principal: String,
    rights: Rights,
}

impl SessionAcl {
    pub fn open(principal: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
            rights: Rights::Open,
        }
    }

    pub fn market_only(principal: impl Into<String>, scope_contrib_reads: bool) -> Self {
        Self {
            principal: principal.into(),
            rights: Rights::Roles(RoleRights {
                scope_contrib_reads,
                allow: Vec::new(),
                deny: Vec::new(),
            }),
        }
    }

    #[inline]
    pub fn is_protected(&self, path: &str) -> bool {
        match &self.rights {
            Rights::Open => is_private_path(path),
            Rights::Roles(roles) => roles.is_protected(path),
            Rights::View(_) => is_protected_path(path),
        }
    }

    /// Returns `true` if this session is authorized to read `path`.
    #[inline]
    pub fn allows_path(&self, path: &str) -> bool {
        match &self.rights {
            Rights::Open => true,
            Rights::Roles(roles) => roles.allows_path(path),
            Rights::View(view) => view.shows(path),
        }
    }

    /// Whether both may read the same paths, whoever they are.
    pub(crate) fn same_rights(&self, other: &Self) -> bool {
        self.rights == other.rights
    }

    /// Where `other` may allow other paths than this.
    pub(crate) fn differences(&self, other: &Self) -> Differences {
        match (&self.rights, &other.rights) {
            (Rights::View(ours), Rights::View(theirs)) => ours.differences(theirs),
            _ => Differences::everywhere(),
        }
    }

    /// Whether market data may be hidden from this session.
    pub(crate) fn has_view(&self) -> bool {
        matches!(self.rights, Rights::View(_))
    }
}

/// Compiled RBAC policy store held by `GatewayServer`.
#[derive(Debug, Clone)]
pub struct RbacPolicy {
    source: Source,
}

#[derive(Debug, Clone)]
enum Source {
    Config(ConfigRules),
    Access(Arc<AccessPolicy>),
}

/// The rules of `[rbac]`.
#[derive(Debug, Clone)]
struct ConfigRules {
    mode: RbacMode,
    allow_anonymous_market_data: bool,
    scope_contrib_reads: bool,
    by_token_hash: HashMap<TokenHash, SessionAcl, RandomState>,
}

impl ConfigRules {
    fn login(&self, token: &Credential, client_name: &str) -> Option<SessionAcl> {
        if self.mode == RbacMode::Open {
            return Some(SessionAcl::open(client_name));
        }
        if let Some(acl) = self.by_token_hash.get(&token.hash) {
            return Some(acl.clone());
        }
        self.allow_anonymous_market_data.then(|| {
            SessionAcl::market_only(format!("anon:{client_name}"), self.scope_contrib_reads)
        })
    }
}

/// The session of a user, or of an unknown token, under the access file.
fn login_by_file(
    policy: &AccessPolicy,
    token: &Credential,
    client_name: &str,
) -> Option<SessionAcl> {
    // A blank token never logs in as a user.
    let identity = if token.is_blank {
        policy.login(&TokenHash::of(""))
    } else {
        policy.login(&token.hash)
    }?;
    let principal = identity
        .user
        .map_or_else(|| format!("anon:{client_name}"), |user| user.to_string());
    Some(SessionAcl {
        principal,
        rights: Rights::View(identity.view),
    })
}

/// The tokens of `[rbac]` with the rights of their roles.
fn acls_by_token(
    cfg: &RbacConfig,
) -> Result<HashMap<TokenHash, SessionAcl, RandomState>, RbacConfigError> {
    let mut roles: HashMap<&str, &RoleConfig, RandomState> =
        HashMap::with_hasher(RandomState::new());
    for r in &cfg.roles {
        roles.insert(r.name.as_str(), r);
    }
    let mut by_token_hash = HashMap::with_hasher(RandomState::new());
    for t in &cfg.tokens {
        let hash = TokenHash::parse(&t.hash()?).map_err(|_| RbacConfigError::InvalidHash {
            principal: t.principal.clone(),
        })?;
        let mut allow = Vec::new();
        let mut deny = Vec::new();
        for role_name in &t.roles {
            let Some(role) = roles.get(role_name.as_str()) else {
                return Err(RbacConfigError::UnknownRole {
                    principal: t.principal.clone(),
                    role: role_name.clone(),
                });
            };
            allow.extend(role.allow.iter().map(|s| s.trim().to_ascii_uppercase()));
            deny.extend(role.deny.iter().map(|s| s.trim().to_ascii_uppercase()));
        }
        let rights = Rights::Roles(RoleRights {
            scope_contrib_reads: cfg.scope_contrib_reads,
            allow,
            deny,
        });
        let principal = t.principal.clone();
        let acl = SessionAcl { principal, rights };
        let earlier: Option<SessionAcl> = by_token_hash.insert(hash, acl);
        if let Some(earlier) = earlier {
            return Err(RbacConfigError::DuplicateToken {
                first: earlier.principal,
                second: t.principal.clone(),
            });
        }
    }
    Ok(by_token_hash)
}

impl Default for RbacPolicy {
    fn default() -> Self {
        Self::open()
    }
}

impl RbacPolicy {
    pub fn open() -> Self {
        Self {
            source: Source::Config(ConfigRules {
                mode: RbacMode::Open,
                allow_anonymous_market_data: true,
                scope_contrib_reads: false,
                by_token_hash: HashMap::with_hasher(RandomState::new()),
            }),
        }
    }

    /// Check the access rules and prepare them for logins.
    ///
    /// # Errors
    /// If a token is empty or missing, a hash is not one, a token has a role that does not
    /// exist, or an access file is named. This does not depend on the mode.
    pub fn from_config(cfg: &RbacConfig) -> Result<Self, RbacConfigError> {
        if cfg.access_file.is_some() {
            return Err(RbacConfigError::AccessFileSet);
        }
        Ok(Self {
            source: Source::Config(ConfigRules {
                mode: cfg.mode,
                allow_anonymous_market_data: cfg.allow_anonymous_market_data,
                scope_contrib_reads: cfg.scope_contrib_reads,
                by_token_hash: acls_by_token(cfg)?,
            }),
        })
    }

    /// The rules of a checked access file.
    #[must_use]
    pub fn from_access(policy: Arc<AccessPolicy>) -> Self {
        Self {
            source: Source::Access(policy),
        }
    }

    /// Whether `token` may be trusted with all market data: with `[rbac]` one of the
    /// configured tokens, never in open mode; with an access file the token of a user who
    /// sees every market path.
    pub fn knows_token(&self, token: &str) -> bool {
        let token = Credential::of(token);
        match &self.source {
            Source::Config(rules) => {
                rules.mode == RbacMode::Enforced && rules.by_token_hash.contains_key(&token.hash)
            }
            Source::Access(policy) => {
                !token.is_blank
                    && policy.login(&token.hash).is_some_and(|identity| {
                        identity.user.is_some() && identity.view.shows_all_market_data()
                    })
            }
        }
    }

    /// Authenticate a bearer token at `LOGIN`, returning `Some(SessionAcl)` or `None` (reject).
    pub fn authenticate(&self, token: &str, client_name: &str) -> Option<SessionAcl> {
        self.login(&Credential::of(token), client_name)
    }

    /// What `LOGIN` and a later change of the rules both go by.
    pub(crate) fn login(&self, token: &Credential, client_name: &str) -> Option<SessionAcl> {
        match &self.source {
            Source::Config(rules) => rules.login(token, client_name),
            Source::Access(policy) => login_by_file(policy, token, client_name),
        }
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
            access_file: None,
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
    fn two_tokens_with_the_same_value_are_refused() {
        let hash = sha256_hex(b"example").to_uppercase();
        let entry =
            |principal: &str, token: Option<&str>, token_sha256: Option<&str>| TokenConfig {
                token: token.map(Into::into),
                token_sha256: token_sha256.map(Into::into),
                principal: principal.into(),
                roles: vec![],
            };
        let refused = |second: TokenConfig| {
            let cfg = RbacConfig {
                tokens: vec![entry("demo", Some("example"), None), second],
                ..RbacConfig::default()
            };
            RbacPolicy::from_config(&cfg).err().map(|e| e.to_string())
        };
        assert_eq!(refused(entry("other", Some("different"), None)), None);
        let expected = Some("\"demo\" and \"other\" have the same token".to_string());
        assert_eq!(refused(entry("other", Some("example"), None)), expected);
        assert_eq!(refused(entry("other", None, Some(&hash))), expected);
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
    fn an_access_file_excludes_the_settings_it_replaces() {
        let good: RbacConfig = RbacConfig {
            mode: RbacMode::Enforced,
            allow_anonymous_market_data: true,
            access_file: Some("access.toml".into()),
            ..RbacConfig::default()
        };
        assert_eq!(good.access_file(), Ok(Some(Path::new("access.toml"))));
        assert_eq!(RbacConfig::default().access_file(), Ok(None));
        assert_eq!(
            RbacPolicy::from_config(&good).map(|_| ()),
            Err(RbacConfigError::AccessFileSet)
        );
        let role = RoleConfig {
            name: "desk".into(),
            allow: vec![],
            deny: vec![],
        };
        let token = TokenConfig {
            token: Some("example".into()),
            token_sha256: None,
            principal: "demo".into(),
            roles: vec![],
        };
        type Change = fn(&mut RbacConfig, RoleConfig, TokenConfig);
        let changes: [(Change, &str); 5] = [
            (|c, _, _| c.mode = RbacMode::Open, "mode"),
            (|c, role, _| c.roles.push(role), "roles"),
            (|c, _, token| c.tokens.push(token), "tokens"),
            (
                |c, _, _| c.scope_contrib_reads = true,
                "scope_contrib_reads",
            ),
            (
                |c, _, _| c.allow_anonymous_market_data = false,
                "allow_anonymous_market_data",
            ),
        ];
        for (change, name) in changes {
            let mut cfg = good.clone();
            change(&mut cfg, role.clone(), token.clone());
            let error = cfg.access_file().unwrap_err().to_string();
            assert!(error.contains(name), "{name}: {error}");
        }
    }

    #[test]
    fn a_token_of_spaces_keeps_its_own_hash_with_roles_only() {
        let cfg = RbacConfig {
            mode: RbacMode::Enforced,
            allow_anonymous_market_data: false,
            tokens: vec![TokenConfig {
                token: None,
                token_sha256: Some(sha256_hex(b"  ")),
                principal: "blank".into(),
                roles: vec![],
            }],
            ..RbacConfig::default()
        };
        let roles = RbacPolicy::from_config(&cfg).unwrap();
        assert!(roles.authenticate("  ", "c").is_some());
        assert!(roles.authenticate("", "c").is_none());
        let file = format!(
            "version = 1\ndefault = 'show'\n[[user]]\nname = 'blank'\ntoken_sha256 = ['{}']",
            sha256_hex(b"  ")
        );
        let by_file = RbacPolicy::from_access(Arc::new(AccessPolicy::from_text(&file).unwrap()));
        assert!(by_file.authenticate("  ", "c").is_none());
        assert!(!by_file.knows_token("  "));
    }

    #[test]
    fn an_error_does_not_show_the_token() {
        let hash = "my-secret-by-mistake";
        assert!(!error_of(None, Some(hash), "desk").contains(hash));
    }
}
