//! A checked access file, ready for logins.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use crate::error::{AccessError, Subject, MAX_TOPICS};
use crate::file::{AccessFile, Group, Rules, User};
use crate::sha256::sha256_hex;
use crate::topic::{shown, Topic};
use crate::view::{Rule, View};

const NAME_LENGTH: usize = 64;
const HASH_DIGITS: usize = 64;

/// The SHA-256 hash of a token, which is all that is kept of it. `Debug` does not print it.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TokenHash(String);

impl TokenHash {
    /// The hash of a token of a client. A blank token gets the hash of the empty text, which no
    /// file can contain, so it never logs in as a user.
    #[must_use]
    pub fn of(token: &str) -> Self {
        let token = if token.trim().is_empty() { "" } else { token };
        Self(sha256_hex(token.as_bytes()))
    }

    /// A hash as the file has it.
    ///
    /// # Errors
    /// [`HashError::Empty`] for no text or the hash of no token, [`HashError::Malformed`] for
    /// anything but 64 hexadecimal digits.
    pub fn parse(text: &str) -> Result<Self, HashError> {
        let hash = text.trim().to_ascii_lowercase();
        if hash.is_empty() || hash == sha256_hex(b"") {
            return Err(HashError::Empty);
        }
        if hash.len() != HASH_DIGITS || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(HashError::Malformed);
        }
        Ok(Self(hash))
    }
}

impl fmt::Debug for TokenHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TokenHash(..)")
    }
}

/// Why a text is not a token hash. It does not repeat the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HashError {
    /// No text, or the hash of an empty token.
    #[error("the token hash is empty")]
    Empty,
    /// Not 64 hexadecimal digits.
    #[error("the token hash is not 64 hexadecimal digits")]
    Malformed,
}

/// Who a login is, and what they see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// The user's name as the file writes it; `None` for an unknown token.
    pub user: Option<Arc<str>>,
    /// The paths that are seen.
    pub view: Arc<View>,
    /// Whether contributed values may be written.
    pub can_contribute: bool,
}

/// The rules of one checked file.
#[derive(Debug, Clone)]
pub struct AccessPolicy {
    /// By name in lower case.
    users: HashMap<String, Identity>,
    /// `None` for a disabled user, who is refused and never anonymous.
    logins: HashMap<TokenHash, Option<Identity>>,
    admins: HashMap<TokenHash, Arc<str>>,
    anonymous: Option<Identity>,
}

impl AccessPolicy {
    /// Check a file and prepare it for logins.
    ///
    /// # Errors
    /// Everything that makes a file unusable: see [`AccessError`].
    pub fn from_file(file: &AccessFile) -> Result<Self, AccessError> {
        if file.version != 1 {
            return Err(AccessError::UnknownVersion {
                version: file.version,
            });
        }
        let mut hashes = Hashes::default();
        let admins = build_admins(file, &mut hashes)?;
        let groups = index_groups(&file.groups)?;
        let anonymous = build_anonymous(file)?;
        let mut users = HashMap::new();
        let mut logins = HashMap::new();
        for user in &file.users {
            let subject = Subject::User(shown(&user.name));
            check_name(&subject, &user.name)?;
            let identity = build_user(file, user, &groups)?;
            let key = user.name.to_ascii_lowercase();
            if users.insert(key, identity.clone()).is_some() {
                return Err(AccessError::DuplicateName { subject });
            }
            for hash in hashes.claim(&subject, &user.token_sha256)? {
                logins.insert(hash, (!user.disabled).then(|| identity.clone()));
            }
        }
        Ok(Self {
            users,
            logins,
            admins,
            anonymous,
        })
    }

    /// Read and check the text of a file.
    ///
    /// # Errors
    /// Everything that makes a file unusable: see [`AccessError`].
    pub fn from_text(text: &str) -> Result<Self, AccessError> {
        let file: AccessFile =
            toml::from_str(text).map_err(|error| AccessError::from_toml(text, &error))?;
        Self::from_file(&file)
    }

    /// Who logs in with this token. `None`: refuse. A disabled user is refused, never anonymous.
    #[must_use]
    pub fn login(&self, token: &TokenHash) -> Option<Identity> {
        self.logins
            .get(token)
            .map_or_else(|| self.anonymous.clone(), Clone::clone)
    }

    /// A user by name, ignoring case; also a disabled one, to explain their view.
    #[must_use]
    pub fn user(&self, name: &str) -> Option<Identity> {
        self.users.get(&name.to_ascii_lowercase()).cloned()
    }

    /// The name of the admin with this token.
    #[must_use]
    pub fn admin(&self, token: &TokenHash) -> Option<&str> {
        self.admins.get(token).map(AsRef::as_ref)
    }
}

/// The hashes seen so far, to refuse one that is used twice.
#[derive(Default)]
struct Hashes(HashMap<TokenHash, Subject>);

impl Hashes {
    fn claim(
        &mut self,
        subject: &Subject,
        texts: &[String],
    ) -> Result<Vec<TokenHash>, AccessError> {
        let mut claimed = Vec::with_capacity(texts.len());
        for text in texts {
            let subject = subject.clone();
            let hash = TokenHash::parse(text).map_err(|error| match error {
                HashError::Empty => AccessError::EmptyHash {
                    subject: subject.clone(),
                },
                HashError::Malformed => AccessError::MalformedHash {
                    subject: subject.clone(),
                },
            })?;
            if let Some(first) = self.0.insert(hash.clone(), subject.clone()) {
                return Err(AccessError::DuplicateHash {
                    first,
                    second: subject,
                });
            }
            claimed.push(hash);
        }
        Ok(claimed)
    }
}

fn check_name(subject: &Subject, name: &str) -> Result<(), AccessError> {
    let is_valid = (1..=NAME_LENGTH).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte));
    if !is_valid {
        return Err(AccessError::InvalidName {
            subject: subject.clone(),
        });
    }
    Ok(())
}

fn check_lists(subject: &Subject, show: &[Topic], hide: &[Topic]) -> Result<(), AccessError> {
    let count = show.len().max(hide.len());
    if count > MAX_TOPICS {
        return Err(AccessError::TooManyTopics {
            subject: subject.clone(),
            count,
        });
    }
    let shown: HashSet<&Topic> = show.iter().collect();
    match hide.iter().find(|topic| shown.contains(topic)) {
        Some(topic) => Err(AccessError::ShowAndHide {
            subject: subject.clone(),
            topic: topic.clone(),
        }),
        None => Ok(()),
    }
}

fn build_admins(
    file: &AccessFile,
    hashes: &mut Hashes,
) -> Result<HashMap<TokenHash, Arc<str>>, AccessError> {
    let mut names = HashSet::new();
    let mut admins = HashMap::new();
    for admin in &file.admins {
        let subject = Subject::Admin(shown(&admin.name));
        check_name(&subject, &admin.name)?;
        if !names.insert(admin.name.to_ascii_lowercase()) {
            return Err(AccessError::DuplicateName { subject });
        }
        let name: Arc<str> = Arc::from(admin.name.as_str());
        for hash in hashes.claim(&subject, &admin.token_sha256)? {
            admins.insert(hash, Arc::clone(&name));
        }
    }
    Ok(admins)
}

/// The groups by name in lower case.
fn index_groups(groups: &[Group]) -> Result<HashMap<String, &Group>, AccessError> {
    let mut by_name = HashMap::new();
    for group in groups {
        let subject = Subject::Group(shown(&group.name));
        check_name(&subject, &group.name)?;
        check_lists(&subject, &group.show, &group.hide)?;
        if by_name
            .insert(group.name.to_ascii_lowercase(), group)
            .is_some()
        {
            return Err(AccessError::DuplicateName { subject });
        }
    }
    Ok(by_name)
}

fn build_anonymous(file: &AccessFile) -> Result<Option<Identity>, AccessError> {
    let Some(Rules { show, hide }) = &file.anonymous else {
        return Ok(None);
    };
    check_lists(&Subject::Anonymous, show, hide)?;
    let own = Rule::list(show, hide, None).collect();
    Ok(Some(Identity {
        user: None,
        view: Arc::new(View::new(file.default, own, Vec::new())),
        can_contribute: false,
    }))
}

fn build_user(
    file: &AccessFile,
    user: &User,
    groups: &HashMap<String, &Group>,
) -> Result<Identity, AccessError> {
    let subject = Subject::User(shown(&user.name));
    check_lists(&subject, &user.show, &user.hide)?;
    let mut group_rules = Vec::new();
    for name in &user.groups {
        let Some(group) = groups.get(&name.to_ascii_lowercase()) else {
            return Err(AccessError::UnknownGroup {
                subject,
                group: shown(name),
            });
        };
        let group_name: Arc<str> = Arc::from(group.name.as_str());
        group_rules.extend(Rule::list(&group.show, &group.hide, Some(&group_name)));
    }
    let own = Rule::list(&user.show, &user.hide, None).collect();
    Ok(Identity {
        user: Some(Arc::from(user.name.as_str())),
        view: Arc::new(View::new(file.default, own, group_rules)),
        can_contribute: user.contribute,
    })
}
