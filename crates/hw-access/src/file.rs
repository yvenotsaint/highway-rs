//! The access file as it is written. [`crate::AccessPolicy`] checks what the types cannot.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::topic::Topic;

/// Whether a topic is seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Visibility {
    /// The topic is seen.
    Show,
    /// The topic is not seen.
    Hide,
}

/// The whole file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccessFile {
    /// The format of the file; only 1 is known.
    pub version: u32,
    /// Market data that no rule mentions. Private data is always hidden then.
    pub default: Visibility,
    /// Rules for unknown tokens. Without them, unknown tokens are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anonymous: Option<Rules>,
    /// Who may change the file. An admin token opens no data.
    #[serde(default, rename = "admin", skip_serializing_if = "Vec::is_empty")]
    pub admins: Vec<Admin>,
    /// Rules that several users share.
    #[serde(default, rename = "group", skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<Group>,
    /// Who may log in.
    #[serde(default, rename = "user", skip_serializing_if = "Vec::is_empty")]
    pub users: Vec<User>,
}

/// Rules without a name.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rules {
    /// Topics that are seen.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub show: Vec<Topic>,
    /// Topics that are not seen.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hide: Vec<Topic>,
}

/// An administrator.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admin {
    /// Unique among admins, ignoring case.
    pub name: String,
    /// SHA-256 hashes of the admin's tokens, as hexadecimal digits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub token_sha256: Vec<String>,
}

/// A group of users.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    /// Unique among groups, ignoring case.
    pub name: String,
    /// Topics that members see.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub show: Vec<Topic>,
    /// Topics that members do not see.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hide: Vec<Topic>,
}

/// A user. Their own rules go before the rules of their groups.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct User {
    /// Unique among users, ignoring case.
    pub name: String,
    /// SHA-256 hashes of the user's tokens; several while a token is being replaced.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub token_sha256: Vec<String>,
    /// Names of the groups that the user is in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,
    /// Topics that the user sees.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub show: Vec<Topic>,
    /// Topics that the user does not see.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hide: Vec<Topic>,
    /// May write contributed values over HTTP, to paths they can see.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub contribute: bool,
    /// Refused, but the settings stay.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub disabled: bool,
}

// By hand, so that no hash reaches a log.
impl fmt::Debug for Admin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Admin")
            .field("name", &self.name)
            .field("tokens", &self.token_sha256.len())
            .finish()
    }
}

impl fmt::Debug for User {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("User")
            .field("name", &self.name)
            .field("tokens", &self.token_sha256.len())
            .field("groups", &self.groups)
            .field("show", &self.show)
            .field("hide", &self.hide)
            .field("contribute", &self.contribute)
            .field("disabled", &self.disabled)
            .finish()
    }
}
