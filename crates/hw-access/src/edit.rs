//! One change of the access file, as the command line and the admin API ask for it.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::file::{AccessFile, Admin, Group, Rules, User, Visibility};
use crate::topic::{shown, Topic};

/// What a rule for a topic becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Setting {
    /// The topic is seen.
    Show,
    /// The topic is not seen.
    Hide,
    /// The rule is removed.
    Inherit,
}

/// Whose rules an edit changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Who {
    /// A user.
    User(String),
    /// A group.
    Group(String),
    /// `[anonymous]`.
    Anonymous,
}

/// One change of the file. Names are matched ignoring case. `Display` and `Debug` give the text
/// of the audit log, which has the number of tokens and never a hash.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Edit {
    /// Add a group without rules.
    AddGroup {
        /// The new group.
        name: String,
    },
    /// Remove a group that has no members.
    RemoveGroup {
        /// The group.
        name: String,
    },
    /// Add a user without a token, who cannot log in yet.
    AddUser {
        /// The new user.
        name: String,
    },
    /// Remove a user and their rules.
    RemoveUser {
        /// The user.
        name: String,
    },
    /// Put a user into a group, or take them out.
    SetMember {
        /// The group.
        group: String,
        /// The user.
        user: String,
        /// Whether the user is in the group afterwards.
        member: bool,
    },
    /// Replace the rule for exactly this topic.
    SetTopic {
        /// Whose rule.
        who: Who,
        /// The topic.
        topic: Topic,
        /// What the rule becomes.
        visibility: Setting,
    },
    /// Give a user token hashes.
    SetTokens {
        /// The user.
        user: String,
        /// The SHA-256 hashes of the tokens.
        token_sha256: Vec<String>,
        /// Whether the hashes that are there stay.
        keep_old: bool,
    },
    /// Refuse a user, or let them in again.
    SetDisabled {
        /// The user.
        user: String,
        /// Whether the user is refused.
        disabled: bool,
    },
    /// Let a user write contributed values, or not.
    SetContribute {
        /// The user.
        user: String,
        /// Whether the user may write.
        contribute: bool,
    },
    /// What holds for market data that no rule mentions.
    SetDefault {
        /// Shown or hidden.
        default: Visibility,
    },
    /// Add or remove `[anonymous]`.
    SetAnonymous {
        /// Whether unknown tokens get in.
        allowed: bool,
    },
    /// Add an admin.
    AddAdmin {
        /// The new admin.
        name: String,
        /// The SHA-256 hashes of the admin's tokens.
        token_sha256: Vec<String>,
    },
    /// Remove an admin, also the last one.
    RemoveAdmin {
        /// The admin.
        name: String,
    },
}

/// Why an edit does not fit the file.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EditError {
    /// No user of this name.
    #[error("there is no user {0:?}")]
    UnknownUser(String),
    /// No group of this name.
    #[error("there is no group {0:?}")]
    UnknownGroup(String),
    /// No admin of this name.
    #[error("there is no admin {0:?}")]
    UnknownAdmin(String),
    /// The name is taken.
    #[error("there is a user {0:?} already; upper and lower case are the same")]
    UserExists(String),
    /// The name is taken.
    #[error("there is a group {0:?} already; upper and lower case are the same")]
    GroupExists(String),
    /// The name is taken.
    #[error("there is an admin {0:?} already; upper and lower case are the same")]
    AdminExists(String),
    /// Removing the group would show its members what it hides.
    #[error("the group {group:?} still has {members} members")]
    GroupHasMembers {
        /// The group.
        group: String,
        /// How many users are in it.
        members: usize,
    },
    /// There is no `[anonymous]` to put a rule into.
    #[error("there is no [anonymous]; allow unknown tokens first")]
    NoAnonymous,
}

impl Edit {
    /// Change `file`. It does no I/O and does not check the result as a whole:
    /// [`crate::AccessPolicy::from_file`] does that.
    ///
    /// # Errors
    /// [`EditError`] if the edit names something that is not there, or adds what is there.
    pub fn apply(&self, file: &mut AccessFile) -> Result<(), EditError> {
        match self {
            Self::AddGroup { name } => add_group(file, name),
            Self::RemoveGroup { name } => remove_group(file, name),
            Self::AddUser { name } => add_user(file, name),
            Self::RemoveUser { name } => remove_user(file, name),
            Self::SetMember {
                group,
                user,
                member,
            } => set_member(file, group, user, *member),
            Self::SetTopic {
                who,
                topic,
                visibility,
            } => set_topic(file, who, topic, *visibility),
            Self::SetTokens {
                user,
                token_sha256,
                keep_old,
            } => user_mut(file, user).map(|user| set_tokens(user, token_sha256, *keep_old)),
            Self::SetDisabled { user, disabled } => {
                user_mut(file, user).map(|user| user.disabled = *disabled)
            }
            Self::SetContribute { user, contribute } => {
                user_mut(file, user).map(|user| user.contribute = *contribute)
            }
            Self::SetDefault { default } => {
                file.default = *default;
                Ok(())
            }
            Self::SetAnonymous { allowed } => {
                set_anonymous(file, *allowed);
                Ok(())
            }
            Self::AddAdmin { name, token_sha256 } => add_admin(file, name, token_sha256),
            Self::RemoveAdmin { name } => remove_admin(file, name),
        }
    }

    fn operation(&self) -> &'static str {
        match self {
            Self::AddGroup { .. } => "add_group",
            Self::RemoveGroup { .. } => "remove_group",
            Self::AddUser { .. } => "add_user",
            Self::RemoveUser { .. } => "remove_user",
            Self::SetMember { .. } => "set_member",
            Self::SetTopic { .. } => "set_topic",
            Self::SetTokens { .. } => "set_tokens",
            Self::SetDisabled { .. } => "set_disabled",
            Self::SetContribute { .. } => "set_contribute",
            Self::SetDefault { .. } => "set_default",
            Self::SetAnonymous { .. } => "set_anonymous",
            Self::AddAdmin { .. } => "add_admin",
            Self::RemoveAdmin { .. } => "remove_admin",
        }
    }
}

fn is_named(name: &str, wanted: &str) -> bool {
    name.eq_ignore_ascii_case(wanted)
}

fn user_mut<'a>(file: &'a mut AccessFile, name: &str) -> Result<&'a mut User, EditError> {
    file.users
        .iter_mut()
        .find(|user| is_named(&user.name, name))
        .ok_or_else(|| EditError::UnknownUser(shown(name)))
}

fn group_mut<'a>(file: &'a mut AccessFile, name: &str) -> Result<&'a mut Group, EditError> {
    file.groups
        .iter_mut()
        .find(|group| is_named(&group.name, name))
        .ok_or_else(|| EditError::UnknownGroup(shown(name)))
}

fn add_group(file: &mut AccessFile, name: &str) -> Result<(), EditError> {
    if file.groups.iter().any(|group| is_named(&group.name, name)) {
        return Err(EditError::GroupExists(shown(name)));
    }
    file.groups.push(Group {
        name: name.to_string(),
        ..Group::default()
    });
    Ok(())
}

fn remove_group(file: &mut AccessFile, name: &str) -> Result<(), EditError> {
    group_mut(file, name)?;
    let members = file
        .users
        .iter()
        .filter(|user| user.groups.iter().any(|group| is_named(group, name)))
        .count();
    if members > 0 {
        return Err(EditError::GroupHasMembers {
            group: shown(name),
            members,
        });
    }
    file.groups.retain(|group| !is_named(&group.name, name));
    Ok(())
}

fn add_user(file: &mut AccessFile, name: &str) -> Result<(), EditError> {
    if file.users.iter().any(|user| is_named(&user.name, name)) {
        return Err(EditError::UserExists(shown(name)));
    }
    file.users.push(User {
        name: name.to_string(),
        ..User::default()
    });
    Ok(())
}

fn remove_user(file: &mut AccessFile, name: &str) -> Result<(), EditError> {
    user_mut(file, name)?;
    file.users.retain(|user| !is_named(&user.name, name));
    Ok(())
}

fn set_member(
    file: &mut AccessFile,
    group: &str,
    user: &str,
    is_member: bool,
) -> Result<(), EditError> {
    let group = group_mut(file, group)?.name.clone();
    let user = user_mut(file, user)?;
    let is_there = user.groups.iter().any(|name| is_named(name, &group));
    if !is_member {
        user.groups.retain(|name| !is_named(name, &group));
    } else if !is_there {
        user.groups.push(group);
    } else {
        // In the group already.
    }
    Ok(())
}

fn set_topic(
    file: &mut AccessFile,
    who: &Who,
    topic: &Topic,
    setting: Setting,
) -> Result<(), EditError> {
    let (show, hide) = match who {
        Who::User(name) => {
            let user = user_mut(file, name)?;
            (&mut user.show, &mut user.hide)
        }
        Who::Group(name) => {
            let group = group_mut(file, name)?;
            (&mut group.show, &mut group.hide)
        }
        Who::Anonymous => {
            let rules = file.anonymous.as_mut().ok_or(EditError::NoAnonymous)?;
            (&mut rules.show, &mut rules.hide)
        }
    };
    show.retain(|other| other != topic);
    hide.retain(|other| other != topic);
    match setting {
        Setting::Show => show.push(topic.clone()),
        Setting::Hide => hide.push(topic.clone()),
        Setting::Inherit => {}
    }
    Ok(())
}

fn set_tokens(user: &mut User, hashes: &[String], keep_old: bool) {
    if !keep_old {
        user.token_sha256.clear();
    }
    user.token_sha256.extend_from_slice(hashes);
}

fn set_anonymous(file: &mut AccessFile, is_allowed: bool) {
    if is_allowed {
        file.anonymous.get_or_insert_with(Rules::default);
    } else {
        file.anonymous = None;
    }
}

fn add_admin(file: &mut AccessFile, name: &str, hashes: &[String]) -> Result<(), EditError> {
    if file.admins.iter().any(|admin| is_named(&admin.name, name)) {
        return Err(EditError::AdminExists(shown(name)));
    }
    file.admins.push(Admin {
        name: name.to_string(),
        token_sha256: hashes.to_vec(),
    });
    Ok(())
}

fn remove_admin(file: &mut AccessFile, name: &str) -> Result<(), EditError> {
    let count = file.admins.len();
    file.admins.retain(|admin| !is_named(&admin.name, name));
    if file.admins.len() == count {
        return Err(EditError::UnknownAdmin(shown(name)));
    }
    Ok(())
}

// A name that looks like a token hash is not repeated.
fn field(formatter: &mut fmt::Formatter<'_>, key: &str, name: &str) -> fmt::Result {
    write!(formatter, " {key}={}", shown(name))
}

impl fmt::Display for Edit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.operation())?;
        match self {
            Self::AddGroup { name } | Self::RemoveGroup { name } => field(formatter, "group", name),
            Self::AddUser { name } | Self::RemoveUser { name } => field(formatter, "user", name),
            Self::SetMember {
                group,
                user,
                member,
            } => {
                field(formatter, "group", group)?;
                field(formatter, "user", user)?;
                write!(formatter, " member={member}")
            }
            Self::SetTopic {
                who,
                topic,
                visibility,
            } => write_topic(formatter, who, topic, *visibility),
            Self::SetTokens {
                user,
                token_sha256,
                keep_old,
            } => {
                field(formatter, "user", user)?;
                let count = token_sha256.len();
                write!(formatter, " tokens={count} keep_old={keep_old}")
            }
            Self::SetDisabled { user, disabled } => {
                field(formatter, "user", user)?;
                write!(formatter, " disabled={disabled}")
            }
            Self::SetContribute { user, contribute } => {
                field(formatter, "user", user)?;
                write!(formatter, " contribute={contribute}")
            }
            Self::SetDefault { default } => {
                write!(formatter, " default={}", default_word(*default))
            }
            Self::SetAnonymous { allowed } => write!(formatter, " allowed={allowed}"),
            Self::AddAdmin { name, token_sha256 } => {
                field(formatter, "admin", name)?;
                write!(formatter, " tokens={}", token_sha256.len())
            }
            Self::RemoveAdmin { name } => field(formatter, "admin", name),
        }
    }
}

fn default_word(default: Visibility) -> &'static str {
    match default {
        Visibility::Show => "show",
        Visibility::Hide => "hide",
    }
}

fn write_topic(
    formatter: &mut fmt::Formatter<'_>,
    who: &Who,
    topic: &Topic,
    setting: Setting,
) -> fmt::Result {
    match who {
        Who::User(name) => field(formatter, "user", name)?,
        Who::Group(name) => field(formatter, "group", name)?,
        Who::Anonymous => formatter.write_str(" anonymous")?,
    }
    let word = match setting {
        Setting::Show => "show",
        Setting::Hide => "hide",
        Setting::Inherit => "inherit",
    };
    field(formatter, "topic", &topic.to_string())?;
    write!(formatter, " visibility={word}")
}

// By hand: the fields have token hashes.
impl fmt::Debug for Edit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Edit({:?})", self.to_string())
    }
}
