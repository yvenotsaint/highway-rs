//! One level of the topic tree, as one user, group or `[anonymous]` sees it. The order of the
//! rules is that of [`View`]; it is not repeated here.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use hw_access::{
    AccessError, AccessFile, AccessPolicy, Decision, Group, Reason, TokenHash, Topic, User, View,
    Who,
};
use serde_json::{json, Value};

/// Why there is no level.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LevelError {
    #[error("there is no such user")]
    UnknownUser,
    #[error("there is no such group")]
    UnknownGroup,
    #[error(transparent)]
    Faulty(#[from] AccessError),
}

/// `user:NAME`, `group:NAME` or `anonymous`.
pub(crate) fn parse_who(text: &str) -> Option<Who> {
    if text == "anonymous" {
        return Some(Who::Anonymous);
    }
    match text.split_once(':')? {
        ("user", name) => Some(Who::User(name.to_string())),
        ("group", name) => Some(Who::Group(name.to_string())),
        _ => None,
    }
}

/// The verdict and what decided it, as one line.
pub(crate) fn describe(decision: &Decision) -> String {
    let verdict = if decision.is_shown { "shown" } else { "hidden" };
    match &decision.reason {
        Reason::OwnRule(topic) => format!("{verdict}: own rule {topic}"),
        Reason::GroupRule { group, topic } => {
            format!("{verdict}: rule {topic} of group {group}")
        }
        Reason::Default => format!("{verdict}: default"),
        Reason::PrivateByDefault => format!("{verdict}: private data without a rule"),
    }
}

/// Instruments under one topic.
#[derive(Default)]
struct Count {
    instruments: usize,
    shown: usize,
}

impl Count {
    fn add(&mut self, is_shown: bool) {
        self.instruments = self.instruments.saturating_add(1);
        self.shown = self.shown.saturating_add(usize::from(is_shown));
    }
}

/// The topics one part below `under`, which is empty or ends in a dot: those of `paths` and
/// those that any rule of the file names.
///
/// `instruments` counts the paths under a topic and `shown` how many of them `who` sees, so a
/// parent is shown as a whole if the two are equal. `reason` is about the topic itself: what
/// holds below it where no more specific rule does.
pub(crate) fn level(
    file: &AccessFile,
    who: &Who,
    paths: &[String],
    under: &str,
) -> Result<Vec<Value>, LevelError> {
    let view = view_of(file, who)?;
    let is_shown = |path: &str| view.as_ref().is_some_and(|view| view.shows(path));
    let mut children: BTreeMap<String, Count> = BTreeMap::new();
    for path in paths {
        if let Some(child) = child_of(&canonical(path), under) {
            children.entry(child).or_default().add(is_shown(path));
        }
    }
    for topic in rule_topics(file) {
        let topic = topic.to_string();
        if let Some(child) = child_of(&topic, under) {
            children.entry(child).or_default();
        }
    }
    let (show, hide) = own_lists(file, who);
    let entries = children.into_iter().map(|(topic, mut count)| {
        // A rule such as `A.B.C-*` names no part of a path; its paths are listed beside it.
        if topic.ends_with('*') && !topic.ends_with(".*") {
            count = count_covered(&topic, paths, is_shown);
        }
        let reason = view.as_ref().map_or_else(
            || "hidden: unknown tokens are refused".to_string(),
            |view| describe(&view.explain(&topic)),
        );
        let name = topic.strip_prefix(under).unwrap_or(&topic);
        json!({
            "topic": topic,
            "name": name.strip_suffix(".*").unwrap_or(name),
            "instruments": count.instruments,
            "shown": count.shown,
            "setting": setting(&topic, show, hide),
            "reason": reason,
        })
    });
    Ok(entries.collect())
}

fn count_covered(topic: &str, paths: &[String], is_shown: impl Fn(&str) -> bool) -> Count {
    let mut count = Count::default();
    let Ok(topic) = topic.parse::<Topic>() else {
        return count;
    };
    for path in paths.iter().filter(|path| topic.covers(&canonical(path))) {
        count.add(is_shown(path));
    }
    count
}

/// The topic one part below `under` that `text`, a path or a topic, lies in.
fn child_of(text: &str, under: &str) -> Option<String> {
    let rest = text.strip_prefix(under)?;
    if rest.is_empty() || rest == "*" {
        return None;
    }
    Some(match rest.split_once('.') {
        Some((part, _)) => format!("{under}{part}.*"),
        None => text.to_string(),
    })
}

/// The name that rules use: `MOEX.ROPD.X` follows the rules of `MOEX.ROPT.X`.
fn canonical(path: &str) -> Cow<'_, str> {
    path.strip_prefix("MOEX.ROPD.").map_or_else(
        || Cow::Borrowed(path),
        |symbol| Cow::Owned(format!("MOEX.ROPT.{symbol}")),
    )
}

fn setting(topic: &str, show: &[Topic], hide: &[Topic]) -> &'static str {
    let Ok(topic) = topic.parse::<Topic>() else {
        return "inherit";
    };
    if show.contains(&topic) {
        "show"
    } else if hide.contains(&topic) {
        "hide"
    } else {
        "inherit"
    }
}

/// The rules that `who` has of its own.
fn own_lists<'a>(file: &'a AccessFile, who: &Who) -> (&'a [Topic], &'a [Topic]) {
    let found = match who {
        Who::User(name) => file
            .users
            .iter()
            .find(|user| user.name.eq_ignore_ascii_case(name))
            .map(|user| (&user.show, &user.hide)),
        Who::Group(name) => find_group(file, name).map(|group| (&group.show, &group.hide)),
        Who::Anonymous => file
            .anonymous
            .as_ref()
            .map(|rules| (&rules.show, &rules.hide)),
    };
    found.map_or((&[], &[]), |(show, hide)| (show, hide))
}

fn rule_topics(file: &AccessFile) -> impl Iterator<Item = &Topic> {
    let anonymous = file
        .anonymous
        .iter()
        .flat_map(|r| r.show.iter().chain(&r.hide));
    let groups = file
        .groups
        .iter()
        .flat_map(|g| g.show.iter().chain(&g.hide));
    let users = file.users.iter().flat_map(|u| u.show.iter().chain(&u.hide));
    anonymous.chain(groups).chain(users)
}

fn find_group<'a>(file: &'a AccessFile, name: &str) -> Option<&'a Group> {
    file.groups
        .iter()
        .find(|group| group.name.eq_ignore_ascii_case(name))
}

/// What `who` sees; `None` for `anonymous` where unknown tokens are refused.
fn view_of(file: &AccessFile, who: &Who) -> Result<Option<Arc<View>>, LevelError> {
    match who {
        Who::User(name) => {
            let identity = AccessPolicy::from_file(file)?.user(name);
            Ok(Some(identity.ok_or(LevelError::UnknownUser)?.view))
        }
        Who::Group(name) => {
            let group = find_group(file, name).ok_or(LevelError::UnknownGroup)?;
            member_view(file, group).map(Some)
        }
        Who::Anonymous => {
            let identity = AccessPolicy::from_file(file)?.login(&TokenHash::of(""));
            Ok(identity.map(|identity| identity.view))
        }
    }
}

/// The view of a user who is only in `group`.
fn member_view(file: &AccessFile, group: &Group) -> Result<Arc<View>, LevelError> {
    const MEMBER: &str = "member";
    let alone = AccessFile {
        version: file.version,
        default: file.default,
        anonymous: None,
        admins: Vec::new(),
        groups: vec![group.clone()],
        users: vec![User {
            name: MEMBER.to_string(),
            groups: vec![group.name.clone()],
            ..User::default()
        }],
    };
    let identity = AccessPolicy::from_file(&alone)?.user(MEMBER);
    Ok(identity.ok_or(LevelError::UnknownUser)?.view)
}
