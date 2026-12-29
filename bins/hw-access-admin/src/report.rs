//! What `show` and `explain` print: plain text for people, without tokens or hashes.

use std::io::Write;

use anyhow::{bail, Context, Result};
use hw_access::{AccessFile, AccessPolicy, Group, Identity, Reason, Topic, User, Visibility};

fn word(visibility: Visibility) -> &'static str {
    match visibility {
        Visibility::Show => "show",
        Visibility::Hide => "hide",
    }
}

fn yes_or_no(is_so: bool) -> &'static str {
    if is_so {
        "yes"
    } else {
        "no"
    }
}

fn find_user<'a>(file: &'a AccessFile, name: &str) -> Result<&'a User> {
    file.users
        .iter()
        .find(|user| user.name.eq_ignore_ascii_case(name))
        .with_context(|| format!("there is no user {name:?}"))
}

fn identity(file: &AccessFile, user: &User) -> Result<Identity> {
    AccessPolicy::from_file(file)?
        .user(&user.name)
        .with_context(|| format!("there is no user {:?}", user.name))
}

/// The groups of a user, as the file writes them.
fn groups_of<'a>(file: &'a AccessFile, user: &'a User) -> impl Iterator<Item = &'a Group> {
    file.groups.iter().filter(|group| {
        user.groups
            .iter()
            .any(|name| name.eq_ignore_ascii_case(&group.name))
    })
}

fn write_rules(out: &mut impl Write, show: &[Topic], hide: &[Topic]) -> Result<()> {
    for topic in show {
        writeln!(out, "    show {topic}")?;
    }
    for topic in hide {
        writeln!(out, "    hide {topic}")?;
    }
    Ok(())
}

pub(crate) fn show_all(file: &AccessFile, out: &mut impl Write) -> Result<()> {
    writeln!(out, "default: {}", word(file.default))?;
    match &file.anonymous {
        Some(rules) => {
            writeln!(out, "anonymous: allowed")?;
            write_rules(out, &rules.show, &rules.hide)?;
        }
        None => writeln!(out, "anonymous: refused")?,
    }
    writeln!(out, "admins:")?;
    for admin in &file.admins {
        let tokens = admin.token_sha256.len();
        writeln!(out, "  {} (tokens: {tokens})", admin.name)?;
    }
    writeln!(out, "groups:")?;
    for group in &file.groups {
        show_group(file, group, out)?;
    }
    writeln!(out, "users:")?;
    for user in &file.users {
        show_entry(file, user, out)?;
    }
    Ok(())
}

fn show_group(file: &AccessFile, group: &Group, out: &mut impl Write) -> Result<()> {
    let members: Vec<&str> = file
        .users
        .iter()
        .filter(|user| {
            user.groups
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&group.name))
        })
        .map(|user| user.name.as_str())
        .collect();
    writeln!(out, "  {} (members: {})", group.name, members.join(", "))?;
    write_rules(out, &group.show, &group.hide)
}

fn show_entry(file: &AccessFile, user: &User, out: &mut impl Write) -> Result<()> {
    let groups: Vec<&str> = groups_of(file, user)
        .map(|group| group.name.as_str())
        .collect();
    writeln!(out, "  {}", user.name)?;
    writeln!(out, "    groups: {}", groups.join(", "))?;
    write_rules(out, &user.show, &user.hide)?;
    writeln!(
        out,
        "    tokens: {}, contribute: {}, disabled: {}",
        user.token_sha256.len(),
        yes_or_no(user.contribute),
        yes_or_no(user.disabled)
    )?;
    Ok(())
}

pub(crate) fn show_user(file: &AccessFile, name: &str, out: &mut impl Write) -> Result<()> {
    let user = find_user(file, name)?;
    writeln!(
        out,
        "{}, rules in the order in which they are tried:",
        user.name
    )?;
    for rule in identity(file, user)?.view.rules() {
        let source = rule
            .group()
            .map_or_else(|| "own".to_string(), |group| format!("group {group}"));
        let is_star = rule.topic().to_string() == "*" && rule.visibility() == Visibility::Show;
        let note = if is_star { ", market data only" } else { "" };
        let (visibility, topic) = (word(rule.visibility()), rule.topic());
        writeln!(out, "  {visibility} {topic} ({source}{note})")?;
    }
    writeln!(out, "  {} other market data (default)", word(file.default))?;
    writeln!(out, "  hide other private data (always)")?;
    if user.disabled {
        writeln!(out, "{} is disabled: every login is refused", user.name)?;
    }
    Ok(())
}

pub(crate) fn explain(
    file: &AccessFile,
    name: &str,
    path: &str,
    out: &mut impl Write,
) -> Result<()> {
    let user = find_user(file, name)?;
    if path.ends_with('*') {
        bail!("explain takes a whole path, not a parent topic");
    }
    let path = path.parse::<Topic>()?.to_string();
    let decision = identity(file, user)?.view.explain(&path);
    let seen = if decision.is_shown { "shown" } else { "hidden" };
    let reason = match decision.reason {
        Reason::OwnRule(topic) => format!("the user's own rule for {topic}"),
        Reason::GroupRule { group, topic } => format!("the rule of group {group} for {topic}"),
        Reason::Default => format!(
            "no rule names it, and the default is {}",
            word(file.default)
        ),
        Reason::PrivateByDefault => "no rule names it, and it is private data".to_string(),
    };
    writeln!(out, "{path}: {seen} for {}, because: {reason}", user.name)?;
    if user.disabled {
        writeln!(out, "{} is disabled: every login is refused", user.name)?;
    }
    Ok(())
}
