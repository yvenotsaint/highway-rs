#![forbid(unsafe_code)]

//! `hw-access-admin`: read and change the access file of Highway.

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

mod args;
mod report;

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_access::{new_token, sha256_hex, Edit, Store};

use crate::args::{AdminCommand, Arguments, Command, GroupCommand, MemberCommand, UserCommand};

fn main() -> Result<()> {
    let arguments = Arguments::parse();
    let store = Store::new(arguments.file);
    run(&store, arguments.command, &mut io::stdout().lock())
}

fn run(store: &Store, command: Command, out: &mut impl Write) -> Result<()> {
    match command {
        Command::Init { default } => {
            store.create(default.into())?;
            writeln!(out, "created the access file")?;
        }
        Command::Check => {
            store.read()?;
            writeln!(out, "OK")?;
        }
        Command::Show { user: None } => report::show_all(&store.read()?.0, out)?,
        Command::Show { user: Some(user) } => report::show_user(&store.read()?.0, &user, out)?,
        Command::Explain { user, path } => report::explain(&store.read()?.0, &user, &path, out)?,
        Command::Set {
            who,
            topic,
            visibility,
        } => {
            let edit = Edit::SetTopic {
                who,
                topic,
                visibility: visibility.into(),
            };
            apply(store, &edit, out)?;
        }
        Command::Group(command) => apply(store, &group_edit(command), out)?,
        Command::Member(command) => apply(store, &member_edit(command), out)?,
        Command::User(command) => run_user(store, command, out)?,
        Command::Admin(command) => run_admin(store, command, out)?,
        Command::Default { default } => {
            let default = default.into();
            apply(store, &Edit::SetDefault { default }, out)?;
        }
        Command::Anonymous { switch } => {
            let allowed = switch.is_on();
            apply(store, &Edit::SetAnonymous { allowed }, out)?;
        }
    }
    Ok(())
}

fn group_edit(command: GroupCommand) -> Edit {
    match command {
        GroupCommand::Add { name } => Edit::AddGroup { name },
        GroupCommand::Remove { name } => Edit::RemoveGroup { name },
    }
}

fn member_edit(command: MemberCommand) -> Edit {
    let (group, user, member) = match command {
        MemberCommand::Add { group, user } => (group, user, true),
        MemberCommand::Remove { group, user } => (group, user, false),
    };
    Edit::SetMember {
        group,
        user,
        member,
    }
}

fn run_user(store: &Store, command: UserCommand, out: &mut impl Write) -> Result<()> {
    let edit = match command {
        UserCommand::Add { name } => Edit::AddUser { name },
        UserCommand::Remove { name } => Edit::RemoveUser { name },
        UserCommand::Enable { name } => Edit::SetDisabled {
            user: name,
            disabled: false,
        },
        UserCommand::Disable { name } => Edit::SetDisabled {
            user: name,
            disabled: true,
        },
        UserCommand::Contribute { name, switch } => Edit::SetContribute {
            user: name,
            contribute: switch.is_on(),
        },
        UserCommand::Token {
            name,
            out: file,
            keep_old,
        } => {
            return apply_with_token(store, &file, out, |hash| Edit::SetTokens {
                user: name,
                token_sha256: vec![hash],
                keep_old,
            })
        }
    };
    apply(store, &edit, out)
}

fn run_admin(store: &Store, command: AdminCommand, out: &mut impl Write) -> Result<()> {
    match command {
        AdminCommand::Add { name, out: file } => {
            apply_with_token(store, &file, out, |hash| Edit::AddAdmin {
                name,
                token_sha256: vec![hash],
            })
        }
        AdminCommand::Remove { name } => apply(store, &Edit::RemoveAdmin { name }, out),
    }
}

/// Who the audit log names.
fn actor() -> String {
    let name = ["USER", "LOGNAME"]
        .iter()
        .filter_map(|variable| std::env::var(variable).ok())
        .find(|name| !name.is_empty());
    format!("cli:{}", name.as_deref().unwrap_or("unknown"))
}

fn apply(store: &Store, edit: &Edit, out: &mut impl Write) -> Result<()> {
    store.edit(&actor(), None, edit)?;
    writeln!(out, "done: {edit}")?;
    Ok(())
}

/// Make a token, write it to `file`, then give its hash to the edit. The token file goes first,
/// so that no hash is ever in the access file without its token being kept.
fn apply_with_token(
    store: &Store,
    file: &Path,
    out: &mut impl Write,
    edit: impl FnOnce(String) -> Edit,
) -> Result<()> {
    let token = new_token()?;
    write_token(file, &token)?;
    let edit = edit(sha256_hex(token.as_bytes()));
    if let Err(error) = store.edit(&actor(), None, &edit) {
        remove_token(file).context(error.to_string())?;
        return Err(error.into());
    }
    writeln!(out, "done: {edit}; the token is in {}", file.display())?;
    Ok(())
}

/// A new file that only its owner reads. It never replaces one.
fn write_token(path: &Path, token: &str) -> Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .with_context(|| format!("cannot create the token file {}", path.display()))?;
    let written = writeln!(file, "{token}").and_then(|()| file.sync_all());
    if let Err(error) = written {
        remove_token(path).context(error.to_string())?;
        bail!(
            "cannot write the token file {}: {}",
            path.display(),
            error.kind()
        );
    }
    Ok(())
}

fn remove_token(path: &Path) -> Result<()> {
    fs::remove_file(path).with_context(|| {
        format!(
            "delete the token file {}, which could not be removed",
            path.display()
        )
    })
}
