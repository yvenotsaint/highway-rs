//! The commands as they are typed.

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use hw_access::{Setting, Topic, Visibility, Who};

/// Read and change the access file of Highway.
#[derive(Parser)]
#[command(name = "hw-access-admin", version)]
pub(crate) struct Arguments {
    /// The access file.
    #[arg(long)]
    pub(crate) file: PathBuf,
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Write a new file without users.
    Init {
        #[arg(long)]
        default: DefaultWord,
    },
    /// Check the file.
    Check,
    /// The whole file, or what one user sees.
    Show { user: Option<String> },
    /// Why a user sees a path or does not.
    Explain { user: String, path: String },
    /// Set the rule for a topic: WHO is user:NAME, group:NAME or anonymous.
    Set {
        #[arg(value_parser = parse_who)]
        who: Who,
        topic: Topic,
        visibility: SettingWord,
    },
    /// Add or remove a group.
    #[command(subcommand)]
    Group(GroupCommand),
    /// Put a user into a group or take them out.
    #[command(subcommand)]
    Member(MemberCommand),
    /// Add, remove and change users.
    #[command(subcommand)]
    User(UserCommand),
    /// Add or remove an admin.
    #[command(subcommand)]
    Admin(AdminCommand),
    /// What holds for market data that no rule mentions.
    Default { default: DefaultWord },
    /// Let unknown tokens in, with the rules of `anonymous`.
    Anonymous { switch: Switch },
}

#[derive(Subcommand)]
pub(crate) enum GroupCommand {
    Add { name: String },
    Remove { name: String },
}

#[derive(Subcommand)]
pub(crate) enum MemberCommand {
    Add { group: String, user: String },
    Remove { group: String, user: String },
}

#[derive(Subcommand)]
pub(crate) enum UserCommand {
    Add {
        name: String,
    },
    Remove {
        name: String,
    },
    Enable {
        name: String,
    },
    Disable {
        name: String,
    },
    /// Whether the user may write contributed values.
    Contribute {
        name: String,
        switch: Switch,
    },
    /// Make a new token and write it to a new file.
    Token {
        name: String,
        #[arg(long)]
        out: PathBuf,
        /// The tokens that the user has stay valid.
        #[arg(long)]
        keep_old: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum AdminCommand {
    /// Add an admin and write their token to a new file.
    Add {
        name: String,
        #[arg(long)]
        out: PathBuf,
    },
    Remove {
        name: String,
    },
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum DefaultWord {
    Show,
    Hide,
}

impl From<DefaultWord> for Visibility {
    fn from(word: DefaultWord) -> Self {
        match word {
            DefaultWord::Show => Self::Show,
            DefaultWord::Hide => Self::Hide,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum SettingWord {
    Show,
    Hide,
    Inherit,
}

impl From<SettingWord> for Setting {
    fn from(word: SettingWord) -> Self {
        match word {
            SettingWord::Show => Self::Show,
            SettingWord::Hide => Self::Hide,
            SettingWord::Inherit => Self::Inherit,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum Switch {
    On,
    Off,
}

impl Switch {
    pub(crate) fn is_on(self) -> bool {
        match self {
            Self::On => true,
            Self::Off => false,
        }
    }
}

fn parse_who(text: &str) -> Result<Who, String> {
    match text.split_once(':') {
        Some(("user", name)) => Ok(Who::User(name.to_string())),
        Some(("group", name)) => Ok(Who::Group(name.to_string())),
        None if text == "anonymous" => Ok(Who::Anonymous),
        _ => Err("write user:NAME, group:NAME or anonymous".to_string()),
    }
}
