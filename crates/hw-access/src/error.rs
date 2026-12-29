//! Why an access file is refused. No error carries a token or a hash.

use std::fmt;
use std::io;

use thiserror::Error;

use crate::topic::Topic;

/// The longest unknown field name that an error repeats; a hash is longer.
const FIELD_NAME_LENGTH: usize = 32;
/// The largest file that is read.
pub(crate) const MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;
/// The most topics in one `show` or `hide` list.
pub(crate) const MAX_TOPICS: usize = 1_000;

/// The part of the file that an error is about. A name that looks like a token hash is not kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subject {
    /// `[anonymous]`.
    Anonymous,
    /// An `[[admin]]`.
    Admin(String),
    /// A `[[group]]`.
    Group(String),
    /// A `[[user]]`.
    User(String),
}

impl fmt::Display for Subject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (kind, name) = match self {
            Self::Anonymous => return formatter.write_str("[anonymous]"),
            Self::Admin(name) => ("admin", name),
            Self::Group(name) => ("group", name),
            Self::User(name) => ("user", name),
        };
        write!(formatter, "{kind} {name:?}")
    }
}

/// What the TOML reader objected to, without any value from the file.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ParseProblem {
    /// A field that the format does not have, such as a typo.
    #[error("unknown field `{0}`")]
    UnknownField(String),
    /// A required field is not there.
    #[error("missing field `{0}`")]
    MissingField(String),
    /// Something else where `show` or `hide` belongs.
    #[error("a value that is neither \"show\" nor \"hide\"")]
    NotShowOrHide,
    /// A topic that is not valid. The message of [`crate::TopicError`].
    #[error("{0}")]
    Topic(String),
    /// Anything else. The reader's own words may repeat a line with a hash, so they are left out.
    #[error("not valid TOML for an access file")]
    Other,
}

impl ParseProblem {
    fn from_message(message: &str) -> Self {
        // The name between the first pair of backticks, if it can only be a field name.
        let named = |start: &str| {
            let name = message.strip_prefix(start)?.split('`').next()?;
            let is_plain = name.len() <= FIELD_NAME_LENGTH
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
            is_plain.then(|| name.to_string())
        };
        if let Some(name) = named("unknown field `") {
            Self::UnknownField(name)
        } else if let Some(name) = named("missing field `") {
            Self::MissingField(name)
        } else if message.starts_with("unknown variant `")
            && message.ends_with("expected `show` or `hide`")
        {
            Self::NotShowOrHide
        } else if message.starts_with("topic `") {
            Self::Topic(message.to_string())
        } else {
            Self::Other
        }
    }
}

fn at_line(line: Option<usize>) -> String {
    line.map(|number| format!("line {number}: "))
        .unwrap_or_default()
}

/// Why an access file cannot be used.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AccessError {
    /// The file cannot be read.
    #[error("the access file cannot be read: {kind}")]
    Read {
        /// What the system said.
        kind: io::ErrorKind,
    },
    /// The file is larger than any access file should be.
    #[error("the access file is larger than {MAX_FILE_BYTES} bytes")]
    TooLarge,
    /// The file is not text.
    #[error("the access file is not UTF-8")]
    NotUtf8,
    /// The file is not TOML, or not of this format.
    #[error("{}{problem}", at_line(*line))]
    Syntax {
        /// Where in the file, if known.
        line: Option<usize>,
        /// What is wrong there.
        problem: ParseProblem,
    },
    /// A format that this program does not know.
    #[error("unknown version {version}, only 1 is known")]
    UnknownVersion {
        /// The version in the file.
        version: u32,
    },
    /// A name that is empty, too long or has other characters than `A-Z a-z 0-9 _ . -`.
    #[error("{subject}: a name has 1 to 64 characters out of A-Z a-z 0-9 _ . -")]
    InvalidName {
        /// Who has the name.
        subject: Subject,
    },
    /// Two admins, groups or users with one name, ignoring case.
    #[error("{subject} is there twice; upper and lower case are the same")]
    DuplicateName {
        /// The second of the two.
        subject: Subject,
    },
    /// A user is in a group that the file does not have.
    #[error("{subject} is in the group {group:?}, which does not exist")]
    UnknownGroup {
        /// Who names the group.
        subject: Subject,
        /// The group that is named.
        group: String,
    },
    /// One topic in both `show` and `hide`.
    #[error("{subject} has `{topic}` in both show and hide")]
    ShowAndHide {
        /// Whose lists.
        subject: Subject,
        /// The topic in both.
        topic: Topic,
    },
    /// A list is too long.
    #[error("{subject} has {count} topics in one list, more than {MAX_TOPICS}")]
    TooManyTopics {
        /// Whose list.
        subject: Subject,
        /// How many topics it has.
        count: usize,
    },
    /// The hash is empty, or it is the hash of an empty token.
    #[error("{subject} has an empty token hash, so a login without a token would match")]
    EmptyHash {
        /// Who has the hash.
        subject: Subject,
    },
    /// The hash is not 64 hexadecimal digits.
    #[error("{subject} has a token_sha256 that is not 64 hexadecimal digits")]
    MalformedHash {
        /// Who has the hash.
        subject: Subject,
    },
    /// One hash in two places.
    #[error("{first} and {second} have the same token_sha256")]
    DuplicateHash {
        /// Who had it first.
        first: Subject,
        /// Who has it again.
        second: Subject,
    },
}

impl AccessError {
    /// An error of the TOML reader as one that is safe to log.
    pub(crate) fn from_toml(text: &str, error: &toml::de::Error) -> Self {
        let line = error
            .span()
            .and_then(|span| text.as_bytes().get(..span.start))
            .map(|before| {
                let breaks = before.iter().filter(|&&byte| byte == b'\n').count();
                breaks.saturating_add(1)
            });
        Self::Syntax {
            line,
            problem: ParseProblem::from_message(error.message()),
        }
    }
}
