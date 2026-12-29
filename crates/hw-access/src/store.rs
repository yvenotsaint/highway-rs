//! Safe changes of the access file on disk, and the audit log beside it.

use std::ffi::OsString;
use std::fmt;
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use thiserror::Error;
use time::OffsetDateTime;

use crate::edit::{Edit, EditError};
use crate::error::{AccessError, MAX_FILE_BYTES};
use crate::file::{AccessFile, Visibility};
use crate::policy::AccessPolicy;
use crate::sha256::sha256_hex;
use crate::topic::shown;

/// The first line of every file that is written here.
const HEADER: &str = "# Who sees which topics in highway-rs. Comments are lost when a program \
                      changes this file.\n";
const ACTOR_LENGTH: usize = 80;
const TOKEN_BYTES: usize = 32;

/// Which text of the file something is about: its SHA-256.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revision(String);

impl Revision {
    fn of(text: &str) -> Self {
        Self(sha256_hex(text.as_bytes()))
    }
}

impl From<String> for Revision {
    fn from(digits: String) -> Self {
        Self(digits)
    }
}

impl fmt::Display for Revision {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Why the file was not read or changed. No variant carries contents of the file.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StoreError {
    /// Another writer holds the lock.
    #[error(
        "another program is writing the access file; if none is, delete {}",
        lock.display()
    )]
    Busy {
        /// The file that is the lock.
        lock: PathBuf,
    },
    /// The file is not the one that the caller read.
    #[error("the access file was changed in the meantime")]
    Conflict,
    /// The system refused something.
    #[error("cannot {operation} the access file or its log: {kind}")]
    Io {
        /// What was tried.
        operation: &'static str,
        /// What the system said.
        kind: io::ErrorKind,
    },
    /// The file is faulty, or would be after the edit.
    #[error(transparent)]
    Faulty(#[from] AccessError),
    /// The edit does not fit the file.
    #[error(transparent)]
    Edit(#[from] EditError),
    /// The rules cannot be written as TOML.
    #[error("the access file cannot be written as TOML")]
    Encode,
    /// The new file would have another owner or group, and its readers could lose it.
    #[error(
        "cannot keep the {what} of the access file ({kind}), so programs could lose access; \
         nothing was changed"
    )]
    Ownership {
        /// The owner or the group.
        what: &'static str,
        /// What the system said.
        kind: io::ErrorKind,
    },
    /// The system gave no random bytes.
    #[error("the system has no random bytes for a token")]
    NoRandom,
    /// A half-written file stayed behind.
    #[error("{failure}; also delete {}, which could not be removed: {kind}", path.display())]
    LeftBehind {
        /// The file.
        path: PathBuf,
        /// Why it was not removed.
        kind: io::ErrorKind,
        /// What went wrong first.
        failure: Box<StoreError>,
    },
    /// The audit log has the change, but not that it failed.
    #[error("{failure}; the audit log does not say that the change failed: {log}")]
    NotRecorded {
        /// Why the change failed.
        failure: Box<StoreError>,
        /// Why the log was not written.
        log: Box<StoreError>,
    },
}

/// One access file on disk.
#[derive(Debug, Clone)]
pub struct Store {
    path: PathBuf,
}

/// Who asks for which edit.
#[derive(Clone, Copy)]
struct Request<'a> {
    actor: &'a str,
    edit: &'a Edit,
}

impl Store {
    /// The file at `path`. Its audit log is `<path>.audit.log`.
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    /// Write a new file without users, readable by its owner only.
    ///
    /// # Errors
    /// [`StoreError::Io`] if there is a file already, or it cannot be written.
    pub fn create(&self, default: Visibility) -> Result<(), StoreError> {
        let text = render(&AccessFile {
            version: 1,
            default,
            anonymous: None,
            admins: Vec::new(),
            groups: Vec::new(),
            users: Vec::new(),
        })?;
        let mut file = owner_only(OpenOptions::new().write(true).create_new(true))
            .open(&self.path)
            .map_err(failed("create"))?;
        write_synced(&mut file, &text).map_err(|failure| remove_after(&self.path, failure))
    }

    /// The file and the revision of its text.
    ///
    /// # Errors
    /// [`StoreError::Io`] if it cannot be read, [`StoreError::Faulty`] if it cannot be used.
    pub fn read(&self) -> Result<(AccessFile, Revision), StoreError> {
        let text = read_text(&self.path)?;
        let file = parse(&text)?;
        AccessPolicy::from_file(&file)?;
        Ok((file, Revision::of(&text)))
    }

    /// Apply one edit, and write one line to the audit log. A reader sees the old file or the
    /// new one, never a part. With `expected`, the file must still have that revision.
    ///
    /// # Errors
    /// Everything in [`StoreError`]; the file is unchanged then.
    pub fn edit(
        &self,
        actor: &str,
        expected: Option<&Revision>,
        edit: &Edit,
    ) -> Result<Revision, StoreError> {
        // The target of a link, so that the link stays.
        let target = fs::canonicalize(&self.path).map_err(failed("find"))?;
        let lock = with_suffix(&target, ".new");
        let mut staged = owner_only(OpenOptions::new().write(true).create_new(true))
            .open(&lock)
            .map_err(|error| {
                if error.kind() == io::ErrorKind::AlreadyExists {
                    StoreError::Busy { lock: lock.clone() }
                } else {
                    failed("lock")(error)
                }
            })?;
        // Only here is the lock ours, so only from here may it be removed.
        changed_text(&target, expected, edit)
            .and_then(|text| {
                let request = Request { actor, edit };
                self.commit(request, &target, (&lock, &mut staged), &text)
            })
            .map_err(|failure| remove_after(&lock, failure))
    }

    /// Take over who may read the file, record the change, then put the new text in place.
    fn commit(
        &self,
        request: Request<'_>,
        target: &Path,
        (lock, staged): (&Path, &mut File),
        text: &str,
    ) -> Result<Revision, StoreError> {
        let old = fs::metadata(target).map_err(failed("inspect"))?;
        keep_access(staged, &old)?;
        self.record(request, "", &old)?;
        let published = write_synced(staged, text)
            .and_then(|()| fs::rename(lock, target).map_err(failed("replace")));
        match published {
            Ok(()) => Ok(Revision::of(text)),
            Err(failure) => Err(match self.record(request, "failed: ", &old) {
                Ok(()) => failure,
                Err(log) => StoreError::NotRecorded {
                    failure: Box::new(failure),
                    log: Box::new(log),
                },
            }),
        }
    }

    /// The log belongs to the owner of the access file, who writes it too.
    fn record(
        &self,
        request: Request<'_>,
        outcome: &str,
        access_file: &Metadata,
    ) -> Result<(), StoreError> {
        let line = format!(
            "{} {} {outcome}{}\n",
            utc_now(),
            clean_actor(request.actor),
            request.edit
        );
        let mut log = owner_only(OpenOptions::new().append(true).create(true))
            .open(with_suffix(&self.path, ".audit.log"))
            .map_err(failed("open the audit log of"))?;
        keep_owner(&log, access_file)?;
        log.write_all(line.as_bytes())
            .and_then(|()| log.sync_data())
            .map_err(failed("write the audit log of"))
    }
}

/// A new token: 32 random bytes as hexadecimal digits.
///
/// # Errors
/// [`StoreError::NoRandom`] if the system gives no random bytes.
pub fn new_token() -> Result<String, StoreError> {
    let mut bytes = [0u8; TOKEN_BYTES];
    getrandom::fill(&mut bytes).map_err(|_| StoreError::NoRandom)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn failed(operation: &'static str) -> impl Fn(io::Error) -> StoreError {
    move |error| StoreError::Io {
        operation,
        kind: error.kind(),
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    PathBuf::from(name)
}

fn remove_after(path: &Path, failure: StoreError) -> StoreError {
    match fs::remove_file(path) {
        Ok(()) => failure,
        Err(error) => StoreError::LeftBehind {
            path: path.to_path_buf(),
            kind: error.kind(),
            failure: Box::new(failure),
        },
    }
}

fn read_text(path: &Path) -> Result<String, StoreError> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(failed("open"))?
        // One byte more than allowed tells a file that is too large from one that just fits.
        .take(MAX_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(failed("read"))?;
    check_size(bytes.len())?;
    String::from_utf8(bytes).map_err(|_| AccessError::NotUtf8.into())
}

fn check_size(length: usize) -> Result<(), StoreError> {
    if u64::try_from(length).map_or(true, |length| length > MAX_FILE_BYTES) {
        return Err(AccessError::TooLarge.into());
    }
    Ok(())
}

fn parse(text: &str) -> Result<AccessFile, StoreError> {
    toml::from_str(text).map_err(|error| AccessError::from_toml(text, &error).into())
}

fn render(file: &AccessFile) -> Result<String, StoreError> {
    let body = toml::to_string(file).map_err(|_| StoreError::Encode)?;
    Ok(format!("{HEADER}{body}"))
}

/// The text of the file after the edit, checked as the programs will check it.
fn changed_text(
    target: &Path,
    expected: Option<&Revision>,
    edit: &Edit,
) -> Result<String, StoreError> {
    let old = read_text(target)?;
    if expected.is_some_and(|revision| *revision != Revision::of(&old)) {
        return Err(StoreError::Conflict);
    }
    let mut file = parse(&old)?;
    edit.apply(&mut file)?;
    let text = render(&file)?;
    check_size(text.len())?;
    AccessPolicy::from_text(&text)?;
    Ok(text)
}

fn write_synced(file: &mut File, text: &str) -> Result<(), StoreError> {
    file.write_all(text.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(failed("write"))
}

#[cfg(unix)]
fn owner_only(options: &mut OpenOptions) -> &mut OpenOptions {
    use std::os::unix::fs::OpenOptionsExt;
    options.mode(0o600)
}

#[cfg(not(unix))]
fn owner_only(options: &mut OpenOptions) -> &mut OpenOptions {
    options
}

/// Give the new file the owner, group and mode of the old one, so that its readers stay.
#[cfg(unix)]
fn keep_access(new: &File, old: &Metadata) -> Result<(), StoreError> {
    use std::os::unix::fs::{fchown, MetadataExt};
    keep_owner(new, old)?;
    let current = new.metadata().map_err(failed("inspect"))?;
    if current.gid() != old.gid() {
        fchown(new, None, Some(old.gid())).or_else(|error| {
            // Where the group may not read, another group takes nothing from anybody.
            if old.mode() & 0o040 == 0 {
                Ok(())
            } else {
                Err(StoreError::Ownership {
                    what: "group",
                    kind: error.kind(),
                })
            }
        })?;
    }
    new.set_permissions(old.permissions())
        .map_err(failed("set the mode of"))
}

/// Only `root` can give a file away, so anybody else must be the owner.
#[cfg(unix)]
fn keep_owner(new: &File, old: &Metadata) -> Result<(), StoreError> {
    use std::os::unix::fs::{fchown, MetadataExt};
    let current = new.metadata().map_err(failed("inspect"))?;
    if current.uid() == old.uid() {
        return Ok(());
    }
    fchown(new, Some(old.uid()), None).map_err(|error| StoreError::Ownership {
        what: "owner",
        kind: error.kind(),
    })
}

#[cfg(not(unix))]
fn keep_owner(_new: &File, _old: &Metadata) -> Result<(), StoreError> {
    Ok(())
}

#[cfg(not(unix))]
fn keep_access(new: &File, old: &Metadata) -> Result<(), StoreError> {
    new.set_permissions(old.permissions())
        .map_err(failed("set the mode of"))
}

fn utc_now() -> String {
    let now = OffsetDateTime::now_utc();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    )
}

/// An actor as the log may have it: one short word without a token or hash.
fn clean_actor(actor: &str) -> String {
    shown(actor)
        .chars()
        .take(ACTOR_LENGTH)
        .map(|character| {
            if character.is_ascii_alphanumeric() || "_.-:".contains(character) {
                character
            } else {
                '?'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // A rename onto a directory fails after the line is in the log.
    #[test]
    fn a_failed_rename_is_recorded_after_the_change() {
        let directory = std::env::temp_dir().join(format!("hw-store-{}", std::process::id()));
        let target = directory.join("access.toml");
        fs::create_dir_all(target.join("inside")).expect("directories");
        let store = Store::new(target.clone());
        let lock = with_suffix(&target, ".new");
        let mut staged = File::create(&lock).expect("lock");
        let edit = Edit::AddUser {
            name: "alice".to_string(),
        };
        let request = Request {
            actor: "cli:ann lee\n",
            edit: &edit,
        };

        let result = store.commit(request, &target, (&lock, &mut staged), "text");

        assert!(
            matches!(
                result,
                Err(StoreError::Io {
                    operation: "replace",
                    ..
                })
            ),
            "{result:?}"
        );
        let log = fs::read_to_string(with_suffix(&target, ".audit.log")).expect("log");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(lines[0].ends_with("Z cli:ann?lee? add_user user=alice"));
        assert!(lines[1].ends_with("Z cli:ann?lee? failed: add_user user=alice"));
        fs::remove_dir_all(&directory).expect("remove");
    }

    #[test]
    fn an_actor_is_short_and_never_a_hash() {
        assert_eq!(clean_actor(&"a".repeat(31)), "a".repeat(31));
        assert_eq!(clean_actor(&"z".repeat(200)).len(), ACTOR_LENGTH);
        assert_eq!(clean_actor(&"ab".repeat(32)), "?hidden?");
    }
}
