//! Notice changes of the access file, without stopping on a faulty or half-written one.

use std::fmt;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::error::{AccessError, MAX_FILE_BYTES};
use crate::permissions::{exposure_of_access_file, Exposure};
use crate::policy::AccessPolicy;
use crate::sha256::sha256_hex;
use crate::store::Revision;

/// The time between two calls of [`Watcher::poll`].
pub const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// What a poll found. Each new policy and each problem is reported once.
#[derive(Debug)]
#[must_use = "a new policy that is dropped is never applied"]
pub enum Change {
    /// Nothing to do.
    None,
    /// The file changed and is good.
    New(Arc<AccessPolicy>),
    /// The file cannot be used; the policy before it stays.
    Broken(AccessError),
}

/// A text that differs from the one in use.
enum Pending {
    Nothing,
    /// Seen once; it counts when the next read finds it again.
    Candidate(Vec<u8>),
    /// Found faulty; it is not checked again.
    Rejected(Vec<u8>),
}

/// Follows one access file. A change counts when two reads in a row find the same text, because
/// an editor may write a file in pieces and a piece can be valid.
pub struct Watcher {
    path: PathBuf,
    policy: Arc<AccessPolicy>,
    /// The text that `policy` comes from.
    text: Vec<u8>,
    pending: Pending,
    /// The problem that was reported and still holds.
    problem: Option<AccessError>,
}

impl Watcher {
    /// Read the file for the first time.
    ///
    /// # Errors
    /// If the file cannot be read or used: a program must not start without rules.
    pub fn open(path: PathBuf) -> Result<Self, AccessError> {
        let text = read(&path)?;
        let policy = Arc::new(load(&text)?);
        Ok(Self {
            path,
            policy,
            text,
            pending: Pending::Nothing,
            problem: None,
        })
    }

    /// The last good rules.
    #[must_use]
    pub fn policy(&self) -> Arc<AccessPolicy> {
        Arc::clone(&self.policy)
    }

    /// `false` while the last thing read was broken.
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.problem.is_none()
    }

    /// What others than the owner can do with the file now and should not.
    #[must_use]
    pub fn exposure(&self) -> Option<Exposure> {
        exposure_of_access_file(&self.path)
    }

    /// Read the file once. Does not wait.
    pub fn poll(&mut self) -> Change {
        let text = match read(&self.path) {
            Ok(text) => text,
            Err(error) => {
                self.pending = Pending::Nothing;
                return self.report(error);
            }
        };
        if text == self.text {
            self.pending = Pending::Nothing;
            self.problem = None;
            return Change::None;
        }
        match &self.pending {
            Pending::Rejected(rejected) if *rejected == text => Change::None,
            Pending::Candidate(candidate) if *candidate == text => self.apply(text),
            Pending::Nothing | Pending::Candidate(_) | Pending::Rejected(_) => {
                self.pending = Pending::Candidate(text);
                Change::None
            }
        }
    }

    /// Read the file once and use it at once, if it is the text that the caller has just written:
    /// `written` is what [`crate::Store::edit`] returned. It came with a rename, so it is whole.
    /// Any other text is left to [`Watcher::poll`].
    pub fn poll_written(&mut self, written: &Revision) -> Change {
        match read(&self.path) {
            Ok(text) if text != self.text && Revision::from(sha256_hex(&text)) == *written => {
                self.apply(text)
            }
            // Nothing to hurry: `poll` sees the same and reports it.
            Ok(_) | Err(_) => Change::None,
        }
    }

    fn apply(&mut self, text: Vec<u8>) -> Change {
        match load(&text) {
            Ok(policy) => {
                self.policy = Arc::new(policy);
                self.text = text;
                self.pending = Pending::Nothing;
                self.problem = None;
                Change::New(self.policy())
            }
            Err(error) => {
                self.pending = Pending::Rejected(text);
                self.report(error)
            }
        }
    }

    fn report(&mut self, error: AccessError) -> Change {
        if self.problem.as_ref() == Some(&error) {
            return Change::None;
        }
        self.problem = Some(error.clone());
        Change::Broken(error)
    }
}

// By hand: the text of the file has the token hashes.
impl fmt::Debug for Watcher {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Watcher")
            .field("path", &self.path)
            .field("problem", &self.problem)
            .finish_non_exhaustive()
    }
}

fn read(path: &Path) -> Result<Vec<u8>, AccessError> {
    let failed = |error: std::io::Error| AccessError::Read { kind: error.kind() };
    let mut text = Vec::new();
    File::open(path)
        .map_err(failed)?
        // One byte more than allowed tells a file that is too large from one that just fits.
        .take(MAX_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut text)
        .map_err(failed)?;
    if u64::try_from(text.len()).map_or(true, |length| length > MAX_FILE_BYTES) {
        return Err(AccessError::TooLarge);
    }
    Ok(text)
}

fn load(text: &[u8]) -> Result<AccessPolicy, AccessError> {
    let text = std::str::from_utf8(text).map_err(|_| AccessError::NotUtf8)?;
    AccessPolicy::from_text(text)
}
