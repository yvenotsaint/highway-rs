//! Whether others than the owner can change or read a file that decides who may do what.

use std::fmt;
#[cfg(unix)]
use std::fs;
use std::path::Path;

/// What others than the owner can do with a file and should not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exposure {
    /// Give rights to anybody, or replace a token.
    Writable,
    /// Learn a token.
    Readable,
}

impl fmt::Display for Exposure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Writable => {
                "others than its owner can write it; take that right away (chmod go-w)"
            }
            Self::Readable => "others than its owner can read it; make it private (chmod 600)",
        })
    }
}

/// What is wrong with the rights of an access file. It holds only hashes, so reading is fine.
/// `None` also if the rights cannot be read.
#[must_use]
pub fn exposure_of_access_file(path: &Path) -> Option<Exposure> {
    (foreign_rights(path) & 0o022 != 0).then_some(Exposure::Writable)
}

/// What is wrong with the rights of a file with a token. `None` also if they cannot be read.
#[must_use]
pub fn exposure_of_token_file(path: &Path) -> Option<Exposure> {
    let rights = foreign_rights(path);
    let is_readable = rights & 0o044 != 0;
    exposure_of_access_file(path).or(is_readable.then_some(Exposure::Readable))
}

/// The bits of the group and of all others. A file that cannot be read is reported elsewhere.
#[cfg(unix)]
fn foreign_rights(path: &Path) -> u32 {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).map_or(0, |metadata| metadata.mode() & 0o077)
}

/// Other systems have no such bits.
#[cfg(not(unix))]
fn foreign_rights(_: &Path) -> u32 {
    0
}
