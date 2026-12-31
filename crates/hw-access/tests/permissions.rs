//! Warnings about files that others can write or read.
#![cfg(unix)]

use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;

use hw_access::{exposure_of_access_file, exposure_of_token_file, Exposure, Watcher};

#[test]
fn rights_of_others_are_reported() {
    let path = std::env::temp_dir().join(format!("hw-access-rights-{}", std::process::id()));
    fs::write(&path, "version = 1\ndefault = \"show\"\n").unwrap();
    let watcher = Watcher::open(path.clone()).unwrap();
    let (read, write) = (Some(Exposure::Readable), Some(Exposure::Writable));
    for (mode, access, token) in [
        (0o600, None, None),
        (0o700, None, None),
        (0o640, None, read),
        (0o604, None, read),
        (0o620, write, write),
        (0o602, write, write),
        (0o666, write, write),
    ] {
        fs::set_permissions(&path, Permissions::from_mode(mode)).unwrap();
        assert_eq!(exposure_of_access_file(&path), access, "{mode:o}");
        assert_eq!(watcher.exposure(), access, "{mode:o}");
        assert_eq!(exposure_of_token_file(&path), token, "{mode:o}");
    }
    fs::remove_file(&path).unwrap();
    assert_eq!(exposure_of_token_file(&path), None);
}
