//! Changes of the file while a program runs.

use std::fs;
use std::path::PathBuf;

use hw_access::{sha256_hex, AccessError, Change, Revision, TokenHash, Watcher};

const OPEN: &str = "version = 1\ndefault = \"show\"\n[anonymous]\n";
const CLOSED: &str = "version = 1\ndefault = \"show\"\n";

/// A directory of one test, removed at its end.
struct Directory(PathBuf);

impl Directory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("hw-access-{}-{name}", std::process::id()));
        fs::create_dir_all(&path).expect("directory");
        Self(path)
    }

    fn file(&self) -> PathBuf {
        self.0.join("access.toml")
    }

    fn write(&self, text: &str) {
        fs::write(self.file(), text).expect("write");
    }

    fn watcher(&self, text: &str) -> Watcher {
        self.write(text);
        Watcher::open(self.file()).expect("open")
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("{}: {error}", self.0.display());
        }
    }
}

fn is_open(watcher: &Watcher) -> bool {
    watcher.policy().login(&TokenHash::of("unknown")).is_some()
}

fn assert_quiet(watcher: &mut Watcher) {
    let change = watcher.poll();
    assert!(matches!(change, Change::None), "{change:?}");
}

#[test]
fn a_change_counts_on_the_second_read() {
    let directory = Directory::new("change");
    let mut watcher = directory.watcher(OPEN);
    assert_quiet(&mut watcher);
    directory.write(CLOSED);
    assert_quiet(&mut watcher);
    assert!(is_open(&watcher));
    assert!(matches!(watcher.poll(), Change::New(_)));
    assert!(!is_open(&watcher));
    assert_quiet(&mut watcher);
}

#[test]
fn a_valid_first_half_is_not_applied() {
    let directory = Directory::new("half");
    let mut watcher = directory.watcher(OPEN);
    directory.write(CLOSED);
    assert_quiet(&mut watcher);
    directory.write(&format!("{CLOSED}[anonymous]\nhide = [\"SIM.*\"]\n"));
    assert_quiet(&mut watcher);
    assert!(is_open(&watcher));
    assert!(matches!(watcher.poll(), Change::New(_)));
}

#[test]
fn a_faulty_file_is_reported_once_and_changes_nothing() {
    let directory = Directory::new("faulty");
    let mut watcher = directory.watcher(OPEN);
    directory.write("version = 1\n");
    assert_quiet(&mut watcher);
    assert!(matches!(
        watcher.poll(),
        Change::Broken(AccessError::Syntax { .. })
    ));
    assert_quiet(&mut watcher);
    assert_quiet(&mut watcher);
    assert!(!watcher.is_healthy() && is_open(&watcher));

    // Back to the good text, then the same fault again.
    directory.write(OPEN);
    assert_quiet(&mut watcher);
    assert!(watcher.is_healthy());
    directory.write("version = 1\n");
    assert_quiet(&mut watcher);
    assert!(matches!(watcher.poll(), Change::Broken(_)));
}

#[test]
fn a_deleted_file_is_reported_once() {
    let directory = Directory::new("deleted");
    let mut watcher = directory.watcher(OPEN);
    fs::remove_file(directory.file()).expect("remove");
    assert!(matches!(
        watcher.poll(),
        Change::Broken(AccessError::Read { .. })
    ));
    assert_quiet(&mut watcher);
    assert!(!watcher.is_healthy() && is_open(&watcher));
    directory.write(CLOSED);
    assert_quiet(&mut watcher);
    assert!(matches!(watcher.poll(), Change::New(_)));
    assert!(watcher.is_healthy());
}

#[test]
fn a_file_that_is_too_large_or_faulty_at_the_start_is_refused() {
    let directory = Directory::new("start");
    directory.write(&"#".repeat(16 * 1024 * 1024 + 1));
    assert_eq!(
        Watcher::open(directory.file()).expect_err("large"),
        AccessError::TooLarge
    );
    directory.write("version = 1\n");
    assert!(Watcher::open(directory.file()).is_err());
    let watcher = directory.watcher(OPEN);
    assert!(!format!("{watcher:?}").contains("anonymous"));
}

#[test]
fn a_text_that_the_caller_wrote_counts_at_once() {
    let directory = Directory::new("written");
    let mut watcher = directory.watcher(OPEN);
    directory.write(CLOSED);
    let other = Revision::from(sha256_hex(b"another text"));
    let change = watcher.poll_written(&other);
    assert!(matches!(change, Change::None), "{change:?}");
    assert!(is_open(&watcher));

    let written = Revision::from(sha256_hex(CLOSED.as_bytes()));
    assert!(matches!(watcher.poll_written(&written), Change::New(_)));
    assert!(!is_open(&watcher));
    // A later return to the first text is seen, as it is a change again.
    directory.write(OPEN);
    assert_quiet(&mut watcher);
    assert!(matches!(watcher.poll(), Change::New(_)));
}
