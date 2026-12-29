//! Changes of the file on disk.

use std::fs;
use std::path::PathBuf;
use std::thread;

use hw_access::{
    new_token, sha256_hex, AccessError, AccessPolicy, Edit, EditError, Revision, Store, StoreError,
    TokenHash, Visibility,
};

/// A directory of one test, removed at its end.
struct Directory(PathBuf);

impl Directory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("hw-edit-{}-{name}", std::process::id()));
        fs::create_dir_all(&path).expect("directory");
        Self(path)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// A new access file and its store.
    fn store(&self) -> Store {
        let store = Store::new(self.path("access.toml"));
        store.create(Visibility::Hide).expect("create");
        store
    }

    fn text(&self, name: &str) -> String {
        fs::read_to_string(self.path(name)).expect("read")
    }

    fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(&self.0)
            .expect("list")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        names.sort();
        names
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("{}: {error}", self.0.display());
        }
    }
}

fn add_user(name: &str) -> Edit {
    Edit::AddUser { name: name.into() }
}

fn tokens(user: &str, token: &str) -> Edit {
    Edit::SetTokens {
        user: user.into(),
        token_sha256: vec![sha256_hex(token.as_bytes())],
        keep_old: false,
    }
}

#[test]
fn create_writes_a_usable_file_once() {
    let directory = Directory::new("create");
    let store = directory.store();
    let text = directory.text("access.toml");
    assert!(text.starts_with("# "), "{text}");
    let (file, _) = store.read().expect("read");
    assert_eq!((file.version, file.default), (1, Visibility::Hide));
    let again = store.create(Visibility::Show);
    assert!(matches!(again, Err(StoreError::Io { .. })), "{again:?}");
    assert_eq!(directory.text("access.toml"), text);
}

#[test]
fn an_edit_is_written_and_logged() {
    let directory = Directory::new("edit");
    let store = directory.store();
    let (_, before) = store.read().expect("read");

    let after = store
        .edit("admin:ops", Some(&before), &add_user("alice"))
        .expect("edit");
    store
        .edit("admin:ops", Some(&after), &tokens("alice", "made-up"))
        .expect("tokens");
    store
        .edit("admin:ops", None, &Edit::SetAnonymous { allowed: true })
        .expect("anonymous");

    assert_ne!(before, after);
    assert_eq!(after, Revision::from(after.to_string()));
    let text = directory.text("access.toml");
    assert!(text.starts_with("# "), "{text}");
    let policy = AccessPolicy::from_text(&text).expect("valid");
    assert!(policy.login(&TokenHash::of("made-up")).is_some());
    // `[anonymous]` without rules must survive the writing.
    assert!(policy.login(&TokenHash::of("unknown")).is_some());
    let log = directory.text("access.toml.audit.log");
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 3, "{log}");
    let (time, rest) = lines[0].split_once(' ').expect("time");
    assert_eq!((time.len(), &time[10..11], &time[19..]), (20, "T", "Z"));
    assert_eq!(rest, "admin:ops add_user user=alice");
    assert!(lines[1].ends_with(" set_tokens user=alice tokens=1 keep_old=false"));
    assert!(!log.contains(&sha256_hex(b"made-up")) && !log.contains("made-up"));
    assert_eq!(directory.names(), ["access.toml", "access.toml.audit.log"]);
}

#[test]
fn a_stale_revision_changes_nothing() {
    let directory = Directory::new("conflict");
    let store = directory.store();
    let (_, stale) = store.read().expect("read");
    store.edit("cli:a", None, &add_user("alice")).expect("edit");
    let text = directory.text("access.toml");

    let result = store.edit("cli:a", Some(&stale), &add_user("bob"));

    assert_eq!(result, Err(StoreError::Conflict));
    assert_eq!(directory.text("access.toml"), text);
    assert_eq!(directory.text("access.toml.audit.log").lines().count(), 1);
    assert_eq!(directory.names(), ["access.toml", "access.toml.audit.log"]);
}

#[test]
fn an_edit_that_does_not_fit_or_makes_the_file_faulty_changes_nothing() {
    let directory = Directory::new("faulty");
    let store = directory.store();
    for edit in [
        add_user("alice"),
        add_user("bob"),
        tokens("alice", "made-up"),
    ] {
        store.edit("cli:a", None, &edit).expect("edit");
    }
    let text = directory.text("access.toml");
    let log = directory.text("access.toml.audit.log");

    let duplicate = store.edit("cli:a", None, &tokens("bob", "made-up"));
    let bad_name = store.edit("cli:a", None, &add_user("not a name"));
    let unknown = store.edit("cli:a", None, &tokens("carol", "other"));

    assert!(
        matches!(
            duplicate,
            Err(StoreError::Faulty(AccessError::DuplicateHash { .. }))
        ),
        "{duplicate:?}"
    );
    assert!(!format!("{duplicate:?}").contains(&sha256_hex(b"made-up")));
    assert!(
        matches!(
            bad_name,
            Err(StoreError::Faulty(AccessError::InvalidName { .. }))
        ),
        "{bad_name:?}"
    );
    assert_eq!(
        unknown,
        Err(StoreError::Edit(EditError::UnknownUser("carol".into())))
    );
    assert_eq!(directory.text("access.toml"), text);
    assert_eq!(directory.text("access.toml.audit.log"), log);
    assert_eq!(directory.names(), ["access.toml", "access.toml.audit.log"]);
}

#[test]
fn the_lock_of_another_writer_stays() {
    let directory = Directory::new("busy");
    let store = directory.store();
    let text = directory.text("access.toml");
    fs::write(directory.path("access.toml.new"), "half").expect("write");

    let result = store.edit("cli:a", None, &add_user("alice"));

    let Err(error @ StoreError::Busy { .. }) = result else {
        panic!("{result:?}");
    };
    assert!(error.to_string().contains("access.toml.new"), "{error}");
    assert_eq!(directory.text("access.toml.new"), "half");
    assert_eq!(directory.text("access.toml"), text);
}

#[test]
fn an_audit_log_that_cannot_be_written_stops_the_change() {
    let directory = Directory::new("log");
    let store = directory.store();
    let text = directory.text("access.toml");
    fs::create_dir(directory.path("access.toml.audit.log")).expect("directory in the way");

    let result = store.edit("cli:a", None, &add_user("alice"));

    assert!(matches!(result, Err(StoreError::Io { .. })), "{result:?}");
    assert_eq!(directory.text("access.toml"), text);
    assert_eq!(directory.names(), ["access.toml", "access.toml.audit.log"]);
}

#[test]
fn writers_at_the_same_time_lose_nothing() {
    let directory = Directory::new("writers");
    let store = directory.store();

    thread::scope(|scope| {
        for number in 0..8 {
            let store = &store;
            scope.spawn(move || {
                let edit = add_user(&format!("user{number}"));
                loop {
                    match store.edit("cli:a", None, &edit) {
                        Ok(_) => break,
                        Err(StoreError::Busy { .. }) => thread::yield_now(),
                        Err(error) => panic!("{error}"),
                    }
                }
            });
        }
    });

    let (file, _) = store.read().expect("read");
    let mut names: Vec<&str> = file.users.iter().map(|user| user.name.as_str()).collect();
    names.sort_unstable();
    let expected: Vec<String> = (0..8).map(|number| format!("user{number}")).collect();
    assert_eq!(names, expected);
    assert_eq!(directory.text("access.toml.audit.log").lines().count(), 8);
    assert_eq!(directory.names(), ["access.toml", "access.toml.audit.log"]);
}

#[cfg(unix)]
#[test]
fn a_directory_that_cannot_be_written_keeps_the_file() {
    use std::os::unix::fs::PermissionsExt;
    let directory = Directory::new("readonly");
    let store = directory.store();
    let text = directory.text("access.toml");
    let mode = |bits| fs::set_permissions(&directory.0, fs::Permissions::from_mode(bits));
    mode(0o500).expect("mode");
    // The system lets `root` write all the same.
    let is_root = fs::write(directory.path("probe"), "").is_ok();

    let result = store.edit("cli:a", None, &add_user("alice"));

    mode(0o700).expect("mode");
    if is_root {
        return;
    }
    assert!(
        matches!(
            result,
            Err(StoreError::Io {
                operation: "lock",
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(directory.text("access.toml"), text);
    assert_eq!(directory.names(), ["access.toml"]);
}

#[cfg(unix)]
#[test]
fn mode_and_symbolic_link_stay() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let directory = Directory::new("link");
    directory.store();
    let mode_of = |name: &str| {
        let data = fs::metadata(directory.path(name)).expect("metadata");
        data.permissions().mode() & 0o777
    };
    assert_eq!(mode_of("access.toml"), 0o600);
    fs::set_permissions(
        directory.path("access.toml"),
        fs::Permissions::from_mode(0o640),
    )
    .expect("mode");
    symlink(directory.path("access.toml"), directory.path("link.toml")).expect("link");

    Store::new(directory.path("link.toml"))
        .edit("cli:a", None, &add_user("alice"))
        .expect("edit");

    let link = fs::symlink_metadata(directory.path("link.toml")).expect("link");
    assert!(link.file_type().is_symlink());
    assert_eq!(mode_of("access.toml"), 0o640);
    assert!(directory.text("access.toml").contains("alice"));
    assert_eq!(mode_of("link.toml.audit.log"), 0o600);
}

#[test]
fn tokens_are_long_and_differ() {
    let token = new_token().expect("token");
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_ne!(token, new_token().expect("token"));
}
