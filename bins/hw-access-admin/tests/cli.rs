//! The program from start to end.

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

use hw_access::{sha256_hex, AccessPolicy, TokenHash};

/// A directory of one test, removed at its end.
struct Directory(PathBuf);

impl Directory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("hw-cli-{}-{name}", std::process::id()));
        fs::create_dir_all(&path).expect("directory");
        Self(path)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn text(&self, name: &str) -> String {
        fs::read_to_string(self.path(name)).expect("read")
    }

    /// Run the program in the directory on `access.toml`.
    fn run(&self, line: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_hw-access-admin"))
            .current_dir(&self.0)
            .env("USER", "tester")
            .args(["--file", "access.toml"])
            .args(line.split_whitespace())
            .output()
            .expect("run")
    }

    /// Everything a command that works prints.
    fn ok(&self, line: &str) -> String {
        let output = self.run(line);
        assert!(output.status.success(), "{line}: {output:?}");
        String::from_utf8(output.stdout).expect("text")
    }

    /// What a command that fails says.
    fn fails(&self, line: &str) -> String {
        let output = self.run(line);
        assert_eq!(output.status.code(), Some(1), "{line}: {output:?}");
        String::from_utf8(output.stderr).expect("text")
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("{}: {error}", self.0.display());
        }
    }
}

fn set_up(directory: &Directory) -> String {
    [
        "init --default hide",
        "group add equities",
        "user add alice",
        "member add equities alice",
        "set group:equities MOEX.* show",
        "set group:equities MOEX.RFUD.* hide",
        "set user:alice MOEX.RFUD.SIH7 show",
        "set user:alice PRIV.C001.* show",
        "user token alice --out alice.token",
        "admin add ops --out ops.token",
    ]
    .map(|line| directory.ok(line))
    .concat()
}

#[test]
fn a_user_sees_what_the_rules_say() {
    let directory = Directory::new("rules");
    let printed = set_up(&directory);

    assert_eq!(directory.ok("check"), "OK\n");
    let seen = directory.ok("explain ALICE moex.tqbr.sber");
    assert_eq!(
        seen,
        "MOEX.TQBR.SBER: shown for alice, because: the rule of group equities for MOEX.*\n"
    );
    assert!(directory
        .ok("explain alice MOEX.RFUD.RIH7")
        .contains("hidden for alice, because: the rule of group equities for MOEX.RFUD.*"));
    assert!(directory
        .ok("explain alice MOEX.RFUD.SIH7")
        .contains("shown for alice, because: the user's own rule"));
    assert!(directory
        .ok("explain alice BYBIT.LINEAR.BTCUSDT")
        .contains("the default is hide"));
    assert_eq!(
        directory.ok("show alice"),
        "alice, rules in the order in which they are tried:\n  \
         show MOEX.RFUD.SIH7 (own)\n  \
         show PRIV.C001.* (own)\n  \
         hide MOEX.RFUD.* (group equities)\n  \
         show MOEX.* (group equities)\n  \
         hide other market data (default)\n  \
         hide other private data (always)\n"
    );
    let all = directory.ok("show");
    assert!(all.contains("equities (members: alice)"), "{all}");
    assert!(
        all.contains("tokens: 1, contribute: no, disabled: no"),
        "{all}"
    );

    let token = directory.text("alice.token");
    let token = token.strip_suffix('\n').expect("line end");
    let policy = AccessPolicy::from_text(&directory.text("access.toml")).expect("valid");
    let identity = policy.login(&TokenHash::of(token)).expect("login");
    assert_eq!(identity.user.as_deref(), Some("alice"));
    assert_no_secrets(&directory, &(printed + &all + &seen), token);
}

fn assert_no_secrets(directory: &Directory, printed: &str, token: &str) {
    let log = directory.text("access.toml.audit.log");
    assert!(
        log.contains(" cli:tester add_admin admin=ops tokens=1"),
        "{log}"
    );
    let shown = directory.ok("show alice");
    for secret in [token.to_string(), sha256_hex(token.as_bytes())] {
        for text in [printed, &log, &shown] {
            assert!(!text.contains(&secret));
        }
    }
}

#[cfg(unix)]
#[test]
fn a_token_file_is_new_and_private_and_goes_with_a_failed_edit() {
    use std::os::unix::fs::PermissionsExt;
    let directory = Directory::new("token");
    set_up(&directory);
    let mode = fs::metadata(directory.path("alice.token")).expect("metadata");
    assert_eq!(mode.permissions().mode() & 0o777, 0o600);
    let kept = directory.text("alice.token");
    let file = directory.text("access.toml");

    directory.fails("user token alice --out alice.token");
    let unknown = directory.fails("user token nobody --out nobody.token");

    assert!(unknown.contains("there is no user"), "{unknown}");
    assert!(!directory.path("nobody.token").exists());
    assert_eq!(directory.text("alice.token"), kept);
    assert_eq!(directory.text("access.toml"), file);
    directory.ok("user token alice --out second.token --keep-old");
    let (first, second) = (kept.trim(), directory.text("second.token"));
    let policy = AccessPolicy::from_text(&directory.text("access.toml")).expect("valid");
    assert!(policy.login(&TokenHash::of(first)).is_some());
    assert!(policy.login(&TokenHash::of(second.trim())).is_some());
}

#[test]
fn the_other_commands_change_the_file() {
    let directory = Directory::new("others");
    set_up(&directory);
    for line in [
        "user disable alice",
        "user contribute alice on",
        "anonymous on",
        "set anonymous SIM.* show",
        "default show",
        "admin remove ops",
    ] {
        assert!(directory.ok(line).starts_with("done: "), "{line}");
    }
    let all = directory.ok("show");
    assert!(all.contains("anonymous: allowed\n    show SIM.*"), "{all}");
    assert!(all.contains("contribute: yes, disabled: yes"), "{all}");
    assert!(directory
        .ok("explain alice MOEX.TQBR.SBER")
        .contains("alice is disabled"));
    for line in [
        "user enable alice",
        "set user:alice MOEX.RFUD.SIH7 inherit",
        "member remove equities alice",
        "group remove equities",
        "user remove alice",
        "anonymous off",
    ] {
        directory.ok(line);
    }
    assert_eq!(
        directory.ok("show"),
        "default: show\nanonymous: refused\nadmins:\ngroups:\nusers:\n"
    );
}

#[test]
fn mistakes_end_with_code_1_and_change_nothing() {
    let directory = Directory::new("mistakes");
    set_up(&directory);
    let text = directory.text("access.toml");

    assert!(directory.fails("group remove equities").contains("members"));
    assert!(directory.fails("init --default show").contains("create"));
    assert!(directory
        .fails("explain alice MOEX.*")
        .contains("whole path"));
    assert!(directory.fails("show nobody").contains("there is no user"));
    assert_eq!(
        directory.run("set role:x MOEX.* show").status.code(),
        Some(2)
    );
    assert_eq!(directory.text("access.toml"), text);

    fs::write(directory.path("access.toml"), "version = 1\nhdie = []\n").expect("write");
    assert!(directory.fails("check").contains("unknown field `hdie`"));
}
