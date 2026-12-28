//! The program that changes a password, against the stand-in for the exchange's library.

use std::fs;
use std::process::{Command, Output};

use hw_mtesrl_fake::wire::{char, table, Table};
use hw_mtesrl_fake::{library_path, Scenario};

const OLD: &str = "First-01";
const NEW: &str = "Second_2";

fn boards() -> Table {
    table("BOARDS", 1).field(char("BOARDID", 4))
}

fn exchange(name: &str) -> Scenario {
    let exchange = Scenario::new(name, &[boards()]).unwrap();
    exchange.allow_password_change(&[boards()], OLD).unwrap();
    exchange
}

/// Run the program with the settings of an adapter. Returns its exit code and all it has said,
/// which never holds a password.
fn change(exchange: &Scenario, new: &str) -> (i32, String) {
    let folder = exchange.folder();
    let config = format!(
        "[session]
        library = '{}'
        user = 'EXAMPLE'
        password_env = 'HW_TEST_PASSWORD'
        params = {{ LOGFOLDER = '{}', Logging = '5,5' }}
        [holdings]
        entity = 'EXAMPLE'",
        library_path().unwrap().display(),
        folder.display()
    );
    fs::write(folder.join("config.toml"), config).unwrap();
    fs::write(folder.join("new.txt"), format!("{new}\n")).unwrap();
    let Output {
        status,
        stdout,
        stderr,
    } = Command::new(env!("CARGO_BIN_EXE_hw-moex-asts-password"))
        .arg("--config")
        .arg(folder.join("config.toml"))
        .arg("--new-password-file")
        .arg(folder.join("new.txt"))
        .env("HW_TEST_PASSWORD", OLD)
        .output()
        .unwrap();
    let said = String::from_utf8([stdout, stderr].concat()).unwrap();
    assert!(!said.contains(OLD) && !said.contains(new), "{said}");
    (status.code().unwrap(), said)
}

fn calls(exchange: &Scenario) -> String {
    exchange.calls().unwrap().join("|")
}

const CHANGE: &str = "connect|structure|transaction CHANGE_PASSWORD|disconnect";

#[test]
fn the_new_password_is_proven_by_a_login() {
    let exchange = exchange("password-good");
    let (code, said) = change(&exchange, NEW);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("(209) Password changed"), "{said}");
    assert_eq!(exchange.password().unwrap(), NEW);
    assert_eq!(calls(&exchange), format!("{CHANGE}|connect|disconnect"));
}

#[test]
fn a_refused_change_is_not_repeated() {
    let exchange = exchange("password-refused");
    let text = "(210) Password is too simple";
    exchange.refuse_transaction(-18, text).unwrap();
    let (code, said) = change(&exchange, NEW);
    assert_eq!(code, 1, "{said}");
    assert!(
        said.contains("not changed") && said.contains(text),
        "{said}"
    );
    assert_eq!(exchange.password().unwrap(), OLD);
    assert_eq!(calls(&exchange), CHANGE);
}

#[test]
fn a_change_without_an_answer_is_left_to_the_operator() {
    let exchange = exchange("password-unknown");
    exchange.refuse_transaction(-5, "").unwrap();
    let (code, said) = change(&exchange, NEW);
    assert_eq!(code, 3, "{said}");
    assert!(said.contains("not known whether"), "{said}");
    assert_eq!(calls(&exchange), CHANGE);
}

#[test]
fn a_failed_proof_says_that_the_old_password_is_gone() {
    let exchange = exchange("password-unproven");
    // The first login passes, the second does not.
    exchange.refuse_connect(0, "").unwrap();
    exchange.refuse_connect(-6, "the server is away").unwrap();
    let (code, said) = change(&exchange, NEW);
    assert_eq!(code, 3, "{said}");
    assert!(said.contains("old password no longer counts"), "{said}");
    assert!(said.contains("the server is away"), "{said}");
    assert_eq!(exchange.password().unwrap(), NEW);
    assert_eq!(calls(&exchange), format!("{CHANGE}|connect"));
}

#[test]
fn nothing_is_sent_with_a_bad_password_or_an_unknown_interface() {
    let exchange = exchange("password-bad");
    let (code, said) = change(&exchange, "Too-long1");
    assert_eq!(code, 1, "{said}");
    assert!(exchange.calls().unwrap().is_empty());

    let plain = Scenario::new("password-plain", &[boards()]).unwrap();
    let (code, said) = change(&plain, NEW);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("does not have it"), "{said}");
    assert_eq!(calls(&plain), "connect|structure|disconnect");
}

#[test]
fn a_wrong_current_password_is_tried_once() {
    let exchange = exchange("password-wrong");
    exchange
        .allow_password_change(&[boards()], "Other-03")
        .unwrap();
    let (code, said) = change(&exchange, NEW);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("Invalid password"), "{said}");
    assert_eq!(calls(&exchange), "connect");
}
