//! The wrapper against the stand-in library, through the same C functions as the real one.

use std::path::Path;
use std::rc::Rc;

use hw_mtesrl::{
    code, decode_open, decode_refresh, ConnectParams, Connection, Error, Library, Value,
};
use hw_mtesrl_fake::wire::{char, int, table, Row, Table};
use hw_mtesrl_fake::{library_path, Refresh, Scenario};

fn boards() -> Table {
    table("BOARDS", 1).field(char("ID", 4)).field(int("N", 3))
}

fn library() -> Rc<Library> {
    Library::load(&library_path().unwrap()).unwrap()
}

fn params(scenario: &Scenario) -> ConnectParams {
    let folder = scenario.folder().to_str().unwrap();
    ConnectParams::new([("USERID", "EXAMPLE"), ("LOGFOLDER", folder)]).unwrap()
}

fn connect(scenario: &Scenario) -> Connection {
    library().connect(&params(scenario)).unwrap()
}

fn error_code(error: Error) -> i32 {
    match error {
        Error::Call { code, .. } => code,
        other => panic!("{other}"),
    }
}

#[test]
fn a_whole_session_from_login_to_logout() {
    let scenario = Scenario::new("session", &[boards()]).unwrap();
    let first = boards().full(&[("ID", "AAAA"), ("N", "7")]);
    scenario.open(&boards(), "", &[first]).unwrap();
    let change = boards().some(&[("N", "8")]);
    let refresh = Refresh::new().table(&boards(), "", &[change]);
    scenario.refresh(&refresh).unwrap();

    assert_eq!(library().version(), "stand-in 1.0");
    let mut connection = connect(&scenario);
    let structure = connection.structure().unwrap();
    let table = structure.table("BOARDS").unwrap();
    let (handle, data) = connection.open(table, "").unwrap();
    let rows = decode_open(table, data).unwrap();
    assert_eq!(rows[0].value("ID"), Ok(Some(Value::Text("AAAA"))));

    let data = connection.refresh(&[(handle, 42)]).unwrap();
    let updates = decode_refresh(data, |r| (r == 42).then_some(table)).unwrap();
    assert_eq!((updates.len(), updates[0].rows.len()), (1, 1));
    let data = connection.refresh(&[(handle, 42)]).unwrap();
    assert!(decode_refresh(data, |_| None).unwrap().is_empty());
    connection.close(handle).unwrap();
    assert_eq!(error_code(connection.close(handle).unwrap_err()), -14);
    drop(connection);
    let expected = "connect structure|open BOARDS []|refresh|refresh|close|close|disconnect";
    assert_eq!(
        scenario.calls().unwrap().join("|"),
        expected.replacen(' ', "|", 1)
    );
}

#[test]
fn errors_carry_the_code_and_the_text_of_the_server() {
    let scenario = Scenario::new("errors", &[boards()]).unwrap();
    let text = "(207) Invalid password";
    scenario.refuse_connect(code::TRADING_SYSTEM, text).unwrap();
    let refused = library().connect(&params(&scenario)).err().unwrap();
    assert!(refused.to_string().contains(text), "{refused}");
    assert!(refused.needs_operator());

    let mut connection = connect(&scenario);
    let second = library().connect(&params(&scenario)).err().unwrap();
    assert!(second.to_string().contains("already connected"));
    let structure = connection.structure().unwrap();
    let table = structure.table("BOARDS").unwrap();
    let error = connection.open(table, "").err().unwrap();
    assert!(error.to_string().contains("no such reply"), "{error}");
    assert_eq!(error_code(connection.refresh(&[]).err().unwrap()), -12);

    scenario.open(&boards(), "", &[]).unwrap();
    let (handle, _) = connection.open(table, "").unwrap();
    scenario.refresh(&Refresh::new().fail(-5)).unwrap();
    let error = connection.refresh(&[(handle, 0)]).err().unwrap();
    assert_eq!(
        error.to_string(),
        "refresh failed with code -5: example error"
    );
}

#[test]
fn a_half_prepared_refresh_makes_the_connection_unusable() {
    let scenario = Scenario::new("half", &[boards()]).unwrap();
    scenario.open(&boards(), "", &[]).unwrap();
    let mut connection = connect(&scenario);
    let structure = connection.structure().unwrap();
    let table = structure.table("BOARDS").unwrap();
    let (open, _) = connection.open(table, "").unwrap();
    let (closed, _) = connection.open(table, "").unwrap();
    connection.close(closed).unwrap();
    let error = connection.refresh(&[(open, 0), (closed, 1)]).err().unwrap();
    assert_eq!(error_code(error), -14);
    for error in [
        connection.refresh(&[(open, 0)]).err(),
        connection.structure().err(),
        connection.open(table, "").err(),
        connection.close(open).err(),
    ] {
        assert!(matches!(error, Some(Error::Unusable)));
    }
}

#[test]
fn a_cut_reply_is_an_error_and_not_a_crash() {
    let scenario = Scenario::new("cut", &[boards()]).unwrap();
    let row = boards().full(&[("ID", "AAAA")]);
    scenario
        .open(&boards(), "", std::slice::from_ref(&row))
        .unwrap();
    let refresh = Refresh::new().table(&boards(), "", &[row]).cut(3);
    scenario.refresh(&refresh).unwrap();
    let mut connection = connect(&scenario);
    let structure = connection.structure().unwrap();
    let table = structure.table("BOARDS").unwrap();
    let (handle, _) = connection.open(table, "").unwrap();
    let data = connection.refresh(&[(handle, 0)]).unwrap();
    assert!(decode_refresh(data, |_| Some(table)).is_err());
}

#[test]
fn only_a_complete_library_at_an_absolute_path_is_loaded() {
    for path in ["libexample.so", "/nonexistent/libexample.so"] {
        let error = Library::load(Path::new(path)).err().unwrap();
        assert!(matches!(error, Error::Load(_)));
        assert!(error.needs_operator());
    }
}

#[test]
fn rows_that_say_nothing_are_accepted() {
    let scenario = Scenario::new("empty", &[boards()]).unwrap();
    scenario.open(&boards(), "", &[Row::empty()]).unwrap();
    let mut connection = connect(&scenario);
    let structure = connection.structure().unwrap();
    let table = structure.table("BOARDS").unwrap();
    let (_, data) = connection.open(table, "").unwrap();
    assert!(decode_open(table, data).unwrap()[0].is_empty());
}
