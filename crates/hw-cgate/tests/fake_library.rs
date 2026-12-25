//! The wrapper against a loaded library.

#![cfg(unix)]

mod fake;

use std::path::Path;

use fake::{hex, Script};
use hw_cgate::{Environment, Error, Event, ListenerId, Processed, State};

fn drain(connection: &mut hw_cgate::Connection) -> Vec<String> {
    let mut events = Vec::new();
    connection.drain(|ListenerId(id), event| {
        let text = match event {
            Event::Row(row) => {
                let table = row.table();
                let name = row.text(table.field("name").unwrap()).unwrap();
                let price = row.decimal(table.field("price").unwrap());
                format!("{name} {:?}", price.map(|d| (d.mantissa, d.scale)))
            }
            Event::Open(scheme) => format!("open {}", scheme.tables.len()),
            other => format!("{other:?}"),
        };
        events.push(format!("{id} {text}"));
    });
    events
}

/// One test, because a process can have only one environment.
#[test]
fn a_session_with_the_loaded_library() {
    let mut script = Script::new("session");
    assert!(matches!(
        Environment::open(Path::new("/nonexistent/libcgate.so"), ""),
        Err(Error::Load { .. })
    ));
    assert!(matches!(
        Environment::open(fake::library(), "script=/nonexistent/script"),
        Err(Error::Call { .. })
    ));
    // The refusal above has not left the environment in use.
    let environment = Environment::open(fake::library(), &script.settings()).unwrap();
    assert!(matches!(
        Environment::open(fake::library(), &script.settings()),
        Err(Error::EnvironmentInUse)
    ));

    let mut connection = environment.connect("p2tcp://fake").unwrap();
    assert_eq!(connection.state().unwrap(), State::Closed);
    connection.open("").unwrap();
    assert_eq!(connection.state().unwrap(), State::Opening);
    assert_eq!(connection.process(0).unwrap(), Processed::Handled);
    assert_eq!(connection.state().unwrap(), State::Active);
    assert!(connection.listen(ListenerId(0), "nonsense").is_err());

    let listener = connection
        .listen(ListenerId(3), "p2repl://QUOTES;scheme=x")
        .unwrap();
    listener.open("mode=snapshot+online").unwrap();
    assert!(listener.open("").is_err());

    let mut body = b"ABC\0\0".to_vec();
    body.extend(1_250_i64.to_le_bytes());
    body.extend([2, 0, 0]);
    let body = hex(&body);
    script.play(&format!(
        "scheme QUOTES 1\ntable quotes 16 2\nfield name c4 0 5\nfield price d16.5 5 11\n\
         open QUOTES\nmsg QUOTES 200 -\nrow QUOTES 0 1 0000 {body}\nrow QUOTES 0 2 0001 {body}\n\
         msg QUOTES 210 -\nmsg QUOTES 1112 -\nstate QUOTES rev=2\n"
    ));
    assert_eq!(connection.process(0).unwrap(), Processed::Handled);
    assert_eq!(listener.state().unwrap(), State::Active);
    assert_eq!(
        drain(&mut connection),
        [
            "3 open 1",
            "3 Begin",
            "3 ABC Some((1250, 2))",
            "3 ABC None",
            "3 Commit",
            "3 Online"
        ]
    );
    assert_eq!(connection.process(0).unwrap(), Processed::Idle);

    script.play("drop\n");
    assert_eq!(connection.process(0).unwrap(), Processed::Handled);
    assert_eq!(connection.state().unwrap(), State::Error);
    assert!(connection.process(0).is_err());
    assert_eq!(
        drain(&mut connection),
        ["3 ReplicationState(\"rev=2\")", "3 Close(2)"]
    );

    // In the wrong order on purpose; the log shows the right one.
    drop(environment);
    drop(connection);
    drop(listener);
    script.wait_for("env_close", 1);
    script.assert_clean();
    let log = script.log();
    let end: Vec<_> = log.lines().rev().take(3).collect();
    assert_eq!(end, ["env_close ", "conn_destroy ", "lsn_close QUOTES"]);
}
