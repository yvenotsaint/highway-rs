//! The whole program with files: DBN, compressed DBN, and JSON lines.

use std::path::{Path, PathBuf};

use dbn::encode::{DbnEncoder, DynEncoder, EncodeRecordRef};
use dbn::{Compression, Encoding, RecordRef, Schema};
use hw_types::keys::KEY_DECIMALS;

use crate::gateway;
use crate::program::{self, directory, Hub, Program};
use crate::records::*;

const FUTURE: &str = "CME.FUT.ZZH1";

fn write(path: &Path, schema: Schema, records: &[RecordRef<'_>]) {
    let file = std::fs::File::create(path).unwrap();
    let metadata = gateway::metadata(Some(schema));
    let mut encoder = DbnEncoder::new(file, &metadata).unwrap();
    encoder.encode_record_refs(records).unwrap();
}

/// Two files as Databento delivers them, one for each schema.
fn files(dir: &Path) -> [PathBuf; 2] {
    let paths = ["definition.dbn", "mbo.dbn"].map(|name| dir.join(name));
    let definition = definition(CME, 7, "ZZH1", 'F');
    write(&paths[0], Schema::Definition, &[(&definition).into()]);
    let mut orders = Vec::from(snapshot(7, 5, 100, 125));
    orders.push(order(7, 6, 'T', 'B', 125, 2, 0));
    orders.push(order(7, 6, 'A', 'B', 75, 4, LAST));
    let orders: Vec<_> = orders.iter().map(RecordRef::from).collect();
    write(&paths[1], Schema::Mbo, &orders);
    paths
}

fn replay(dir: &Path, paths: &[&Path]) -> (Program, Hub) {
    let mut hub = Hub::new(dir);
    let mut arguments = Vec::new();
    for path in paths {
        arguments.extend(["--replay", path.to_str().unwrap()]);
    }
    let mut program = Program::adapter(dir, &arguments);
    program::wait_until("end", || !program.is_running());
    hub.pump();
    (program, hub)
}

#[test]
fn files_of_databento_play_one_after_the_other() {
    let dir = directory("files");
    let [definitions, orders] = files(&dir);
    let compressed = dir.join("mbo.dbn.zst");
    {
        let file = std::fs::File::create(&compressed).unwrap();
        let metadata = gateway::metadata(Some(Schema::Mbo));
        let writer = std::io::BufWriter::new(file);
        let mut encoder = DynEncoder::new(
            writer,
            Encoding::Dbn,
            Compression::Zstd,
            &metadata,
            false,
            false,
            false,
        )
        .unwrap();
        let mut records = Vec::from(snapshot(7, 5, 100, 125));
        records.push(order(7, 6, 'T', 'B', 125, 2, 0));
        records.push(order(7, 6, 'A', 'B', 75, 4, LAST));
        let records: Vec<_> = records.iter().map(RecordRef::from).collect();
        encoder.encode_record_refs(&records).unwrap();
    }
    for orders in [&orders, &compressed] {
        let (mut program, hub) = replay(&dir, &[&definitions, orders]);
        assert!(program.end().success(), "{}", program.output());
        let store = hub.store;
        assert_eq!(
            store.book(FUTURE),
            [vec![(100, 1), (75, 4)], vec![(125, 1)]]
        );
        assert_eq!(store.trades, [(FUTURE.to_owned(), 125, 2, 1, 6)]);
        assert!(store.is_online(FUTURE));
        assert_eq!(store.stale_records, 0);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_damaged_file_is_an_error() {
    let dir = directory("damaged");
    let [definitions, orders] = files(&dir);
    let bytes = std::fs::read(&orders).unwrap();
    let damaged = dir.join("damaged.dbn");
    for (content, is_good) in [(&bytes[..], true), (&bytes[..9], false), (b"DBN", false)] {
        std::fs::write(&damaged, content).unwrap();
        let (mut program, _) = replay(&dir, &[&definitions, &damaged]);
        assert_eq!(program.end().success(), is_good, "{}", program.output());
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn json_lines_play_as_before() {
    let dir = directory("json");
    let path = dir.join("events.jsonl");
    let lines = r#"{"schema":"definition","instrument_id":9,"dataset":"GLBX.MDP3","raw_symbol":"ZZH1","decimals":2}

{"schema":"trades","instrument_id":9,"ts_event":7,"price_1e9":1500000000,"size":3,"side":"B"}
"#;
    std::fs::write(&path, lines).unwrap();
    let (mut program, hub) = replay(&dir, &[&path]);
    assert!(program.end().success(), "{}", program.output());
    assert_eq!(hub.store.trades, [(FUTURE.to_owned(), 150, 3, 1, 7)]);
    assert_eq!(hub.store.value(FUTURE, KEY_DECIMALS), Some(2));

    // One kind of file at a time.
    let [definitions, _] = files(&dir);
    let (mut program, _) = replay(&dir, &[&definitions, &path]);
    assert!(!program.end().success());
    std::fs::remove_dir_all(&dir).unwrap();
}
