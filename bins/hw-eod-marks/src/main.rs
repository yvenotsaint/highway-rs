#![forbid(unsafe_code)]

//! `hw-eod-marks` — EOD closing-mark dumper.
//!
//! Queries `hw-core` at market close via `hw-client::fetch_snapshot`, selects
//! the authoritative closing mark per instrument, and writes to:
//! - ClickHouse HTTP (`JSONEachRow`)
//! - QuestDB ILP (`host:9009`)
//! - Local JSONL file (optional audit/dev output)

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

use std::borrow::Cow;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use hw_client::{HighwayClient, SnapshotRow};
use hw_types::keys::{
    KEY_ACCRUEDINT, KEY_BID, KEY_CLOSEPRICE, KEY_DECIMALS, KEY_LAST, KEY_LCLOSEPRICE, KEY_OFFER,
    KEY_SETTLEPRICE, KEY_SETTLEPRICE_CLR, KEY_SRC_STATUS, KEY_THEORPRICE, KEY_TRADE_SESSION_DATE,
    KEY_UPDATETIME, KEY_VOLAT,
};
use hw_types::KeyId;
use serde::Serialize;

#[derive(Parser, Debug)]
#[command(
    name = "hw-eod-marks",
    about = "Query Highway LVC at close and persist EOD marks"
)]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:7400")]
    highway_addr: String,
    #[arg(long, default_value = "eod-dumper")]
    token: String,
    #[arg(long, default_value = "*")]
    pattern: String,
    #[arg(long, default_value_t = 10)]
    timeout_secs: u64,
    /// ClickHouse HTTP base URL (e.g. `http://127.0.0.1:8123`).
    #[arg(long)]
    clickhouse_url: Option<String>,
    #[arg(long, default_value = "market_data.eod_marks")]
    clickhouse_table: String,
    /// QuestDB ILP TCP address (e.g. `127.0.0.1:9009`).
    #[arg(long)]
    questdb_ilp_addr: Option<String>,
    /// Optional local JSONL output path.
    #[arg(long)]
    out_jsonl: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct EodMarkRow {
    path: String,
    mark_price: String,
    mark_type: String,
    bid: Option<String>,
    ask: Option<String>,
    last: Option<String>,
    close_price: Option<String>,
    settle_price: Option<String>,
    theor_price: Option<String>,
    update_time_ns: u64,
    trade_session_date: Option<u32>,
    status: String,
    seq: u64,
}

fn eod_key_mask() -> u128 {
    let keys = [
        KEY_DECIMALS,
        KEY_BID,
        KEY_OFFER,
        KEY_LAST,
        KEY_CLOSEPRICE,
        KEY_LCLOSEPRICE,
        KEY_SETTLEPRICE,
        KEY_SETTLEPRICE_CLR,
        KEY_THEORPRICE,
        KEY_VOLAT,
        KEY_ACCRUEDINT,
        KEY_UPDATETIME,
        KEY_TRADE_SESSION_DATE,
        KEY_SRC_STATUS,
    ];
    keys.into_iter().fold(0u128, |m, k| m | (1u128 << k))
}

fn to_eod_row(row: &SnapshotRow) -> Option<EodMarkRow> {
    let (mark_type, mark_mantissa) = row.select_eod_mark()?;
    let price = |key: KeyId| {
        row.get(key)
            .filter(|&value| value > 0)
            .map(|value| row.format_px(value))
    };
    Some(EodMarkRow {
        path: row.path.clone(),
        mark_price: row.format_px(mark_mantissa),
        mark_type: mark_type.to_string(),
        bid: price(KEY_BID),
        ask: price(KEY_OFFER),
        last: price(KEY_LAST),
        close_price: price(KEY_CLOSEPRICE),
        settle_price: price(KEY_SETTLEPRICE),
        theor_price: price(KEY_THEORPRICE),
        update_time_ns: row.update_time_ns(),
        trade_session_date: row.trade_session_date(),
        status: format!("{:?}", row.status()),
        seq: row.seq,
    })
}

fn write_json_lines(out: &mut impl Write, rows: &[EodMarkRow]) -> Result<()> {
    for row in rows {
        writeln!(out, "{}", serde_json::to_string(row)?)?;
    }
    Ok(())
}

/// Escape the characters that end a tag value in the QuestDB line protocol.
fn escape_tag(value: &str) -> Cow<'_, str> {
    const SPECIAL: [char; 6] = [' ', ',', '=', '\\', '\n', '\r'];
    if !value.contains(SPECIAL) {
        return Cow::Borrowed(value);
    }
    let mut escaped = String::with_capacity(value.len());
    for c in value.chars() {
        if SPECIAL.contains(&c) {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    Cow::Owned(escaped)
}

fn ilp_lines(rows: &[EodMarkRow]) -> Result<String> {
    let mut lines = String::new();
    for row in rows {
        writeln!(
            lines,
            "eod_marks,path={},mark_type={},status={} mark_price={},seq={}i {}",
            escape_tag(&row.path),
            row.mark_type,
            row.status,
            row.mark_price,
            row.seq,
            row.update_time_ns.max(1),
        )?;
    }
    Ok(lines)
}

/// The address without `scheme://user:password@`, for messages.
fn without_login(url: &str) -> &str {
    url.rsplit_once('@').map_or(url, |(_, address)| address)
}

fn write_clickhouse(base_url: &str, table: &str, rows: &[EodMarkRow]) -> Result<()> {
    let mut body = Vec::new();
    write_json_lines(&mut body, rows)?;
    let url = format!(
        "{}/?query=INSERT%20INTO%20{}%20FORMAT%20JSONEachRow",
        base_url.trim_end_matches('/'),
        table
    );
    ureq::post(&url)
        .header("Content-Type", "application/x-ndjson")
        .send(body.as_slice())
        .with_context(|| {
            format!(
                "insert into {table} at ClickHouse {}",
                without_login(base_url)
            )
        })?;
    Ok(())
}

fn write_questdb_ilp(addr: &str, rows: &[EodMarkRow]) -> Result<()> {
    let mut stream =
        TcpStream::connect(addr).with_context(|| format!("connect QuestDB ILP {addr}"))?;
    stream.write_all(ilp_lines(rows)?.as_bytes())?;
    Ok(())
}

fn write_jsonl(path: &Path, rows: &[EodMarkRow]) -> Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    write_json_lines(&mut out, rows)?;
    out.flush()?;
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut client = HighwayClient::connect(&cli.highway_addr, &cli.token, "hw-eod-marks")?;
    let snap = client.fetch_snapshot(
        &cli.pattern,
        eod_key_mask(),
        Duration::from_secs(cli.timeout_secs),
    )?;
    let eod_rows: Vec<EodMarkRow> = snap.iter().filter_map(to_eod_row).collect();
    eprintln!(
        "[hw-eod-marks] fetched {} instruments, {} with usable EOD marks",
        snap.len(),
        eod_rows.len()
    );

    if let Some(ref path) = cli.out_jsonl {
        write_jsonl(path, &eod_rows)?;
        eprintln!("[hw-eod-marks] wrote JSONL to {}", path.display());
    }
    if let Some(ref ch_url) = cli.clickhouse_url {
        write_clickhouse(ch_url, &cli.clickhouse_table, &eod_rows)?;
        eprintln!(
            "[hw-eod-marks] inserted {} rows into ClickHouse {}",
            eod_rows.len(),
            cli.clickhouse_table
        );
    }
    if let Some(ref qdb) = cli.questdb_ilp_addr {
        write_questdb_ilp(qdb, &eod_rows)?;
        eprintln!(
            "[hw-eod-marks] sent {} ILP lines to QuestDB {qdb}",
            eod_rows.len()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(path: &str, fields: &[(KeyId, i64)]) -> SnapshotRow {
        SnapshotRow {
            inst: 1,
            path: path.into(),
            seq: 7,
            fields: fields.iter().copied().collect(),
        }
    }

    fn marks(path: &str, fields: &[(KeyId, i64)]) -> Vec<EodMarkRow> {
        to_eod_row(&row(path, fields)).into_iter().collect()
    }

    #[test]
    fn json_line_has_the_mark_and_its_inputs() {
        let rows = marks(
            "DEMO.SPOT.AAA",
            &[
                (KEY_DECIMALS, 2),
                (KEY_BID, 9_990),
                (KEY_OFFER, 10_010),
                (KEY_CLOSEPRICE, 10_000),
                (KEY_TRADE_SESSION_DATE, 20_260_102),
                (KEY_UPDATETIME, 5),
            ],
        );
        let mut out = Vec::new();
        write_json_lines(&mut out, &rows).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            concat!(
                r#"{"path":"DEMO.SPOT.AAA","mark_price":"100.00","mark_type":"CLOSEPRICE","#,
                r#""bid":"99.90","ask":"100.10","last":null,"close_price":"100.00","#,
                r#""settle_price":null,"theor_price":null,"update_time_ns":5,"#,
                r#""trade_session_date":20260102,"status":"Online","seq":7}"#,
                "\n"
            )
        );
    }

    #[test]
    fn zero_prices_count_as_missing() {
        assert!(marks("A", &[(KEY_BID, 0), (KEY_OFFER, 10)]).is_empty());
        let rows = marks("A", &[(KEY_BID, 0), (KEY_OFFER, 10), (KEY_LAST, 9)]);
        assert_eq!(rows[0].bid, None);
        assert_eq!(rows[0].ask.as_deref(), Some("0.10"));
        assert_eq!(rows[0].mark_type, "LAST");
    }

    #[test]
    fn ilp_line_for_an_ordinary_path() {
        let rows = marks("DEMO.SPOT.AAA", &[(KEY_LAST, 1_234), (KEY_UPDATETIME, 42)]);
        assert_eq!(
            ilp_lines(&rows).unwrap(),
            "eod_marks,path=DEMO.SPOT.AAA,mark_type=LAST,status=Online mark_price=12.34,seq=7i 42\n"
        );
    }

    #[test]
    fn ilp_escapes_the_path() {
        let rows = marks("DESK.A B,c=d\\e", &[(KEY_LAST, 100)]);
        assert_eq!(
            ilp_lines(&rows).unwrap(),
            "eod_marks,path=DESK.A\\ B\\,c\\=d\\\\e,mark_type=LAST,status=Online mark_price=1.00,seq=7i 1\n"
        );
    }

    #[test]
    fn clickhouse_error_hides_the_login() {
        // Port 0 is never listening.
        let error = write_clickhouse("http://user:secret@127.0.0.1:0/", "db.marks", &[]);
        let text = format!("{:?}", error.unwrap_err());
        assert!(
            text.contains("db.marks at ClickHouse 127.0.0.1:0"),
            "{text}"
        );
        assert!(!text.contains("secret"), "{text}");
        assert_eq!(
            without_login("http://127.0.0.1:8123"),
            "http://127.0.0.1:8123"
        );
    }

    #[test]
    fn key_mask_covers_every_field_read() {
        let mask = eod_key_mask();
        assert_eq!(mask.count_ones(), 14);
        assert_ne!(mask & (1 << KEY_BID), 0);
    }
}
