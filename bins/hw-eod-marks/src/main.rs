#![forbid(unsafe_code)]

//! `hw-eod-marks` — EOD closing-mark dumper.
//!
//! Queries `hw-core` at market close via `hw-client::fetch_snapshot`, selects
//! the authoritative closing mark per instrument, and writes to:
//! - ClickHouse HTTP (`JSONEachRow`)
//! - QuestDB ILP (`host:9009`)
//! - Local JSONL file (optional audit/dev output)

use std::fs::File;
use std::io::{BufWriter, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use hw_client::{HighwayClient, SnapshotRow};
use hw_types::keys::{
    KEY_ACCRUEDINT, KEY_BID, KEY_CLOSEPRICE, KEY_DECIMALS, KEY_LAST, KEY_LCLOSEPRICE, KEY_OFFER,
    KEY_SETTLEPRICE, KEY_SETTLEPRICE_CLR, KEY_SRC_STATUS, KEY_THEORPRICE, KEY_TRADE_SESSION_DATE,
    KEY_UPDATETIME, KEY_VOLAT,
};
use serde::Serialize;

#[derive(Parser, Debug)]
#[command(name = "hw-eod-marks", about = "Query Highway LVC at close and persist EOD marks")]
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
pub struct EodMarkRow {
    pub path: String,
    pub mark_price: String,
    pub mark_type: String,
    pub bid: Option<String>,
    pub ask: Option<String>,
    pub last: Option<String>,
    pub close_price: Option<String>,
    pub settle_price: Option<String>,
    pub theor_price: Option<String>,
    pub update_time_ns: u64,
    pub trade_session_date: Option<u32>,
    pub status: String,
    pub seq: u64,
}

pub fn eod_key_mask() -> u128 {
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

pub fn to_eod_row(row: &SnapshotRow) -> Option<EodMarkRow> {
    let (mark_type, mark_mantissa) = row.select_eod_mark()?;
    Some(EodMarkRow {
        path: row.path.clone(),
        mark_price: row.format_px(mark_mantissa),
        mark_type: mark_type.to_string(),
        bid: row.get(KEY_BID).filter(|&v| v > 0).map(|v| row.format_px(v)),
        ask: row.get(KEY_OFFER).filter(|&v| v > 0).map(|v| row.format_px(v)),
        last: row.get(KEY_LAST).filter(|&v| v > 0).map(|v| row.format_px(v)),
        close_price: row
            .get(KEY_CLOSEPRICE)
            .filter(|&v| v > 0)
            .map(|v| row.format_px(v)),
        settle_price: row
            .get(KEY_SETTLEPRICE)
            .filter(|&v| v > 0)
            .map(|v| row.format_px(v)),
        theor_price: row
            .get(KEY_THEORPRICE)
            .filter(|&v| v > 0)
            .map(|v| row.format_px(v)),
        update_time_ns: row.update_time_ns(),
        trade_session_date: row.trade_session_date(),
        status: format!("{:?}", row.status()),
        seq: row.seq,
    })
}

fn write_clickhouse(base_url: &str, table: &str, rows: &[EodMarkRow]) -> Result<()> {
    let mut body = String::with_capacity(rows.len() * 160);
    for r in rows {
        body.push_str(&serde_json::to_string(r)?);
        body.push('\n');
    }
    let url = format!(
        "{}/?query=INSERT%20INTO%20{}%20FORMAT%20JSONEachRow",
        base_url.trim_end_matches('/'),
        table
    );
    ureq::post(&url)
        .header("Content-Type", "application/x-ndjson")
        .send(body.as_bytes())
        .with_context(|| format!("POST ClickHouse {url}"))?;
    Ok(())
}

fn write_questdb_ilp(addr: &str, rows: &[EodMarkRow]) -> Result<()> {
    let mut stream = TcpStream::connect(addr).with_context(|| format!("connect QuestDB ILP {addr}"))?;
    let mut buf = String::with_capacity(rows.len() * 128);
    for r in rows {
        let ts = if r.update_time_ns > 0 {
            r.update_time_ns
        } else {
            1
        };
        buf.push_str(&format!(
            "eod_marks,path={},mark_type={},status={} mark_price={},seq={}i {}\n",
            r.path, r.mark_type, r.status, r.mark_price, r.seq, ts
        ));
    }
    stream.write_all(buf.as_bytes())?;
    Ok(())
}

fn write_jsonl(path: &PathBuf, rows: &[EodMarkRow]) -> Result<()> {
    let mut w = BufWriter::new(File::create(path)?);
    for r in rows {
        writeln!(w, "{}", serde_json::to_string(r)?)?;
    }
    w.flush()?;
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
        eprintln!("[hw-eod-marks] inserted {} rows into ClickHouse {}", eod_rows.len(), cli.clickhouse_table);
    }
    if let Some(ref qdb) = cli.questdb_ilp_addr {
        write_questdb_ilp(qdb, &eod_rows)?;
        eprintln!("[hw-eod-marks] sent {} ILP lines to QuestDB {qdb}", eod_rows.len());
    }
    Ok(())
}
