#![forbid(unsafe_code)]

//! Rows from a file instead of the exchange, for tests without a connection.
//!
//! One JSON object per line, with the column names of the exchange:
//!
//! ```json
//! {"table":"SECURITIES","rows":[{"SECBOARD":"EXMP","SECCODE":"DEMO","DECIMALS":2,"LAST":"10.50"}]}
//! ```
//!
//! Numbers have their decimal point. `"clear":true` means that the rows replace all earlier
//! ones of the table.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use hw_mtesrl::{BadValue, Number, Value};
use log::info;
use serde::Deserialize;

use crate::publisher::Publisher;
use crate::record::{as_record, bad, Record};
use crate::session::{pause, Mapper};
use crate::stop::Stop;

/// How long `hw-core` may take to read the last records.
const DRAIN_LIMIT: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    table: String,
    rows: Vec<JsonRow>,
    #[serde(default)]
    clear: bool,
}

/// A row in JSON.
#[derive(Debug, Deserialize)]
pub struct JsonRow(BTreeMap<String, serde_json::Value>);

impl Record for JsonRow {
    fn value(&self, column: &str) -> Result<Option<Value<'_>>, BadValue> {
        let Some(value) = self.0.get(column) else {
            return Ok(None);
        };
        match value {
            serde_json::Value::Null => Ok(Some(Value::Null)),
            serde_json::Value::String(text) if text.trim().is_empty() => Ok(Some(Value::Null)),
            serde_json::Value::String(text) => Ok(Some(Value::Text(text.trim()))),
            serde_json::Value::Number(number) => Number::parse(&number.to_string())
                .map(|number| Some(Value::Number(number)))
                .ok_or_else(|| bad(column, "not a decimal number")),
            serde_json::Value::Bool(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_) => Err(bad(column, "neither text nor number")),
        }
    }

    fn is_complete(&self) -> bool {
        false
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn key(&self) -> Option<Vec<u8>> {
        None
    }
}

/// Publish a whole file as one load, then return.
pub fn run(
    path: &Path,
    delay: Duration,
    mapper: &mut dyn Mapper,
    publisher: &mut Publisher,
    stop: &Stop,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    publisher.begin_load();
    let mut count = 0usize;
    for line in BufReader::new(file).lines() {
        count = count.saturating_add(1);
        let line = line?;
        if !line.trim().is_empty() {
            apply(&line, mapper, publisher).with_context(|| format!("line {count}"))?;
            pause(delay, publisher, stop);
        }
    }
    publisher.end_load(mapper.absent());
    let started = Instant::now();
    while !publisher.service() {
        ensure!(
            started.elapsed() < DRAIN_LIMIT,
            "hw-core does not read the ring"
        );
        pause(Duration::from_millis(1), publisher, stop);
    }
    info!("[replay] published {count} lines");
    Ok(())
}

fn apply(line: &str, mapper: &mut dyn Mapper, publisher: &mut Publisher) -> Result<()> {
    let line: Line = serde_json::from_str(line)?;
    let requests = mapper.requests();
    let index = requests
        .iter()
        .position(|request| request.table == line.table)
        .with_context(|| format!("this program does not read the table {}", line.table))?;
    let rows: Vec<&dyn Record> = line.rows.iter().map(as_record).collect();
    mapper.apply(index, &rows, line.clear, publisher);
    Ok(())
}
