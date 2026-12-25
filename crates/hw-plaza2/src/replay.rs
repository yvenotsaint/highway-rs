//! Playing the messages of streams from a file, without the library.
//!
//! Each line is one JSON object with an `event` and the name of a `stream`:
//!
//! ```json
//! {"event":"open","stream":"FORTS_COMMON_REPL","tables":[{"name":"common","fields":[["replID","i8"],["price","d16.5"]]}]}
//! {"event":"begin","stream":"FORTS_COMMON_REPL"}
//! {"event":"row","stream":"FORTS_COMMON_REPL","table":"common","rev":7,"values":{"replID":1,"price":"75000.5"}}
//! {"event":"commit","stream":"FORTS_COMMON_REPL"}
//! {"event":"online","stream":"FORTS_COMMON_REPL"}
//! ```
//!
//! The other events are `rollback`, `life_number` (`number`), `clear_deleted` (`table`,
//! `rev`) and `close`. A field without a value is NULL. Decimals and times are texts.

use std::io::BufRead;
use std::rc::Rc;

use anyhow::{bail, ensure, Context, Result};
use hw_cgate::{Decimal, Decimals, Event, Field, Kind, Row, Scheme, Table};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::engine::{Engine, Model};

#[derive(Debug, Clone, Deserialize)]
pub struct TableSpec {
    pub name: String,
    /// Name and type code of each field, in the order of the row.
    pub fields: Vec<(String, String)>,
}

#[derive(Debug, Deserialize)]
struct Line {
    stream: String,
    #[serde(flatten)]
    event: LineEvent,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum LineEvent {
    Open {
        tables: Vec<TableSpec>,
    },
    Begin,
    Commit,
    Rollback,
    Online,
    Close,
    Row {
        table: String,
        rev: i64,
        values: Map<String, Value>,
    },
    LifeNumber {
        number: u32,
    },
    ClearDeleted {
        table: String,
        rev: i64,
    },
}

/// Bytes and alignment of a type. Rows are packed to 4 bytes.
fn layout(type_code: &str) -> Option<(usize, usize)> {
    let (letter, rest) = type_code.split_at_checked(1)?;
    match letter {
        "i" | "u" => rest.parse::<usize>().ok().map(|size| (size, size.min(4))),
        "c" => Some((rest.parse::<usize>().ok()?.checked_add(1)?, 1)),
        "t" => Some((10, 2)),
        "d" => {
            let digits = rest.split('.').next()?.parse::<usize>().ok()?;
            Some((digits.div_ceil(2).checked_add(3)?.max(PLAIN_DECIMAL), 1))
        }
        _ => None,
    }
}

/// The rows of the tables given by `specs`, as the library would lay them out.
///
/// # Errors
///
/// If a type code is unknown.
pub fn scheme(specs: &[TableSpec]) -> Result<Scheme> {
    let mut scheme = Scheme::default();
    for spec in specs {
        let mut fields = Vec::new();
        let mut end = 0_usize;
        for (index, (name, type_code)) in spec.fields.iter().enumerate() {
            let known = layout(type_code).with_context(|| format!("unknown type {type_code}"))?;
            let (size, align) = known;
            let offset = end.next_multiple_of(align.max(1));
            end = offset.saturating_add(size);
            fields.push(Field {
                name: name.clone(),
                type_code: type_code.clone(),
                index,
                offset,
                size,
            });
        }
        scheme.tables.push(Table {
            name: spec.name.clone(),
            size: end.next_multiple_of(4),
            fields,
        });
    }
    Ok(scheme)
}

/// The NULL marks and the bytes of a row of `table` with these values.
///
/// # Errors
///
/// If a value does not fit its field, or there is no such field.
pub fn encode(table: &Table, values: &Map<String, Value>) -> Result<(Vec<u8>, Vec<u8>)> {
    for name in values.keys() {
        ensure!(
            table.field(name).is_some(),
            "{} has no field {name}",
            table.name
        );
    }
    let mut nulls = vec![1; table.fields.len()];
    let mut body = vec![0; table.size];
    for (field, null) in table.fields.iter().zip(&mut nulls) {
        let Some(value) = values.get(&field.name).filter(|value| !value.is_null()) else {
            continue;
        };
        let bytes = encode_field(field, value);
        let bytes = bytes.with_context(|| format!("{}: {value} does not fit", field.name))?;
        let place = body.get_mut(field.offset..).unwrap_or_default();
        for (to, from) in place.iter_mut().zip(bytes) {
            *to = from;
        }
        *null = 0;
    }
    Ok((nulls, body))
}

fn encode_field(field: &Field, value: &Value) -> Option<Vec<u8>> {
    let bytes = match field.kind()? {
        Kind::Signed => {
            let number = value.as_i64()?;
            let bytes = number.to_le_bytes().get(..field.size)?.to_vec();
            let unused = 64_usize.checked_sub(field.size.checked_mul(8)?)?;
            let unused = u32::try_from(unused).ok()?;
            let kept = number.checked_shl(unused)?.checked_shr(unused)?;
            return (kept == number).then_some(bytes);
        }
        Kind::Unsigned => {
            let bytes = value.as_u64()?.to_le_bytes();
            let (kept, rest) = bytes.split_at_checked(field.size)?;
            return rest.iter().all(|byte| *byte == 0).then(|| kept.to_vec());
        }
        Kind::Decimal => encode_decimal(value.as_str()?)?,
        Kind::Text => value.as_str()?.as_bytes().to_vec(),
        Kind::Time => encode_time(value.as_str()?)?,
    };
    // A text needs room for its NUL.
    let room = field
        .size
        .checked_sub(usize::from(field.kind()? == Kind::Text))?;
    (bytes.len() <= room).then_some(bytes)
}

/// Bytes of a decimal as [`PlainDecimals`] reads it.
const PLAIN_DECIMAL: usize = 9;

fn encode_decimal(text: &str) -> Option<Vec<u8>> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mantissa: i64 = format!("{whole}{fraction}").parse().ok()?;
    let mut bytes = mantissa.to_le_bytes().to_vec();
    bytes.push(u8::try_from(fraction.len()).ok()?);
    Some(bytes)
}

/// `2026-12-25T10:00:00.000`
fn encode_time(text: &str) -> Option<Vec<u8>> {
    let is_separator = |c: char| !c.is_ascii_digit();
    let parts: Option<Vec<u16>> = text.split(is_separator).map(|p| p.parse().ok()).collect();
    let parts = parts?;
    let [year, month, day, hour, minute, second, milli] = <[u16; 7]>::try_from(parts).ok()?;
    let mut bytes = year.to_le_bytes().to_vec();
    for part in [month, day, hour, minute, second] {
        bytes.push(u8::try_from(part).ok()?);
    }
    bytes.push(0);
    bytes.extend(milli.to_le_bytes());
    Some(bytes)
}

/// Reads the decimals written by [`encode`]: the mantissa in 8 bytes, then the scale. The
/// library packs them differently.
#[derive(Debug, Clone, Copy)]
pub struct PlainDecimals;

impl Decimals for PlainDecimals {
    fn decimal(&self, bytes: &[u8]) -> Option<Decimal> {
        let (mantissa, rest) = bytes.split_first_chunk::<8>()?;
        Some(Decimal {
            mantissa: i64::from_le_bytes(*mantissa),
            scale: *rest.first()?,
        })
    }
}

/// Play `lines` into `engine`, whose streams have these `names`.
///
/// # Errors
///
/// If a line cannot be read, or the engine loses its trust in a stream.
pub fn play<M: Model>(lines: impl BufRead, names: &[String], engine: &mut Engine<M>) -> Result<()> {
    let mut schemes: Vec<Rc<Scheme>> = names.iter().map(|_| Rc::default()).collect();
    for (number, line) in (1_usize..).zip(lines.lines()) {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        play_line(&line, names, &mut schemes, engine).with_context(|| format!("line {number}"))?;
        engine.settle();
        engine.tick();
    }
    Ok(())
}

fn play_line<M: Model>(
    line: &str,
    names: &[String],
    schemes: &mut [Rc<Scheme>],
    engine: &mut Engine<M>,
) -> Result<()> {
    let Line { stream, event } = serde_json::from_str(line)?;
    let index = names.iter().position(|name| *name == stream);
    let index = index.with_context(|| format!("the config has no stream {stream}"))?;
    let scheme = schemes.get_mut(index).context("no scheme")?;
    let position = |name: &str| {
        let found = scheme.table(name).map(|(position, _)| position);
        found.with_context(|| format!("no table {name}"))
    };
    let event = match event {
        LineEvent::Open { tables } => {
            *scheme = Rc::new(self::scheme(&tables)?);
            engine.lost(index);
            engine.start(index);
            engine.handle(index, Event::Open(Rc::clone(scheme)));
            return Ok(());
        }
        LineEvent::Close => {
            engine.lost(index);
            return Ok(());
        }
        LineEvent::Begin => Event::Begin,
        LineEvent::Commit => Event::Commit,
        LineEvent::Rollback => Event::Rollback,
        LineEvent::Online => Event::Online,
        LineEvent::LifeNumber { number } => Event::LifeNumber {
            number,
            keep_rows: false,
        },
        LineEvent::ClearDeleted { table, rev } => Event::ClearDeleted {
            table: position(&table)?,
            revision: rev,
        },
        LineEvent::Row { table, rev, values } => {
            let position = position(&table)?;
            let layout = scheme.tables.get(position).context("no table")?;
            let (nulls, body) = encode(layout, &values)?;
            let row = Row::new(scheme, position, rev, &nulls, &body, &PlainDecimals);
            engine.handle(index, Event::Row(row.context("no table")?));
            return trusted(engine, index);
        }
    };
    engine.handle(index, event);
    trusted(engine, index)
}

fn trusted<M: Model>(engine: &Engine<M>, index: usize) -> Result<()> {
    if engine.is_running(index) || engine.is_stopped(index) {
        return Ok(());
    }
    bail!("the stream must be opened again after this");
}
