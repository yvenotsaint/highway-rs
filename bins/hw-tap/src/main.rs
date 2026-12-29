#![forbid(unsafe_code)]

//! `hw-tap` — CLI inspector for Highway binary frames (replaces `nats sub`).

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

use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_proto::{decode_server_msg, encode_login, encode_subscribe_classes, ProtoError, ServerMsg};
use hw_types::keys::{all_keys_mask, key_def, lookup_key};
use hw_types::{stream_class, KeyId};

#[derive(Parser, Debug)]
#[command(name = "hw-tap", about = "Inspect live KV updates from hw-core")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:7400")]
    addr: String,
    #[arg(long, default_value = "*")]
    pattern: String,
    /// Comma-separated key names (e.g. "BID,OFFER,LAST") or "*" for all keys.
    #[arg(long, default_value = "*")]
    keys: String,
    #[arg(long, default_value_t = 0)]
    throttle_ms: u32,
    #[arg(long, default_value = "dev")]
    token: String,
    /// Also subscribe to Order Book snapshots & deltas.
    #[arg(long, default_value_t = false)]
    books: bool,
    /// Also subscribe to RELIABLE Trade prints.
    #[arg(long, default_value_t = false)]
    trades: bool,
    /// Also print what the exchange calls the instruments, as far as the adapters say it.
    #[arg(long, default_value_t = false)]
    names: bool,
}

fn parse_key_mask(raw: &str) -> Result<u128> {
    if raw.trim() == "*" {
        return Ok(all_keys_mask());
    }
    let mut mask = 0u128;
    for tok in raw.split(',') {
        let name = tok.trim();
        if name.is_empty() {
            continue;
        }
        let Some(id) = lookup_key(name) else {
            bail!("unknown key `{name}`");
        };
        mask |= 1u128 << id;
    }
    Ok(mask)
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let stream = subscribe(&cli)?;
    print_messages(stream, &mut io::stdout().lock())
}

/// Connect, log in and subscribe.
fn subscribe(cli: &Cli) -> Result<TcpStream> {
    let mask = parse_key_mask(&cli.keys)?;
    let mut stream = TcpStream::connect(&cli.addr)
        .with_context(|| format!("connect to hw-core at {}", cli.addr))?;
    // Only a matter of speed, so a failure does not count.
    drop(stream.set_nodelay(true));

    let mut classes = stream_class::CLASS_KV;
    if cli.books {
        classes |= stream_class::CLASS_BOOK;
    }
    if cli.trades {
        classes |= stream_class::CLASS_TRADE;
    }
    if cli.names {
        classes |= stream_class::CLASS_NAMES;
    }
    let mut out = Vec::with_capacity(256);
    encode_login(&mut out, &cli.token, "hw-tap");
    encode_subscribe_classes(&mut out, 1, cli.throttle_ms, mask, classes, &cli.pattern);
    stream.write_all(&out)?;
    Ok(stream)
}

/// Print every message until the connection ends or nobody reads the output any more.
fn print_messages(mut stream: impl Read, out: &mut impl Write) -> Result<()> {
    let mut in_buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    loop {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            eprintln!("disconnected");
            return Ok(());
        }
        in_buf.extend(tmp.iter().take(n));
        loop {
            match decode_server_msg(&in_buf) {
                Ok((consumed, msg)) => {
                    in_buf.drain(..consumed);
                    match print_message(out, &msg) {
                        // The reader of a pipe is done, as in `hw-tap | head`.
                        Err(e) if e.kind() == ErrorKind::BrokenPipe => return Ok(()),
                        result => result.context("write output")?,
                    }
                }
                Err(ProtoError::Incomplete) => break,
                Err(e) => bail!("protocol error: {e}"),
            }
        }
    }
}

fn print_message(out: &mut impl Write, msg: &ServerMsg) -> io::Result<()> {
    match msg {
        ServerMsg::LoginAck {
            session_id,
            heartbeat_ms,
            ok,
        } => {
            writeln!(
                out,
                "LOGIN_ACK session={session_id} ok={ok} hb={heartbeat_ms}ms"
            )
        }
        ServerMsg::SubAck {
            req_id,
            resolved_count,
            snapshot_seq,
        } => {
            writeln!(
                out,
                "SUB_ACK req={req_id} instruments={resolved_count} snap_seq={snapshot_seq}"
            )
        }
        ServerMsg::KvBatch {
            inst,
            seq,
            flags,
            pairs,
        } => {
            write!(out, "KV inst={inst} seq={seq} flags={flags:#x}")?;
            print_values(out, pairs)
        }
        ServerMsg::PathInfo { inst, path } => writeln!(out, "PATH_INFO inst={inst} path={path}"),
        ServerMsg::NameInfo { inst, names } => writeln!(
            out,
            "NAMES inst={inst} code={:?} name={:?} currency={:?} unit={:?}",
            names.code, names.name, names.currency, names.unit
        ),
        ServerMsg::Status {
            source,
            inst,
            status,
        } => {
            writeln!(out, "STATUS source={source} inst={inst} status={status:?}")
        }
        ServerMsg::Heartbeat { ts_ns } => writeln!(out, "HEARTBEAT ts={ts_ns}"),
        ServerMsg::BookSnap { .. } | ServerMsg::BookDelta { .. } | ServerMsg::Trade { .. } => {
            print_market(out, msg)
        }
    }
}

/// The book and trade messages of [`print_message`].
fn print_market(out: &mut impl Write, msg: &ServerMsg) -> io::Result<()> {
    match msg {
        ServerMsg::BookSnap {
            inst,
            seq,
            decimals,
            bids,
            asks,
        } => {
            let (bids, asks) = (bids.len(), asks.len());
            writeln!(
                out,
                "BOOK_SNAP inst={inst} seq={seq} dec={decimals} bids={bids} asks={asks}"
            )
        }
        ServerMsg::BookDelta {
            inst,
            seq,
            rpt_seq,
            ops,
            ..
        } => {
            let ops = ops.len();
            writeln!(
                out,
                "BOOK_DELTA inst={inst} seq={seq} rpt_seq={rpt_seq} ops={ops}"
            )
        }
        ServerMsg::Trade {
            inst,
            seq,
            trade_id,
            price,
            qty,
            aggressor_side,
            ..
        } => {
            writeln!(out, "TRADE inst={inst} seq={seq} id={trade_id} px={price} qty={qty} side={aggressor_side}")
        }
        ServerMsg::LoginAck { .. }
        | ServerMsg::SubAck { .. }
        | ServerMsg::KvBatch { .. }
        | ServerMsg::PathInfo { .. }
        | ServerMsg::NameInfo { .. }
        | ServerMsg::Status { .. }
        | ServerMsg::Heartbeat { .. } => Ok(()),
    }
}

fn print_values(out: &mut impl Write, pairs: &[(KeyId, i64)]) -> io::Result<()> {
    for &(key, value) in pairs {
        let name = key_def(key).map_or("?", |def| def.name);
        write!(out, " {name}={value}")?;
    }
    writeln!(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_proto as wire;
    use hw_types::{keys::KEY_BID, BookLevelOp, SourceStatus};

    fn stream() -> Vec<u8> {
        let mut buf = Vec::new();
        wire::encode_login_ack(&mut buf, 7, 5000, true);
        wire::encode_sub_ack(&mut buf, 1, 2, 3);
        wire::encode_path_info(&mut buf, 4, "SIM.SPOT.A");
        let names = hw_types::Names {
            code: "A/1".into(),
            unit: "lot".into(),
            ..hw_types::Names::default()
        };
        wire::encode_name_info(&mut buf, 4, &names);
        wire::encode_kv_batch(&mut buf, 4, 9, 1, &[(KEY_BID, -5), (999, 6)]);
        wire::encode_book_snap(&mut buf, 4, 10, 2, &[(1, 2, 3)], &[(4, 5, 6), (7, 8, 9)]);
        wire::encode_book_delta(&mut buf, 4, 11, 12, 2, &[BookLevelOp::default()]);
        wire::encode_trade(&mut buf, 4, 13, 14, 15, 16, 17, 1, 2);
        wire::encode_status(&mut buf, 8, 4, SourceStatus::Stale);
        wire::encode_heartbeat(&mut buf, 18);
        buf
    }

    const TEXT: &str = "\
LOGIN_ACK session=7 ok=true hb=5000ms
SUB_ACK req=1 instruments=2 snap_seq=3
PATH_INFO inst=4 path=SIM.SPOT.A
NAMES inst=4 code=\"A/1\" name=\"\" currency=\"\" unit=\"lot\"
KV inst=4 seq=9 flags=0x1 BID=-5 ?=6
BOOK_SNAP inst=4 seq=10 dec=2 bids=1 asks=2
BOOK_DELTA inst=4 seq=11 rpt_seq=12 ops=1
TRADE inst=4 seq=13 id=15 px=16 qty=17 side=1
STATUS source=8 inst=4 status=Stale
HEARTBEAT ts=18
";

    /// Gives one byte per read.
    struct Slow<'a>(&'a [u8]);

    impl Read for Slow<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let len = buf.len().min(1);
            self.0.read(&mut buf[..len])
        }
    }

    #[test]
    fn every_message_is_printed_however_it_arrives() {
        let bytes = stream();
        let (mut whole, mut split) = (Vec::new(), Vec::new());
        print_messages(bytes.as_slice(), &mut whole).unwrap();
        print_messages(Slow(&bytes), &mut split).unwrap();
        assert_eq!(String::from_utf8(whole).unwrap(), TEXT);
        assert_eq!(String::from_utf8(split).unwrap(), TEXT);
    }

    #[test]
    fn an_invalid_frame_is_an_error() {
        let mut out = Vec::new();
        let bytes = [stream(), vec![0xFF; 64]].concat();
        assert!(print_messages(bytes.as_slice(), &mut out).is_err());
        assert_eq!(String::from_utf8(out).unwrap(), TEXT);
    }

    #[test]
    fn a_closed_pipe_ends_it_but_a_full_disk_is_an_error() {
        struct Broken(ErrorKind);
        impl Write for Broken {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(self.0.into())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let bytes = stream();
        print_messages(bytes.as_slice(), &mut Broken(ErrorKind::BrokenPipe)).unwrap();
        assert!(print_messages(bytes.as_slice(), &mut Broken(ErrorKind::StorageFull)).is_err());
    }

    #[test]
    fn keys_are_read_as_a_list() {
        assert_eq!(parse_key_mask(" * ").unwrap(), all_keys_mask());
        assert_eq!(parse_key_mask("bid,, BID ").unwrap(), 1 << KEY_BID);
        assert_eq!(parse_key_mask("").unwrap(), 0);
        assert!(parse_key_mask("BID,NOPE").is_err());
    }
}
