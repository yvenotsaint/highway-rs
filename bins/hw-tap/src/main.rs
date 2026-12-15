#![forbid(unsafe_code)]

//! `hw-tap` — CLI inspector for Highway binary frames (replaces `nats sub`).

use std::io::{Read, Write};
use std::net::TcpStream;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_proto::{decode_server_msg, encode_login, encode_subscribe_classes, ProtoError, ServerMsg};
use hw_types::keys::{all_keys_mask, key_def, lookup_key};
use hw_types::stream_class;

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
    let mask = parse_key_mask(&cli.keys)?;

    let mut stream = TcpStream::connect(&cli.addr)
        .with_context(|| format!("connect to hw-core at {}", cli.addr))?;
    let _ = stream.set_nodelay(true);

    let mut classes = stream_class::CLASS_KV;
    if cli.books {
        classes |= stream_class::CLASS_BOOK;
    }
    if cli.trades {
        classes |= stream_class::CLASS_TRADE;
    }
    let mut out = Vec::with_capacity(256);
    encode_login(&mut out, &cli.token, "hw-tap");
    encode_subscribe_classes(&mut out, 1, cli.throttle_ms, mask, classes, &cli.pattern);
    stream.write_all(&out)?;

    let mut in_buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    loop {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            eprintln!("disconnected");
            break;
        }
        in_buf.extend_from_slice(&tmp[..n]);
        loop {
            match decode_server_msg(&in_buf) {
                Ok((consumed, msg)) => {
                    in_buf.drain(..consumed);
                    match msg {
                        ServerMsg::LoginAck {
                            session_id,
                            heartbeat_ms,
                            ok,
                        } => {
                            println!("LOGIN_ACK session={session_id} ok={ok} hb={heartbeat_ms}ms");
                        }
                        ServerMsg::SubAck {
                            req_id,
                            resolved_count,
                            snapshot_seq,
                        } => {
                            println!("SUB_ACK req={req_id} instruments={resolved_count} snap_seq={snapshot_seq}");
                        }
                        ServerMsg::KvBatch {
                            inst,
                            seq,
                            flags,
                            pairs,
                        } => {
                            print!("KV inst={inst} seq={seq} flags={flags:#x}");
                            for (k, v) in pairs {
                                let name = key_def(k).map(|d| d.name).unwrap_or("?");
                                print!(" {name}={v}");
                            }
                            println!();
                        }
                        ServerMsg::PathInfo { inst, path } => {
                            println!("PATH_INFO inst={inst} path={path}");
                        }
                        ServerMsg::BookSnap {
                            inst,
                            seq,
                            decimals,
                            bids,
                            asks,
                        } => {
                            println!(
                                "BOOK_SNAP inst={inst} seq={seq} dec={decimals} bids={} asks={}",
                                bids.len(),
                                asks.len()
                            );
                        }
                        ServerMsg::BookDelta {
                            inst,
                            seq,
                            rpt_seq,
                            ops,
                            ..
                        } => {
                            println!(
                                "BOOK_DELTA inst={inst} seq={seq} rpt_seq={rpt_seq} ops={}",
                                ops.len()
                            );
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
                            println!(
                                "TRADE inst={inst} seq={seq} id={trade_id} px={price} qty={qty} side={aggressor_side}"
                            );
                        }
                        ServerMsg::Status {
                            source,
                            inst,
                            status,
                        } => {
                            println!("STATUS source={source} inst={inst} status={status:?}");
                        }
                        ServerMsg::Heartbeat { ts_ns } => {
                            println!("HEARTBEAT ts={ts_ns}");
                        }
                    }
                }
                Err(ProtoError::Incomplete) => break,
                Err(e) => bail!("protocol error: {e}"),
            }
        }
    }
    Ok(())
}
