#![forbid(unsafe_code)]

//! Shared crypto adapter engine for Highway.
//!
//! Provides exact fixed-point decimal parsing (zero `f64` rounding),
//! IEEE CRC32 book checksum verification (OKX/BitGet), L2 orderbook
//! synchronization, diffed SHM SPSC publishing, and managed WebSocket
//! reconnection with heartbeat & read-idle watchdogs.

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

pub mod book;
pub mod crc32;
pub mod decimal;
pub mod fields;
pub mod groups;
pub mod listing;
pub mod publisher;
pub mod selection;
pub mod session;
pub mod status;
pub mod ws;

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

pub use book::{BookLevelRaw, LocalOrderBook};
pub use crc32::{crc32_ieee, okx_bitget_book_checksum};
pub use decimal::{
    decimals_from_step, parse_exact_decimal, parse_fixed_decimal, parse_json_decimal,
};
pub use groups::{GroupedFeed, Groups};
pub use listing::{first_listing, get_json, listed, parse_names, statuses, Listed, Listing};
pub use publisher::{CryptoShmPublisher, InstMeta};
pub use selection::{changed_topics, matches_pattern, Selected, Selection, Update};
pub use session::{
    apply_listing, replay, run_feed, run_selecting_feed, unless_stopped, Ended, Feed,
    SelectingFeed, REPLAY_PATIENCE,
};
pub use status::{
    watch_statuses, ListedStatus, ListedStatuses, Statuses, TradingStatus, Watched,
    FAST_STATUS_INTERVAL, STATUS_INTERVAL,
};
pub use ws::{
    run_managed_ws, run_managed_ws_from, ConnectPace, EventSender, ManagedWsConfig, PingStrategy,
    WsEvent,
};

/// Target exchange network profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    #[default]
    Mainnet,
    Testnet,
    Demo,
}

impl Network {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "testnet" | "test" | "sandbox" => Self::Testnet,
            "demo" | "paper" | "simulated" => Self::Demo,
            _ => Self::Mainnet,
        }
    }

    #[inline]
    pub fn is_sandbox(self) -> bool {
        !matches!(self, Self::Mainnet)
    }
}

/// Current wall-clock time in nanoseconds since Unix epoch.
#[inline]
pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Normalize an exchange symbol for Highway's `EXCHANGE.BOARD.SYMBOL` grammar:
/// upper-cases ASCII, replaces `/`, `:` and `.` with `_`, keeps `[A-Z0-9_-]`, truncates to 32 bytes.
///
/// Any other letter becomes `U` and its Unicode number, so that names which differ only in such
/// letters stay different. If that is too long, the end is a hash of the name.
pub fn sanitize_symbol(raw: &str) -> String {
    let raw = raw.trim();
    let mut name = String::new();
    for c in raw.chars() {
        match c {
            '/' | ':' | '.' => name.push('_'),
            c if c.is_ascii_alphanumeric() || c == '_' || c == '-' => {
                name.push(c.to_ascii_uppercase());
            }
            c if c.is_ascii() => {}
            c => name.extend(format!("U{:04X}", u32::from(c)).chars()),
        }
    }
    if name.len() > MAX_SYMBOL && !raw.is_ascii() {
        let hash = format!("_{:016X}", xxh3_64(raw.as_bytes()));
        name.truncate(MAX_SYMBOL.saturating_sub(hash.len()));
        name.push_str(&hash);
    }
    name.truncate(MAX_SYMBOL);
    name
}

/// Letters in the symbol of a path.
const MAX_SYMBOL: usize = 32;

/// Parse a numeric trade ID or hash an arbitrary string trade ID into a deterministic non-zero `u64`.
#[inline]
pub fn normalize_trade_id(raw: &str) -> u64 {
    let trimmed = raw.trim();
    if let Ok(v) = trimmed.parse::<u64>() {
        if v != 0 {
            return v;
        }
    }
    let h = xxh3_64(trimmed.as_bytes());
    if h == 0 {
        1
    } else {
        h
    }
}

/// Build a hardened shared `reqwest::Client` with explicit connect/request timeouts.
pub fn build_rest_client(timeout_secs: u64) -> anyhow::Result<reqwest::Client> {
    Ok(rest_client_builder(timeout_secs).build()?)
}

/// Like [`build_rest_client`], for requests with a key. It follows no redirect, because the
/// headers with the key would go along to the new address.
///
/// The text of a `reqwest::Error` contains the address with its query, and some exchanges want
/// the signature there. Call `without_url` on it before it gets into a log.
///
/// # Errors
/// If TLS cannot be set up.
pub fn build_private_rest_client(timeout_secs: u64) -> reqwest::Result<reqwest::Client> {
    rest_client_builder(timeout_secs)
        .redirect(reqwest::redirect::Policy::none())
        .build()
}

fn rest_client_builder(timeout_secs: u64) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(timeout_secs.max(5)))
        // CANCEL-SAFE: a request that takes too long is dropped, and its answer never used.
        .pool_max_idle_per_host(4)
        .user_agent("highway-rs/0.1")
}

/// Standard stderr logger for isolated Highway crypto adapters.
pub fn init_stderr_logger() {
    struct StderrLogger;
    impl log::Log for StderrLogger {
        fn enabled(&self, metadata: &log::Metadata) -> bool {
            // Never more: below that, the websocket library writes whole messages, and the
            // login of an account has a key in it.
            metadata.level() <= log::Level::Info
        }
        fn log(&self, record: &log::Record) {
            if self.enabled(record.metadata()) {
                eprintln!(
                    "[{}] {}: {}",
                    record.level(),
                    record.target(),
                    record.args()
                );
            }
        }
        fn flush(&self) {}
    }
    static LOGGER: StderrLogger = StderrLogger;
    // Fails if the program has set a logger already; that one stays.
    drop(log::set_logger(&LOGGER));
    log::set_max_level(log::LevelFilter::Info);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_symbol_handles_hl_spot_hip3_and_deribit() {
        assert_eq!(sanitize_symbol("PURR/USDC"), "PURR_USDC");
        assert_eq!(sanitize_symbol("xyz:BRENTOIL"), "XYZ_BRENTOIL");
        assert_eq!(
            sanitize_symbol("BTC-26DEC26-100000-C"),
            "BTC-26DEC26-100000-C"
        );
        assert_eq!(sanitize_symbol("btc-usdt-swap"), "BTC-USDT-SWAP");
    }

    /// A fault in an earlier version: both were `USDT`, and shared one instrument.
    #[test]
    fn names_in_other_scripts_stay_different() {
        assert_eq!(sanitize_symbol("\u{5e01}\u{5b89}USDT"), "U5E01U5B89USDT");
        assert_eq!(sanitize_symbol("\u{725b}\u{6765}USDT"), "U725BU6765USDT");
        let long = |last| sanitize_symbol(&format!("{}{last}", "\u{5e01}".repeat(9)));
        assert_eq!(long('A').len(), 32);
        assert_ne!(long('A'), long('B'));
    }

    #[tokio::test]
    async fn a_client_for_keys_follows_no_redirect() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(stream.read(&mut [0; 4096]).await.unwrap() > 0);
            let answer = format!(
                "HTTP/1.1 302 Found\r\nlocation: http://{address}/other\r\n\
                 content-length: 0\r\nconnection: close\r\n\r\n"
            );
            stream.write_all(answer.as_bytes()).await.unwrap();
        });
        let client = build_private_rest_client(5).unwrap();
        let answer = client.get(format!("http://{address}/")).send().await;
        assert_eq!(answer.unwrap().status(), 302);
        server.await.unwrap();
    }

    #[test]
    fn normalize_trade_id_is_deterministic_and_nonzero() {
        assert_eq!(normalize_trade_id("123456789"), 123456789);
        let h1 = normalize_trade_id("bybit-uuid-abc-123");
        let h2 = normalize_trade_id("bybit-uuid-abc-123");
        assert_ne!(h1, 0);
        assert_eq!(h1, h2);
    }
}
