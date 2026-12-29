#![forbid(unsafe_code)]

//! `hw-client-gateway`: serves the public data of `hw-core` to many clients, as a program of its
//! own, so that no client can slow or stop the hub.
//!
//! It is one ordinary TCP client of the hub and keeps the last values and books itself. So far
//! it has this store, `/healthz`, `/readyz` and `/metrics`; clients cannot connect yet.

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

mod admin;
mod feed;
mod shared;
mod store;
#[cfg(test)]
mod tests;

use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use anyhow::{anyhow, ensure, Context, Result};
use clap::Parser;
use log::{info, warn};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

use crate::feed::Feed;
use crate::shared::Shared;
use crate::store::Limits;

#[derive(Parser, Debug)]
#[command(
    name = "hw-client-gateway",
    about = "Serves the public data of hw-core to many clients"
)]
struct Cli {
    /// Address of `hw-core`.
    #[arg(long, default_value = "127.0.0.1:7400")]
    hub: String,
    /// File with the token for `hw-core`. It must not give access to private data. Without
    /// it the gateway logs in as an unknown client.
    #[arg(long)]
    hub_token_file: Option<PathBuf>,
    /// Address of `/healthz`, `/readyz` and `/metrics`. Not meant for clients.
    #[arg(long, default_value = "127.0.0.1:7491")]
    admin_bind: SocketAddr,
    /// Instrument numbers must be below this. At least `instrument_capacity` of `hw-core`.
    #[arg(long, default_value_t = 65_536)]
    instrument_capacity: usize,
    /// Instruments that can have an order book.
    #[arg(long, default_value_t = 16_384)]
    max_books: usize,
    /// Levels of each side of a book. Must be `book_depth` of `hw-core`.
    #[arg(long, default_value_t = hw_lvc::DEFAULT_BOOK_DEPTH)]
    book_depth: usize,
    /// Records kept for readers that are behind. A power of two.
    #[arg(long, default_value_t = 65_536)]
    ring_capacity: usize,
}

impl Cli {
    fn limits(&self) -> Result<Limits> {
        ensure!(
            self.ring_capacity.is_power_of_two(),
            "--ring-capacity must be a power of two"
        );
        ensure!(
            (1..=hw_lvc::MAX_BOOK_DEPTH).contains(&self.book_depth),
            "--book-depth must be from 1 to {}",
            hw_lvc::MAX_BOOK_DEPTH
        );
        Ok(Limits {
            instruments: self.instrument_capacity,
            max_books: self.max_books,
            book_depth: self.book_depth,
            ring: self.ring_capacity,
        })
    }
}

struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }
    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!("[{}] {}", record.level(), record.args());
        }
    }
    fn flush(&self) {}
}

static LOGGER: StderrLogger = StderrLogger;

fn main() -> Result<()> {
    // Fails only if a logger is already set, and nothing else sets one.
    if log::set_logger(&LOGGER).is_ok() {
        log::set_max_level(log::LevelFilter::Info);
    }
    let cli = Cli::parse();
    let limits = cli.limits()?;
    let token = match &cli.hub_token_file {
        Some(path) => read_token(path)?,
        None => String::new(),
    };
    let admin = TcpListener::bind(cli.admin_bind)
        .with_context(|| format!("bind the admin address {}", cli.admin_bind))?;
    info!("admin pages on http://{}", admin.local_addr()?);
    if !admin.local_addr()?.ip().is_loopback() {
        warn!("the admin pages have no login and are open to the network");
    }
    let stop = stop_on_signal()?;
    let feed = Feed {
        addr: cli.hub,
        token,
    };
    run(&feed, &admin, &Shared::new(limits), &stop)
}

/// Run until `stop` is set or one of the parts ends.
fn run(feed: &Feed, admin: &TcpListener, shared: &Shared, stop: &AtomicBool) -> Result<()> {
    thread::scope(|scope| {
        let pages = thread::Builder::new()
            .name("admin".into())
            .spawn_scoped(scope, || {
                let _stop = StopAtEnd(stop);
                admin::run(admin, shared, stop)
            })?;
        {
            let _stop = StopAtEnd(stop);
            feed.run(shared, stop);
        }
        pages
            .join()
            .map_err(|_| anyhow!("the admin thread panicked"))?
            .context("the admin pages failed")
    })
}

/// Stops the program when the part that holds it ends.
struct StopAtEnd<'a>(&'a AtomicBool);

impl Drop for StopAtEnd<'_> {
    fn drop(&mut self) {
        // ORDERING: a plain stop flag; no other data is published through it.
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A flag that the first signal sets. The second one ends the program at once.
fn stop_on_signal() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [SIGINT, SIGTERM] {
        // In this order, or the first signal would already find the flag set.
        flag::register_conditional_shutdown(signal, 1, Arc::clone(&stop))?;
        flag::register(signal, Arc::clone(&stop))?;
    }
    Ok(stop)
}

/// The token in a file, without the white space around it.
fn read_token(path: &Path) -> Result<String> {
    let text =
        fs::read_to_string(path).with_context(|| format!("hub token file {}", path.display()))?;
    let token = text.trim();
    ensure!(
        !token.is_empty(),
        "the hub token file {} is empty",
        path.display()
    );
    Ok(token.to_string())
}
