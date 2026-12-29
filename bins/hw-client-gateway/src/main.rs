#![forbid(unsafe_code)]

//! `hw-client-gateway`: serves the public data of `hw-core` to many clients, as a program of its
//! own, so that no client can slow or stop the hub.
//!
//! It is one ordinary TCP client of the hub and keeps the last values and books itself. Clients
//! connect to it with websockets. The operator has `/healthz`, `/readyz` and `/metrics`.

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

mod access;
mod admin;
mod auth;
mod books;
mod client;
mod feed;
mod server;
mod shared;
mod store;
mod subs;
#[cfg(test)]
mod tests;
mod wire;

use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;

use anyhow::{anyhow, ensure, Context, Result};
use clap::Parser;
use hw_access::Watcher;
use log::{info, warn};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

use crate::access::Access;
use crate::feed::Feed;
use crate::server::{Checks, Server, Settings};
use crate::shared::{Gauge, Shared};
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
    /// Address of the websockets, which are at `/v2/stream`. They are not encrypted.
    #[arg(long, default_value = "127.0.0.1:7492")]
    bind: SocketAddr,
    /// Clients at the same time.
    #[arg(long, default_value_t = 2_500)]
    max_clients: usize,
    /// Clients with the same address. Behind a proxy all of them have the address of the proxy.
    #[arg(long, default_value_t = 100)]
    max_clients_per_address: usize,
    /// A web page that may connect, such as `https://example.org`. Can be given several times.
    /// Programs that are not web pages may always.
    #[arg(long)]
    allow_origin: Vec<String>,
    /// Let clients in without a token that `hw-core` knows.
    #[arg(long)]
    allow_anonymous: bool,
    /// File that says who may log in and what each user sees. It is read again when it
    /// changes. Without it, `hw-core` is asked whether it knows a token.
    #[arg(long, conflicts_with = "allow_anonymous")]
    access_file: Option<PathBuf>,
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
    let access = cli.access_file.as_deref().map(open_access).transpose()?;
    let admin = TcpListener::bind(cli.admin_bind)
        .with_context(|| format!("bind the admin address {}", cli.admin_bind))?;
    info!("admin pages on http://{}", admin.local_addr()?);
    if !admin.local_addr()?.ip().is_loopback() {
        warn!("the admin pages have no login and are open to the network");
    }
    let clients = TcpListener::bind(cli.bind)
        .with_context(|| format!("bind the address for clients {}", cli.bind))?;
    info!("websockets on ws://{}{}", clients.local_addr()?, wire::PATH);
    if !clients.local_addr()?.ip().is_loopback() {
        warn!("connections of clients are not encrypted; put a TLS proxy in front");
    }
    if cli.allow_anonymous {
        warn!("clients need no token");
    }
    let stop = stop_on_signal()?;
    let program = Program {
        feed: Feed {
            addr: cli.hub,
            token,
        },
        admin,
        clients,
        settings: Settings {
            max_clients: cli.max_clients,
            max_per_address: cli.max_clients_per_address,
            origins: cli.allow_origin,
            allow_anonymous: cli.allow_anonymous,
        },
        access,
    };
    run(program, &Shared::new(limits), &stop)
}

struct Program {
    feed: Feed,
    admin: TcpListener,
    clients: TcpListener,
    settings: Settings,
    /// The access file, if there is one.
    access: Option<Watcher>,
}

fn open_access(path: &Path) -> Result<Watcher> {
    Watcher::open(path.to_path_buf()).with_context(|| format!("the access file {}", path.display()))
}

/// Tokens that wait to be checked, and answers that wait to be read.
const MAX_CHECKS: usize = 1024;

/// Run until `stop` is set or one of the parts ends.
fn run(program: Program, shared: &Shared, stop: &AtomicBool) -> Result<()> {
    let Program {
        feed,
        admin,
        clients,
        settings,
        access,
    } = program;
    let (access, follower) = access.map(Access::follow).unzip();
    if follower.is_some() {
        shared.counters.access_file_ok.get_or_init(Gauge::healthy);
    }
    let feed = &feed;
    let (ask, asked) = mpsc::sync_channel(MAX_CHECKS);
    let (answer, verdicts) = mpsc::sync_channel(MAX_CHECKS);
    let checks = Checks { ask, verdicts };
    thread::scope(|scope| {
        let part = |name: &str| thread::Builder::new().name(name.into());
        let pages = part("admin").spawn_scoped(scope, || {
            let _stop = StopAtEnd(stop);
            admin::run(&admin, shared, stop)
        })?;
        let server = part("clients").spawn_scoped(scope, move || {
            let _stop = StopAtEnd(stop);
            let server = Server::new(&settings, shared, checks).with_access(access);
            server.run(clients, stop)
        })?;
        let auth = part("auth").spawn_scoped(scope, move || {
            let _stop = StopAtEnd(stop);
            auth::run(&feed.addr, &asked, &answer, stop);
        })?;
        let follower = follower.map(|follower| {
            part("access-file").spawn_scoped(scope, move || {
                let _stop = StopAtEnd(stop);
                follower.run(shared, stop);
            })
        });
        let follower = follower.transpose()?;
        {
            let _stop = StopAtEnd(stop);
            feed.run(shared, stop);
        }
        let ended = |_| anyhow!("a thread panicked");
        follower.map_or(Ok(()), |thread| thread.join().map_err(ended))?;
        auth.join().map_err(ended)?;
        server.join().map_err(ended)?.context("serving clients")?;
        pages.join().map_err(ended)?.context("the admin pages")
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
