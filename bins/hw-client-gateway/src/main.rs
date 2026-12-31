#![forbid(unsafe_code)]

//! `hw-client-gateway`: serves the public data of `hw-core` to many clients, as a program of its
//! own, so that no client can slow or stop the hub.
//!
//! It is one ordinary TCP client of the hub and keeps the last values and books itself. Clients
//! connect to it with websockets. If the operator allows private data, a client that asks for
//! some gets it over a connection of its own to the hub, with its own token. The operator has `/healthz`, `/readyz` and `/metrics`.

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

mod accept;
mod access;
mod admin;
mod auth;
mod books;
mod client;
mod feed;
mod frames;
mod private;
mod quota;
mod server;
mod shared;
mod store;
mod subs;
#[cfg(test)]
mod tests;
mod trades;
mod wire;

use std::any::Any;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use clap::Parser;
use hw_access::Watcher;
use log::{info, warn};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

use crate::accept::Newcomer;
use crate::access::Access;
use crate::auth::{Ask, Auth};
use crate::feed::Feed;
use crate::server::{Lines, Server, Settings};
use crate::shared::{Gauge, Shared};
use crate::store::Limits;
use crate::subs::{Intervals, MAX_INTERVAL};

#[derive(Parser, Debug)]
#[command(
    name = "hw-client-gateway",
    about = "Serves the public data of hw-core to many clients"
)]
struct Cli {
    /// Address of `hw-core`.
    #[arg(long, default_value = "127.0.0.1:7400")]
    hub: String,
    /// File with the token for `hw-core`. It must not give access to private data, also with
    /// `--private-data`. Without it the gateway logs in as an unknown client.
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
    /// Let clients read private data, whose paths begin with `PRIV.` or `PRIVATE.`. Each client
    /// that asks for some gets a connection of its own to `hw-core`, with its own token, and
    /// sees what `hw-core` lets that token see.
    #[arg(long, conflicts_with = "allow_anonymous")]
    private_data: bool,
    /// Clients with private data at the same time. Keep it well below `max_sessions` of
    /// `hw-core`, which also needs room for the gateway itself and all its other clients.
    #[arg(long, default_value_t = 1_000)]
    max_private_clients: usize,
    /// Clients with private data of the same user, or with the same token if there is no
    /// `--access-file`.
    #[arg(long, default_value_t = 20)]
    max_private_clients_per_user: usize,
    /// Failed logins of one address in a minute. After that its logins are refused for a while,
    /// also good ones, so raise it behind a proxy. 0 means no limit.
    #[arg(long, default_value_t = 20)]
    max_failed_logins: u32,
    /// Threads that serve clients.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=64))]
    client_threads: u8,
    /// Values and books are sent this often to clients that name no interval.
    #[arg(long, default_value_t = 100)]
    default_interval_ms: u32,
    /// The shortest interval that a client can name.
    #[arg(long, default_value_t = 50)]
    min_interval_ms: u32,
    /// The shortest interval for the users of `--fast-for`.
    #[arg(long, default_value_t = 5)]
    fast_interval_ms: u32,
    /// A user of the access file, such as a program, that may have `--fast-interval-ms`. Can be
    /// given several times. `*` stands for all clients.
    #[arg(long)]
    fast_for: Vec<String>,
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

impl Cli {
    fn intervals(&self) -> Result<Intervals> {
        let [fast, shortest, usual] = [
            self.fast_interval_ms,
            self.min_interval_ms,
            self.default_interval_ms,
        ]
        .map(|ms| Duration::from_millis(ms.into()));
        ensure!(
            !fast.is_zero() && fast <= shortest && shortest <= usual && usual <= MAX_INTERVAL,
            "the intervals must be: 1 <= fast <= min <= default <= 60000"
        );
        ensure!(
            self.access_file.is_some() || self.fast_for.iter().all(|user| user == "*"),
            "without --access-file no user has a name, so --fast-for can only be `*`"
        );
        Ok(Intervals {
            usual,
            shortest,
            fast,
        })
    }
}

impl Cli {
    fn settings(&self, intervals: Intervals) -> Settings {
        Settings {
            max_clients: self.max_clients,
            max_per_address: self.max_clients_per_address,
            origins: self.allow_origin.clone(),
            allow_anonymous: self.allow_anonymous,
            private: self.private_data,
            max_private: self.max_private_clients,
            max_private_per_user: self.max_private_clients_per_user,
            max_failed_logins: self.max_failed_logins,
            recheck: RECHECK,
            threads: self.client_threads.into(),
            intervals,
            fast_for: self.fast_for.clone(),
        }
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
    let (limits, intervals) = (cli.limits()?, cli.intervals()?);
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
    if cli.private_data {
        info!("clients can read the private data that hw-core shows to their tokens");
    }
    let stop = stop_on_signal()?;
    let program = Program {
        feed: Feed {
            addr: cli.hub.clone(),
            token,
        },
        admin,
        clients,
        settings: cli.settings(intervals),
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
    let watcher = Watcher::open(path.to_path_buf())
        .with_context(|| format!("the access file {}", path.display()))?;
    access::warn_if_exposed(&watcher);
    Ok(watcher)
}

/// Without an access file, about how often the hub is asked whether it still knows a token.
const RECHECK: Duration = Duration::from_secs(60);

/// Answers about tokens that wait to be read by a client thread.
const MAX_ANSWERS: usize = 1024;

/// Clients that wait for their client thread to notice them.
const MAX_NEWCOMERS: usize = 1024;

/// Run until `stop` is set or one of the parts ends.
fn run(program: Program, shared: &Shared, stop: &AtomicBool) -> Result<()> {
    let Program {
        feed,
        admin,
        clients,
        settings,
        access,
    } = program;
    let follow = |watcher| Access::follow(watcher, settings.threads);
    let (access, follower) = access.map(follow).unzip();
    if follower.is_some() {
        shared.counters.access_file_ok.get_or_init(Gauge::healthy);
    }
    let (feed, settings) = (&feed, &settings);
    let (ask, asked) = auth::channel();
    thread::scope(|scope| {
        let pages = part("admin").spawn_scoped(scope, || {
            let _stop = StopAtEnd(stop);
            admin::run(&admin, shared, stop)
        })?;
        let servers = part("accept").spawn_scoped(scope, move || {
            let _stop = StopAtEnd(stop);
            serve(clients, access, &ask, settings, shared, stop)
        })?;
        let auth = part("auth").spawn_scoped(scope, move || {
            let _stop = StopAtEnd(stop);
            let auth = Auth {
                hub: &feed.addr,
                failed: &shared.failed_logins,
                max_failed: settings.max_failed_logins,
            };
            auth.run(&asked, stop);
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
        follower.map_or(Ok(()), |thread| thread.join().map_err(panicked))?;
        auth.join().map_err(panicked)?;
        servers.join().map_err(panicked)??;
        pages.join().map_err(panicked)?.context("the admin pages")
    })
}

fn part(name: &str) -> thread::Builder {
    thread::Builder::new().name(name.into())
}

fn panicked(_: Box<dyn Any + Send>) -> anyhow::Error {
    anyhow!("a thread panicked")
}

/// Start the client threads and accept clients for them until `stop` is set. `access` has the
/// rules for each thread.
fn serve(
    listener: TcpListener,
    access: Option<Vec<Access>>,
    ask: &Ask,
    settings: &Settings,
    shared: &Shared,
    stop: &AtomicBool,
) -> Result<()> {
    let mut access = access.into_iter().flatten();
    thread::scope(|scope| {
        let (mut doors, mut threads) = (Vec::new(), Vec::new());
        for number in 0..settings.threads {
            let (door, lines) = lines(ask);
            doors.push(door);
            let access = access.next();
            let thread = part("clients").spawn_scoped(scope, move || {
                let _stop = StopAtEnd(stop);
                let server = Server::new(settings, shared, lines, number);
                server.with_access(access).run(stop)
            });
            threads.push(thread?);
        }
        let accepted = {
            let _stop = StopAtEnd(stop);
            accept::run(listener, settings, shared, &doors, stop)
        };
        for thread in threads {
            thread
                .join()
                .map_err(panicked)?
                .context("serving clients")?;
        }
        accepted.context("accepting clients")
    })
}

/// What connects a client thread with the thread that accepts clients, and with the others.
fn lines(ask: &Ask) -> (SyncSender<Newcomer>, Lines) {
    let (door, newcomers) = mpsc::sync_channel(MAX_NEWCOMERS);
    let (answer, verdicts) = mpsc::sync_channel(MAX_ANSWERS);
    let lines = Lines {
        newcomers,
        ask: ask.clone(),
        answer,
        verdicts,
    };
    (door, lines)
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
    if let Some(exposure) = hw_access::exposure_of_token_file(path) {
        warn!("the hub token file: {exposure}");
    }
    let token = text.trim();
    ensure!(
        !token.is_empty(),
        "the hub token file {} is empty",
        path.display()
    );
    Ok(token.to_string())
}
