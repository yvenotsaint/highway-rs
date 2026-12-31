#![forbid(unsafe_code)]

//! `hw-gateway-load`: many simulated clients for `hw-client-gateway` or `hw-core`.
//!
//! It measures how much arrives and how late, and checks that nobody gets what they may not
//! see. `scripts/load-gateway.sh` starts everything it needs, with simulated data only.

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

mod cpu;
mod mix;
mod session;
mod stats;
mod users;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{anyhow, ensure, Context, Result};
use clap::{Args, Parser, Subcommand};
use mio::{Events, Poll, Token};

use crate::cpu::Watched;
use crate::mix::{Mix, Plan};
use crate::session::{Protocol, Session};
use crate::stats::Stats;
use crate::users::Users;

/// The clients of this program share this many threads.
const THREADS: usize = 4;

/// After new access rules are written, what the old ones allowed may arrive this much longer.
const GRACE: Duration = Duration::from_secs(2);

#[derive(Parser, Debug)]
#[command(
    name = "hw-gateway-load",
    about = "Load test for hw-client-gateway with many simulated clients"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Print the instruments of a test, for `--symbols` of `hw-adapter-sim`.
    Symbols(Size),
    /// Write an access file and the tokens of its users into a directory.
    Access {
        #[command(flatten)]
        size: Size,
        #[arg(long)]
        dir: PathBuf,
    },
    /// Connect the clients and measure.
    Run(Run),
}

#[derive(Args, Debug, Clone, Copy)]
pub(crate) struct Size {
    /// Public instruments, on ten boards.
    #[arg(long, default_value_t = 200)]
    instruments: usize,
    /// Users with rules of their own. 0 means that there is no access file.
    #[arg(long, default_value_t = 0)]
    users: usize,
    /// Private instruments of each user. Then every client asks for its private data.
    #[arg(long, default_value_t = 0)]
    private: usize,
}

#[derive(Args, Debug)]
struct Run {
    #[command(flatten)]
    size: Size,
    #[arg(long, default_value = "127.0.0.1:7492")]
    addr: String,
    /// Speak to `hw-core` itself, without websockets.
    #[arg(long)]
    tcp: bool,
    #[arg(long, default_value_t = 500)]
    clients: usize,
    #[arg(long, value_enum, default_value_t = Mix::Normal)]
    mix: Mix,
    /// Seconds between the last connection and the measurement.
    #[arg(long, default_value_t = 4)]
    warmup: u64,
    /// Seconds of the measurement.
    #[arg(long, default_value_t = 20)]
    seconds: u64,
    /// Token of every client, if there are no `--users`.
    #[arg(long, default_value = "load")]
    token: String,
    /// The directory that `access` wrote. In the middle of the measurement every user loses
    /// one board and gets another one.
    #[arg(long, requires = "users")]
    change_access: Option<PathBuf>,
    /// A program to watch, as `name=pid`. Can be given several times.
    #[arg(long)]
    watch: Vec<Watched>,
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Symbols(size) => {
            println!("{}", mix::symbols(size).join(","));
            Ok(())
        }
        Command::Access { size, dir } => Users(size.users).write(&dir, users::Rules::First),
        Command::Run(run) => run.execute(),
    }
}

/// What the threads have to know about the time.
#[derive(Clone, Copy)]
struct Schedule {
    measure_from: Instant,
    end: Instant,
}

/// Which access rules hold: `First` until they change, then neither for a while, then `Second`.
struct RulesInForce(AtomicU8);

impl RulesInForce {
    fn set(&self, rules: Option<users::Rules>) {
        let code = match rules {
            Some(users::Rules::First) => 0,
            None => 1,
            Some(users::Rules::Second) => 2,
        };
        self.0.store(code, Ordering::Release);
    }

    fn get(&self) -> Option<users::Rules> {
        match self.0.load(Ordering::Acquire) {
            0 => Some(users::Rules::First),
            2 => Some(users::Rules::Second),
            _ => None,
        }
    }
}

impl Run {
    fn execute(self) -> Result<()> {
        ensure!(
            self.clients > 0 && self.seconds > 0,
            "nothing to measure without clients or seconds"
        );
        ensure!(
            self.size.instruments > 0,
            "at least one instrument is needed"
        );
        ensure!(
            self.size.private == 0 || self.size.users > 0,
            "private data needs --users"
        );
        let connecting = Instant::now();
        let mut groups: Vec<Vec<Session>> = (0..THREADS).map(|_| Vec::new()).collect();
        for (number, group) in (0..self.clients).zip((0..THREADS).cycle()) {
            let session = self.connect(number)?;
            if let Some(group) = groups.get_mut(group) {
                group.push(session);
            }
        }
        let measure_from = after(Instant::now(), Duration::from_secs(self.warmup))?;
        let schedule = Schedule {
            measure_from,
            end: after(measure_from, Duration::from_secs(self.seconds))?,
        };
        let rules = RulesInForce(AtomicU8::new(0));
        let (stats, used) = thread::scope(|scope| {
            let rules = &rules;
            let threads: Vec<_> = groups
                .into_iter()
                .map(|group| scope.spawn(move || serve(group, schedule, rules)))
                .collect();
            let used = self.watch_and_change(schedule, rules);
            let ended = threads.into_iter().map(thread::ScopedJoinHandle::join);
            let parts = ended.map(|end| end.map_err(|_| anyhow!("a thread panicked"))?);
            let stats = parts.collect::<Result<Vec<Stats>>>()?;
            used.map(|used| (stats, used))
        })?;
        let stats = stats.into_iter().fold(Stats::new(), Stats::merged);
        println!(
            "RESULT clients={} mix={:?} {}",
            self.clients,
            self.mix,
            stats.summary(self.seconds, connecting)
        );
        for line in used {
            println!("PROGRAM {line}");
        }
        // The hub itself can send a throttled client a book in the middle of an update.
        stats.verdict(!self.tcp)
    }

    fn connect(&self, number: usize) -> Result<Session> {
        let user = Users(self.size.users).of_client(number);
        let token = user.map_or_else(|| self.token.clone(), users::token);
        let plan = Plan::new(number, self.mix, self.size, user);
        let protocol = if self.tcp {
            Protocol::Tcp
        } else {
            Protocol::Websocket
        };
        Session::connect(&self.addr, protocol, token, plan)
            .with_context(|| format!("client {number} at {}", self.addr))
    }

    /// Look at the watched programs at both ends of the measurement, and change the rules in
    /// its middle.
    fn watch_and_change(&self, schedule: Schedule, rules: &RulesInForce) -> Result<Vec<String>> {
        sleep_until(schedule.measure_from);
        let before = cpu::look(&self.watch)?;
        if let Some(dir) = &self.change_access {
            let half = schedule.end.saturating_duration_since(Instant::now());
            thread::sleep(half.checked_div(2).unwrap_or(half));
            rules.set(None);
            Users(self.size.users).write(dir, users::Rules::Second)?;
            thread::sleep(GRACE);
            rules.set(Some(users::Rules::Second));
        }
        sleep_until(schedule.end);
        Ok(cpu::compare(&before, &cpu::look(&self.watch)?))
    }
}

fn after(start: Instant, time: Duration) -> Result<Instant> {
    start.checked_add(time).context("the test is too long")
}

fn sleep_until(end: Instant) {
    thread::sleep(end.saturating_duration_since(Instant::now()));
}

/// Serve the clients of one thread until the end.
fn serve(mut sessions: Vec<Session>, schedule: Schedule, rules: &RulesInForce) -> Result<Stats> {
    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(1024);
    let mut stats = Stats::new();
    for (number, session) in sessions.iter_mut().enumerate() {
        session.register(poll.registry(), Token(number))?;
    }
    let mut chunk = vec![0_u8; 256 * 1024];
    let mut last_slow = Instant::now();
    loop {
        match poll.poll(&mut events, Some(Duration::from_millis(20))) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            polled => polled?,
        }
        let now = Instant::now();
        if now >= schedule.end {
            break;
        }
        stats.is_measuring = now >= schedule.measure_from;
        let allowed = rules.get();
        for event in &events {
            if let Some(session) = sessions.get_mut(event.token().0) {
                session.read(usize::MAX, &mut chunk, allowed, &mut stats)?;
            }
        }
        if now.saturating_duration_since(last_slow) >= mix::SLOW_INTERVAL {
            last_slow = now;
            for session in sessions.iter_mut().filter(|s| s.is_slow()) {
                session.read(mix::SLOW_BYTES, &mut chunk, allowed, &mut stats)?;
            }
        }
    }
    for session in &sessions {
        stats.count_session(session);
    }
    Ok(stats)
}
