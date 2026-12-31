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
mod expect;
mod mix;
mod session;
mod stats;
mod truth;
mod users;

use std::path::PathBuf;
use std::process::Command as Process;
use std::sync::atomic::{AtomicU8, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{anyhow, ensure, Context, Result};
use clap::{Args, Parser, Subcommand};
use mio::{Events, Poll, Token};

use crate::cpu::{Usage, Watched};
use crate::expect::{Part, World};
use crate::mix::{Mix, Plan};
use crate::session::{Protocol, Session};
use crate::stats::{Limits, SlowLimit, Stats};
use crate::truth::State;
use crate::users::{Rules, Users};

/// The clients of this program share this many threads.
const THREADS: usize = 4;

/// After the source has stopped, the last changes have this long to arrive.
const SETTLE: Duration = Duration::from_secs(4);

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
    /// `hw-core`, which is asked what the source did, and a token for its market data.
    #[arg(long)]
    hub: String,
    #[arg(long, default_value = "gateway")]
    hub_token: String,
    /// The process that makes the data. It is stopped at the end, to see whether the last
    /// changes arrive.
    #[arg(long)]
    source: u32,
    /// Changes of each instrument in a second that the source makes. 0 for no limit.
    #[arg(long)]
    rate: u64,
    /// The test fails if healthy clients get less than this part of the values and books they
    /// are owed, in percent.
    #[arg(long, default_value_t = 80)]
    min_served: u64,
    /// The same for trades. A change of the rights costs some.
    #[arg(long, default_value_t = 95)]
    min_trades: u64,
    /// The test fails if more than one of 100 values, books or trades of healthy clients waits longer,
    /// in milliseconds.
    #[arg(long, default_value_t = 500)]
    max_delay: u64,
    /// The same for values and books of slow clients. Without it the limit is one and a half
    /// times what their lines need. Clients on `hw-core` itself have none.
    #[arg(long)]
    max_slow_delay: Option<u64>,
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
    /// The source stops, and nothing is counted any more.
    end: Instant,
    /// The clients stop.
    finish: Instant,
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
        let end = after(measure_from, Duration::from_secs(self.seconds))?;
        let schedule = Schedule {
            measure_from,
            end,
            finish: after(end, SETTLE)?,
        };
        let (stats, used) = self.measure(groups, schedule)?;
        println!(
            "RESULT clients={} mix={:?} {}",
            self.clients,
            self.mix,
            stats.summary(self.seconds, connecting)
        );
        for line in used {
            println!("PROGRAM {line}");
        }
        stats.verdict(Limits {
            served: self.min_served,
            trades: self.min_trades,
            delay_ms: self.max_delay,
            slow_delay_ms: match self.max_slow_delay {
                Some(limit) => Some(SlowLimit::Millis(limit)),
                // It queues more, and trades and values together.
                None if self.tcp => None,
                None => Some(SlowLimit::OwnLine),
            },
        })
    }

    /// Serve the clients until the end. Returns also a line for each watched program.
    fn measure(
        &self,
        groups: Vec<Vec<Session>>,
        schedule: Schedule,
    ) -> Result<(Stats, Vec<String>)> {
        let rules = RulesInForce(AtomicU8::new(0));
        let (served, world, used) = thread::scope(|scope| {
            let rules = &rules;
            let threads: Vec<_> = groups
                .into_iter()
                .map(|group| scope.spawn(move || serve(group, schedule, rules, self.rate)))
                .collect();
            let peaks = scope.spawn(|| cpu::peaks(&self.watch, schedule.end));
            let observed = self.observe(schedule, rules);
            let peaks = peaks.join().map_err(|_| anyhow!("a thread panicked"))??;
            let ended = threads.into_iter().map(thread::ScopedJoinHandle::join);
            let ended = ended.map(|thread| thread.map_err(|_| anyhow!("a thread panicked"))?);
            let served = ended.collect::<Result<Vec<_>>>()?;
            let (world, before, after) = observed?;
            anyhow::Ok((served, world, cpu::compare(&before, &after, &peaks)))
        })?;
        let mut stats = Stats::new(self.rate);
        for (part, sessions) in served {
            stats = stats.merged(part);
            for session in &sessions {
                stats.count_session(session, &world);
            }
        }
        Ok((stats, used))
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

    /// Look at the hub and the watched programs at both ends of the measurement, change the
    /// rules in its middle and stop the source at its end.
    fn observe(
        &self,
        schedule: Schedule,
        rules: &RulesInForce,
    ) -> Result<(World, Vec<Usage>, Vec<Usage>)> {
        sleep_until(schedule.measure_from);
        let before = cpu::look(&self.watch)?;
        let (mut parts, mut now) = (Vec::new(), Rules::First);
        let (mut from, mut since) = (self.ask_hub()?, Instant::now());
        if let Some(dir) = &self.change_access {
            let half = schedule.end.saturating_duration_since(since);
            thread::sleep(half.checked_div(2).unwrap_or(half));
            rules.set(None);
            Users(self.size.users).write(dir, Rules::Second)?;
            let to = self.ask_hub()?;
            parts.push(part(now, since, from, &to)?);
            (from, since, now) = (to, Instant::now(), Rules::Second);
            thread::sleep(GRACE);
            rules.set(Some(now));
        }
        sleep_until(schedule.end);
        let used = cpu::look(&self.watch)?;
        parts.push(part(now, since, from, &self.ask_hub()?)?);
        let stopped = Process::new("kill").arg(self.source.to_string()).status()?;
        ensure!(stopped.success(), "the source is not running");
        // While the clients still read. Nothing changes any more.
        thread::sleep(SETTLE.checked_div(2).unwrap_or(SETTLE));
        let world = World {
            parts,
            rate: self.rate,
            end: self.ask_hub()?,
        };
        Ok((world, before, used))
    }

    fn ask_hub(&self) -> Result<State> {
        State::fetch(&self.hub, &self.hub_token)
    }
}

fn part(rules: Rules, since: Instant, from: State, to: &State) -> Result<Part> {
    Ok(Part {
        rules,
        millis: u64::try_from(since.elapsed().as_millis())?,
        from,
        to: to.clone(),
    })
}

fn after(start: Instant, time: Duration) -> Result<Instant> {
    start.checked_add(time).context("the test is too long")
}

fn sleep_until(end: Instant) {
    thread::sleep(end.saturating_duration_since(Instant::now()));
}

/// Serve the clients of one thread until the end. Returns them.
fn serve(
    mut sessions: Vec<Session>,
    schedule: Schedule,
    rules: &RulesInForce,
    rate: u64,
) -> Result<(Stats, Vec<Session>)> {
    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(1024);
    let mut stats = Stats::new(rate);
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
        if now >= schedule.finish {
            return Ok((stats, sessions));
        }
        stats.is_over = now >= schedule.end;
        stats.is_measuring = now >= schedule.measure_from && !stats.is_over;
        let allowed = rules.get();
        for event in &events {
            if let Some(session) = sessions.get_mut(event.token().0) {
                session.read(usize::MAX, &mut chunk, allowed, &mut stats)?;
                session.come_back(poll.registry(), event.token(), allowed)?;
            }
        }
        if now.saturating_duration_since(last_slow) >= mix::SLOW_INTERVAL {
            last_slow = now;
            // At the end they take all that is left, or they would never get the last changes.
            let limit = if stats.is_over {
                usize::MAX
            } else {
                mix::SLOW_BYTES
            };
            let slow = sessions.iter_mut().enumerate();
            for (number, session) in slow.filter(|(_, session)| session.is_slow()) {
                if stats.is_over && !session.hurries {
                    session.hurries = true;
                    let oldest = session.oldest(allowed).unwrap_or(0);
                    stats.slow_age(session::now_ns().saturating_sub(oldest));
                }
                stats.slow_buffer(session.buffer());
                session.read(limit, &mut chunk, allowed, &mut stats)?;
                session.come_back(poll.registry(), Token(number), allowed)?;
            }
        }
    }
}
