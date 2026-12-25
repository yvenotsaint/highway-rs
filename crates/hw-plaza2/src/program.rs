//! What both programs do around their adapter: logging, signals, and live or replay.

use std::io::BufReader;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use log::{info, warn, LevelFilter, Log, Metadata, Record};

use crate::config::{CgateConfig, StreamConfig};
use crate::engine::{Engine, Model};
use crate::publisher::Publisher;
use crate::{replay, session};

struct StderrLogger;

impl Log for StderrLogger {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &Record<'_>) {
        eprintln!("[{}] {}", record.level(), record.args());
    }

    fn flush(&self) {}
}

/// Log to the standard error output.
pub fn init_logger() {
    static LOGGER: StderrLogger = StderrLogger;
    if log::set_logger(&LOGGER).is_ok() {
        log::set_max_level(LevelFilter::Info);
    }
}

/// A flag that SIGINT and SIGTERM set.
fn stop_on_signal() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let flag = Arc::clone(&stop);
    std::thread::Builder::new()
        .name("signals".into())
        .spawn(move || {
            if let Err(error) = runtime.block_on(stop_signal()) {
                warn!("cannot wait for signals: {error}");
                return;
            }
            info!("stopping");
            flag.store(true, Ordering::Release);
        })?;
    Ok(stop)
}

#[cfg(unix)]
async fn stop_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        // CANCEL-SAFE: either signal ends the program, and nothing else is awaited.
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn stop_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}

/// Run an adapter until a signal comes, or until the end of `replay` if there is one.
///
/// # Errors
///
/// If there is no ring, the library cannot be started, or the replay file is wrong.
pub fn run<M: Model>(
    model: M,
    (ring, source_id): (&Path, u16),
    cgate: &CgateConfig,
    streams: &[StreamConfig],
    replay: Option<&Path>,
) -> Result<()> {
    let out = Publisher::open(ring, source_id).with_context(|| {
        format!(
            "cannot open the ring {}; is hw-core running?",
            ring.display()
        )
    })?;
    let names: Vec<String> = streams.iter().map(|stream| stream.name.clone()).collect();
    let mut engine = Engine::new(model, out, names.iter().cloned());
    if let Some(path) = replay {
        let file = std::fs::File::open(path);
        let file = file.with_context(|| format!("cannot open {}", path.display()))?;
        return replay::play(BufReader::new(file), &names, &mut engine);
    }
    let stop = stop_on_signal()?;
    session::run(cgate, streams, &mut engine, &stop)
}
