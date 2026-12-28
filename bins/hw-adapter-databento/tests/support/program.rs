//! The adapter as a process of its own, and the ring that it writes to.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::thread;
use std::time::{Duration, Instant};

use hw_ring::ShmSpscConsumer;
use nix::sys::signal::{kill, Signal};
use nix::unistd::Pid;

use crate::store::Store;

pub(crate) const PATIENCE: Duration = Duration::from_secs(20);

/// Made up.
pub(crate) const KEY: &str = "db-MadeUpKeyForTests000000000xyz";

pub(crate) fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hw-databento-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The part of `hw-core` that reads the ring.
pub(crate) struct Hub {
    ring: ShmSpscConsumer,
    path: PathBuf,
    pub(crate) store: Store,
}

impl Hub {
    pub(crate) fn new(dir: &Path) -> Self {
        let path = dir.join("ring");
        Self {
            ring: ShmSpscConsumer::create(&path, 4096, 6).unwrap(),
            path,
            store: Store::default(),
        }
    }

    /// A new hub that knows nothing, with a new ring in place of the old one.
    pub(crate) fn restart(&mut self) {
        let path = self.path.clone();
        let next = path.with_extension("next");
        self.ring = ShmSpscConsumer::create(&next, 4096, 6).unwrap();
        self.store = Store::default();
        std::fs::rename(&next, &path).unwrap();
    }

    pub(crate) fn heartbeat(&self) -> u64 {
        self.ring.last_heartbeat_ns()
    }

    pub(crate) fn pump(&mut self) {
        while let Some(slot) = self.ring.pop() {
            self.store.apply(slot);
        }
    }

    /// Take in records until `done`.
    pub(crate) fn wait(&mut self, what: &str, done: impl Fn(&Store) -> bool) {
        wait_until(what, || {
            self.pump();
            done(&self.store)
        });
    }
}

pub(crate) fn wait_until(what: &str, mut is_done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !is_done() {
        assert!(start.elapsed() < PATIENCE, "waited in vain: {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

/// A program that ends with the test, also if the test fails.
pub(crate) struct Program {
    process: Child,
    log: PathBuf,
}

impl Program {
    pub(crate) fn start(command: &mut Command, dir: &Path, name: &str) -> Self {
        let log = dir.join(name);
        let output = File::create(&log).unwrap();
        let process = command
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        Self { process, log }
    }

    /// The adapter with the ring in `dir` and the key in its environment.
    pub(crate) fn adapter(dir: &Path, arguments: &[&str]) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_hw-adapter-databento"));
        command
            .arg("--shm-path")
            .arg(dir.join("ring"))
            .args(arguments)
            .env("DATABENTO_API_KEY", KEY);
        Self::start(&mut command, dir, "adapter.log")
    }

    pub(crate) fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    pub(crate) fn is_running(&mut self) -> bool {
        self.process.try_wait().unwrap().is_none()
    }

    /// Wait for its end.
    pub(crate) fn end(&mut self) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                return status;
            }
            assert!(
                start.elapsed() < PATIENCE,
                "still running: {}",
                self.output()
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// End it with SIGTERM, as a supervisor does. The key must not be in its output.
    pub(crate) fn stop(&mut self) {
        let id = Pid::from_raw(self.process.id().try_into().unwrap());
        kill(id, Signal::SIGTERM).unwrap();
        assert!(self.end().success(), "{}", self.output());
        assert!(!self.output().contains(KEY));
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        // Fails if it has ended, as it should.
        drop(self.process.kill());
        drop(self.process.wait());
    }
}
