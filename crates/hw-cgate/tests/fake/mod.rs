//! Builds the stand-in library `cgate_fake.c` and feeds it a script. Shared by the tests of
//! the crates that use `hw-cgate`.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const SOURCE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../crates/hw-cgate/tests/fake/cgate_fake.c"
);

/// Longer than anything takes, even on a busy machine.
pub const PATIENCE: Duration = Duration::from_secs(20);

/// Compile the library once per test program.
pub fn library() -> &'static Path {
    static LIBRARY: OnceLock<PathBuf> = OnceLock::new();
    LIBRARY.get_or_init(|| {
        let name = format!("cgate-fake-{}.so", std::process::id());
        let output = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let status = Command::new("cc")
            .args(["-std=c11", "-Wall", "-Wextra", "-Werror", "-O1"])
            .args(["-shared", "-fPIC", "-pthread", "-o"])
            .args([output.as_os_str(), SOURCE.as_ref()])
            .status()
            .expect("these tests need a C compiler named `cc`");
        assert!(status.success(), "the fake library does not compile");
        output
    })
}

/// Files of one run of the library.
pub struct Script {
    pub dir: PathBuf,
    script: File,
}

impl Script {
    pub fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("hw-cgate-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("script"))
            .unwrap();
        Self { dir, script }
    }

    /// For `cg_env_open`.
    pub fn settings(&self) -> String {
        let dir = self.dir.display();
        format!("script={dir}/script;log={dir}/log")
    }

    /// Add whole lines, in one piece.
    pub fn play(&mut self, lines: &str) {
        self.script.write_all(lines.as_bytes()).unwrap();
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap_or_default()
    }

    /// How often the log has a line that starts with `text`.
    pub fn count(&self, text: &str) -> usize {
        let log = self.log();
        log.lines().filter(|line| line.starts_with(text)).count()
    }

    /// Wait until the log has `count` lines that start with `text`.
    pub fn wait_for(&self, text: &str, count: usize) {
        let start = Instant::now();
        while self.count(text) < count {
            assert!(
                start.elapsed() < PATIENCE,
                "no {count} x {text:?} in the log:\n{}",
                self.log()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// The program must have kept the calling rules, and the script must have been played.
    pub fn assert_clean(&self) {
        let log = self.log();
        assert!(!log.contains("BREACH"), "{log}");
        assert!(!log.contains("UNDELIVERED"), "{log}");
    }
}

impl Drop for Script {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.dir));
    }
}

pub fn hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "-".into();
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
