//! Processor time and memory of the programs that are tested.

use std::fs;
use std::process::Command;
use std::str::FromStr;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

/// A program to watch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Watched {
    name: String,
    pid: u32,
}

impl FromStr for Watched {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (name, pid) = text.split_once('=').ok_or("it must be name=pid")?;
        let pid = pid.parse().map_err(|_| "the pid must be a number")?;
        Ok(Self {
            name: name.into(),
            pid,
        })
    }
}

/// What a program had used at one moment.
pub(crate) struct Usage {
    name: String,
    at: Instant,
    cpu_seconds: f64,
    memory_kb: u64,
}

pub(crate) fn look(programs: &[Watched]) -> Result<Vec<Usage>> {
    let usage = programs.iter().map(|program| {
        let used = match fs::read_to_string(format!("/proc/{}/stat", program.pid)) {
            Ok(stat) => from_proc(&stat, program.pid),
            Err(_) => from_ps(program.pid),
        };
        let (cpu_seconds, memory_kb) =
            used.with_context(|| format!("{} is not running", program.name))?;
        Ok(Usage {
            name: program.name.clone(),
            at: Instant::now(),
            cpu_seconds,
            memory_kb,
        })
    });
    usage.collect()
}

/// Watch the programs until `end`. Returns the most memory that each one had.
pub(crate) fn peaks(programs: &[Watched], end: Instant) -> Result<Vec<u64>> {
    const PAUSE: Duration = Duration::from_secs(1);
    let mut peaks = vec![0; programs.len()];
    loop {
        for (peak, usage) in peaks.iter_mut().zip(look(programs)?) {
            *peak = usage.memory_kb.max(*peak);
        }
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(peaks);
        }
        thread::sleep(left.min(PAUSE));
    }
}

/// One line for each program: its share of one core, and its memory at the end and at most.
pub(crate) fn compare(before: &[Usage], after: &[Usage], peaks: &[u64]) -> Vec<String> {
    let usage = before.iter().zip(after).zip(peaks);
    usage
        .map(|((first, last), &peak)| line(first, last, peak))
        .collect()
}

fn line(before: &Usage, after: &Usage, peak: u64) -> String {
    let seconds = after.at.saturating_duration_since(before.at).as_secs_f64();
    let share = (after.cpu_seconds - before.cpu_seconds) / seconds * 100.0;
    let (name, memory_mb) = (&after.name, after.memory_kb / 1024);
    let peak_mb = peak.max(after.memory_kb) / 1024;
    format!("name={name} cpu={share:.1}% memory_mb={memory_mb} memory_peak_mb={peak_mb}")
}

/// Linux counts processor time in hundredths of a second. Behind the name, which can hold
/// spaces, the 12th and 13th fields are the time of the program and of the system for it.
fn from_proc(stat: &str, pid: u32) -> Option<(f64, u64)> {
    let (_, fields) = stat.rsplit_once(')')?;
    let mut fields = fields.split_whitespace().skip(11);
    let own: f64 = fields.next()?.parse().ok()?;
    let system: f64 = fields.next()?.parse().ok()?;
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let memory = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let memory = memory.split_whitespace().next()?.parse().ok()?;
    Some(((own + system) / 100.0, memory))
}

/// Elsewhere `ps` prints the time as `[hours:]minutes:seconds.hundredths`.
fn from_ps(pid: u32) -> Option<(f64, u64)> {
    let pid = pid.to_string();
    let output = Command::new("ps")
        .args(["-o", "time=,rss=", "-p", &pid])
        .output()
        .ok()?;
    read_ps(&String::from_utf8(output.stdout).ok()?)
}

fn read_ps(line: &str) -> Option<(f64, u64)> {
    let mut fields = line.split_whitespace();
    let time = fields.next()?.split(':').try_fold(0.0, |all, part| {
        let part: f64 = part.parse().ok()?;
        Some(all * 60.0 + part)
    })?;
    Some((time, fields.next()?.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_output_of_ps_is_understood() {
        assert_eq!(read_ps("   1:02.50  2048\n"), Some((62.5, 2048)));
        assert_eq!(read_ps("1:00:01.00 1"), Some((3601.0, 1)));
        assert_eq!(read_ps(""), None);
    }

    #[test]
    fn this_program_can_be_watched_and_a_missing_one_is_an_error() {
        let watched = |pid: u32| format!("test={pid}").parse::<Watched>().unwrap();
        let own = [watched(std::process::id())];
        let before = look(&own).unwrap();
        let peaks = peaks(&own, Instant::now()).unwrap();
        assert!(peaks[0] > 0);
        let lines = compare(&before, &look(&own).unwrap(), &[1 << 40]);
        assert!(lines[0].starts_with("name=test cpu="), "{lines:?}");
        assert!(
            lines[0].ends_with(" memory_peak_mb=1073741824"),
            "{lines:?}"
        );
        assert!(look(&[watched(u32::MAX)]).is_err());
        assert!("x".parse::<Watched>().is_err() && "x=y".parse::<Watched>().is_err());
    }
}
