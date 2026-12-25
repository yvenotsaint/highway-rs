//! The multicast sockets of all configured lines.

use std::io;
use std::time::Duration;

use anyhow::{Context, Result};
use hw_fast::{FastDecoder, MulticastReceiver};
use mio::{Events, Interest, Poll, Token};

use crate::channel::Role;
use crate::channels::{Channels, FeedEndpoint};
use crate::clock::monotonic_ns;
use crate::errors::ErrorLog;
use crate::mapper::Mapper;

/// Packets to take from one line before the next line gets its turn.
const PACKETS_PER_TURN: usize = 32;
/// Turns before the heartbeat gets its chance, however fast the packets come.
const TURNS_PER_READ: usize = 64;

#[derive(Default)]
struct Line {
    /// `None` while a snapshot line is not needed.
    receiver: Option<MulticastReceiver>,
    /// Whether it can have more packets. `mio` tells it only once.
    readable: bool,
}

pub(crate) struct Sockets {
    poll: Poll,
    events: Events,
    /// In the order of the configured feeds.
    lines: Vec<Line>,
    errors: ErrorLog,
}

impl Sockets {
    /// Join all lines except those of the snapshot channel.
    pub(crate) fn join_all(feeds: &[FeedEndpoint], channels: &Channels) -> Result<Self> {
        let mut sockets = Self {
            poll: Poll::new()?,
            events: Events::with_capacity(256),
            lines: Vec::with_capacity(feeds.len()),
            errors: ErrorLog::default(),
        };
        for (idx, feed) in feeds.iter().enumerate() {
            let line = if channels.role(idx) == Some(Role::Snapshot) {
                Line::default()
            } else {
                join(&sockets.poll, idx, feed)?
            };
            sockets.lines.push(line);
        }
        Ok(sockets)
    }

    /// Wait until a line has packets, but not longer than `timeout`.
    pub(crate) fn wait(&mut self, timeout: Duration) -> Result<()> {
        unless_interrupted(self.poll.poll(&mut self.events, Some(timeout)))?;
        for event in &self.events {
            if let Some(line) = self.lines.get_mut(event.token().0) {
                line.readable = true;
            }
        }
        Ok(())
    }

    /// Join the snapshot lines while they are needed, and leave them afterwards.
    pub(crate) fn follow_snapshot(
        &mut self,
        feeds: &[FeedEndpoint],
        channels: &mut Channels,
        mapper: &mut Mapper,
    ) {
        let needed = mapper.needs_snapshot();
        let mut has_left = false;
        for (idx, (line, feed)) in self.lines.iter_mut().zip(feeds).enumerate() {
            let is_snapshot = channels.role(idx) == Some(Role::Snapshot);
            if !is_snapshot || line.receiver.is_some() == needed {
                continue;
            }
            if needed {
                match join(&self.poll, idx, feed) {
                    Ok(joined) => *line = joined,
                    Err(e) => self.errors.write(monotonic_ns(), format_args!("{e:#}")),
                }
            } else {
                // Closing the socket leaves the group.
                *line = Line::default();
                has_left = true;
            }
        }
        if has_left {
            channels.leave_snapshot(mapper);
        }
    }

    /// Whether some packets were left for the next [`read`](Self::read).
    pub(crate) fn has_more(&self) -> bool {
        self.lines.iter().any(|line| line.readable)
    }

    /// Read what has arrived, in turns, so that no line falls far behind the other.
    pub(crate) fn read(
        &mut self,
        channels: &mut Channels,
        decoder: &mut FastDecoder,
        mapper: &mut Mapper,
    ) {
        for _ in 0..TURNS_PER_READ {
            if !self.has_more() {
                break;
            }
            let now = monotonic_ns();
            for (idx, line) in self.lines.iter_mut().enumerate() {
                line.read_turn(now, &mut self.errors, |pkt| {
                    channels.receive(idx, pkt, now, decoder, mapper);
                });
            }
        }
    }
}

impl Line {
    fn read_turn(&mut self, now: u64, errors: &mut ErrorLog, mut take: impl FnMut(&[u8])) {
        if !self.readable {
            return;
        }
        let Some(receiver) = &mut self.receiver else {
            self.readable = false;
            return;
        };
        for _ in 0..PACKETS_PER_TURN {
            match receiver.try_recv() {
                Ok(Some(pkt)) => take(pkt),
                Ok(None) => {
                    self.readable = false;
                    return;
                }
                Err(e) => {
                    errors.write(now, format_args!("receive: {e}"));
                    self.readable = false;
                    return;
                }
            }
        }
    }
}

/// A signal can end the wait early, for example when a stopped process goes on. There are no
/// events then, and the next wait comes soon.
fn unless_interrupted(waited: io::Result<()>) -> io::Result<()> {
    match waited {
        Err(e) if e.kind() == io::ErrorKind::Interrupted => Ok(()),
        waited => waited,
    }
}

fn join(poll: &Poll, idx: usize, feed: &FeedEndpoint) -> Result<Line> {
    let FeedEndpoint {
        name, group, port, ..
    } = feed;
    let mut receiver = MulticastReceiver::bind(*group, *port, feed.iface)
        .with_context(|| format!("bind multicast {name} {group}:{port}"))?;
    poll.registry()
        .register(receiver.socket_mut(), Token(idx), Interest::READABLE)?;
    Ok(Line {
        receiver: Some(receiver),
        readable: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fault in an earlier version: the adapter ended.
    #[test]
    fn a_signal_does_not_end_the_adapter() {
        let error = |kind| Err(io::Error::from(kind));
        assert!(unless_interrupted(Ok(())).is_ok());
        assert!(unless_interrupted(error(io::ErrorKind::Interrupted)).is_ok());
        assert!(unless_interrupted(error(io::ErrorKind::InvalidInput)).is_err());
    }
}
