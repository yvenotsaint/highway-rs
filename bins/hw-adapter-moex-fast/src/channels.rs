//! The configured lines, and the channels that they belong to.

use std::net::Ipv4Addr;

use anyhow::{bail, Result};
use hw_fast::FastDecoder;
use serde::Deserialize;

use crate::channel::{Channel, Role};
use crate::mapper::Mapper;

/// One multicast line.
#[derive(Debug, Deserialize)]
pub(crate) struct FeedEndpoint {
    pub(crate) name: String,
    pub(crate) group: Ipv4Addr,
    pub(crate) port: u16,
    pub(crate) iface: Ipv4Addr,
    /// The channel of this line. By default the name without its `_A` or `_B` at the end.
    #[serde(default)]
    pub(crate) channel: Option<String>,
    /// The channel sends the same instrument definitions or statistics in a loop and starts again
    /// at packet 1 each time (`IDF`, `MSS`, `FUT-INFO` and `OPT-INFO` replay, `INDEX` and
    /// `FO-TRADES` snapshot). Every packet is processed: a packet number says nothing about whether
    /// the packet is new, and what is repeated changes nothing.
    #[serde(default)]
    pub(crate) replay: bool,
    /// This is the snapshot channel (`OLS`, `FO-BOOK-N` snapshot) of the book channel with this
    /// name. It is joined only while books have to be recovered.
    #[serde(default)]
    pub(crate) snapshot_of: Option<String>,
}

impl FeedEndpoint {
    fn channel(&self) -> &str {
        self.channel.as_deref().unwrap_or_else(|| {
            let name = self.name.as_str();
            name.strip_suffix("_A")
                .or_else(|| name.strip_suffix("_B"))
                .unwrap_or(name)
        })
    }
}

/// The names of the snapshot channel and of the book channel that it completes.
type SnapshotLink<'a> = (&'a str, &'a str);

/// All configured channels.
pub(crate) struct Channels {
    channels: Vec<Channel>,
    /// Index in `channels` for each feed.
    by_feed: Vec<usize>,
}

impl Channels {
    pub(crate) fn new(feeds: &[FeedEndpoint]) -> Result<Self> {
        let mut names: Vec<&str> = Vec::new();
        let mut by_feed = Vec::with_capacity(feeds.len());
        for feed in feeds {
            let name = feed.channel();
            let known = names.iter().position(|n| *n == name);
            by_feed.push(known.unwrap_or(names.len()));
            if known.is_none() {
                names.push(name);
            }
        }
        let link = snapshot_link(feeds, &names)?;
        let channels = names
            .iter()
            .map(|name| Ok(Channel::new(name, role(name, feeds, link)?)))
            .collect::<Result<_>>()?;
        Ok(Self { channels, by_feed })
    }

    /// The channel of the line `feed`, which is an index in the configured feeds.
    fn channel(&mut self, feed: usize) -> Option<&mut Channel> {
        self.channels.get_mut(*self.by_feed.get(feed)?)
    }

    /// What the line `feed` is for. `None` if there is no such line.
    pub(crate) fn role(&self, feed: usize) -> Option<Role> {
        let channel = self.channels.get(*self.by_feed.get(feed)?)?;
        Some(channel.role())
    }

    /// Whether the config has a snapshot channel.
    pub(crate) fn recovers_books(&self) -> bool {
        self.channels.iter().any(|c| c.role() == Role::Snapshot)
    }

    /// Take one datagram that arrived on `feed`, which is an index in the configured feeds.
    pub(crate) fn receive(
        &mut self,
        feed: usize,
        pkt: &[u8],
        now_ns: u64,
        decoder: &mut FastDecoder,
        mapper: &mut Mapper,
    ) {
        if let Some(channel) = self.channel(feed) {
            channel.receive(pkt, now_ns, decoder, mapper);
        }
    }

    /// Give up the packets that did not come in time. `now_ns` must be from before the sockets
    /// were last read, because the missing packet can be waiting in one of them.
    pub(crate) fn release(&mut self, now_ns: u64, decoder: &mut FastDecoder, mapper: &mut Mapper) {
        for channel in &mut self.channels {
            channel.release(now_ns, decoder, mapper);
        }
    }

    /// Whether a hole waits for the other line.
    pub(crate) fn is_waiting(&self) -> bool {
        self.channels.iter().any(Channel::is_waiting)
    }

    /// Mark all instruments stale while a channel is silent. The exchange sends heartbeats on a
    /// channel that has no data, so a silent one is dead. The snapshot channel does not count,
    /// because it is joined only when it is needed.
    pub(crate) fn check_silence(&mut self, now_ns: u64, limit_ns: u64, mapper: &mut Mapper) {
        let mut is_silent = false;
        for channel in &mut self.channels {
            if channel.role() != Role::Snapshot {
                // Ask every channel, for the log.
                is_silent |= channel.is_silent(now_ns, limit_ns);
            }
        }
        mapper.ring_mut().set_silent(is_silent);
    }

    /// The snapshot channel was left.
    pub(crate) fn leave_snapshot(&mut self, mapper: &mut Mapper) {
        for channel in &mut self.channels {
            if channel.role() == Role::Snapshot {
                channel.leave(mapper);
            }
        }
    }

    /// Give only the number of a packet to the line `feed`.
    #[cfg(test)]
    pub(crate) fn offer(&mut self, feed: usize, seq: u32) -> hw_fast::Offered {
        self.channel(feed).unwrap().offer(seq)
    }
}

fn snapshot_link<'a>(
    feeds: &'a [FeedEndpoint],
    channels: &[&str],
) -> Result<Option<SnapshotLink<'a>>> {
    let mut link: Option<SnapshotLink<'a>> = None;
    for feed in feeds {
        let Some(book) = feed.snapshot_of.as_deref() else {
            continue;
        };
        if !channels.contains(&book) || book == feed.channel() {
            bail!("{}: there is no book channel `{book}`", feed.name);
        }
        if link.is_some_and(|link| link != (feed.channel(), book)) {
            bail!("{}: only one book channel can be recovered", feed.name);
        }
        link = Some((feed.channel(), book));
    }
    Ok(link)
}

fn role(channel: &str, feeds: &[FeedEndpoint], link: Option<SnapshotLink<'_>>) -> Result<Role> {
    let is_replay = feeds.iter().any(|f| f.channel() == channel && f.replay);
    let role = match link {
        Some((snapshot, _)) if channel == snapshot => Role::Snapshot,
        Some((_, book)) if channel == book => Role::Book,
        Some(_) | None if is_replay => return Ok(Role::Replay),
        Some(_) | None => return Ok(Role::Other),
    };
    if is_replay {
        bail!("{channel}: a channel with books cannot be a replay channel");
    }
    Ok(role)
}
