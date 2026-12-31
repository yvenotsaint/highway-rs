//! What the hub itself knows, to compare with what the clients got.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use hw_proto::{
    decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes, peek_frame,
    ProtoError, ServerMsg,
};
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_NUMTRADES, KEY_OFFER, KEY_OFFERDEPTH, KEY_VOLTODAY,
};
use hw_types::stream_class::{CLASS_BOOK, CLASS_KV};
use hw_types::{InstrumentId, KeyId};

/// The values that are compared.
const KEYS: [KeyId; 7] = [
    KEY_BID,
    KEY_OFFER,
    KEY_BIDDEPTH,
    KEY_OFFERDEPTH,
    KEY_LAST,
    KEY_VOLTODAY,
    KEY_NUMTRADES,
];

/// Asked behind the subscription. The hub answers in order.
const MARK: u64 = 1;

pub(crate) type Level = (i64, i64, u32);

/// The last that somebody got of an instrument.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Last {
    values: [Option<i64>; KEYS.len()],
    book: Option<(Vec<Level>, Vec<Level>)>,
}

impl Last {
    pub(crate) fn values(&mut self, pairs: &[(KeyId, i64)]) {
        for (key, last) in KEYS.iter().zip(&mut self.values) {
            let new = pairs.iter().find(|(k, _)| k == key);
            *last = new.map(|&(_, value)| value).or(*last);
        }
    }

    pub(crate) fn book(&mut self, bids: &[Level], asks: &[Level]) {
        self.book = Some((bids.to_vec(), asks.to_vec()));
    }

    pub(crate) fn same_values(&self, other: &Self) -> bool {
        self.values == other.values
    }

    pub(crate) fn same_book(&self, other: &Self) -> bool {
        self.book == other.book
    }

    fn trades(&self) -> u64 {
        let [.., trades] = self.values;
        trades.and_then(|n| u64::try_from(n).ok()).unwrap_or(0)
    }
}

/// The public instruments at one moment, by path.
#[derive(Debug, Clone, Default)]
pub(crate) struct State(pub(crate) HashMap<String, Last>);

impl State {
    /// Ask the hub at `addr`.
    pub(crate) fn fetch(addr: &str, token: &str) -> Result<Self> {
        let patience = Some(Duration::from_secs(5));
        let mut stream = TcpStream::connect(addr).with_context(|| format!("hub at {addr}"))?;
        stream.set_read_timeout(patience)?;
        stream.set_write_timeout(patience)?;
        // CANCEL-SAFE: the test ends with an error.
        let mut out = Vec::new();
        encode_login(&mut out, token, "hw-gateway-load");
        encode_subscribe_classes(&mut out, 1, 0, u128::MAX, CLASS_KV | CLASS_BOOK, "SIM.*");
        encode_heartbeat(&mut out, MARK);
        stream.write_all(&out)?;

        let (mut state, mut names) = (Self::default(), HashMap::new());
        let (mut bytes, mut chunk) = (Vec::new(), vec![0_u8; 64 * 1024]);
        loop {
            let count = stream.read(&mut chunk).context("the state of the hub")?;
            ensure!(count > 0, "the hub closed the connection");
            bytes.extend_from_slice(chunk.get(..count).unwrap_or_default());
            let mut rest = bytes.as_slice();
            loop {
                let used = match peek_frame(rest) {
                    Err(ProtoError::Incomplete) => break,
                    frame => frame?.0,
                };
                if state.is_complete(decode_server_msg(rest)?.1, &mut names)? {
                    return Ok(state);
                }
                rest = rest.get(used..).unwrap_or_default();
            }
            bytes = rest.to_vec();
        }
    }

    fn of(
        &mut self,
        names: &HashMap<InstrumentId, String>,
        inst: InstrumentId,
    ) -> Option<&mut Last> {
        let path = names.get(&inst)?;
        Some(self.0.entry(path.clone()).or_default())
    }

    /// Take over a message. Returns whether it is the last one.
    fn is_complete(
        &mut self,
        msg: ServerMsg,
        names: &mut HashMap<InstrumentId, String>,
    ) -> Result<bool> {
        match msg {
            ServerMsg::LoginAck { ok: false, .. } => bail!("the hub refused the token"),
            ServerMsg::Heartbeat { ts_ns: MARK } => return Ok(true),
            ServerMsg::PathInfo { inst, path } => {
                names.insert(inst, path);
            }
            ServerMsg::KvBatch { inst, pairs, .. } => {
                if let Some(last) = self.of(names, inst) {
                    last.values(&pairs);
                }
            }
            ServerMsg::BookSnap {
                inst, bids, asks, ..
            } => {
                if let Some(last) = self.of(names, inst) {
                    last.book(&bids, &asks);
                }
            }
            ServerMsg::LoginAck { .. }
            | ServerMsg::Heartbeat { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::BookDelta { .. }
            | ServerMsg::Trade { .. }
            | ServerMsg::Status { .. } => {}
        }
        Ok(false)
    }

    /// The trades of `path` between `self` and `later`.
    pub(crate) fn trades_until(&self, later: &Self, path: &str) -> u64 {
        let count = |state: &Self| state.0.get(path).map_or(0, Last::trades);
        count(later).saturating_sub(count(self))
    }
}

#[cfg(test)]
impl State {
    /// Instruments that had `trades` trades and have the bid `bid`.
    pub(crate) fn made(paths: &[String], trades: i64, bid: i64) -> Self {
        let mut last = Last::default();
        last.values(&[(KEY_NUMTRADES, trades), (KEY_BID, bid)]);
        last.book(&[(bid, 1, 1)], &[]);
        Self(paths.iter().map(|p| (p.clone(), last.clone())).collect())
    }
}
