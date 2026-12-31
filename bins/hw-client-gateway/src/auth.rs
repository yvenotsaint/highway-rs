//! Asks the hub whether it knows the token of a client. The hub stays the only place with a
//! list of tokens.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use hw_proto::{decode_hub_info, encode_login, peek_frame, MsgType, ProtoError};
use log::warn;

use crate::feed::{connect, is_set};

/// Time for one check, so that a hub that hangs does not hold up the others for long.
const CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// How often the stop flag is looked at.
const TICK: Duration = Duration::from_millis(50);

pub(crate) struct Check {
    pub(crate) client: usize,
    pub(crate) token: String,
    /// Where the answer goes.
    pub(crate) answer: SyncSender<(usize, Verdict)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    Known,
    Unknown,
    /// The hub gave no answer.
    Unavailable,
}

/// Answer `checks` one by one until `stop` is set or nobody asks any more.
pub(crate) fn run(hub: &str, checks: &Receiver<Check>, stop: &AtomicBool) {
    while !is_set(stop) {
        let check = match checks.recv_timeout(TICK) {
            // CANCEL-SAFE: a wait that times out took no check.
            Ok(check) => check,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        let verdict = ask(hub, &check.token).unwrap_or_else(|e| {
            warn!("cannot check a token at the hub: {e}");
            Verdict::Unavailable
        });
        if check.answer.send((check.client, verdict)).is_err() {
            return;
        }
    }
}

fn ask(hub: &str, token: &str) -> io::Result<Verdict> {
    let started = Instant::now();
    let mut stream = connect(hub, CHECK_TIMEOUT)?;
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(CHECK_TIMEOUT))?;
    // CANCEL-SAFE: a write that times out ends the check and its connection.
    let mut login = Vec::new();
    encode_login(&mut login, token, "hw-client-gateway token check");
    stream.write_all(&login)?;
    let payload = login_answer(&mut stream, started)?;
    match (payload.get(8), decode_hub_info(&payload)) {
        (Some(0), _) => Ok(Verdict::Unknown),
        (Some(_), Some(info)) if info.known_token => Ok(Verdict::Known),
        (Some(_), Some(_)) => Ok(Verdict::Unknown),
        (_, None) => Err(io::Error::other(
            "this version of hw-core does not say whether it knows a token",
        )),
        (None, Some(_)) => Err(io::ErrorKind::InvalidData.into()),
    }
}

/// The payload of the `LoginAck`, which is the first frame of the hub.
fn login_answer(stream: &mut TcpStream, started: Instant) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 256];
    loop {
        match peek_frame(&bytes) {
            Ok((_, MsgType::LoginAck, _, payload)) => return Ok(payload.to_vec()),
            Err(ProtoError::Incomplete) => {}
            Ok(_) | Err(_) => return Err(io::ErrorKind::InvalidData.into()),
        }
        let left = CHECK_TIMEOUT.saturating_sub(started.elapsed());
        // Fails for a timeout of zero, which is what ends a check that takes too long.
        stream.set_read_timeout(Some(left))?;
        // CANCEL-SAFE: the connection is closed after an error.
        let count = stream.read(&mut chunk)?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        bytes.extend_from_slice(chunk.get(..count).unwrap_or(&chunk));
    }
}
