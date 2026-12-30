//! Asks the hub whether it knows the token of a client. The hub stays the only place with a
//! list of tokens.

use std::io::{self, Read, Write};
use std::net::{IpAddr, TcpStream};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use hw_proto::{decode_hub_info, encode_login, peek_frame, MsgType, ProtoError};
use log::warn;

use crate::feed::{connect, is_set};
use crate::quota::FailedLogins;

/// Time for one check, so that a hub that hangs does not hold up the others for long.
const CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// How often the stop flag is looked at.
const TICK: Duration = Duration::from_millis(50);

/// A check of a login that waited this long is not made: its client has given up.
const PATIENCE: Duration = Duration::from_secs(5);

/// Logins that wait to be checked, and the same for clients that are logged in.
const MAX_CHECKS: usize = 1024;

pub(crate) struct Check {
    pub(crate) client: usize,
    pub(crate) address: IpAddr,
    pub(crate) token: String,
    pub(crate) since: Instant,
    /// Where the answer goes.
    pub(crate) answer: SyncSender<(usize, Verdict)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    Known,
    Unknown,
    /// The hub gave no answer.
    Unavailable,
    /// The address has too many failed logins. The hub was not asked.
    Blocked,
}

/// Where the client threads ask.
#[derive(Clone)]
pub(crate) struct Ask {
    pub(crate) logins: SyncSender<Check>,
    /// For clients that are logged in.
    pub(crate) again: SyncSender<Check>,
}

/// Where the questions arrive.
pub(crate) struct Asked {
    logins: Receiver<Check>,
    again: Receiver<Check>,
}

pub(crate) fn channel() -> (Ask, Asked) {
    let (logins, asked_logins) = mpsc::sync_channel(MAX_CHECKS);
    let (again, asked_again) = mpsc::sync_channel(MAX_CHECKS);
    let asked = Asked {
        logins: asked_logins,
        again: asked_again,
    };
    (Ask { logins, again }, asked)
}

/// Answers the client threads, one question after the other.
pub(crate) struct Auth<'a> {
    pub(crate) hub: &'a str,
    pub(crate) failed: &'a FailedLogins,
    pub(crate) max_failed: u32,
}

impl Auth<'_> {
    /// Answer until `stop` is set or nobody asks any more. The two kinds of questions take
    /// turns, so that neither holds up the other.
    pub(crate) fn run(&self, asked: &Asked, stop: &AtomicBool) {
        while !is_set(stop) {
            let again = asked.again.try_recv();
            let wait = if again.is_ok() { Duration::ZERO } else { TICK };
            let login = match asked.logins.recv_timeout(wait) {
                // CANCEL-SAFE: a wait that times out took no check.
                Err(RecvTimeoutError::Disconnected) => return,
                login => login,
            };
            // An error of the channels is only that nothing waits.
            let is_gone = login.is_ok_and(|check| self.login(&check).is_err())
                || again.is_ok_and(|check| answer(&check, self.verdict(&check)).is_err());
            if is_gone {
                return;
            }
        }
    }

    fn login(&self, check: &Check) -> Result<(), Gone> {
        let now = Instant::now();
        if self.failed.is_blocked(check.address, self.max_failed, now) {
            return answer(check, Verdict::Blocked);
        }
        if now.saturating_duration_since(check.since) >= PATIENCE {
            return answer(check, Verdict::Unavailable);
        }
        let verdict = self.verdict(check);
        if verdict == Verdict::Unknown {
            count_failure(self.failed, check.address, self.max_failed, now);
        }
        answer(check, verdict)
    }

    fn verdict(&self, check: &Check) -> Verdict {
        ask(self.hub, &check.token).unwrap_or_else(|e| {
            warn!("cannot check a token at the hub: {e}");
            Verdict::Unavailable
        })
    }
}

/// The client thread has ended, and the program with it.
struct Gone;

fn answer(check: &Check, verdict: Verdict) -> Result<(), Gone> {
    let sent = check.answer.send((check.client, verdict));
    sent.map_err(|_| Gone)
}

pub(crate) fn count_failure(failed: &FailedLogins, address: IpAddr, limit: u32, now: Instant) {
    if failed.add(address, limit, now) {
        warn!("too many failed logins from {address}; its logins are refused for up to a minute");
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
