//! The connections to the exchange, and the loop around an [`Account`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use hw_crypto::{
    build_rest_client, run_managed_ws, ManagedWsConfig, Network, PingStrategy, WsEvent,
};
use log::warn;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

use crate::account::{Account, Mode};

const HEARTBEAT: Duration = Duration::from_millis(500);
/// A user can change the mode of the account at any time. One question costs 20 of the 1200
/// points that the exchange gives an address in a minute.
const MODE_INTERVAL: Duration = Duration::from_secs(60);
const MODE_RETRY: Duration = Duration::from_secs(10);

pub(crate) struct Endpoints {
    pub(crate) ws: String,
    pub(crate) rest: String,
}

impl Endpoints {
    pub(crate) fn of(network: Network) -> Self {
        let host = if network.is_sandbox() {
            "api.hyperliquid-testnet.xyz"
        } else {
            "api.hyperliquid.xyz"
        };
        Self {
            ws: format!("wss://{host}/ws"),
            rest: format!("https://{host}/info"),
        }
    }
}

/// Publish the account. Ends only with an error, or when the caller drops it.
///
/// # Errors
///
/// When the program cannot connect at all, because of its own settings.
pub(crate) async fn run(endpoints: Endpoints, mut account: Account) -> Result<()> {
    let client = build_rest_client(10)?;
    let (mode_out, mode) = watch::channel(Mode::Unknown);
    let (events_out, mut events) = mpsc::unbounded_channel();
    let (requests, requests_in) = mpsc::unbounded_channel();
    let ping = PingStrategy::TextFrame(r#"{"method":"ping"}"#.into());
    let config = ManagedWsConfig::new("hl-priv", endpoints.ws, ping);

    // Both end with this function, because dropping the set stops them.
    let mut tasks = JoinSet::new();
    let address = account.address().to_owned();
    tasks.spawn(watch_mode(client, endpoints.rest, address, mode_out));
    let never = Arc::default();
    tasks.spawn(run_managed_ws(config, never, events_out, requests_in));

    let mut heartbeat = tokio::time::interval(HEARTBEAT);
    loop {
        let answers = tokio::select! {
            // CANCEL-SAFE: `tick`, `recv` and `join_next` lose nothing when another branch wins.
            _ = heartbeat.tick() => account.check_silence(Instant::now()),
            event = events.recv() => match event {
                Some(event) => on_event(&mut account, event, *mode.borrow()),
                None => bail!("the connection has ended for good"),
            },
            // Neither ends on its own, so this is a panic or the end of the connection.
            ended = tasks.join_next() => bail!("a part of the program has ended: {ended:?}"),
        };
        for answer in answers {
            if requests.send(answer).is_err() {
                bail!("the connection has ended for good");
            }
        }
        // It may wait a moment for room in the ring.
        tokio::task::block_in_place(|| account.out.service());
        if let Some(pid) = account.out.ring_user() {
            bail!(
                "process {pid} already writes to this ring: give each adapter its own --shm-path"
            );
        }
    }
}

fn on_event(account: &mut Account, event: WsEvent, mode: Mode) -> Vec<String> {
    match event {
        WsEvent::Connected => return account.connected(Instant::now()),
        WsEvent::Text(text) => account.on_text(&text, mode, Instant::now()),
        WsEvent::Binary(_) => {}
        WsEvent::Disconnected(_) => account.connection_lost(),
    }
    Vec::new()
}

/// Ask for the mode of the account again and again. The websocket does not tell it.
async fn watch_mode(
    client: reqwest::Client,
    url: String,
    address: String,
    mode: watch::Sender<Mode>,
) {
    let mut is_reported = false;
    loop {
        let question = json!({"type": "userAbstraction", "user": address});
        let problem = match ask(client.post(&url).json(&question)).await {
            Ok(answer) => {
                let found = Mode::of(&answer);
                mode.send_replace(found);
                (found == Mode::Unknown).then(|| format!("the mode {answer} is not known"))
            }
            // The last answer still counts.
            Err(problem) => Some(format!("cannot ask for the mode: {problem}")),
        };
        if let Some(problem) = problem.as_ref().filter(|_| !is_reported) {
            warn!("[hl-priv] {problem}; asking again");
        }
        is_reported = problem.is_some();
        let wait = if is_reported {
            MODE_RETRY
        } else {
            MODE_INTERVAL
        };
        tokio::time::sleep(wait).await;
    }
}

async fn ask(request: reqwest::RequestBuilder) -> reqwest::Result<Value> {
    request.send().await?.error_for_status()?.json().await
}
