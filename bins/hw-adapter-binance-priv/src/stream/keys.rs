//! A stream with a listen key, from its key to its end. Its events only cause loads: nothing of
//! them is published.
//!
//! Every connection has a key of its own making, so a lost one, an expired key and the end of a
//! day are all the same: a new stream.

use std::sync::Arc;
use std::time::Duration;

use hw_crypto::ws::{run_managed_ws_from, WsEvent};
use hw_crypto_priv::Secret;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::sync::mpsc::{channel, unbounded_channel, Receiver, Sender, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::{config, lost, plain_name, End, News, Stream, MAX_NEWS, MAX_WAITING};
use crate::api::listen::Product;
use crate::api::{Api, ApiError};

/// The only field that is read before it is known that the event is wanted. Some messages wrap
/// the event in `data`.
#[derive(Deserialize)]
struct Envelope<'a> {
    e: Option<String>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

impl Stream {
    /// A stream of `product`, whose key is renewed every `renew`.
    pub(crate) fn with_key(
        api: Arc<Api>,
        product: Product,
        silence: Duration,
        renew: Duration,
    ) -> Self {
        let name = format!("binance-priv {} {product:?}", api.name);
        let host = api.shared.key_streams.get(&product).cloned();
        let config = config(&api, name, host.unwrap_or_default(), silence);
        let (events_in, events) = channel(MAX_WAITING);
        let (keys_in, keys) = channel(1);
        let (out, news) = channel(MAX_NEWS);
        let mut tasks = JoinSet::new();
        let maker = Arc::clone(&api);
        let address = move |base: &str| {
            let (maker, told, base) = (Arc::clone(&maker), keys_in.clone(), base.to_string());
            async move {
                let made = maker.create_listen_key(product).await;
                let address = made
                    .as_ref()
                    .ok()
                    .map(|key| product.address(&base, key.expose()));
                // Without a reader there is nobody to tell.
                drop(told.send(made).await);
                address
            }
        };
        // Nothing is sent, but the connection ends if nobody can send any more.
        let (commands_in, commands) = unbounded_channel();
        tasks.spawn(run_managed_ws_from(
            config,
            address,
            Arc::default(),
            events_in,
            commands,
        ));
        let reader = KeyReader {
            api,
            product,
            renew,
            _commands: commands_in,
            key: None,
            renew_at: None,
        };
        tasks.spawn(reader.run(events, keys, out));
        Self {
            news,
            _tasks: tasks,
        }
    }
}

struct KeyReader {
    api: Arc<Api>,
    product: Product,
    renew: Duration,
    _commands: UnboundedSender<String>,
    key: Option<Secret>,
    renew_at: Option<Instant>,
}

/// Why there is no stream without a listen key.
fn no_key(problem: &ApiError) -> End {
    match problem {
        ApiError::Key { code, .. } | ApiError::NoProduct { code, .. } => End::Refused(*code),
        ApiError::Rest(_)
        | ApiError::Clock(_)
        | ApiError::Signature { .. }
        | ApiError::Time { .. }
        | ApiError::TooMany { .. }
        | ApiError::NotPortfolio { .. }
        | ApiError::Failed { .. }
        | ApiError::Unreadable { .. } => End::Lost(format!("there is no listen key: {problem}")),
    }
}

impl KeyReader {
    async fn run(
        mut self,
        mut events: Receiver<WsEvent>,
        mut keys: Receiver<Result<Secret, ApiError>>,
        out: Sender<News>,
    ) {
        let end = loop {
            let renew_at = self.renew_at;
            let step = tokio::select! {
                // CANCEL-SAFE: `recv` and `sleep_until` lose nothing when another one wins.
                biased;
                Some(made) = keys.recv() => match made {
                    Ok(key) => {
                        self.key = Some(key);
                        Ok(None)
                    }
                    Err(problem) => Err(no_key(&problem)),
                },
                event = events.recv() => self.event(event),
                () = until(renew_at) => self.renew().await,
            };
            match step {
                Ok(None) => {}
                Ok(Some(news)) => {
                    if out.send(news).await.is_err() {
                        return;
                    }
                }
                Err(end) => break end,
            }
        };
        // Without a session nobody has to know.
        drop(out.send(News::Ended(end)).await);
    }

    async fn renew(&mut self) -> Result<Option<News>, End> {
        let Some(key) = &self.key else {
            self.renew_at = None;
            return Ok(None);
        };
        let renewed = self.api.renew_listen_key(self.product, key).await;
        // A new stream makes a new key.
        renewed
            .map_err(|problem| End::Lost(format!("the listen key is not renewed: {problem}")))?;
        self.renew_at = Instant::now().checked_add(self.renew);
        Ok(None)
    }

    fn event(&mut self, event: Option<WsEvent>) -> Result<Option<News>, End> {
        match event {
            Some(WsEvent::Connected) => {
                self.renew_at = Instant::now().checked_add(self.renew);
                Ok(Some(News::Ready))
            }
            Some(WsEvent::Text(text)) => take(&text),
            Some(WsEvent::Binary(_)) => Err(lost("a message is not text")),
            // It is in the log already, and can contain a text of the exchange.
            Some(WsEvent::Disconnected(_)) => Err(lost("the connection has ended")),
            None => Err(lost("there is no connection")),
        }
    }
}

async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Decided by the name of the event. Those of orders are dropped unread.
fn take(text: &str) -> Result<Option<News>, End> {
    let unreadable = || lost("a message is not understood");
    let mut envelope: Envelope<'_> = serde_json::from_str(text).map_err(|_| unreadable())?;
    if let Some(data) = envelope.data {
        envelope = serde_json::from_str(data.get()).map_err(|_| unreadable())?;
    }
    let name = envelope.e.ok_or_else(unreadable)?;
    Ok(match name.as_str() {
        "ACCOUNT_UPDATE"
        | "ACCOUNT_CONFIG_UPDATE"
        | "BALANCE_POSITION_UPDATE"
        | "outboundAccountPosition"
        | "balanceUpdate"
        | "liabilityChange" => Some(News::Changed),
        "listenKeyExpired" => return Err(lost("the listen key has expired")),
        "eventStreamTerminated" => return Err(lost("Binance has ended the subscription")),
        "serverShutdown" => return Err(lost("Binance is about to stop the server")),
        "ORDER_TRADE_UPDATE"
        | "CONDITIONAL_ORDER_TRADE_UPDATE"
        | "CONDITIONAL_ORDER_TRIGGER_REJECT"
        | "TRADE_LITE"
        | "ALGO_UPDATE"
        | "STRATEGY_UPDATE"
        | "GRID_UPDATE"
        | "executionReport"
        | "listStatus"
        | "openOrderLoss"
        | "marginLevelChange"
        | "MARGIN_CALL"
        | "GREEK_UPDATE"
        | "RISK_LEVEL_CHANGE" => None,
        _ => Some(News::Unknown(plain_name(&name))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names of options, margin and portfolio margin among them: each has to cause a load.
    #[test]
    fn every_name_of_a_change_causes_a_load() {
        for name in [
            "ACCOUNT_UPDATE",
            "ACCOUNT_CONFIG_UPDATE",
            "BALANCE_POSITION_UPDATE",
            "outboundAccountPosition",
            "balanceUpdate",
            "liabilityChange",
        ] {
            let text = format!(r#"{{"e":"{name}"}}"#);
            assert!(matches!(take(&text), Ok(Some(News::Changed))), "{name}");
            let wrapped = format!(r#"{{"stream":"x","data":{{"e":"{name}"}}}}"#);
            assert!(matches!(take(&wrapped), Ok(Some(News::Changed))), "{name}");
        }
    }
}
