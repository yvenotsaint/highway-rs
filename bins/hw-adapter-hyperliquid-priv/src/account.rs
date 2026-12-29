//! From the messages about an account to values under `PRIV.*`.
//!
//! Every message has the whole state: what it does not name, the account no longer has.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use hw_crypto::fields::{decimal, text};
use hw_crypto::{parse_json_decimal, sanitize_symbol};
use hw_publisher::{Absent, InstrumentRef, Publisher};
use hw_types::account::OPERATOR;
use hw_types::{InstrumentClass, InstrumentPath, KeyId};
use log::{info, warn};
use serde_json::{json, Value};

use crate::holding::{Holding, Known, PLACES};

const PERPS: &str = "allDexsClearinghouseState";
const SPOT: &str = "spotState";

/// The exchange sends both states about every 5 seconds.
const SILENCE: Duration = Duration::from_secs(30);

/// How far the values of all positions may be from their total: 0.0001 US dollars. The
/// exchange rounds more finely.
const TOTAL_TOLERANCE: u128 = 10_000;

/// Holdings of one account. The exchange lists about 1000 coins and tokens.
const MAX_HOLDINGS: usize = 10_000;

/// Where the account keeps its money.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Not known yet, or one that this program does not know.
    Unknown,
    /// Each perpetual market has its own margin account besides the spot balances.
    Separate,
    /// The spot balances are all the money, and the margin accounts only show parts of it.
    Unified,
}

impl Mode {
    /// The mode in an answer to `userAbstraction`.
    pub(crate) fn of(answer: &Value) -> Self {
        match answer.as_str() {
            Some("unifiedAccount" | "portfolioMargin") => Self::Unified,
            Some("default" | "disabled" | "dexAbstraction") => Self::Separate,
            _ => Self::Unknown,
        }
    }
}

/// One of the two subscriptions.
struct Channel {
    name: &'static str,
    /// When its last news came.
    heard: Instant,
    /// Whether it has come since the connection was made.
    loaded: bool,
}

/// The values of a holding, without the decimal places. In the order of [`Holding::keys`].
type Values = Vec<i64>;

pub(crate) struct Account {
    /// The path up to the item.
    prefix: String,
    /// In lower case.
    address: String,
    pub(crate) out: Publisher,
    known: Known,
    holdings: BTreeMap<Holding, InstrumentRef>,
    /// The time of the newest state of each perpetual market.
    times: BTreeMap<String, u64>,
    perps: Channel,
    spot: Channel,
    is_connected: bool,
    /// The markets, and the spot balances, with something that could not be published.
    partial: BTreeSet<String>,
    /// Problems that are in the log already.
    reported: BTreeSet<String>,
}

impl Account {
    /// `before` is what an earlier run has published.
    ///
    /// # Errors
    ///
    /// When `address`, `entity` or `name` is not valid.
    pub(crate) fn new(
        [entity, name, address]: [&str; 3],
        out: Publisher,
        known: Known,
        before: BTreeSet<Holding>,
    ) -> Result<Self> {
        let is_address = address.strip_prefix("0x").is_some_and(|digits| {
            digits.len() == 40 && digits.bytes().all(|b| b.is_ascii_hexdigit())
        });
        anyhow::ensure!(is_address, "--address must be 0x and 40 hexadecimal digits");
        let prefix = format!("PRIV.{entity}.{name}.").to_ascii_uppercase();
        InstrumentPath::parse(&format!("{prefix}X")).context("--entity or --account")?;
        let is_reserved = entity.eq_ignore_ascii_case(OPERATOR);
        anyhow::ensure!(!is_reserved, "--entity {OPERATOR} is reserved for the adapters");
        let channel = |subscription| Channel {
            name: subscription,
            heard: Instant::now(),
            loaded: false,
        };
        let mut account = Self {
            prefix,
            address: address.to_ascii_lowercase(),
            out,
            // Nothing in it is new.
            known: Known::nowhere(),
            holdings: BTreeMap::new(),
            times: BTreeMap::new(),
            perps: channel(PERPS),
            spot: channel(SPOT),
            is_connected: false,
            partial: BTreeSet::new(),
            reported: BTreeSet::new(),
        };
        for holding in before {
            account.place(&holding);
        }
        account.known = known;
        account.out.set_unknown_codes(0);
        Ok(account)
    }

    pub(crate) fn address(&self) -> &str {
        &self.address
    }

    /// A new connection. Returns what to send.
    pub(crate) fn connected(&mut self, now: Instant) -> Vec<String> {
        self.is_connected = true;
        self.out.begin_load();
        for channel in [&mut self.perps, &mut self.spot] {
            channel.heard = now;
            channel.loaded = false;
        }
        [PERPS, SPOT].map(|name| self.subscription(name)).into()
    }

    pub(crate) fn connection_lost(&mut self) {
        self.is_connected = false;
        self.out.lost();
    }

    fn subscription(&self, channel: &str) -> String {
        let subscription = json!({"type": channel, "user": self.address});
        json!({"method": "subscribe", "subscription": subscription}).to_string()
    }

    /// Notice a subscription that has gone silent on a working connection. Returns what to
    /// send, to ask for it again.
    pub(crate) fn check_silence(&mut self, now: Instant) -> Vec<String> {
        let mut silent = Vec::new();
        for channel in [&mut self.perps, &mut self.spot] {
            if self.is_connected && now.saturating_duration_since(channel.heard) >= SILENCE {
                channel.heard = now;
                silent.push(channel.name);
            }
        }
        for name in &silent {
            warn!("[hl-priv] no news from {name}; its values are stale");
            self.set_stale(|holding| holding.market().is_some() == (*name == PERPS));
        }
        silent.iter().map(|name| self.subscription(name)).collect()
    }

    pub(crate) fn on_text(&mut self, raw: &str, mode: Mode, now: Instant) {
        let Ok(message) = serde_json::from_str::<Value>(raw) else {
            self.report("a message is not JSON".to_owned());
            return;
        };
        let (Some(channel), Some(data)) = (text(&message, "channel"), message.get("data")) else {
            return;
        };
        match channel {
            PERPS | SPOT if !self.is_mine(data) => {
                self.report("a state of another account".to_owned());
            }
            PERPS if self.on_perps(data, mode) => {
                self.perps.heard = now;
                self.perps.loaded = true;
                self.end_load();
            }
            SPOT if self.on_spot(data) => {
                self.spot.heard = now;
                self.spot.loaded = true;
                self.end_load();
            }
            "error" => self.on_error(data),
            _ => {}
        }
    }

    fn is_mine(&self, data: &Value) -> bool {
        text(data, "user").is_some_and(|user| user.eq_ignore_ascii_case(&self.address))
    }

    fn on_error(&mut self, data: &Value) {
        let problem = data.to_string();
        // The answer to the question after a silence.
        if !problem.contains("Already subscribed") {
            let problem = problem.replace(&self.address, "<address>");
            self.report(format!("the exchange refused a request: {problem}"));
        }
    }

    fn end_load(&mut self) {
        if self.perps.loaded && self.spot.loaded && self.out.is_loading() {
            info!("[hl-priv] loaded");
            // What is missing in a state has been set to zero already.
            self.out.end_load(Absent::StayStale);
        }
    }

    /// Returns whether anything was new.
    fn on_perps(&mut self, data: &Value, mode: Mode) -> bool {
        let Some(states) = data.get("clearinghouseStates").and_then(Value::as_array) else {
            self.report(format!("{PERPS}: no list of markets"));
            return false;
        };
        let mut is_new = false;
        let mut markets = BTreeSet::new();
        for entry in states {
            let Some((market, state)) = entry.get(0).and_then(Value::as_str).zip(entry.get(1))
            else {
                self.report(format!("{PERPS}: a market without a name or a state"));
                continue;
            };
            markets.insert(market.to_owned());
            is_new |= self.on_market(market, state, mode);
        }
        // A market that is not named may still have positions.
        self.set_stale(|holding| holding.market().is_some_and(|m| !markets.contains(m)));
        is_new
    }

    fn on_market(&mut self, market: &str, state: &Value, mode: Mode) -> bool {
        let Some(time) = state.get("time").and_then(Value::as_u64) else {
            self.report(format!("market {market:?}: a state without a time"));
            self.set_stale(|holding| holding.market() == Some(market));
            return false;
        };
        // After a reconnect the answer can come from a server that lags behind.
        if self.times.get(market).is_some_and(|last| time <= *last) {
            return false;
        }
        self.times.insert(market.to_owned(), time);

        let (positions, is_whole) = positions(market, state);
        if !is_whole {
            self.report(format!(
                "market {market:?}: not all positions are understood; those are stale"
            ));
        }
        self.set_partial(market, !is_whole);
        let has_positions = !positions.is_empty();
        let is_position =
            |h: &Holding| matches!(h, Holding::Position(_)) && h.market() == Some(market);
        self.replace(positions, is_whole, is_position);
        self.on_margin(market, state, mode, has_positions);
        true
    }

    fn on_margin(&mut self, market: &str, state: &Value, mode: Mode, has_positions: bool) {
        let holding = Holding::Margin(market.to_owned());
        let is_placed = self.holdings.contains_key(&holding);
        let values = match mode {
            Mode::Unknown => None,
            Mode::Unified => Some(vec![0; holding.keys().len()]),
            Mode::Separate => margin(state),
        };
        let is_empty = values
            .as_ref()
            .is_none_or(|values| values.iter().all(|value| *value == 0));
        // Most accounts use few of the markets.
        let is_used = mode == Mode::Separate && (market.is_empty() || has_positions || !is_empty);
        if is_placed || is_used {
            self.publish(&holding, values);
        }
    }

    /// Returns whether it was understood.
    fn on_spot(&mut self, data: &Value) -> bool {
        let list = data
            .get("spotState")
            .and_then(|state| state.get("balances"));
        let Some(rows) = list.and_then(Value::as_array) else {
            self.report(format!("{SPOT}: no balances"));
            return false;
        };
        let balances: Vec<_> = rows.iter().filter_map(balance).collect();
        let is_whole = balances.len() == rows.len();
        if !is_whole {
            self.report(format!("{SPOT}: a balance without a name"));
        }
        self.set_partial(SPOT, !is_whole);
        self.replace(balances, is_whole, |h| matches!(h, Holding::Spot(_)));
        true
    }

    /// Publish a state. What it lacks among the holdings that `belongs` chooses is zero now, or
    /// stale if the state is not whole.
    fn replace(
        &mut self,
        state: Vec<(Holding, Option<Values>)>,
        is_whole: bool,
        belongs: impl Fn(&Holding) -> bool,
    ) {
        let mut items: BTreeMap<String, u32> = BTreeMap::new();
        for (holding, _) in &state {
            let count = items.entry(holding.item()).or_default();
            *count = count.saturating_add(1);
        }
        let mut present = BTreeSet::new();
        for (holding, values) in state {
            let is_alone = items.get(&holding.item()) == Some(&1);
            if !is_alone {
                self.report(format!(
                    "several holdings are {}; it is stale",
                    holding.item()
                ));
            }
            self.publish(&holding, values.filter(|_| is_alone));
            present.insert(holding);
        }
        let is_gone = |h: &Holding| belongs(h) && !present.contains(h);
        if !is_whole {
            self.set_stale(is_gone);
            return;
        }
        let gone: Vec<Holding> = self
            .holdings
            .keys()
            .filter(|h| is_gone(h))
            .cloned()
            .collect();
        for holding in gone {
            // Another one may have the same path.
            if !items.contains_key(&holding.item()) {
                self.publish(&holding, Some(vec![0; holding.keys().len()]));
            }
        }
    }

    /// Publish the values of a holding, or that they are stale if they are not known.
    fn publish(&mut self, holding: &Holding, values: Option<Values>) {
        let Some(place) = self.place(holding) else {
            return;
        };
        let Some(values) = values else {
            self.report(format!("the values of {} are not known", holding.item()));
            self.out.set_stale(place);
            return;
        };
        let places = holding
            .places()
            .iter()
            .map(|key| (*key, Some(i64::from(PLACES))));
        let values = holding
            .keys()
            .iter()
            .copied()
            .zip(values.into_iter().map(Some));
        let pairs: Vec<(KeyId, Option<i64>)> = places.chain(values).collect();
        self.out.set(place, &pairs);
    }

    /// The instrument of a holding, new or known. `None` if it cannot have one.
    fn place(&mut self, holding: &Holding) -> Option<InstrumentRef> {
        if let Some(place) = self.holdings.get(holding) {
            return Some(*place);
        }
        let path = format!("{}{}", self.prefix, holding.item());
        let has_room = self.holdings.len() < MAX_HOLDINGS;
        let place = has_room.then(|| self.out.instrument(&path, InstrumentClass::Unknown));
        let Some(place) = place.flatten() else {
            self.report(format!("{} cannot be published", holding.item()));
            self.set_partial(&holding.item(), true);
            return None;
        };
        self.out.set_names(place, &holding.names());
        self.known.add(holding);
        self.holdings.insert(holding.clone(), place);
        Some(place)
    }

    fn set_stale(&mut self, belongs: impl Fn(&Holding) -> bool) {
        for (_, place) in self.holdings.iter().filter(|(holding, _)| belongs(holding)) {
            self.out.set_stale(*place);
        }
    }

    /// Remember whether a part of the account could not be published.
    fn set_partial(&mut self, part: &str, is_partial: bool) {
        if is_partial {
            self.partial.insert(part.to_owned());
        } else {
            self.partial.remove(part);
        }
        self.out.set_unsure(!self.partial.is_empty());
    }

    /// Log a problem once.
    fn report(&mut self, problem: String) {
        if self.reported.len() < MAX_HOLDINGS && !self.reported.contains(&problem) {
            warn!("[hl-priv] {problem}");
            self.reported.insert(problem);
        }
    }
}

/// The positions of a market, and whether these are certainly all of them.
fn positions(market: &str, state: &Value) -> (Vec<(Holding, Option<Values>)>, bool) {
    let Some(rows) = state.get("assetPositions").and_then(Value::as_array) else {
        return (Vec::new(), false);
    };
    let mut found = Vec::new();
    // `None` once a value is missing, and then the total cannot be compared.
    let mut sum = Some(0i128);
    for row in rows {
        let position = row.get("position").unwrap_or(&Value::Null);
        let value = decimal(position, "positionValue", PLACES).map(i128::from);
        sum = sum
            .zip(value)
            .and_then(|(sum, value)| sum.checked_add(value));
        let coin = name(position);
        let Some(holding) = coin.map(|coin| Holding::Position(coin.to_owned())) else {
            sum = None;
            continue;
        };
        if holding.market() != Some(market) {
            sum = None;
            continue;
        }
        found.push((holding, position_values(position)));
    }
    let total = state
        .get("marginSummary")
        .and_then(|summary| decimal(summary, "totalNtlPos", PLACES));
    let is_whole = sum
        .zip(total)
        .is_some_and(|(sum, total)| sum.abs_diff(i128::from(total)) <= TOTAL_TOLERANCE);
    (found, is_whole)
}

/// The name of a coin or token, if a path can show it.
fn name(row: &Value) -> Option<&str> {
    text(row, "coin").filter(|coin| !sanitize_symbol(coin).is_empty())
}

fn position_values(position: &Value) -> Option<Values> {
    let number = |name| decimal(position, name, PLACES);
    // Null if no price would liquidate it.
    let price = position.get("liquidationPx")?;
    let liquidation = if price.is_null() {
        0
    } else {
        parse_json_decimal(price, PLACES)?
    };
    let leverage = position.get("leverage")?.get("value")?;
    Some(vec![
        number("szi")?,
        number("entryPx")?,
        number("unrealizedPnl")?,
        liquidation,
        parse_json_decimal(leverage, PLACES)?,
        number("marginUsed")?,
    ])
}

fn margin(state: &Value) -> Option<Values> {
    let summary = state.get("marginSummary")?;
    Some(vec![
        decimal(summary, "accountValue", PLACES)?,
        decimal(state, "withdrawable", PLACES)?,
        decimal(summary, "totalMarginUsed", PLACES)?,
    ])
}

fn balance(row: &Value) -> Option<(Holding, Option<Values>)> {
    let token = name(row)?;
    let values = || {
        let total = decimal(row, "total", PLACES)?;
        let hold = decimal(row, "hold", PLACES)?;
        Some(vec![total, total.checked_sub(hold)?, hold])
    };
    Some((Holding::Spot(token.to_owned()), values()))
}
