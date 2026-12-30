//! The invented Binance, which checks signatures, keys and times, and the bench around the
//! program.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use hw_crypto_priv::test_support::{Asked, FakeExchange, FakeStream, Hub, Reply, Seen};
use hw_crypto_priv::{Credentials, Directory, KeySource, Settings};
use hw_types::KeyId;
use serde_json::{json, Value};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::keys::KeyServer;
use super::{deadline, values};
use crate::access::tests::read_only;
use crate::api::listen::PRODUCTS;
use crate::api::{self, Shared, EXCHANGE};
use crate::session::Pace;
use crate::{run, sessions};

/// Everything happens at once, but in the same order as usual.
pub(super) static FAST: Pace = Pace {
    beat: Duration::from_millis(10),
    check: Duration::from_millis(700),
    longest_trust: Duration::from_secs(600),
    load: Duration::from_millis(500),
    gap: Duration::from_millis(50),
    start: Duration::from_millis(1),
    followed: Duration::from_millis(1_500),
    settle: Duration::from_millis(20),
    stream_retry: [
        Duration::from_millis(100),
        Duration::from_millis(400),
        Duration::from_millis(900),
    ],
    silence: Duration::from_secs(20),
    contracts: Duration::from_millis(300),
    event_gap: Duration::from_millis(100),
    renew: Duration::from_secs(600),
};

/// The key is checked once, so that only the loads can tell what changes.
pub(super) static SELDOM_CHECKED: Pace = Pace {
    check: Duration::from_secs(600),
    ..FAST
};

/// Loads come so seldom that only the stream and what it asks for bring news.
pub(super) static SELDOM_LOADED: Pace = Pace {
    load: Duration::from_secs(600),
    followed: Duration::from_secs(600),
    check: Duration::from_secs(600),
    ..FAST
};

/// Loads are regular, but a stream could make them come very seldom.
pub(super) static SELDOM_LOADED_WITH_AGE: Pace = Pace {
    followed: Duration::from_secs(600),
    check: Duration::from_secs(600),
    ..FAST
};

pub(super) static RENEWING: Pace = Pace {
    renew: Duration::from_millis(200),
    ..FAST
};

/// The overview, 20 intervals apart, comes often.
pub(super) static OFTEN_LOOKED: Pace = Pace {
    load: Duration::from_millis(100),
    followed: Duration::from_millis(300),
    ..FAST
};

pub(super) static SHORT_SILENCE: Pace = Pace {
    silence: Duration::from_millis(900),
    ..FAST
};

pub(super) static SHORT_TRUST: Pace = Pace {
    longest_trust: Duration::from_millis(2_000),
    ..FAST
};

pub(super) const UIDS: [u64; 4] = [100_200_301, 100_200_302, 100_200_399, 100_200_303];
const KEYS: [&str; 3] = ["INVENTEDKEY0001", "INVENTEDKEY0002", "INVENTEDKEY0003"];
const SECRETS: [&str; 3] = [
    "INVENTEDSECRET0001",
    "INVENTEDSECRET0002",
    "INVENTEDSECRET0003",
];
/// The private key of test 1 in RFC 8032, 7.1, as `openssl` writes it.
const PRIVATE_KEY: &str = "302e020100300506032b657004220420\
     9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";

/// Everything that any test logs.
struct Log(Mutex<String>);

static LOG: Log = Log(Mutex::new(String::new()));

impl log::Log for Log {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        !metadata.target().contains("tungstenite") || metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.push_str(&format!("{} {}\n", record.target(), record.args()));
    }

    fn flush(&self) {}
}

pub(super) fn spot(asset: &str, free: &str, locked: &str) -> Value {
    json!({"asset": asset, "free": free, "locked": locked})
}

pub(super) fn um_position(symbol: &str, side: &str, amount: &str) -> Value {
    json!({
        "symbol": symbol, "positionSide": side, "positionAmt": amount, "entryPrice": "3100.10",
        "markPrice": "3101.34", "unRealizedProfit": "-3.1", "liquidationPrice": "4200.5",
        "notional": "-7753.35", "marginAsset": "USDT", "positionInitialMargin": "775.33",
        "maintMargin": "31.01", "updateTime": 0, "leverage": "20", "maxNotionalValue": "1000000",
    })
}

pub(super) fn cm_position(symbol: &str, amount: &str) -> Value {
    json!({
        "symbol": symbol, "positionSide": "BOTH", "positionAmt": amount,
        "entryPrice": "100000.0", "unrealizedProfit": "0.0001",
        "positionInitialMargin": "0.0008", "maintMargin": "0.00004", "leverage": "5",
        "maxQty": "1000", "updateTime": 0,
    })
}

fn futures_coin(asset: &str, balance: &str) -> Value {
    json!({
        "asset": asset, "walletBalance": balance, "availableBalance": balance,
        "marginBalance": balance, "initialMargin": "0", "maintMargin": "0",
    })
}

/// The account of one key.
#[derive(Clone)]
pub(super) struct Account {
    pub(super) uid: u64,
    pub(super) rights: Value,
    pub(super) info: Value,
    pub(super) config: Value,
    pub(super) spot: Vec<Value>,
    pub(super) um_positions: Vec<Value>,
    pub(super) cm_positions: Vec<Value>,
    /// The margin accounts and options, which only some tests give.
    pub(super) cross: Value,
    pub(super) isolated: Value,
    pub(super) options: Value,
    pub(super) option_positions: Value,
    /// The answer of `portfolio/account`. Null: not a portfolio margin account.
    pub(super) portfolio: Value,
    /// The wallet balance and margin balance that the totals of USD-M have.
    pub(super) um_equity: &'static str,
    /// The rows of Simple Earn, of which each page of this exchange has one.
    pub(super) earn_flexible: Vec<Value>,
    pub(super) earn_locked: Vec<Value>,
    /// Each page tells a larger total than the one before.
    pub(super) earn_total_grows: bool,
    /// The rows of the funding wallet.
    pub(super) funding: Value,
    pub(super) p2p: Value,
    pub(super) overview: Value,
    /// After an overview with anything in it, the call is down.
    pub(super) overview_once: bool,
    /// So many of the next overviews are empty.
    pub(super) empty_overviews: usize,
    /// These calls of a listen key want a signature, as if their page asked for one.
    pub(super) wants_signature: Vec<&'static str>,
}

impl Account {
    fn new(number: usize) -> Self {
        Self {
            uid: UIDS[number],
            rights: read_only(),
            info: json!({
                "isMarginEnabled": false, "isFutureEnabled": true, "isOptionsEnabled": false,
                "isPortfolioMarginRetailEnabled": false,
            }),
            config: json!({"dualSidePosition": false, "multiAssetsMargin": false}),
            spot: vec![
                spot("BTC", "1.5", "0.5"),
                spot("USDT", "150", "0"),
                spot("LDO", "0", "0"),
            ],
            um_positions: vec![um_position("ETHUSDT", "BOTH", "-2.500")],
            cm_positions: vec![cm_position("BTCUSD_PERP", "40")],
            portfolio: Value::Null,
            um_equity: "500",
            earn_flexible: Vec::new(),
            earn_locked: Vec::new(),
            earn_total_grows: false,
            funding: json!([]),
            p2p: json!([]),
            overview: json!([]),
            overview_once: false,
            empty_overviews: 0,
            wants_signature: Vec::new(),
            cross: json!({
                "userAssets": [{"asset": "BNB", "free": "3", "locked": "0", "borrowed": "1",
                                "interest": "0", "netAsset": "2"}],
                "totalNetAssetOfBtc": "0.5", "totalLiabilityOfBtc": "0.1",
                "TotalCollateralValueInUSDT": "900",
            }),
            isolated: json!({"assets": [{
                "symbol": "ETHBTC",
                "baseAsset": {"asset": "ETH", "free": "2", "locked": "0", "borrowed": "0",
                              "interest": "0", "netAsset": "2"},
                "quoteAsset": {"asset": "BTC", "free": "0", "locked": "0", "borrowed": "0",
                               "interest": "0", "netAsset": "0"},
            }]}),
            options: json!({"asset": [{
                "asset": "USDT", "marginBalance": "70", "equity": "71", "available": "60",
                "initialMargin": "5", "maintMargin": "1", "unrealizedPNL": "1",
            }]}),
            option_positions: json!([{
                "symbol": "BTC-270326-100000-C", "side": "LONG", "quantity": "0.30",
                "entryPrice": "1500", "markPrice": "1600", "unrealizedPNL": "30",
            }]),
        }
    }
}

/// What a test starts with.
#[derive(Clone)]
pub(super) struct Setup {
    pub(super) accounts: Vec<Account>,
    /// Instead of the answer to this path, for the key with this number.
    pub(super) instead: Vec<(&'static str, usize, Reply)>,
    pub(super) is_demo: bool,
    pub(super) is_ed25519: bool,
    pub(super) stream: StreamAnswer,
    pub(super) pace: &'static Pace,
    /// The symbols of COIN-M that `exchangeInfo` lists.
    pub(super) contracts: Vec<&'static str>,
}

// ASSUMED: a filter is taken as a JSON object, or refused with status 400.
/// What the invented stream does with a subscription.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum StreamAnswer {
    Accepted,
    Refused,
    /// It takes no filter.
    NoFilter,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            accounts: vec![Account::new(0)],
            instead: Vec::new(),
            is_demo: false,
            is_ed25519: false,
            stream: StreamAnswer::Accepted,
            pace: &FAST,
            contracts: vec!["BTCUSD_PERP"],
        }
    }
}

impl Setup {
    pub(super) fn two_logins() -> Self {
        Self {
            accounts: vec![Account::new(0), Account::new(1)],
            ..Self::default()
        }
    }

    /// Only the spot wallet, with nothing in it.
    pub(super) fn empty() -> Self {
        let mut setup = Self::default();
        setup.accounts[0].info["isFutureEnabled"] = json!(false);
        setup.accounts[0].spot.clear();
        setup
    }
}

pub(super) struct State {
    /// Whether the last answers to each key show that it can only read.
    proven: [bool; 3],
    /// The paths of which one request can still be on its way after a check has failed: the
    /// program did not know of it when it sent that one.
    on_the_way: [BTreeSet<String>; 3],
    /// These calls answer once more, and are down from then on.
    pub(super) then_down: Vec<(&'static str, usize)>,
    /// Whose signed `GET` asked which path.
    pub(super) by_key: Vec<(usize, String)>,
    /// Every `POST` and `PUT`: method, path, query.
    pub(super) keyed: Vec<(String, String, String)>,
    /// What this program must never do.
    pub(super) violations: Vec<String>,
    setup: Setup,
    folder: PathBuf,
    asked: Vec<String>,
    signatures: Vec<String>,
    subscriptions: Vec<Value>,
    /// The connection of each key, by its number.
    connections: BTreeMap<usize, usize>,
}

impl std::ops::Deref for State {
    type Target = Setup;

    fn deref(&self) -> &Setup {
        &self.setup
    }
}

impl std::ops::DerefMut for State {
    fn deref_mut(&mut self) -> &mut Setup {
        &mut self.setup
    }
}

pub(super) fn reply(status: u16, body: &Value) -> Reply {
    let body = body.to_string();
    Reply { status, body }
}

// ASSUMED: the time of /api/v3/time is the clock of all hosts.
fn exchange_ms() -> u64 {
    // Its clock is 10 s ahead of ours.
    hw_crypto::now_ns() / 1_000_000 + 10_000
}

impl State {
    fn credentials(&self, number: usize) -> Credentials {
        let source = KeySource::File(key_file(&self.folder, number));
        Credentials::load(&source, &EXCHANGE).unwrap()
    }

    /// Whose request it is, as Binance would tell it from its documentation: by the key, with a
    /// signature over the query before it and a time that is neither old nor ahead. Otherwise
    /// its code for the problem.
    fn signer_of(&mut self, asked: &Asked) -> Result<usize, i64> {
        let (number, time) = self.signed_at(asked).ok_or(-1022_i64)?;
        let now = exchange_ms();
        // On a busy computer a request can take longer than its window. That is no wrong
        // signature, for which the program stops the login.
        let is_in_window = time < now + 1_000 && time + 5_000 > now;
        is_in_window.then_some(number).ok_or(-1021)
    }

    /// Whose signature it is, and the time that it signs.
    fn signed_at(&mut self, asked: &Asked) -> Option<(usize, u64)> {
        let key = asked.header("x-mbx-apikey");
        let number = KEYS.iter().position(|known| *known == key)?;
        let (signed, signature) = asked.query.rsplit_once("&signature=")?;
        let expected = self.credentials(number).signer().sign(signed);
        let expected = if self.is_ed25519 {
            let text = expected.to_base64();
            text.replace('+', "%2B")
                .replace('/', "%2F")
                .replace('=', "%3D")
        } else {
            expected.to_hex()
        };
        let signed_rest = signed
            .split_once("&recvWindow=")
            .filter(|_| signed.starts_with("listenKey="))
            .map(|(_, rest)| format!("recvWindow={rest}"));
        let time_part = signed_rest.as_deref().unwrap_or(signed);
        let paged = time_part
            .strip_prefix("current=")
            .and_then(|rest| rest.split_once("&size=100&"));
        let rest = paged.map_or(time_part, |(_, rest)| rest);
        let time = rest.strip_prefix("recvWindow=5000&timestamp=")?;
        let time: u64 = time.parse().ok()?;
        self.signatures.push(signature.to_string());
        (signature == expected).then_some((number, time))
    }

    fn answer(&mut self, asked: &Asked) -> Reply {
        self.asked.push(asked.path.clone());
        let is_funding = asked.path == api::FUNDING.path;
        if asked.method != "GET" && !is_funding {
            return self.listen_key(asked);
        }
        if asked.path == "/api/v3/time" {
            return reply(200, &json!({"serverTime": exchange_ms()}));
        }
        if asked.path == api::UM_INFO.call.path {
            assert_eq!(asked.header("x-mbx-apikey"), "");
            return reply(
                200,
                &json!({"symbols": [{"symbol": "ETHUSDT", "marginAsset": "USDT"}]}),
            );
        }
        if asked.path == api::CM_CONTRACTS.call.path {
            assert_eq!(asked.header("x-mbx-apikey"), "");
            let entry = |symbol: &&str| json!({"symbol": symbol, "contractSize": 100, "marginAsset": "BTC"});
            let symbols: Vec<Value> = self.contracts.iter().map(entry).collect();
            return reply(200, &json!({ "symbols": symbols }));
        }
        let number = match self.signer_of(asked) {
            Ok(number) => number,
            Err(code) => return reply(400, &json!({"code": code, "msg": "HIDDEN text"})),
        };
        let found = self.replaced(&asked.path, number);
        self.note_proof(number, &asked.path, found.as_ref());
        if let Some(reply) = found {
            return reply;
        }
        if is_funding {
            self.note_reading_post(number, asked);
        }
        self.by_key.push((number, asked.path.clone()));
        let is_it = |(path, login): &(&str, usize)| *path == asked.path && *login == number;
        if let Some(at) = self.then_down.iter().position(is_it) {
            let (path, login) = self.then_down.remove(at);
            let down = reply(500, &json!({"code": -1000}));
            self.instead.push((path, login, down));
        }
        let account = &self.accounts[number];
        let is_filled = account
            .overview
            .as_array()
            .is_some_and(|all| !all.is_empty());
        if account.empty_overviews > 0 && asked.path == api::OVERVIEW.call.path {
            self.accounts[number].empty_overviews -= 1;
            return reply(200, &json!([]));
        }
        if account.overview_once && is_filled && asked.path == api::OVERVIEW.call.path {
            let down = reply(500, &json!({"code": -1000}));
            self.instead.push((api::OVERVIEW.call.path, number, down));
            return self.account_answer(number, &asked.path);
        }
        let page = asked
            .query
            .strip_prefix("current=")
            .and_then(|rest| rest.split_once('&'))
            .and_then(|(page, _)| page.parse().ok());
        match page {
            Some(page) => self.earn_page(number, &asked.path, page),
            None => self.account_answer(number, &asked.path),
        }
    }

    fn replaced(&self, path: &str, number: usize) -> Option<Reply> {
        let mut instead = self.instead.iter();
        let found = instead.find(|(known, key, _)| *known == path && *key == number);
        found.map(|(.., reply)| reply.clone())
    }

    /// Demo keys have no rights to show: their type of account is what there is to check.
    fn note_proof(&mut self, number: usize, path: &str, replaced: Option<&Reply>) {
        let is_good = replaced.is_none_or(|reply| reply.status == 200);
        let was_proven = self.proven[number];
        if path == api::PERMISSIONS.call.path {
            let rights = &self.accounts[number].rights;
            self.proven[number] = is_good && *rights == read_only();
        } else if self.is_demo {
            self.proven[number] = is_good;
        }
        if was_proven && !self.proven[number] {
            let keyed = PRODUCTS.into_iter().map(|product| product.call().path);
            let paths = keyed.chain([api::FUNDING.path]).map(str::to_string);
            self.on_the_way[number] = paths.collect();
        }
    }

    /// Whether a request that is not `GET` may come now.
    fn may_come(&mut self, number: usize, path: &str) -> bool {
        self.proven[number] || self.on_the_way[number].remove(path)
    }

    /// The one request that only reads and is sent with `POST`.
    fn note_reading_post(&mut self, number: usize, asked: &Asked) {
        let is_allowed = asked.method == "POST" && asked.header("content-length") == "0";
        if !self.may_come(number, &asked.path) || !is_allowed {
            self.violations
                .push(format!("{} {}", asked.method, asked.path));
        }
    }

    /// The only requests that are not `GET`: a listen key, made or renewed, without a body.
    // ASSUMED: they want the API key, and a signature only where one is asked for.
    fn listen_key(&mut self, asked: &Asked) -> Reply {
        let (method, path) = (asked.method.clone(), asked.path.clone());
        let product = PRODUCTS
            .into_iter()
            .find(|product| product.call().path == path);
        let key = asked.header("x-mbx-apikey");
        let number = KEYS.iter().position(|known| *known == key);
        let (Some(product), Some(number)) = (product, number) else {
            self.violations.push(format!("{method} {path}"));
            return reply(404, &json!({"code": -1000}));
        };
        if method != "POST" && method != "PUT" {
            self.violations.push(format!("{method} {path}"));
        }
        if asked.header("content-length") != "0" {
            self.violations.push(format!("a body for {path}"));
        }
        if !self.may_come(number, &path) {
            self.violations
                .push(format!("too early or too late: {path}"));
        }
        if asked.query.contains("signature=") {
            match self.signer_of(asked) {
                Ok(signer) if signer == number => {}
                Err(code @ -1021) => {
                    return reply(400, &json!({"code": code, "msg": "HIDDEN text"}));
                }
                _ => self
                    .violations
                    .push(format!("a wrong signature for {path}")),
            }
        } else if self.accounts[number]
            .wants_signature
            .iter()
            .any(|p| *p == path)
        {
            self.keyed.push((method, path.clone(), asked.query.clone()));
            let msg = "Mandatory parameter 'signature' was not sent, was empty/null.";
            return reply(400, &json!({"code": -1102, "msg": msg}));
        }
        let made = self.keyed.len();
        self.keyed
            .push((method.clone(), path.clone(), asked.query.clone()));
        if let Some(reply) = self.replaced(&path, number) {
            // Status 500 replaces renewals only.
            if method == "PUT" || reply.status != 500 {
                return reply;
            }
        }
        if method == "PUT" {
            return reply(200, &json!({}));
        }
        let tag = format!("{product:?}").to_uppercase();
        let listen_key = format!("INVENTEDLISTENKEY{tag}{number}N{made}");
        reply(200, &json!({ "listenKey": listen_key }))
    }

    // ASSUMED: a page has `rows` and `total`, and `current` counts the pages from 1.
    fn earn_page(&self, number: usize, path: &str, page: usize) -> Reply {
        let account = &self.accounts[number];
        let all = if path == api::EARN_FLEXIBLE.call.path {
            &account.earn_flexible
        } else {
            &account.earn_locked
        };
        let rows: Vec<Value> = all.get(page - 1).cloned().into_iter().collect();
        let grown = if account.earn_total_grows {
            page - 1
        } else {
            0
        };
        reply(200, &json!({"rows": rows, "total": all.len() + grown}))
    }

    // ASSUMED: the answers have these forms. The documents do not show in full those of
    // margin, options and portfolio margin, nor that a key that can only read gets them.
    fn account_answer(&self, number: usize, path: &str) -> Reply {
        let account = &self.accounts[number];
        let body = match path {
            _ if path == api::PERMISSIONS.call.path => account.rights.clone(),
            _ if path == api::INFO.call.path => account.info.clone(),
            _ if path == api::PORTFOLIO.call.path && account.portfolio.is_null() => {
                return reply(400, &json!({"code": -21001, "msg": "HIDDEN text"}));
            }
            _ if path == api::PORTFOLIO.call.path => account.portfolio.clone(),
            _ if path == api::PM_ACCOUNT.call.path => json!({
                "actualEquity": "1000", "accountEquity": "950", "totalAvailableBalance": "800",
                "accountInitialMargin": "100", "accountMaintMargin": "10",
            }),
            _ if path == api::PM_BALANCE.call.path => json!([{
                "asset": "USDT", "totalWalletBalance": "120", "crossMarginFree": "90",
                "crossMarginLocked": "0", "crossMarginBorrowed": "0", "crossMarginInterest": "0",
            }]),
            _ if path == api::PM_UM_CONFIG.call.path => account.config.clone(),
            _ if path == api::PM_UM_RISK.call.path => values(&account.um_positions),
            _ if path == api::PM_UM_ACCOUNT.call.path => {
                let margins = |row: &Value| {
                    json!({"symbol": row["symbol"], "positionSide": row["positionSide"],
                           "positionAmt": row["positionAmt"], "initialMargin": "775",
                           "maintMargin": "31"})
                };
                let positions: Vec<Value> = account.um_positions.iter().map(margins).collect();
                json!({ "positions": positions })
            }
            _ if path == api::PM_CM_RISK.call.path => json!([]),
            _ if path == api::PM_CM_ACCOUNT.call.path => json!({"positions": []}),
            _ if path == api::SPOT.call.path => json!({
                "uid": account.uid, "canTrade": true, "canWithdraw": true,
                "updateTime": 1, "balances": account.spot,
            }),
            _ if path == api::UM_CONFIG.call.path => account.config.clone(),
            _ if path == api::UM_SYMBOLS.call.path => json!([
                {"symbol": "ETHUSDT", "leverage": 20, "maxNotionalValue": "1000000"},
            ]),
            _ if path == api::UM_ACCOUNT.call.path => json!({
                "totalWalletBalance": account.um_equity, "totalUnrealizedProfit": "0",
                "totalMarginBalance": account.um_equity, "availableBalance": "400",
                "totalInitialMargin": "100", "totalMaintMargin": "10",
                "assets": [futures_coin("USDT", "500")],
            }),
            _ if path == api::UM_POSITIONS.call.path => values(&account.um_positions),
            _ if path == api::CM_ACCOUNT.call.path => json!({
                "assets": [futures_coin("BTC", "0.5")],
                "positions": account.cm_positions,
            }),
            _ if path == api::FUNDING.path => account.funding.clone(),
            _ if path == api::P2P.call.path => account.p2p.clone(),
            _ if path == api::OVERVIEW.call.path => account.overview.clone(),
            _ if path == api::CROSS.call.path => account.cross.clone(),
            _ if path == api::ISOLATED.call.path => account.isolated.clone(),
            _ if path == api::OPT_ACCOUNT.call.path => account.options.clone(),
            _ if path == api::OPT_POSITIONS.call.path => account.option_positions.clone(),
            _ if path == api::CM_RISK.call.path => json!([{
                "symbol": "BTCUSD_PERP", "positionSide": "BOTH", "markPrice": "101000",
                "liquidationPrice": "0",
            }]),
            _ => return reply(404, &json!({"code": -1000})),
        };
        reply(200, &body)
    }
}

impl State {
    /// The answer to a subscription, whose signature is over all parameters, sorted.
    fn subscribe(&mut self, connection: usize, text: &str) -> Vec<String> {
        let request: Value = serde_json::from_str(text).unwrap();
        self.subscriptions.push(request.clone());
        assert_eq!(request["method"], "userDataStream.subscribe.signature");
        let params = &request["params"];
        let key = params["apiKey"].as_str().unwrap();
        let number = KEYS.iter().position(|known| *known == key).unwrap();
        // ASSUMED: a filter in the signed text is written as it is in the request.
        let filter = params
            .get("filter")
            .map_or_else(String::new, |filter| format!("&filter={filter}"));
        let signed = format!(
            "apiKey={key}{filter}&recvWindow={}&timestamp={}",
            params["recvWindow"], params["timestamp"]
        );
        let expected = self.credentials(number).signer().sign(&signed);
        let expected = if self.is_ed25519 {
            expected.to_base64()
        } else {
            expected.to_hex()
        };
        let signature = params["signature"].as_str().unwrap();
        assert_eq!(signature, expected);
        self.signatures.push(signature.to_string());
        let age = exchange_ms().abs_diff(params["timestamp"].as_u64().unwrap());
        assert!(age < 4_000, "{age}");
        let answer = match self.stream {
            StreamAnswer::Refused => {
                json!({"id": "1", "status": 401, "error": {"code": -2015, "msg": "HIDDEN"}})
            }
            StreamAnswer::NoFilter if params.get("filter").is_some() => {
                json!({"id": "1", "status": 400, "error": {"code": -1104, "msg": "HIDDEN"}})
            }
            StreamAnswer::Accepted | StreamAnswer::NoFilter => {
                self.connections.insert(number, connection);
                json!({"id": "1", "status": 200, "result": {"subscriptionId": 0}})
            }
        };
        vec![answer.to_string()]
    }
}

fn key_file(folder: &Path, number: usize) -> PathBuf {
    folder.join(format!("key-{number}.toml"))
}

fn write_private(path: &Path, text: &str) {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

fn pem() -> String {
    let digits = PRIVATE_KEY.as_bytes().chunks(2);
    let der: Vec<u8> = digits
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let body = STANDARD.encode(der);
    format!("-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----\n")
}

/// Key files, the accounts and the settings, in a folder of their own.
fn write_files(setup: &Setup, hubs: &[Hub]) -> PathBuf {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    // ORDERING: only the number has to be a new one.
    let number = COUNT.fetch_add(1, Ordering::Relaxed);
    let name = format!("hw-binance-priv-{}-{number}", std::process::id());
    let folder = std::env::temp_dir().join(name);
    // Left from an earlier run with the same number of the process.
    drop(fs::remove_dir_all(&folder));
    fs::create_dir_all(&folder).unwrap();
    let private = folder.join("private.pem");
    write_private(&private, &pem());
    let mut settings = format!(
        "network = \"{}\"\naccounts = \"{}\"\n",
        if setup.is_demo { "demo" } else { "mainnet" },
        folder.join("accounts.toml").display(),
    );
    for (number, hub) in hubs.iter().enumerate() {
        let secret = if setup.is_ed25519 {
            format!("private_key_file = \"{}\"", private.display())
        } else {
            format!("secret = \"{}\"", SECRETS[number])
        };
        let text = format!("key = \"{}\"\n{secret}\n", KEYS[number]);
        write_private(&key_file(&folder, number), &text);
        settings.push_str(&format!(
            "[[login]]\nname = \"a{number}\"\nregion = \"global\"\nkey_file = \"{}\"\n\
             shm_path = \"{}\"\nsource_id = {}\n",
            key_file(&folder, number).display(),
            hub.path().display(),
            201 + number,
        ));
    }
    let accounts: String = [UIDS[0], UIDS[1], UIDS[3]]
        .iter()
        .zip(1..)
        .map(|(uid, owner)| {
            format!("[[account]]\ncode = \"{uid}\"\nowner = \"C00{owner}\"\naccount = \"BN_1\"\n")
        })
        .collect();
    fs::write(folder.join("accounts.toml"), accounts).unwrap();
    fs::write(folder.join("settings.toml"), settings).unwrap();
    folder
}

pub(super) struct Bench {
    pub(super) hubs: Vec<Hub>,
    state: Arc<Mutex<State>>,
    program: JoinHandle<anyhow::Result<()>>,
    folder: PathBuf,
    stream: FakeStream,
    pub(super) key_streams: KeyServer,
    _exchange: FakeExchange,
}

impl Drop for Bench {
    fn drop(&mut self) {
        self.program.abort();
        // Only files for tests.
        drop(fs::remove_dir_all(&self.folder));
    }
}

impl Bench {
    pub(super) async fn start(setup: Setup) -> Self {
        static LOGGER: Once = Once::new();
        LOGGER.call_once(|| {
            log::set_logger(&LOG).unwrap();
            log::set_max_level(log::LevelFilter::Trace);
        });
        let hubs: Vec<Hub> = (0..setup.accounts.len())
            .map(|number| Hub::new(201 + u16::try_from(number).unwrap()).unwrap())
            .collect();
        let folder = write_files(&setup, &hubs);
        let state = Arc::new(Mutex::new(State {
            setup,
            folder: folder.clone(),
            asked: Vec::new(),
            proven: [false; 3],
            on_the_way: Default::default(),
            by_key: Vec::new(),
            then_down: Vec::new(),
            keyed: Vec::new(),
            violations: Vec::new(),
            signatures: Vec::new(),
            subscriptions: Vec::new(),
            connections: BTreeMap::new(),
        }));
        let pace = lock(&state).pace;
        let answers = Arc::clone(&state);
        let exchange = FakeExchange::start(move |asked| lock(&answers).answer(asked));
        let exchange = exchange.await.unwrap();
        let answers = Arc::clone(&state);
        let stream = FakeStream::start(move |number, text| lock(&answers).subscribe(number, text));
        let stream = stream.await.unwrap();
        let settings = Settings::load(&folder.join("settings.toml"), &EXCHANGE).unwrap();
        let directory = Directory::load(&settings.accounts, &EXCHANGE).unwrap();
        let key_streams = KeyServer::start().await;
        let shared = Shared::at(settings, directory, exchange.host(), stream.address()).unwrap();
        let shared = shared.with_key_streams(key_streams.address);
        let program = tokio::spawn(run(sessions(shared, pace).unwrap()));
        Self {
            hubs,
            state,
            program,
            folder,
            stream,
            key_streams,
            _exchange: exchange,
        }
    }

    pub(super) fn change(&self, change: impl FnOnce(&mut State)) {
        change(&mut lock(&self.state));
    }

    pub(super) fn asked(&self) -> usize {
        lock(&self.state).asked.len()
    }

    /// How often a subscription was sent, and the last one.
    pub(super) fn subscriptions(&self) -> (usize, Option<Value>) {
        let state = lock(&self.state);
        (
            state.subscriptions.len(),
            state.subscriptions.last().cloned(),
        )
    }

    pub(super) async fn wait_subscriptions(&mut self, times: usize) {
        let end = deadline();
        while self.subscriptions().0 < times {
            assert!(Instant::now() < end, "{times} subscriptions");
            self.hubs.iter_mut().for_each(Hub::drain);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Send an event on the connection of the first key.
    pub(super) fn send(&self, event: &Value) {
        let connection = lock(&self.state).connections[&0];
        let message = json!({"subscriptionId": 0, "event": event}).to_string();
        self.stream.send(connection, &message);
    }

    pub(super) fn cut(&self) {
        let connection = lock(&self.state).connections[&0];
        self.stream.cut(connection);
    }

    pub(super) fn now_ms() -> u64 {
        exchange_ms()
    }

    /// How often a path was asked.
    /// How often a listen key was asked for (`POST`) or renewed (`PUT`) at this path.
    pub(super) fn keyed(&self, method: &str, path: &str) -> usize {
        let state = lock(&self.state);
        let same = |(how, at, _): &&(String, String, String)| how == method && at == path;
        state.keyed.iter().filter(same).count()
    }

    /// How often the key of this login asked this path.
    pub(super) fn count_of(&self, login: usize, path: &str) -> usize {
        let state = lock(&self.state);
        let same = |(number, at): &&(usize, String)| *number == login && at == path;
        state.by_key.iter().filter(same).count()
    }

    pub(super) fn state<T>(&self, read: impl FnOnce(&State) -> T) -> T {
        read(&lock(&self.state))
    }

    /// Whether any line of the log has this text.
    pub(super) fn logged(&self, text: &str) -> bool {
        let log = LOG.0.lock().unwrap_or_else(PoisonError::into_inner);
        log.contains(text)
    }

    pub(super) fn assert_no_violations(&self) {
        let violations = lock(&self.state).violations.clone();
        assert!(violations.is_empty(), "{violations:?}");
    }

    pub(super) fn count(&self, path: &str) -> usize {
        let state = lock(&self.state);
        state.asked.iter().filter(|asked| *asked == path).count()
    }

    pub(super) fn see(&mut self, login: usize, item: &str, key: KeyId) -> Option<Seen> {
        self.hubs.iter_mut().for_each(Hub::drain);
        let path = format!("PRIV.C00{}.BN_1.{item}", login + 1);
        self.hubs[login].see(&path, key)
    }

    /// Let the program run for a while. When a busy computer lets nothing run in between, the
    /// time begins again: values are rightly stale then, until the next loads.
    pub(super) async fn settle(&mut self, time: Duration) {
        const STALL: Duration = Duration::from_millis(250);
        let end = Instant::now() + time + Duration::from_secs(60);
        let (mut began, mut last) = (Instant::now(), Instant::now());
        while last.duration_since(began) < time && last < end {
            self.hubs.iter_mut().for_each(Hub::drain);
            tokio::time::sleep(Duration::from_millis(10)).await;
            let now = Instant::now();
            if now.duration_since(last) > STALL {
                began = now;
            }
            last = now;
        }
        self.hubs.iter_mut().for_each(Hub::drain);
    }

    pub(super) async fn wait(&mut self, login: usize, item: &str, key: KeyId, want: Option<Seen>) {
        let end = deadline();
        loop {
            let seen = self.see(login, item, key);
            if seen == want {
                return;
            }
            assert!(Instant::now() < end, "{item}: {seen:?} and not {want:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub(super) async fn wait_complete(&mut self, login: usize, want: u64) {
        let end = deadline();
        loop {
            self.hubs.iter_mut().for_each(Hub::drain);
            let complete = self.hubs[login].complete();
            if complete == Some(want) {
                return;
            }
            assert!(Instant::now() < end, "{complete:?} and not {want}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub(super) async fn wait_asked(&mut self, path: &str, times: usize) {
        let end = deadline();
        while self.count(path) < times {
            assert!(Instant::now() < end, "{path}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// No key, secret, signature, number of an account or text of the exchange in any log.
    pub(super) fn assert_no_secrets(&self) {
        let log = LOG.0.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let mut secrets: Vec<String> = KEYS
            .iter()
            .chain(&SECRETS)
            .map(|s| (*s).to_string())
            .collect();
        secrets.extend(UIDS.map(|uid| uid.to_string()));
        secrets.extend(lock(&self.state).signatures.iter().cloned());
        secrets.extend([
            "HIDDEN".to_string(),
            "9d61b19d".to_string(),
            "signature=".to_string(),
            "INVENTEDLISTENKEY".to_string(),
        ]);
        for secret in secrets {
            assert!(!log.contains(&secret), "{secret} is in the log");
        }
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}
