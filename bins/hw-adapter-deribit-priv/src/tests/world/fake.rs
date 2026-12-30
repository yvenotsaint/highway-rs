//! An invented Deribit: it checks the signature, the nonce, the clock and the order of calls, and
//! answers as the exchange documents it.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::test_support::{Asked, Reply};
use hw_crypto_priv::{Credentials, KeySource};
use serde_json::{json, Value};

use super::super::Folder;
use crate::api::{EXCHANGE, SCOPE};

pub(super) const UIDS: [u64; 3] = [700_000_001, 700_000_002, 799_999_999];
const READ: &str = "account:read trade:read";

/// The account of one key.
pub(super) struct Client {
    pub(super) uid: u64,
    pub(super) max_scope: String,
    pub(super) scope: String,
    pub(super) positions: Vec<Value>,
    pub(super) summaries: Vec<Value>,
    /// What `get_account_summary` answers, by currency. Zeros for any other one.
    pub(super) single: BTreeMap<String, Value>,
}

/// What a call gets instead of its answer.
#[derive(Clone, Copy)]
pub(super) enum Instead {
    Error(i64),
    Silence,
    /// Keep the answer until [`Fake::release`].
    Hold,
    /// The usual answer this many more times, then this error.
    After(u32, i64),
}

pub(super) struct Fake {
    pub(super) clients: Vec<Client>,
    pub(super) instead: BTreeMap<(&'static str, usize), Instead>,
    pub(super) held: Vec<(usize, String)>,
    pub(super) testnet: bool,
    /// The login of each connection.
    pub(super) connections: BTreeMap<usize, usize>,
    /// The number of the key and the method, for every request.
    pub(super) asked: Vec<(usize, String)>,
    pub(super) signatures: Vec<String>,
    /// What each key has subscribed to, the newest time.
    pub(super) channels: BTreeMap<usize, Vec<String>>,
    /// A channel that is not accepted.
    pub(super) refused_channel: Option<&'static str>,
    /// How long a token lives, in seconds.
    pub(super) lifetime: u64,
    nonces: BTreeSet<String>,
}

pub(super) fn exchange_ms() -> u64 {
    // Its clock is 10 s ahead of ours.
    hw_crypto::now_ns() / 1_000_000 + 10_000
}

pub(super) fn position(name: &str, kind: &str, size: f64, uid: u64) -> Value {
    let direction = if size < 0.0 { "sell" } else { "buy" };
    json!({
        "instrument_name": name, "kind": kind, "user_id": uid, "direction": direction,
        "size": size, "size_currency": size, "average_price": 100.0, "mark_price": 110.0,
        "total_profit_loss": 2, "floating_profit_loss": 1, "initial_margin": 3,
        "maintenance_margin": 2, "leverage": 50, "estimated_liquidation_price": null,
    })
}

pub(super) fn coin(currency: &str, balance: i64, model: &str) -> Value {
    let is_cross = model.starts_with("cross");
    let mut row = json!({
        "currency": currency, "balance": balance, "equity": balance,
        "available_withdrawal_funds": balance, "margin_balance": balance,
        "available_funds": balance, "initial_margin": 0, "maintenance_margin": 0,
        "locked_balance": 0, "spot_reserve": 0, "additional_reserve": 0, "margin_model": model,
        "cross_collateral_enabled": is_cross, "portfolio_margining_enabled": false,
    });
    if is_cross {
        for (name, value) in [
            ("total_equity_usd", 126_000),
            ("total_margin_balance_usd", 125_000),
            ("total_initial_margin_usd", 210),
            ("total_maintenance_margin_usd", 120),
        ] {
            row[name] = json!(value);
        }
    }
    row
}

fn client(number: usize, model: &str) -> Client {
    let uid = UIDS[number];
    Client {
        uid,
        max_scope: READ.to_string(),
        scope: SCOPE.to_string(),
        positions: vec![
            position("BTC-PERPETUAL", "future", -5_000.0, uid),
            position("ETH_USDC-PERPETUAL", "future", 3.0, uid),
            position("BTC-26MAR27-60000-C", "option", 0.4, uid),
        ],
        summaries: vec![coin("BTC", 2, model), coin("USDC", 1000, model)],
        single: BTreeMap::new(),
    }
}

/// The public list, as the exchange sends it over HTTP.
pub(super) fn instruments(asked: &Asked) -> Reply {
    assert_eq!(asked.method, "GET");
    assert_eq!(asked.path, "/api/v2/public/get_instruments");
    assert_eq!(asked.query, "currency=any&expired=false");
    let rows: Vec<Value> = [
        ("BTC-PERPETUAL", "future", "reversed", "BTC", "BTC"),
        ("ETH_USDC-PERPETUAL", "future", "linear", "ETH", "USDC"),
        ("SOL-PERPETUAL", "future", "reversed", "SOL", "SOL"),
        ("BTC-26MAR27-60000-C", "option", "reversed", "BTC", "BTC"),
    ]
    .map(|(name, kind, instrument_type, base, settlement)| {
        json!({
            "instrument_name": name, "kind": kind, "instrument_type": instrument_type,
            "base_currency": base, "settlement_currency": settlement, "tick_size": 0.5,
            "min_trade_amount": 0.001,
        })
    })
    .into();
    let body = json!({"jsonrpc": "2.0", "result": rows}).to_string();
    Reply { status: 200, body }
}

/// The invented credentials of a login.
pub(super) fn key_text(number: usize, is_right: bool) -> String {
    let secret = if is_right {
        "HIDDEN-SECRET"
    } else {
        "HIDDEN-WRONG"
    };
    format!("key = \"HIDDEN-KEY-{number}\"\nsecret = \"{secret}-{number}\"\n")
}

impl Fake {
    pub(super) fn new() -> Self {
        Self {
            clients: vec![client(0, "segregated_sm"), client(1, "cross_sm")],
            instead: BTreeMap::new(),
            held: Vec::new(),
            testnet: false,
            connections: BTreeMap::new(),
            asked: Vec::new(),
            signatures: Vec::new(),
            channels: BTreeMap::new(),
            refused_channel: None,
            lifetime: 31_536_000,
            nonces: BTreeSet::new(),
        }
    }

    /// The key whose signature this is.
    fn login(&mut self, params: &Value) -> Option<usize> {
        let text = |name: &str| params[name].as_str().unwrap().to_string();
        assert_eq!(text("grant_type"), "client_signature");
        assert_eq!(text("scope"), SCOPE);
        assert_eq!(text("data"), "");
        let nonce = text("nonce");
        assert!(self.nonces.insert(nonce.clone()), "a nonce was used twice");
        let time = params["timestamp"].as_u64().unwrap();
        assert!(time.abs_diff(exchange_ms()) < 2_000, "the time is wrong");
        self.signatures.push(text("signature"));
        (0..self.clients.len()).find(|number| {
            let folder = Folder::new();
            let source = KeySource::File(folder.write("key.toml", &key_text(*number, true)));
            let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
            let signed = credentials.signer().sign(&format!("{time}\n{nonce}\n"));
            credentials.key().expose() == text("client_id") && signed.to_hex() == text("signature")
        })
    }

    // ASSUMED: the form of the answers without documented examples: locks, the list of accepted
    // channels and the data of the channels.
    fn result(&mut self, connection: usize, method: &str, params: &Value) -> Result<Value, i64> {
        if method == "public/get_time" {
            return Ok(json!(exchange_ms()));
        }
        if method == "public/auth" {
            let number = self.login(params).ok_or(13004_i64)?;
            self.connections.insert(connection, number);
            return Ok(
                json!({"access_token": "HIDDEN-TOKEN", "expires_in": self.lifetime,
                "refresh_token": "HIDDEN-TOKEN", "scope": self.clients[number].scope}),
            );
        }
        if method == "public/set_heartbeat" {
            assert_eq!(params["interval"], 30);
            return Ok(json!("ok"));
        }
        if method == "public/test" {
            return Ok(json!({"version": "1"}));
        }
        let number = *self.connections.get(&connection).expect("not logged in");
        if method == "private/subscribe" {
            return Ok(self.subscribe(number, params));
        }
        Ok(self.private(number, method, params))
    }

    fn subscribe(&mut self, number: usize, params: &Value) -> Value {
        let channels: Vec<String> = serde_json::from_value(params["channels"].clone()).unwrap();
        self.channels.insert(number, channels.clone());
        let refused = self.refused_channel;
        let accepted = channels
            .into_iter()
            .filter(|name| Some(name.as_str()) != refused);
        json!(accepted.collect::<Vec<_>>())
    }

    fn private(&self, number: usize, method: &str, params: &Value) -> Value {
        let client = &self.clients[number];
        match method {
            "private/list_api_keys" => json!([
                {"client_id": "OTHER-KEY", "enabled": true, "max_scope": "trade:read_write"},
                {"client_id": format!("HIDDEN-KEY-{number}"), "enabled": true,
                    "name": "HIDDEN", "max_scope": client.max_scope,
                    "ip_whitelist": ["192.0.2.10"]},
            ]),
            "private/get_account_summaries" if params["extended"] == true => json!({
                "id": client.uid, "type": "subaccount", "email": "HIDDEN@example.org",
                "summaries": client.summaries,
            }),
            "private/get_account_summaries" => json!({"summaries": client.summaries}),
            "private/get_account_summary" => {
                let currency = params["currency"].as_str().unwrap();
                let nothing = coin(currency, 0, "segregated_sm");
                client.single.get(currency).cloned().unwrap_or(nothing)
            }
            "private/get_positions" => {
                assert_eq!(params, &json!({"currency": "any"}));
                json!(client.positions)
            }
            "private/get_user_locks" => json!([{"currency": "BTC", "enabled": false}]),
            other => panic!("the program has asked for {other}"),
        }
    }

    /// A request on a websocket.
    pub(super) fn hear(&mut self, connection: usize, text: &str) -> Vec<String> {
        let request: Value = serde_json::from_str(text).unwrap();
        let method = request["method"].as_str().unwrap().to_string();
        let id = request["id"].as_u64().unwrap();
        let params = &request["params"];
        let result = self.result(connection, &method, params);
        let number = self.connections.get(&connection).copied();
        let number = number.unwrap_or(usize::MAX);
        self.asked.push((number, method.clone()));
        let key = self
            .instead
            .keys()
            .find(|(m, n)| *m == method && *n == number);
        let instead = key.copied().and_then(|key| self.apply(key));
        let result = match instead {
            Some(Instead::Error(code)) => Err(code),
            Some(Instead::Silence) => return Vec::new(),
            Some(Instead::Hold | Instead::After(..)) | None => result,
        };
        let testnet = self.testnet;
        let answer = match result {
            Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result, "testnet": testnet}),
            Err(code) => json!({"jsonrpc": "2.0", "id": id, "testnet": testnet,
                "error": {"code": code, "message": "HIDDEN text"}}),
        };
        // The question of a login, who the account is, is never kept back.
        let is_load = params["extended"] != true;
        if matches!(instead, Some(Instead::Hold)) && is_load {
            self.held.push((connection, answer.to_string()));
            return Vec::new();
        }
        vec![answer.to_string()]
    }

    fn apply(&mut self, key: (&'static str, usize)) -> Option<Instead> {
        let instead = self.instead.get_mut(&key)?;
        match instead {
            Instead::After(0, code) => Some(Instead::Error(*code)),
            Instead::After(left, _) => {
                *left -= 1;
                None
            }
            other => Some(*other),
        }
    }
}
