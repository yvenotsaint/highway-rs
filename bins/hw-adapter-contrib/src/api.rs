//! The endpoints.

use std::collections::BTreeMap;

use hw_contrib::{ContribError, ContribPublisher, ContribStore};
use hw_types::keys::{
    key_def, lookup_key, ValueType, KEY_ASK_IV, KEY_BID_IV, KEY_DECIMALS, KEY_DELTA,
    KEY_FUNDING_RATE, KEY_GAMMA, KEY_MARK_IV, KEY_THETA, KEY_VEGA,
};
use hw_types::num::f64_from_i64;
use hw_types::{InstrumentClass, KeyId};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::http::{Request, Response};

/// Decimal places of a price whose record does not say.
const DEFAULT_DECIMALS: u8 = 2;

const BAD_REQUEST: &str = "400 Bad Request";
const NOT_FOUND: &str = "404 Not Found";
const SERVER_ERROR: &str = "500 Internal Server Error";

#[derive(Deserialize)]
struct ContribRequest {
    path: String,
    #[serde(default = "default_author")]
    updated_by: String,
    values: BTreeMap<String, i64>,
}

fn default_author() -> String {
    "api".into()
}

pub(crate) fn handle<S: ContribStore>(
    request: &Request,
    publisher: &mut ContribPublisher<S>,
) -> Response {
    let mut words = request
        .head
        .lines()
        .next()
        .unwrap_or_default()
        .split_whitespace();
    let method = words.next().unwrap_or_default();
    let target = words.next().unwrap_or_default();

    match (method, target) {
        ("GET", "/health") => Response::ok(json!({ "status": "ok" }).to_string()),
        ("GET", "/v1/contrib") => stored(publisher.store().list_all(), SERVER_ERROR),
        ("POST", "/v1/contrib") => contribute(&request.body, publisher),
        ("GET", other) => match other.strip_prefix("/v1/lvc?") {
            Some(query) => latest_value(query, publisher.store()),
            None => Response::error(NOT_FOUND, "not found"),
        },
        _ => Response::error(NOT_FOUND, "not found"),
    }
}

fn stored<T: Serialize>(result: Result<T, ContribError>, failure: &'static str) -> Response {
    match result {
        Ok(value) => Response::ok(serde_json::to_string(&value).unwrap_or_default()),
        Err(e) => Response::error(failure, &e.to_string()),
    }
}

fn latest_value<S: ContribStore>(query: &str, store: &S) -> Response {
    let mut path = "";
    let mut key = "VALUE";
    for (name, value) in query.split('&').filter_map(|pair| pair.split_once('=')) {
        match name {
            "path" => path = value,
            "key" => key = value,
            _ => {}
        }
    }
    let Some(id) = lookup_key(key) else {
        return unknown_key(key);
    };
    let record = match store.get_latest(path) {
        Ok(Some(record)) => record,
        Ok(None) => return Response::error(NOT_FOUND, "path not found"),
        Err(e) => return Response::error(SERVER_ERROR, &e.to_string()),
    };
    let Some(&(_, raw)) = record.pairs.iter().find(|(k, _)| *k == id) else {
        return Response::error(NOT_FOUND, "key not present");
    };
    let body = json!({
        "path": record.path,
        "key": key,
        "value": scaled(id, raw, decimals(&record.pairs)),
        "as_of_ns": record.as_of_ns,
        "updated_by": record.updated_by,
        "stale": false,
    });
    Response::ok(body.to_string())
}

fn decimals(pairs: &[(KeyId, i64)]) -> u8 {
    pairs
        .iter()
        .find(|(key, _)| *key == KEY_DECIMALS)
        .and_then(|&(_, raw)| u8::try_from(raw).ok())
        .unwrap_or(DEFAULT_DECIMALS)
}

/// The number that `raw` stands for, scaled as in `hw-http-gateway`. Times stay in
/// nanoseconds.
fn scaled(key: KeyId, raw: i64, decimals: u8) -> Value {
    let value = f64_from_i64(raw);
    match key {
        KEY_FUNDING_RATE | KEY_DELTA | KEY_GAMMA | KEY_VEGA | KEY_THETA | KEY_MARK_IV
        | KEY_BID_IV | KEY_ASK_IV => json!(value / 1e8),
        _ => match key_def(key).map(|def| def.value_type) {
            Some(ValueType::Px) => json!(value / 10_f64.powi(i32::from(decimals))),
            Some(ValueType::Amt) => json!(value / 100.0),
            Some(ValueType::Rate) => json!(value / 1e4),
            _ => json!(raw),
        },
    }
}

fn contribute<S: ContribStore>(body: &str, publisher: &mut ContribPublisher<S>) -> Response {
    let request: ContribRequest = match serde_json::from_str(body) {
        Ok(request) => request,
        Err(e) => return Response::error(BAD_REQUEST, &e.to_string()),
    };
    let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(request.values.len());
    for (key, value) in request.values {
        let Some(id) = lookup_key(&key) else {
            return unknown_key(&key);
        };
        pairs.push((id, value));
    }
    let record = publisher.contribute(
        &request.path,
        InstrumentClass::Curve,
        request.updated_by,
        pairs,
    );
    stored(record, BAD_REQUEST)
}

fn unknown_key(key: &str) -> Response {
    Response::error(BAD_REQUEST, &format!("unknown key {key}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_contrib::FileContribStore;
    use hw_ring::{ShmSpscConsumer, ShmSpscProducer};
    use hw_types::SourceId;
    use serde_json::Value;

    /// Answers to `requests` (first line, body) by one adapter with an empty store.
    fn answers(name: &str, requests: &[(&str, &str)]) -> Vec<(&'static str, Value)> {
        let dir =
            std::env::temp_dir().join(format!("hw-contrib-api-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ring = dir.join("ring");
        let _hub = ShmSpscConsumer::create(&ring, 64, SourceId::Contrib as u16).unwrap();
        let store = FileContribStore::open(dir.join("store.json")).unwrap();
        let mut publisher = ContribPublisher::new(store, ShmSpscProducer::open(&ring).unwrap());
        let answers = requests
            .iter()
            .map(|(line, body)| {
                let request = Request {
                    head: format!("{line} HTTP/1.1\r\n\r\n"),
                    body: (*body).to_owned(),
                };
                let response = handle(&request, &mut publisher);
                (
                    response.status,
                    serde_json::from_str(&response.body).unwrap(),
                )
            })
            .collect();
        std::fs::remove_dir_all(&dir).unwrap();
        answers
    }

    #[test]
    fn a_contributed_value_can_be_read_back() {
        let got = answers(
            "read",
            &[
                (
                    "POST /v1/contrib",
                    r#"{"path":"acme.curve.x","values":{"value":137500}}"#,
                ),
                ("GET /v1/contrib", ""),
                ("GET /v1/lvc?path=ACME.CURVE.X", ""),
                ("GET /v1/lvc?key=BID&path=ACME.CURVE.X", ""),
                ("GET /health", ""),
            ],
        );
        assert_eq!(got[0].0, "200 OK");
        assert_eq!(got[0].1["updated_by"], "api");
        assert_eq!(got[1].1[0], got[0].1);
        assert_eq!(got[2].1["value"], 13.75);
        assert_eq!(got[3], (NOT_FOUND, json!({"error": "key not present"})));
        assert_eq!(got[4], ("200 OK", json!({"status": "ok"})));
    }

    #[test]
    fn values_are_scaled_by_their_type() {
        let post = |values: &str| format!(r#"{{"path":"ACME.CURVE.X","values":{values}}}"#);
        let four = post(
            r#"{"DECIMALS":4,"BID":-912345,"QTY":7,"VALTODAY":1250,"YIELD":137500,"DELTA":50000000,"UPDATETIME":1767225600000000001}"#,
        );
        let default = post(r#"{"BID":9950}"#);
        let odd = post(r#"{"BID":9950,"DECIMALS":-1}"#);
        let got = answers(
            "scale",
            &[
                ("POST /v1/contrib", &four),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=BID", ""),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=QTY", ""),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=VALTODAY", ""),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=YIELD", ""),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=DELTA", ""),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=UPDATETIME", ""),
                ("POST /v1/contrib", &default),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=BID", ""),
                ("POST /v1/contrib", &odd),
                ("GET /v1/lvc?path=ACME.CURVE.X&key=BID", ""),
            ],
        );
        let value = |i: usize| got[i].1["value"].clone();
        assert_eq!(value(1), json!(-91.2345));
        assert_eq!(value(2), json!(7));
        assert_eq!(value(3), json!(12.5));
        assert_eq!(value(4), json!(13.75));
        assert_eq!(value(5), json!(0.5));
        assert_eq!(value(6), json!(1_767_225_600_000_000_001_i64));
        assert_eq!(value(8), json!(99.5));
        assert_eq!(value(10), json!(99.5));
    }

    #[test]
    fn a_private_path_is_refused() {
        let post = |path: &str| format!(r#"{{"path":"{path}","values":{{"VALUE":1}}}}"#);
        let (upper, lower) = (
            post("PRIV.OWNER1.ACC01.CASH_USD"),
            post("priv.owner1.acc01.cash_usd"),
        );
        let got = answers(
            "private",
            &[
                ("POST /v1/contrib", &upper),
                ("POST /v1/contrib", &lower),
                ("GET /v1/contrib", ""),
            ],
        );
        let error =
            "PRIV.OWNER1.ACC01.CASH_USD is private account data, which cannot be contributed";
        assert_eq!(got[0], (BAD_REQUEST, json!({ "error": error })));
        assert_eq!(got[1], got[0]);
        assert_eq!(got[2], ("200 OK", json!([])));
    }

    #[test]
    fn refusals_are_valid_json() {
        let got = answers(
            "refuse",
            &[
                (
                    "POST /v1/contrib",
                    r#"{"path":"A.B.C","values":{"VALUE":"x"}}"#,
                ),
                (
                    "POST /v1/contrib",
                    r#"{"path":"A.B.C","values":{"no\"key":1}}"#,
                ),
                ("POST /v1/contrib", r#"{"path":"A","values":{"VALUE":1}}"#),
                ("POST /v1/contrib", ""),
                ("GET /v1/lvc?key=NOPE", ""),
                ("GET /v1/lvc?path=NONE", ""),
                ("GET /v1/lvc", ""),
                ("DELETE /v1/contrib", ""),
                ("", ""),
            ],
        );
        let statuses: Vec<_> = got.iter().map(|(status, _)| &status[..3]).collect();
        assert_eq!(
            statuses,
            ["400", "400", "400", "400", "400", "404", "404", "404", "404"]
        );
        assert_eq!(got[1].1["error"], "unknown key no\"key");
        assert!(got.iter().all(|(_, body)| body["error"].is_string()));
    }
}
