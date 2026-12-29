//! The HTTP routes.

use std::collections::BTreeSet;

use hw_types::keys::{key_def, lookup_key};
use hw_types::{is_private_path, KeyId};
use serde_json::{json, Value};

use crate::access::{identify, Caller, Gate};
use crate::cache::{InstEntry, SharedCache};
use crate::contrib;
use crate::format::scale_value;
use crate::http::{Request, Response};
use crate::query::{parse_query, wildcard_match};
use crate::server::Service;

const EXPLORER_HTML: &str = include_str!("explorer.html");

pub(crate) struct Api {
    cache: SharedCache,
    contrib_addr: String,
    gate: Gate,
    /// The web page that may use the gateway from another address, or `*`.
    allow_origin: Option<String>,
}

impl Api {
    pub(crate) fn new(contrib_addr: String, gate: Gate, allow_origin: Option<String>) -> Self {
        Self {
            cache: SharedCache::default(),
            contrib_addr,
            gate,
            allow_origin,
        }
    }

    pub(crate) fn cache(&self) -> &SharedCache {
        &self.cache
    }

    fn handle(&self, request: &Request) -> Response {
        let first_line = request.head.lines().next().unwrap_or("");
        let mut parts = first_line.split_whitespace();
        let method = parts.next().unwrap_or("");
        let target = parts.next().unwrap_or("/");
        let (path, query) = target.split_once('?').unwrap_or((target, ""));

        if !self.is_origin_allowed(request) {
            return Response::error("403 Forbidden", "not allowed from this web page");
        }
        if method == "OPTIONS" {
            return Response {
                status: "204 No Content",
                content_type: "text/plain",
                body: String::new(),
                headers: String::new(),
            };
        }
        match (method, path) {
            ("GET", "/") => Response {
                status: "200 OK",
                content_type: "text/html; charset=utf-8",
                body: EXPLORER_HTML.to_string(),
                headers: String::new(),
            },
            ("GET", "/health") => self.health(),
            // Whether a route exists is told only to those who are let in.
            _ => match self.caller(request, query) {
                Some(caller) => self.route(method, path, query, &request.body, &caller),
                None => Response::error("401 Unauthorized", "unauthorized"),
            },
        }
    }

    /// The routes that need a login.
    fn route(
        &self,
        method: &str,
        path: &str,
        query: &str,
        body: &str,
        caller: &Caller,
    ) -> Response {
        match (method, path) {
            ("GET", "/v1/keys") => keys(),
            ("GET", "/v1/catalog") => self.catalog(query, caller),
            ("GET", "/v1/lvc") => self.lvc(query, caller),
            ("POST", "/v1/contrib") => self.contribute(body, caller),
            _ => Response::error("404 Not Found", "not found"),
        }
    }

    fn contribute(&self, body: &str, caller: &Caller) -> Response {
        if let Caller::User(identity) = caller {
            if let Some(refusal) = contrib::refusal(identity, body) {
                return refusal;
            }
        }
        contrib::forward(&self.contrib_addr, body, &self.cache)
    }

    /// Whether the request comes from no web page, from the built-in one or from an allowed
    /// one. A browser sends some requests of any page that is open, values to contribute too.
    fn is_origin_allowed(&self, request: &Request) -> bool {
        let allowed = self.allow_origin.as_deref();
        request.header("origin").all(|origin| {
            let host = origin.split_once("://").map_or("", |(_, host)| host);
            allowed.is_some_and(|allowed| allowed == "*" || allowed == origin)
                || request.header("host").any(|own| own == host)
        })
    }

    /// Who sends the request, by the last word of an `Authorization` header or the query
    /// parameter `token`; `None` if they are not let in.
    fn caller(&self, request: &Request, query: &str) -> Option<Caller> {
        let query = parse_query(query);
        let in_query = query.get("token");
        match &self.gate {
            Gate::Token(api_token) => {
                let is_authorized = api_token.is_empty()
                    || request
                        .header("authorization")
                        .any(|value| is_credential(value, api_token))
                    || in_query == Some(api_token);
                is_authorized.then_some(Caller::All)
            }
            Gate::Rules(shared) => {
                let tokens = request
                    .header("authorization")
                    .filter_map(|value| value.rsplit([' ', '\t']).next())
                    .chain(in_query.map(String::as_str));
                identify(&shared.current(), tokens).map(Caller::User)
            }
        }
    }

    fn health(&self) -> Response {
        let cache = self.cache.read();
        let mut body = json!({
            "status": if cache.connected { "ok" } else { "reconnecting" },
            "connected": cache.connected,
        });
        // With users of their own, the number would count paths that are hidden from some.
        if let (Gate::Token(_), Some(fields)) = (&self.gate, body.as_object_mut()) {
            fields.insert("instruments".to_string(), cache.path_count().into());
        }
        Response::json("200 OK", body.to_string())
    }

    fn catalog(&self, query: &str, caller: &Caller) -> Response {
        let query = parse_query(query);
        let pattern = query.get("pattern").map_or("*", String::as_str);
        let cache = self.cache.read();
        let mut sources = BTreeSet::new();
        let mut instruments = Vec::new();
        let wanted = cache
            .iter()
            .filter(|(p, _)| caller.shows(p) && wildcard_match(pattern, p));
        for (path, entry) in wanted {
            let mut segments = path.splitn(3, '.');
            let mut segment = || segments.next().unwrap_or("");
            let (venue, board, symbol) = (segment(), segment(), segment());
            sources.insert(format!("{venue}.{board}"));
            instruments.push(json!({
                "path": path,
                "venue": venue,
                "board": board,
                "symbol": symbol,
                "decimals": entry.decimals(),
                "seq": entry.seq,
                "stale": entry.is_stale(),
                "as_of": entry.as_of(),
                "fields": entry.fields(|_| true),
            }));
        }
        let body = json!({
            "connected": cache.connected,
            "sources": sources,
            "count": instruments.len(),
            "instruments": instruments,
        });
        Response::json("200 OK", body.to_string())
    }

    fn lvc(&self, query: &str, caller: &Caller) -> Response {
        let query = parse_query(query);
        let Some(path) = query.get("path") else {
            return Response::error("400 Bad Request", "missing path query param");
        };
        let path = path.trim().to_ascii_uppercase();
        if is_private_path(&path) {
            // The same whether the path exists or not.
            return Response::error("404 Not Found", "private data is not served over HTTP");
        }
        let cache = self.cache.read();
        // A hidden path is answered like one that does not exist.
        let Some(entry) = cache.get(&path).filter(|_| caller.shows(&path)) else {
            return Response::error("404 Not Found", &format!("path not found: {path}"));
        };
        if let Some(key) = query.get("key") {
            return single_value(&path, entry, key);
        }
        let filter: Option<BTreeSet<KeyId>> = query.get("keys").map(|keys| {
            keys.split(',')
                .filter_map(|k| lookup_key(k.trim()))
                .collect()
        });
        let body = json!({
            "path": path,
            "decimals": entry.decimals(),
            "as_of": entry.as_of(),
            "stale": entry.is_stale(),
            "fields": entry.fields(|key| filter.as_ref().is_none_or(|f| f.contains(&key))),
        });
        Response::json("200 OK", body.to_string())
    }
}

impl Service for Api {
    fn answer(&self, request: &Request) -> Response {
        self.handle(request)
    }

    fn allow_origin(&self) -> Option<&str> {
        self.allow_origin.as_deref()
    }
}

/// Whether `token` is all of `value` after an optional scheme such as `Bearer`.
fn is_credential(value: &str, token: &str) -> bool {
    value
        .strip_suffix(token)
        .is_some_and(|scheme| scheme.is_empty() || scheme.ends_with([' ', '\t']))
}

fn single_value(path: &str, entry: &InstEntry, key: &str) -> Response {
    let Some(id) = lookup_key(key) else {
        return Response::error("400 Bad Request", &format!("unknown key: {key}"));
    };
    let Some(&raw) = entry.values.get(&id) else {
        let message = format!("key {key} not populated for {path}");
        return Response::error("404 Not Found", &message);
    };
    let body = json!({
        "path": path,
        "key": key.to_ascii_uppercase(),
        "value": scale_value(id, raw, entry.decimals()),
        "raw": raw,
        "decimals": entry.decimals(),
        "as_of": entry.as_of(),
        "stale": entry.is_stale(),
    });
    Response::json("200 OK", body.to_string())
}

fn keys() -> Response {
    let list: Vec<Value> = (0..128)
        .filter_map(key_def)
        .map(|def| {
            json!({
                "id": def.id,
                "name": def.name,
                "aliases": def.aliases,
                "class": format!("{:?}", def.class),
                "value_type": format!("{:?}", def.value_type),
            })
        })
        .collect();
    Response::json("200 OK", json!({ "keys": list }).to_string())
}
