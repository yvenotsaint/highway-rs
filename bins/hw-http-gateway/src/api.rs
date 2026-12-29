//! The HTTP routes.

use std::collections::BTreeSet;

use hw_types::keys::{key_def, lookup_key};
use hw_types::{is_private_path, KeyId};
use serde_json::{json, Value};

use crate::cache::{InstEntry, SharedCache};
use crate::contrib;
use crate::format::scale_value;
use crate::http::{Request, Response};
use crate::query::{parse_query, wildcard_match};

const EXPLORER_HTML: &str = include_str!("explorer.html");

pub(crate) struct Api {
    cache: SharedCache,
    contrib_addr: String,
    /// Empty if requests need no token.
    api_token: String,
    /// The web page that may use the gateway from another address, or `*`.
    allow_origin: Option<String>,
}

impl Api {
    pub(crate) fn new(
        contrib_addr: String,
        api_token: String,
        allow_origin: Option<String>,
    ) -> Self {
        Self {
            cache: SharedCache::default(),
            contrib_addr,
            api_token,
            allow_origin,
        }
    }

    pub(crate) fn allow_origin(&self) -> Option<&str> {
        self.allow_origin.as_deref()
    }

    pub(crate) fn cache(&self) -> &SharedCache {
        &self.cache
    }

    pub(crate) fn handle(&self, request: &Request) -> Response {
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
            };
        }
        if path != "/health" && path != "/" && !self.is_authorized(request, query) {
            return Response::error("401 Unauthorized", "unauthorized");
        }
        match (method, path) {
            ("GET", "/") => Response {
                status: "200 OK",
                content_type: "text/html; charset=utf-8",
                body: EXPLORER_HTML.to_string(),
            },
            ("GET", "/health") => self.health(),
            ("GET", "/v1/keys") => keys(),
            ("GET", "/v1/catalog") => self.catalog(query),
            ("GET", "/v1/lvc") => self.lvc(query),
            ("POST", "/v1/contrib") => {
                contrib::forward(&self.contrib_addr, &request.body, &self.cache)
            }
            _ => Response::error("404 Not Found", "not found"),
        }
    }

    /// Whether the request comes from no web page, from the built-in one or from an allowed
    /// one. A browser sends some requests of any page that is open, values to contribute too.
    fn is_origin_allowed(&self, request: &Request) -> bool {
        let allowed = self.allow_origin();
        request.header("origin").all(|origin| {
            let host = origin.split_once("://").map_or("", |(_, host)| host);
            allowed.is_some_and(|allowed| allowed == "*" || allowed == origin)
                || request.header("host").any(|own| own == host)
        })
    }

    /// Whether the request carries the token, as the last word of an `Authorization` header
    /// or as the query parameter `token`.
    fn is_authorized(&self, request: &Request, query: &str) -> bool {
        self.api_token.is_empty()
            || request
                .header("authorization")
                .any(|value| is_credential(value, &self.api_token))
            || parse_query(query).get("token") == Some(&self.api_token)
    }

    fn health(&self) -> Response {
        let cache = self.cache.read();
        let body = json!({
            "status": if cache.connected { "ok" } else { "reconnecting" },
            "connected": cache.connected,
            "instruments": cache.path_count(),
        });
        Response::json("200 OK", body.to_string())
    }

    fn catalog(&self, query: &str) -> Response {
        let query = parse_query(query);
        let pattern = query.get("pattern").map_or("*", String::as_str);
        let cache = self.cache.read();
        let mut sources = BTreeSet::new();
        let mut instruments = Vec::new();
        for (path, entry) in cache.iter().filter(|(p, _)| wildcard_match(pattern, p)) {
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

    fn lvc(&self, query: &str) -> Response {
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
        let Some(entry) = cache.get(&path) else {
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
