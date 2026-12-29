//! The listener of `--admin-bind`: the page and API that change the access file. Only the token
//! of an admin, in `Authorization: Bearer`, is let in.

use std::net::{IpAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

use anyhow::{Context, Result};
use hw_access::{
    new_token, sha256_hex, AccessFile, AccessPolicy, Edit, Revision, Store, StoreError, TokenHash,
};
use hw_types::InstrumentPath;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::access::SharedPolicy;
use crate::api::Api;
use crate::http::{Request, Response};
use crate::query::parse_query;
use crate::server::{self, Service};
use crate::topics;

/// The page. Its script and style run only with the nonce of the response.
const PAGE: &str = include_str!("admin.html");
const NONCE_MARK: &str = "__NONCE__";

/// What every response carries. A response without a policy of its own may load nothing.
const HEADERS: &str = "Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\
                       X-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\n";
const CSP: &str = "Content-Security-Policy:";

/// Which `Host` headers are served.
#[derive(Clone, Copy)]
enum HostRule {
    /// On a loopback address: `localhost` and loopback addresses only, so that no other name
    /// that resolves to this computer reaches the page.
    Loopback,
    /// The names of this computer are not known.
    Any,
}

struct Routes {
    api: Arc<Api>,
    shared: Arc<SharedPolicy>,
    store: Store,
    hosts: HostRule,
}

/// A bound admin listener that does not serve yet.
pub(crate) struct Admin {
    listener: TcpListener,
    routes: Routes,
}

impl Admin {
    pub(crate) fn bind(
        address: &str,
        access_file: PathBuf,
        shared: Arc<SharedPolicy>,
        api: Arc<Api>,
    ) -> Result<Self> {
        let listener =
            TcpListener::bind(address).with_context(|| format!("bind admin {address}"))?;
        let is_loopback = listener.local_addr()?.ip().is_loopback();
        let hosts = if is_loopback {
            HostRule::Loopback
        } else {
            HostRule::Any
        };
        let routes = Routes {
            api,
            shared,
            store: Store::new(access_file),
            hosts,
        };
        Ok(Self { listener, routes })
    }

    /// Serve on a thread of its own, for as long as the program runs.
    pub(crate) fn start(self) -> Result<()> {
        let Self { listener, routes } = self;
        let address = listener.local_addr().context("admin address")?;
        if !address.ip().is_loopback() {
            eprintln!("[hw-http-gateway] WARNING: the admin listener is open to the network and does not encrypt");
        }
        eprintln!("[hw-http-gateway] admin page on http://{address}");
        let routes = Arc::new(routes);
        thread::Builder::new()
            .name("admin".to_string())
            .spawn(move || server::run(&listener, &routes))
            .context("thread of the admin listener")?;
        Ok(())
    }
}

/// The body of `POST /v1/access`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditRequest {
    revision: String,
    edit: Edit,
}

/// The body of `POST /v1/access/token`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenRequest {
    revision: String,
    user: String,
    keep_old: bool,
}

/// A response, or the one that refuses the request.
type Answer = Result<Response, Response>;

impl Service for Routes {
    fn answer(&self, request: &Request) -> Response {
        let first_line = request.head.lines().next().unwrap_or("");
        let mut parts = first_line.split_whitespace();
        let method = parts.next().unwrap_or("");
        let target = parts.next().unwrap_or("/");
        let (path, query) = target.split_once('?').unwrap_or((target, ""));

        if !self.is_host_served(request) || !is_same_origin(request) {
            return Response::error("403 Forbidden", "not allowed from this web page");
        }
        if (method, path) == ("GET", "/") {
            return page();
        }
        // Whether a route exists is told only to admins.
        let Some(token) = self.admin_token(request) else {
            return unauthorized();
        };
        let answer = match (method, path) {
            ("GET", "/v1/access") => self.access(),
            ("POST", "/v1/access") => self.change(&token, &request.body),
            ("POST", "/v1/access/token") => self.issue_token(&token, &request.body),
            ("GET", "/v1/topics") => self.topics(query),
            ("GET", "/v1/explain") => self.explain(query),
            _ => Err(Response::error("404 Not Found", "not found")),
        };
        answer.unwrap_or_else(|refusal| refusal)
    }

    fn finish(&self, mut response: Response) -> Response {
        if !response.headers.contains(CSP) {
            response.headers.push_str(CSP);
            response
                .headers
                .push_str(" default-src 'none'; frame-ancestors 'none'\r\n");
        }
        response.headers.push_str(HEADERS);
        response
    }
}

impl Routes {
    fn is_host_served(&self, request: &Request) -> bool {
        match self.hosts {
            HostRule::Any => true,
            HostRule::Loopback => {
                let mut hosts = request.header("host").peekable();
                hosts.peek().is_some() && hosts.all(is_loopback_name)
            }
        }
    }

    /// The hash of the admin token of the request, by the rules of this moment.
    fn admin_token(&self, request: &Request) -> Option<TokenHash> {
        let policy = self.shared.current();
        request
            .header("authorization")
            .filter_map(bearer)
            .map(TokenHash::of)
            .find(|hash| policy.admin(hash).is_some())
    }

    /// The file and its revision; a file that cannot be used is a fault of the server.
    fn file(&self) -> Result<(AccessFile, Revision), Response> {
        self.store
            .read()
            .map_err(|error| Response::error("500 Internal Server Error", &error.to_string()))
    }

    fn access(&self) -> Answer {
        let (file, revision) = self.file()?;
        Ok(ok(&summary(&file, &revision)))
    }

    fn change(&self, token: &TokenHash, body: &str) -> Answer {
        let EditRequest { revision, edit } = parse_body(body)?;
        if is_for_command_line(&edit) {
            let message = "admins and token hashes are changed with hw-access-admin only";
            return Err(Response::error("403 Forbidden", message));
        }
        let written = self.commit(token, revision, &edit)?;
        Ok(ok(&json!({ "revision": written.to_string() })))
    }

    /// The token is in this response and nowhere else.
    fn issue_token(&self, token: &TokenHash, body: &str) -> Answer {
        let request: TokenRequest = parse_body(body)?;
        let issued = new_token().map_err(|error| edit_failure(&error))?;
        let edit = Edit::SetTokens {
            user: request.user,
            token_sha256: vec![sha256_hex(issued.as_bytes())],
            keep_old: request.keep_old,
        };
        let written = self.commit(token, request.revision, &edit)?;
        Ok(ok(
            &json!({ "revision": written.to_string(), "token": issued }),
        ))
    }

    /// Apply one edit for the admin with `token`, and use the new rules at once.
    fn commit(
        &self,
        token: &TokenHash,
        revision: String,
        edit: &Edit,
    ) -> Result<Revision, Response> {
        let expected = Revision::from(revision);
        let (file, current) = self.file()?;
        if current != expected {
            return Err(edit_failure(&StoreError::Conflict));
        }
        // The rules of this moment can lag behind the file, which may have dropped the admin.
        // The edit below is refused if the file changes after this look at it.
        let actor = AccessPolicy::from_file(&file)
            .ok()
            .and_then(|policy| policy.admin(token).map(|name| format!("admin:{name}")))
            .ok_or_else(unauthorized)?;
        let written = self
            .store
            .edit(&actor, Some(&expected), edit)
            .map_err(|error| edit_failure(&error))?;
        self.shared.apply_written(&written);
        Ok(written)
    }

    fn topics(&self, query: &str) -> Answer {
        let query = parse_query(query);
        let who = query
            .get("who")
            .and_then(|who| topics::parse_who(who))
            .ok_or_else(|| {
                let message = "who must be user:NAME, group:NAME or anonymous";
                Response::error("400 Bad Request", message)
            })?;
        let under = query.get("under").map_or("", String::as_str);
        let under = under.to_ascii_uppercase();
        if !under.is_empty() && !under.ends_with('.') {
            let message = "under must be empty or end in a dot";
            return Err(Response::error("400 Bad Request", message));
        }
        let (file, _) = self.file()?;
        // Copied, so that the lock is not held while the rules are applied.
        let paths: Vec<String> = (self.api.cache().read().iter())
            .map(|(path, _)| path.to_string())
            .collect();
        let level = topics::level(&file, &who, &paths, &under)
            .map_err(|error| Response::error("404 Not Found", &error.to_string()))?;
        Ok(ok(&Value::Array(level)))
    }

    fn explain(&self, query: &str) -> Answer {
        let query = parse_query(query);
        let (Some(user), Some(path)) = (query.get("user"), query.get("path")) else {
            return Err(Response::error("400 Bad Request", "missing user or path"));
        };
        let path = InstrumentPath::parse(path)
            .map_err(|_| Response::error("400 Bad Request", "invalid path"))?;
        let (file, _) = self.file()?;
        let identity = AccessPolicy::from_file(&file)
            .ok()
            .and_then(|policy| policy.user(user))
            .ok_or_else(|| Response::error("404 Not Found", "there is no such user"))?;
        let decision = identity.view.explain(path.as_str());
        Ok(ok(&json!({
            "shown": decision.is_shown,
            "reason": topics::describe(&decision),
        })))
    }
}

fn ok(body: &Value) -> Response {
    Response::json("200 OK", body.to_string())
}

/// The same bytes for every request without the token of an admin.
fn unauthorized() -> Response {
    Response::error("401 Unauthorized", "unauthorized")
}

fn page() -> Response {
    let Ok(nonce) = new_token() else {
        return Response::error("500 Internal Server Error", "no random bytes");
    };
    let policy = format!(
        "{CSP} default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; \
         connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'\r\n"
    );
    Response {
        status: "200 OK",
        content_type: "text/html; charset=utf-8",
        body: PAGE.replace(NONCE_MARK, &nonce),
        headers: policy,
    }
}

/// Whether the request comes from no web page or from the page of this listener.
/// `--allow-origin` does not count here.
fn is_same_origin(request: &Request) -> bool {
    request.header("origin").all(|origin| {
        origin.split_once("://").is_some_and(|(_, host)| {
            !host.is_empty() && request.header("host").any(|own| own == host)
        })
    })
}

/// Whether a `Host` header, with or without a port, names this computer itself.
fn is_loopback_name(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map_or("", |(address, _)| address),
        None => host.split_once(':').map_or(host, |(name, _)| name),
    };
    name.eq_ignore_ascii_case("localhost")
        || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The token of `Bearer TOKEN`.
fn bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once([' ', '\t'])?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

fn parse_body<T: DeserializeOwned>(body: &str) -> Result<T, Response> {
    serde_json::from_str(body)
        .map_err(|error| Response::error("400 Bad Request", &error.to_string()))
}

/// Whether the edit is one that a stolen admin token must not make.
fn is_for_command_line(edit: &Edit) -> bool {
    match edit {
        Edit::AddAdmin { .. } | Edit::RemoveAdmin { .. } | Edit::SetTokens { .. } => true,
        Edit::AddGroup { .. }
        | Edit::RemoveGroup { .. }
        | Edit::AddUser { .. }
        | Edit::RemoveUser { .. }
        | Edit::SetMember { .. }
        | Edit::SetTopic { .. }
        | Edit::SetDisabled { .. }
        | Edit::SetContribute { .. }
        | Edit::SetDefault { .. }
        | Edit::SetAnonymous { .. } => false,
    }
}

/// Why an edit was not made. The file is as before.
fn edit_failure(error: &StoreError) -> Response {
    let status = match error {
        StoreError::Busy { .. } | StoreError::Conflict => "409 Conflict",
        StoreError::Edit(_) | StoreError::Faulty(_) => "400 Bad Request",
        StoreError::Io { .. }
        | StoreError::Encode
        | StoreError::Ownership { .. }
        | StoreError::NoRandom
        | StoreError::LeftBehind { .. }
        | StoreError::NotRecorded { .. } => {
            eprintln!("[hw-http-gateway] the access file was not changed: {error}");
            "500 Internal Server Error"
        }
    };
    Response::error(status, &error.to_string())
}

/// The file without token hashes: only how many there are.
fn summary(file: &AccessFile, revision: &Revision) -> Value {
    let anonymous = file
        .anonymous
        .as_ref()
        .map(|rules| json!({ "show": rules.show, "hide": rules.hide }));
    let groups: Vec<Value> = file
        .groups
        .iter()
        .map(|group| json!({ "name": group.name, "show": group.show, "hide": group.hide }))
        .collect();
    let users: Vec<Value> = file
        .users
        .iter()
        .map(|user| {
            json!({
                "name": user.name,
                "tokens": user.token_sha256.len(),
                "groups": user.groups,
                "show": user.show,
                "hide": user.hide,
                "contribute": user.contribute,
                "disabled": user.disabled,
            })
        })
        .collect();
    let admins: Vec<&str> = file.admins.iter().map(|one| one.name.as_str()).collect();
    json!({
        "revision": revision.to_string(),
        "default": file.default,
        "anonymous": anonymous,
        "groups": groups,
        "users": users,
        "admins": admins,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serves_only_names_of_this_computer_on_loopback() {
        for (host, is_served) in [
            ("localhost", true),
            ("LocalHost:7491", true),
            ("127.0.0.1:7491", true),
            ("[::1]:7491", true),
            ("[::1]", true),
            ("evil.example:7491", false),
            ("localhost.evil.example", false),
            ("127.0.0.1.evil.example", false),
            ("192.0.2.1", false),
            ("", false),
            ("[", false),
        ] {
            assert_eq!(is_loopback_name(host), is_served, "{host}");
        }
    }
}
