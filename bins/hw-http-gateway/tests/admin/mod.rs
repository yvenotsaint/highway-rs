//! `--admin-bind`: the page and API that change the access file.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::Command;
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::Duration;

use hw_access::sha256_hex;
use serde_json::{json, Value};

use super::access::{hub, listed, raw, request, rules, wait_until, AccessFile, HIDDEN, PATHS};
use super::{Gateway, WAIT};

const OPS: &str = "ops-token";
const UNAUTHORIZED: &str = r#"{"error":"unauthorized"}"#;

/// The rules of the other tests, with two admins.
fn with_admins(anonymous: bool) -> String {
    let mut text = rules(anonymous);
    for name in ["ops", "second"] {
        let hash = sha256_hex(format!("{name}-token").as_bytes());
        text.push_str(&format!(
            "[[admin]]\nname = \"{name}\"\ntoken_sha256 = [\"{hash}\"]\n"
        ));
    }
    text
}

struct Panel {
    gateway: Gateway,
    admin: SocketAddr,
    log: Receiver<String>,
    file: AccessFile,
}

impl Panel {
    fn start(anonymous: bool) -> Self {
        let file = AccessFile::new(&with_admins(anonymous));
        let args = [
            "--access-file",
            file.path(),
            "--admin-bind",
            "127.0.0.1:0",
            "--allow-origin",
            "*",
        ];
        let (gateway, log) = Gateway::spawn(hub(&PATHS), &args, String::new());
        let line = log.recv_timeout(WAIT).expect("admin address");
        // CANCEL-SAFE: a timeout fails the test.
        let admin = line
            .split_once("admin page on http://")
            .and_then(|(_, address)| address.parse().ok())
            .expect("admin address");
        wait_until("no data from hw-core", || {
            let paths = listed(&gateway, Some("alice-token")).1;
            paths.iter().any(|path| path == "SIM.SPOT.AAA")
        });
        thread::sleep(Duration::from_millis(100));
        Self {
            gateway,
            admin,
            log,
            file,
        }
    }

    /// The whole answer of the admin listener.
    fn exchange(&self, request: &str) -> String {
        let mut stream = TcpStream::connect(self.admin).expect("connect");
        stream.set_read_timeout(Some(WAIT)).expect("timeout");
        // CANCEL-SAFE: a timeout fails the test.
        stream.write_all(request.as_bytes()).expect("request");
        let mut text = String::new();
        stream.read_to_string(&mut text).expect("answer");
        text
    }

    fn call(&self, method: &str, target: &str, headers: &str, body: &str) -> (u16, String, String) {
        let length = body.len();
        let text = self.exchange(&format!(
            "{method} {target} HTTP/1.1\r\nHost: localhost\r\n{headers}Content-Length: {length}\r\n\r\n{body}"
        ));
        let (head, body) = text.split_once("\r\n\r\n").expect("head");
        let status = head.split(' ').nth(1).expect("status");
        (
            status.parse().expect("number"),
            head.to_owned(),
            body.to_owned(),
        )
    }

    fn get(&self, target: &str) -> (u16, Value) {
        let (status, _, body) = self.call("GET", target, &bearer(OPS), "");
        (status, serde_json::from_str(&body).expect("JSON"))
    }

    fn post(&self, target: &str, body: &Value) -> (u16, Value) {
        let (status, _, body) = self.call("POST", target, &bearer(OPS), &body.to_string());
        (status, serde_json::from_str(&body).expect("JSON"))
    }

    fn access(&self) -> Value {
        let (status, access) = self.get("/v1/access");
        assert_eq!(status, 200, "{access}");
        access
    }

    fn edit(&self, edit: Value) -> (u16, Value) {
        let revision = self.access()["revision"].clone();
        self.post("/v1/access", &json!({"revision": revision, "edit": edit}))
    }

    fn text(&self) -> String {
        std::fs::read_to_string(self.file.path()).expect("access file")
    }

    fn audit_path(&self) -> String {
        format!("{}.audit.log", self.file.path())
    }

    /// The entry of `topic` in the level under `under`.
    fn topic(&self, who: &str, under: &str, topic: &str) -> Value {
        let (status, level) = self.get(&format!("/v1/topics?who={who}&under={under}"));
        assert_eq!(status, 200, "{level}");
        level
            .as_array()
            .expect("list")
            .iter()
            .find(|entry| entry["topic"] == topic)
            .unwrap_or_else(|| panic!("no {topic} in {level}"))
            .clone()
    }
}

impl Drop for Panel {
    fn drop(&mut self) {
        // Not every test writes a log.
        drop(std::fs::remove_file(self.audit_path()));
    }
}

fn bearer(token: &str) -> String {
    format!("Authorization: Bearer {token}\r\n")
}

fn seen(entry: &Value) -> (u64, u64) {
    (
        entry["shown"].as_u64().expect("shown"),
        entry["instruments"].as_u64().expect("instruments"),
    )
}

#[test]
fn only_an_admin_token_in_the_header_is_let_in() {
    let panel = Panel::start(true);
    let before = panel.text();
    let routes = [
        ("GET", "/v1/access"),
        ("POST", "/v1/access"),
        ("POST", "/v1/access/token"),
        ("GET", "/v1/topics?who=anonymous"),
        ("GET", "/v1/explain?user=alice&path=SIM.SPOT.AAA"),
        ("GET", "/v1/catalog"),
        ("GET", "/health"),
        ("GET", "/nowhere"),
        ("DELETE", "/v1/access"),
        ("OPTIONS", "/v1/access"),
        ("POST", "/"),
    ];
    let refused = panel.call("GET", "/nowhere", "", "");
    assert_eq!((refused.0, refused.2.as_str()), (401, UNAUTHORIZED));
    let logins = [
        String::new(),
        bearer("alice-token"),
        bearer("nobody"),
        bearer(""),
        bearer("carol-token"),
        format!("Authorization: {OPS}\r\n"),
        format!("Authorization: Basic {OPS}\r\n"),
    ];
    for (method, target) in routes {
        for login in &logins {
            assert_eq!(
                panel.call(method, target, login, "{}"),
                refused,
                "{method} {target} {login:?}"
            );
        }
        let join = if target.contains('?') { '&' } else { '?' };
        let in_query = format!("{target}{join}token={OPS}");
        assert_eq!(panel.call(method, &in_query, "", "{}"), refused, "{method}");
        assert_ne!(
            panel.call(method, target, &bearer(OPS), "{}").0,
            401,
            "{method} {target}"
        );
    }
    assert_eq!(panel.text(), before);
}

#[test]
fn every_answer_has_the_headers_and_foreign_pages_are_refused() {
    let panel = Panel::start(false);
    let (status, head, page) = panel.call("GET", "/", "", "");
    assert_eq!(status, 200);
    let nonce = head
        .split_once("script-src 'nonce-")
        .and_then(|(_, rest)| rest.split('\'').next())
        .expect("nonce");
    assert!(page.contains(&format!("<script nonce=\"{nonce}\">")));
    assert!(!page.contains("__NONCE__"));
    for directive in ["default-src 'none'", "connect-src 'self'"] {
        assert!(head.contains(directive), "{head}");
    }
    let (_, next, _) = panel.call("GET", "/", "", "");
    assert!(!next.contains(nonce), "the nonce is used once");

    let foreign = format!("{}Origin: http://evil.example\r\n", bearer(OPS));
    let own = format!("{}Origin: http://localhost\r\n", bearer(OPS));
    let answers = [
        (panel.call("GET", "/v1/access", &bearer(OPS), ""), 200),
        (panel.call("GET", "/v1/access", &own, ""), 200),
        (panel.call("GET", "/v1/access", "", ""), 401),
        (panel.call("GET", "/v1/access", &foreign, ""), 403),
        (panel.call("GET", "/", "Origin: null\r\n", ""), 403),
    ];
    for ((status, head, _), expected) in answers {
        assert_eq!(status, expected);
        for header in [
            "Cache-Control: no-store",
            "X-Content-Type-Options: nosniff",
            "X-Frame-Options: DENY",
            "Content-Security-Policy: default-src 'none'",
        ] {
            assert!(head.contains(header), "{header}: {head}");
        }
        assert!(!head.contains("Access-Control"), "{head}");
    }
    // A name of someone else that resolves to this computer, and no name at all.
    for host in ["Host: evil.example\r\n", ""] {
        let answer = panel.exchange(&format!("GET / HTTP/1.1\r\n{host}\r\n"));
        assert!(answer.starts_with("HTTP/1.1 403"), "{answer}");
    }
}

#[test]
fn neither_listener_serves_the_other_and_an_admin_token_gives_no_data() {
    for anonymous in [false, true] {
        let panel = Panel::start(anonymous);
        for target in [
            "/v1/catalog",
            "/v1/lvc?path=SIM.SPOT.AAA",
            "/v1/keys",
            "/v1/access",
            "/v1/topics?who=anonymous",
        ] {
            let answer = panel.gateway.send(request(target, Some(OPS)));
            assert_eq!(answer, (401, UNAUTHORIZED.to_owned()), "{target}");
        }
        for target in ["/v1/access", "/v1/topics?who=anonymous", "/v1/explain"] {
            let answer = panel.gateway.send(request(target, Some("alice-token")));
            assert_eq!(answer.0, 404, "{target}");
        }
        let explorer = raw(&panel.gateway, &request("/", None));
        assert!(explorer.contains("EXPLORER"), "not the admin page");
        for target in ["/v1/catalog", "/v1/lvc?path=SIM.SPOT.AAA", "/health"] {
            assert_eq!(panel.get(target).0, 404, "{target}");
        }
    }
}

#[test]
fn every_edit_of_the_page_changes_the_file() {
    let panel = Panel::start(false);
    let edits = [
        json!({"op": "add_group", "name": "crew"}),
        json!({"op": "add_user", "name": "dave"}),
        json!({"op": "set_member", "group": "crew", "user": "dave", "member": true}),
        json!({"op": "set_topic", "who": {"user": "dave"}, "topic": "priv.c001.*", "visibility": "show"}),
        json!({"op": "set_topic", "who": {"group": "crew"}, "topic": "SIM.*", "visibility": "hide"}),
        json!({"op": "set_anonymous", "allowed": true}),
        json!({"op": "set_topic", "who": "anonymous", "topic": "SIM.OPEN.*", "visibility": "show"}),
        json!({"op": "set_disabled", "user": "dave", "disabled": true}),
        json!({"op": "set_contribute", "user": "dave", "contribute": true}),
        json!({"op": "set_default", "default": "show"}),
    ];
    for edit in edits {
        let (status, body) = panel.edit(edit.clone());
        assert_eq!(status, 200, "{edit} {body}");
        assert_eq!(body["revision"], panel.access()["revision"]);
    }
    let access = panel.access();
    assert_eq!(access["default"], "show");
    assert_eq!(access["anonymous"]["show"], json!(["SIM.OPEN.*"]));
    assert_eq!(access["admins"], json!(["ops", "second"]));
    let dave = json!({"name": "dave", "tokens": 0, "groups": ["crew"], "show": ["PRIV.C001.*"],
        "hide": [], "contribute": true, "disabled": true});
    assert_eq!(access["users"][3], dave);
    assert_eq!(
        access["groups"][1],
        json!({"name": "crew", "show": [], "hide": ["SIM.*"]})
    );

    let removals = [
        json!({"op": "set_topic", "who": {"group": "crew"}, "topic": "SIM.*", "visibility": "inherit"}),
        json!({"op": "set_member", "group": "crew", "user": "dave", "member": false}),
        json!({"op": "remove_group", "name": "crew"}),
        json!({"op": "remove_user", "name": "dave"}),
        json!({"op": "set_anonymous", "allowed": false}),
    ];
    for edit in removals {
        let (status, body) = panel.edit(edit.clone());
        assert_eq!(status, 200, "{edit} {body}");
    }
    let access = panel.access();
    assert_eq!(access["anonymous"], Value::Null);
    assert_eq!(access["users"].as_array().expect("users").len(), 3);
    assert_eq!(access["groups"].as_array().expect("groups").len(), 1);
    let audit = std::fs::read_to_string(panel.audit_path()).expect("audit log");
    assert_eq!(audit.lines().count(), 15, "{audit}");
    assert!(
        audit.lines().all(|line| line.contains(" admin:ops ")),
        "{audit}"
    );
}

#[test]
fn an_edit_that_is_not_made_leaves_the_file_as_it_is() {
    let panel = Panel::start(false);
    let before = panel.text();
    let revision = panel.access()["revision"].clone();
    let hash = sha256_hex(b"mallory-token");
    for edit in [
        json!({"op": "add_admin", "name": "mallory", "token_sha256": [hash]}),
        json!({"op": "remove_admin", "name": "second"}),
        json!({"op": "set_tokens", "user": "bob", "token_sha256": [hash], "keep_old": true}),
    ] {
        let (status, body) = panel.edit(edit);
        assert_eq!(status, 403, "{body}");
        assert!(!body.to_string().contains(&hash));
    }
    for (edit, message) in [
        (
            json!({"op": "remove_group", "name": "desk"}),
            "still has 2 members",
        ),
        (json!({"op": "remove_user", "name": "nobody"}), "no user"),
        (
            json!({"op": "add_user", "name": "ALICE"}),
            "there is a user",
        ),
        (json!({"op": "add_user", "name": "a b"}), "a name has"),
        (
            json!({"op": "set_topic", "who": {"user": "bob"}, "topic": "SIM.F*", "visibility": "show"}),
            "topic",
        ),
        (
            json!({"op": "add_user", "name": "dave", "more": 1}),
            "unknown field",
        ),
        (json!({"op": "format_disk"}), "unknown variant"),
    ] {
        let (status, body) = panel.edit(edit.clone());
        assert_eq!(status, 400, "{edit} {body}");
        assert!(
            body["error"].as_str().expect("message").contains(message),
            "{body}"
        );
    }
    let add = json!({"op": "add_user", "name": "dave"});
    for body in [
        json!({"edit": add}),
        json!({"revision": revision, "edit": add, "actor": "cli:x"}),
    ] {
        assert_eq!(panel.post("/v1/access", &body).0, 400, "{body}");
    }
    let token = json!({"revision": revision, "user": "nobody", "keep_old": false});
    assert_eq!(panel.post("/v1/access/token", &token).0, 400);

    let stale = json!({"revision": sha256_hex(b"old"), "edit": add});
    assert_eq!(panel.post("/v1/access", &stale).0, 409);
    let lock = format!("{}.new", panel.file.path());
    std::fs::write(&lock, "").expect("lock");
    let (status, body) = panel.edit(add.clone());
    std::fs::remove_file(&lock).expect("unlock");
    assert_eq!(status, 409, "{body}");
    // A log that cannot be written stops the change.
    std::fs::create_dir(panel.audit_path()).expect("directory");
    let (status, body) = panel.edit(add);
    std::fs::remove_dir(panel.audit_path()).expect("remove");
    assert_eq!(status, 500, "{body}");
    assert_eq!(panel.text(), before);
    assert!(!std::path::Path::new(&lock).exists());
}

#[test]
fn an_edit_holds_at_once_on_the_other_listener() {
    let panel = Panel::start(false);
    let bob = || listed(&panel.gateway, Some("bob-token"));
    assert_eq!(bob().1, [HIDDEN]);
    let change = |visibility: &str| {
        let edit = json!({"op": "set_topic", "who": {"user": "bob"}, "topic": "SIM.SPOT.*",
            "visibility": visibility});
        assert_eq!(panel.edit(edit).0, 200);
    };
    // Without waiting: the response comes after the new rules are in use.
    change("show");
    assert_eq!(bob().1, [HIDDEN, "SIM.SPOT.AAA"]);
    change("inherit");
    assert_eq!(bob().1, [HIDDEN]);
    let edit = json!({"op": "set_disabled", "user": "bob", "disabled": true});
    assert_eq!(panel.edit(edit).0, 200);
    assert_eq!(bob().0, 401);
}

#[test]
fn a_removed_admin_is_refused() {
    let panel = Panel::start(false);
    let revision = panel.access()["revision"].clone();
    let ops = sha256_hex(OPS.as_bytes());
    let without = panel.text().replace(&ops, &sha256_hex(b"another-token"));
    panel.file.write(&without);
    // At once for a change, even before the file is read again for the other requests.
    let edit = json!({"revision": revision, "edit": {"op": "add_user", "name": "dave"}});
    let status = panel
        .call("POST", "/v1/access", &bearer(OPS), &edit.to_string())
        .0;
    assert!(status == 401 || status == 409, "{status}");
    wait_until("still let in", || {
        panel.call("GET", "/v1/access", &bearer(OPS), "").0 == 401
    });
    assert_eq!(panel.text(), without);
}

#[test]
fn a_new_token_is_in_one_answer_and_nowhere_else() {
    let panel = Panel::start(false);
    let mut answers = String::new();
    let mut tokens = Vec::new();
    for keep_old in [false, true] {
        let revision = panel.access()["revision"].clone();
        let body = json!({"revision": revision, "user": "bob", "keep_old": keep_old});
        let (status, body) = panel.post("/v1/access/token", &body);
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["revision"], panel.access()["revision"]);
        tokens.push(body["token"].as_str().expect("token").to_owned());
    }
    for token in &tokens {
        assert_eq!(token.len(), 64);
        assert_eq!(listed(&panel.gateway, Some(token)).1, [HIDDEN]);
    }
    assert_eq!(listed(&panel.gateway, Some("bob-token")).0, 401);
    assert_eq!(panel.access()["users"][1]["tokens"], 2);
    for target in [
        "/v1/access",
        "/v1/topics?who=user:bob",
        "/v1/explain?user=bob&path=SIM.FUT.BBB",
    ] {
        answers.push_str(&panel.get(target).1.to_string());
    }
    let audit = std::fs::read_to_string(panel.audit_path()).expect("audit log");
    answers.push_str(&audit);
    while let Ok(line) = panel.log.recv_timeout(Duration::from_millis(200)) {
        // CANCEL-SAFE: the wait that times out takes no line.
        answers.push_str(&line);
    }
    let file = panel.text();
    for token in &tokens {
        assert!(!answers.contains(token) && !file.contains(token));
    }
    let hashes: Vec<&str> = file
        .split('"')
        .filter(|part| part.len() == 64 && part.bytes().all(|b| b.is_ascii_hexdigit()))
        .collect();
    assert_eq!(hashes.len(), 6, "alice, carol, two of bob, two admins");
    for hash in hashes {
        assert!(!answers.contains(hash));
    }
}

#[test]
fn the_tree_counts_what_each_one_sees() {
    let panel = Panel::start(false);
    let hide = json!({"op": "set_topic", "who": {"group": "desk"}, "topic": "PRIV.C001.A1.CASH_*",
        "visibility": "show"});
    assert_eq!(panel.edit(hide).0, 200);

    // alice: the group `desk` shows SIM without its futures; her own rules show the accounts.
    let sim = panel.topic("user:alice", "", "SIM.*");
    assert_eq!(seen(&sim), (2, 3));
    assert_eq!(
        (&sim["name"], &sim["setting"], &sim["reason"]),
        (
            &json!("SIM"),
            &json!("inherit"),
            &json!("shown: rule SIM.* of group desk")
        )
    );
    let futures = panel.topic("user:alice", "SIM.", "SIM.FUT.*");
    assert_eq!(seen(&futures), (0, 1));
    assert_eq!(futures["reason"], "hidden: rule SIM.FUT.* of group desk");
    // Private data: the gateway has no account, but the rules name them.
    let accounts = panel.topic("user:alice", "PRIV.", "PRIV.C001.*");
    assert_eq!(
        (seen(&accounts), &accounts["setting"], &accounts["reason"]),
        (
            (0, 0),
            &json!("show"),
            &json!("shown: own rule PRIV.C001.*")
        )
    );
    let private = panel.topic("user:alice", "", "PRIV.*");
    assert_eq!(private["reason"], "hidden: private data without a rule");
    let cash = panel.topic("user:alice", "PRIV.C001.A1.", "PRIV.C001.A1.CASH_*");
    assert_eq!(cash["name"], "CASH_*");

    // The group alone does not have the rules of its member.
    let contributed = panel.topic("group:desk", "", "PRIVATE.*");
    assert_eq!(seen(&contributed), (0, 1));
    assert_eq!(seen(&panel.topic("user:alice", "", "PRIVATE.*")), (1, 1));
    assert_eq!(seen(&panel.topic("group:desk", "", "SIM.*")), (2, 3));
    let group_rule = panel.topic("group:desk", "SIM.", "SIM.FUT.*");
    assert_eq!(group_rule["setting"], "hide");
    let leaf = panel.topic("group:desk", "SIM.SPOT.", "SIM.SPOT.AAA");
    assert_eq!((seen(&leaf), &leaf["name"]), ((1, 1), &json!("AAA")));

    // Without `[anonymous]` nothing is seen; with it, only what it shows.
    let refused = panel.topic("anonymous", "", "SIM.*");
    assert_eq!(seen(&refused), (0, 3));
    assert_eq!(refused["reason"], "hidden: unknown tokens are refused");
    for edit in [
        json!({"op": "set_anonymous", "allowed": true}),
        json!({"op": "set_topic", "who": "anonymous", "topic": "SIM.OPEN.*", "visibility": "show"}),
    ] {
        assert_eq!(panel.edit(edit).0, 200);
    }
    assert_eq!(seen(&panel.topic("anonymous", "", "SIM.*")), (1, 3));

    let explained = panel.get("/v1/explain?user=bob&path=sim.fut.bbb");
    assert_eq!(
        explained,
        (
            200,
            json!({"shown": true, "reason": "shown: own rule SIM.FUT.*"})
        )
    );
    for (target, status) in [
        ("/v1/explain?user=nobody&path=SIM.FUT.BBB", 404),
        ("/v1/explain?user=bob&path=nonsense", 400),
        ("/v1/explain?user=bob", 400),
        ("/v1/topics?who=user:nobody", 404),
        ("/v1/topics?who=group:nobody", 404),
        ("/v1/topics?who=bob", 400),
        ("/v1/topics", 400),
        ("/v1/topics?who=user:bob&under=SIM", 400),
    ] {
        assert_eq!(panel.get(target).0, status, "{target}");
    }
}

#[test]
fn the_admin_listener_needs_an_access_file() {
    let output = Command::new(env!("CARGO_BIN_EXE_hw-http-gateway"))
        .args(["--http-bind", "256.0.0.1:1", "--admin-bind", "127.0.0.1:0"])
        .output()
        .expect("gateway runs");
    assert!(!output.status.success());
    let text = String::from_utf8(output.stderr).expect("text");
    assert!(text.contains("--access-file"), "{text}");
}
