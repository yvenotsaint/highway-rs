//! `--access-file`: each user sees over HTTP only what the rules show.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::{Duration, Instant};

use hw_access::sha256_hex;
use hw_proto::{encode_kv_batch, encode_path_info};
use hw_types::keys::{KEY_BID, KEY_UPDATETIME};
use serde_json::{json, Value};

use super::{post, serve_frames, Gateway, GET_HEALTH, WAIT};

const ENTERED: i64 = 1_767_225_600_000_000_000;
/// Shown to nobody who only has the group `desk`.
pub(super) const HIDDEN: &str = "SIM.FUT.BBB";
pub(super) const PATHS: [&str; 5] = [
    "PRIV.C001.A1.CASH_USD",
    HIDDEN,
    "SIM.OPEN.CCC",
    "PRIVATE.C001.RATE",
    "SIM.SPOT.AAA",
];
const RECORD: &str = "HTTP/1.1 200 OK\r\n\r\n";

/// An access file of its own for one test.
pub(super) struct AccessFile(PathBuf);

impl AccessFile {
    pub(super) fn new(text: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let number = NEXT.fetch_add(1, Ordering::SeqCst);
        let name = format!("hw-gateway-access-{}-{number}.toml", std::process::id());
        let file = Self(std::env::temp_dir().join(name));
        file.write(text);
        file
    }

    /// Replaced in one step, so that the gateway never reads half of it.
    pub(super) fn write(&self, text: &str) {
        let new = self.0.with_extension("new");
        std::fs::write(&new, text).expect("write");
        std::fs::rename(&new, &self.0).expect("rename");
    }

    pub(super) fn path(&self) -> &str {
        self.0.to_str().expect("text")
    }
}

impl Drop for AccessFile {
    fn drop(&mut self) {
        // A test may have removed it already.
        drop(std::fs::remove_file(Path::new(&self.0)));
    }
}

pub(super) fn user(name: &str, rest: &str) -> String {
    let hash = sha256_hex(format!("{name}-token").as_bytes());
    format!("[[user]]\nname = \"{name}\"\ntoken_sha256 = [\"{hash}\"]\n{rest}\n")
}

/// `alice` has a group and may contribute, `bob` sees the futures only and may not, `carol` is
/// disabled.
pub(super) fn rules(anonymous: bool) -> String {
    let mut text = String::from("version = 1\ndefault = \"hide\"\n");
    if anonymous {
        text.push_str("[anonymous]\nshow = [\"SIM.OPEN.*\"]\n");
    }
    text.push_str("[[group]]\nname = \"desk\"\nshow = [\"SIM.*\"]\nhide = [\"SIM.FUT.*\"]\n");
    text.push_str(&user(
        "alice",
        "groups = [\"desk\"]\nshow = [\"PRIVATE.C001.*\", \"PRIV.C001.*\"]\ncontribute = true",
    ));
    text.push_str(&user("bob", "show = [\"SIM.FUT.*\"]"));
    text.push_str(&user("carol", "groups = [\"desk\"]\ndisabled = true"));
    text
}

pub(super) fn hub(paths: &[&str]) -> std::net::SocketAddr {
    let mut frames = Vec::new();
    for (inst, path) in (1..).zip(paths) {
        encode_path_info(&mut frames, inst, path);
        let pairs = [(KEY_BID, 9), (KEY_UPDATETIME, ENTERED)];
        encode_kv_batch(&mut frames, inst, 7, 0, &pairs);
    }
    serve_frames(frames)
}

pub(super) fn request(target: &str, token: Option<&str>) -> String {
    let login = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
    format!("GET {target} HTTP/1.1\r\nHost: x\r\n{login}\r\n")
}

fn contribution(token: &str, path: &str) -> String {
    let body = json!({"path": path, "values": {"VALUE": 1}}).to_string();
    post(&body).replacen("Host: x", &format!("Host: x\r\nAuthorization: {token}"), 1)
}

/// The whole answer, status line and headers included.
pub(super) fn raw(gateway: &Gateway, request: &str) -> String {
    let mut stream = gateway.connect();
    std::io::Write::write_all(&mut stream, request.as_bytes()).expect("request");
    let mut text = String::new();
    std::io::Read::read_to_string(&mut stream, &mut text).expect("answer");
    text
}

/// The status and the paths that the catalog lists for `token`.
pub(super) fn listed(gateway: &Gateway, token: Option<&str>) -> (u16, Vec<String>) {
    let (status, body) = gateway.send(request("/v1/catalog", token));
    let catalog: Value = serde_json::from_str(&body).expect("JSON");
    let paths: Vec<String> = catalog["instruments"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|one| one["path"].as_str().expect("path").to_owned())
        .collect();
    if status == 200 {
        assert_eq!(catalog["count"], paths.len());
    }
    (status, paths)
}

pub(super) fn wait_until(what: &str, mut is_done: impl FnMut() -> bool) {
    let give_up = Instant::now() + WAIT;
    while !is_done() {
        assert!(Instant::now() < give_up, "{what}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// The next line of the log about the access rules, if one comes in time.
fn next_about_access(log: &Receiver<String>, wait: Duration) -> Option<String> {
    let give_up = Instant::now() + wait;
    loop {
        let line = log
            .recv_timeout(give_up.saturating_duration_since(Instant::now()))
            .ok()?;
        // CANCEL-SAFE: a wait that times out takes no line from the channel.
        if line.contains("access") {
            return Some(line);
        }
    }
}

/// A gateway that has everything of `paths`, of which the last one is `SIM.SPOT.AAA`.
fn start(paths: &[&str], file: &AccessFile) -> (Gateway, Receiver<String>) {
    let record = json!({"path": "SIM.SPOT.NEW", "pairs": [[KEY_BID, 5]]});
    let answer = format!("{RECORD}{record}");
    let (gateway, log) = Gateway::spawn(hub(paths), &["--access-file", file.path()], answer);
    wait_until("no data from hw-core", || {
        let (_, paths) = listed(&gateway, Some("alice-token"));
        paths.iter().any(|path| path == "SIM.SPOT.AAA")
    });
    // The last values follow the last path at once.
    thread::sleep(Duration::from_millis(100));
    (gateway, log)
}

#[test]
fn each_user_sees_their_own_paths() {
    let file = AccessFile::new(&rules(false));
    let (gateway, _log) = start(&PATHS, &file);
    let alice = ["PRIVATE.C001.RATE", "SIM.OPEN.CCC", "SIM.SPOT.AAA"];
    assert_eq!(listed(&gateway, Some("alice-token")).1, alice);
    assert_eq!(listed(&gateway, Some("bob-token")).1, [HIDDEN]);

    let body = gateway.send(request("/v1/catalog", Some("bob-token"))).1;
    let catalog: Value = serde_json::from_str(&body).expect("JSON");
    assert_eq!(
        (&catalog["sources"], &catalog["count"]),
        (&json!(["SIM.FUT"]), &json!(1))
    );
    let value = "/v1/lvc?path=sim.fut.bbb&key=BID&token=bob-token";
    assert_eq!(gateway.get(value).1["raw"], 9);

    // Without `[anonymous]`, no token and an unknown one are refused, as is a disabled user.
    for token in [None, Some("nobody"), Some("carol-token"), Some("")] {
        let (status, body) = gateway.send(request("/v1/catalog", token));
        assert_eq!(
            (status, body.as_str()),
            (401, r#"{"error":"unauthorized"}"#),
            "{token:?}"
        );
    }
    assert_eq!(gateway.send(request("/v1/keys", None)).0, 401);
    assert_eq!(gateway.send(request("/v1/keys", Some("bob-token"))).0, 200);
    assert_eq!(gateway.send(request("/", None)).0, 200);
    // A header of a proxy does not stand in the way of the token.
    let proxied = request("/v1/keys?token=bob-token", Some("of-a-proxy"));
    assert_eq!(gateway.send(proxied).0, 200);
}

#[test]
fn anonymous_has_a_view_of_its_own() {
    let file = AccessFile::new(&rules(true));
    let (gateway, _log) = start(&PATHS, &file);
    for token in [None, Some("nobody"), Some("")] {
        assert_eq!(
            listed(&gateway, token),
            (200, vec!["SIM.OPEN.CCC".to_owned()])
        );
    }
    assert_eq!(listed(&gateway, Some("bob-token")).1, [HIDDEN]);
    // A disabled user is never anonymous.
    assert_eq!(listed(&gateway, Some("carol-token")).0, 401);
    let body = json!({"path": "SIM.OPEN.CCC", "values": {}}).to_string();
    assert_eq!(gateway.post(&body).0, 403);
    assert!(gateway.forwarded.try_recv().is_err());
}

/// The same request to a hub that has a hidden path and to one that has not.
#[test]
fn a_hidden_path_is_answered_like_a_missing_one() {
    let file = AccessFile::new(&rules(true));
    let (with, _log) = start(&PATHS, &file);
    let without: Vec<&str> = PATHS.into_iter().filter(|path| *path != HIDDEN).collect();
    let (without, _log_without) = start(&without, &file);
    let targets = [
        "/v1/catalog".to_owned(),
        "/v1/catalog?pattern=*".to_owned(),
        "/v1/catalog?pattern=SIM.FUT.*".to_owned(),
        "/v1/catalog?pattern=BBB".to_owned(),
        format!("/v1/lvc?path={HIDDEN}"),
        format!("/v1/lvc?path={HIDDEN}&key=BID"),
        format!("/v1/lvc?path={HIDDEN}&key=nonsense"),
        format!("/v1/lvc?path={HIDDEN}&key=FUNDING_RATE"),
        format!("/v1/lvc?path={HIDDEN}&keys=BID"),
        "/v1/lvc?path=PRIV.C001.A1.CASH_USD".to_owned(),
        "/nowhere".to_owned(),
    ];
    for token in [None, Some("alice-token"), Some("nobody")] {
        for target in &targets {
            let request = request(target, token);
            assert_eq!(
                raw(&with, &request),
                raw(&without, &request),
                "{target} {token:?}"
            );
        }
        for bearer in ["Bearer alice-token", "Bearer bob-token", "Bearer nobody"] {
            let request = contribution(bearer, HIDDEN);
            assert_eq!(raw(&with, &request), raw(&without, &request), "{bearer}");
        }
    }
    // It is not merely that nothing is served.
    assert_eq!(listed(&with, Some("bob-token")).1, [HIDDEN]);
    assert!(listed(&without, Some("bob-token")).1.is_empty());
    // The answer for a hidden path is the one for any unknown name.
    let answer = |path: &str| {
        let target = format!("/v1/lvc?path={path}&key=BID");
        with.send(request(&target, Some("alice-token")))
    };
    let (status, body) = answer("SIM.FUT.NOSUCH");
    assert_eq!(
        (status, body.replace("SIM.FUT.NOSUCH", HIDDEN)),
        answer(HIDDEN)
    );
}

#[test]
fn contributing_needs_the_right_and_a_shown_path() {
    let file = AccessFile::new(&rules(true));
    let (gateway, _log) = start(&PATHS, &file);
    let send = |token: &str, path: &str| gateway.send(contribution(token, path));
    let refused = (
        403,
        r#"{"error":"not allowed to contribute this value"}"#.to_owned(),
    );
    // No right, for a path that bob sees and one that nobody has.
    assert_eq!(send("Bearer bob-token", HIDDEN), refused);
    assert_eq!(send("Bearer bob-token", "SIM.FUT.NOSUCH"), refused);
    assert_eq!(send("Bearer nobody", "SIM.OPEN.CCC"), refused);
    // The right, but a hidden path: there or not, private or not.
    for path in [
        HIDDEN,
        " sim.fut.bbb ",
        "SIM.FUT.NOSUCH",
        "OTHER.SPOT.X",
        "PRIV.C002.A1.CASH_USD",
        "PRIVATE.C002.RATE",
    ] {
        assert_eq!(send("Bearer alice-token", path), refused, "{path}");
    }
    assert_eq!(send("Bearer alice-token", "nonsense").0, 400);
    // Two paths would leave open which one the adapter takes.
    let twice = r#"{"path":"SIM.SPOT.AAA","path":"SIM.FUT.BBB","values":{}}"#;
    let request =
        post(twice).replacen("Host: x", "Host: x\r\nAuthorization: Bearer alice-token", 1);
    assert_eq!(gateway.send(request).0, 400);
    assert!(gateway.forwarded.try_recv().is_err());

    assert_eq!(send("Bearer alice-token", "sim.spot.new").0, 200);
    assert!(gateway
        .forwarded
        .recv_timeout(WAIT)
        .expect("forwarded")
        .contains("sim.spot.new"));
    // CANCEL-SAFE: a timeout fails the test.
    let (_, paths) = listed(&gateway, Some("alice-token"));
    assert!(paths.iter().any(|path| path == "SIM.SPOT.NEW"));
}

/// `hw-core` takes `MOEX.ROPD.X` for `MOEX.ROPT.X`.
#[test]
fn the_other_name_of_an_option_follows_its_rules() {
    let text = format!(
        "version = 1\ndefault = \"show\"\n{}",
        user("alice", "hide = [\"MOEX.ROPT.*\"]\ncontribute = true")
    );
    let file = AccessFile::new(&text);
    let (gateway, _log) = start(&["MOEX.ROPD.X", "SIM.SPOT.AAA"], &file);
    assert_eq!(listed(&gateway, Some("alice-token")).1, ["SIM.SPOT.AAA"]);
    for path in ["MOEX.ROPD.X", "moex.ropd.y"] {
        let request = contribution("Bearer alice-token", path);
        assert_eq!(gateway.send(request).0, 403, "{path}");
    }
    assert!(gateway.forwarded.try_recv().is_err());
}

#[test]
fn a_change_holds_without_a_restart_and_a_broken_file_changes_nothing() {
    let file = AccessFile::new(&rules(false));
    let (gateway, log) = start(&PATHS, &file);
    let bob = || listed(&gateway, Some("bob-token"));
    assert_eq!(bob().1, [HIDDEN]);

    file.write(&rules(false).replace("show = [\"SIM.FUT.*\"]", "show = [\"SIM.OPEN.*\"]"));
    wait_until("new rules", || bob().1 == ["SIM.OPEN.CCC"]);
    let line = next_about_access(&log, WAIT).expect("log");
    assert!(line.contains("new access rules"), "{line}");

    file.write("version = 1\ndefault = \"hide\"\nhdie = []\n");
    let line = next_about_access(&log, WAIT).expect("log");
    assert!(line.contains("cannot be used"), "{line}");
    // Many polls later: the old rules, and nothing more in the log.
    assert_eq!(next_about_access(&log, Duration::from_secs(1)), None);
    assert_eq!(bob().1, ["SIM.OPEN.CCC"]);
    assert_eq!(listed(&gateway, Some("nobody")).0, 401);

    file.write(&rules(true).replace("name = \"bob\"", "name = \"bob\"\ndisabled = true"));
    let line = next_about_access(&log, WAIT).expect("log");
    assert!(line.contains("usable again"), "{line}");
    wait_until("disabled", || bob().0 == 401);
    assert_eq!(listed(&gateway, Some("nobody")).0, 200);
    assert_eq!(next_about_access(&log, Duration::from_secs(1)), None);
}

#[test]
fn health_does_not_count_the_instruments() {
    let file = AccessFile::new(&rules(false));
    let (gateway, _log) = start(&PATHS, &file);
    for request in [
        GET_HEALTH.to_owned(),
        request("/health", Some("alice-token")),
    ] {
        let (status, body) = gateway.send(request);
        let health: Value = serde_json::from_str(&body).expect("JSON");
        assert_eq!(
            (status, health),
            (200, json!({"status": "ok", "connected": true}))
        );
    }
}

#[test]
fn a_faulty_file_or_a_second_token_stops_the_start() {
    let file = AccessFile::new(&rules(false));
    let refusal = |args: &[&str]| {
        // Port 1 cannot be bound without rights; a start would fail there, with another text.
        let output = Command::new(env!("CARGO_BIN_EXE_hw-http-gateway"))
            .args(["--http-bind", "256.0.0.1:1"])
            .args(args)
            .output()
            .expect("gateway runs");
        assert!(!output.status.success(), "{args:?}");
        String::from_utf8(output.stderr).expect("text")
    };
    for other in [["--api-token", "x"], ["--api-token-file", "x"]] {
        let text = refusal(&["--access-file", file.path(), other[0], other[1]]);
        assert!(text.contains("cannot be used with"), "{text}");
    }
    file.write("version = 2\ndefault = \"hide\"\n");
    let text = refusal(&["--access-file", file.path()]);
    assert!(text.contains("unknown version 2"), "{text}");
    let text = refusal(&["--access-file", "/no/such/file"]);
    assert!(text.contains("cannot be read"), "{text}");
}

/// A new `hw-core` can give the number of a shown instrument to a hidden one.
#[test]
fn a_number_given_to_another_instrument_keeps_no_old_name() {
    let mut frames = Vec::new();
    for (inst, path, bid) in [
        (1, "SIM.SPOT.OLD", 9),
        (1, HIDDEN, 777),
        (2, "SIM.SPOT.AAA", 9),
    ] {
        encode_path_info(&mut frames, inst, path);
        encode_kv_batch(&mut frames, inst, 7, 0, &[(KEY_BID, bid)]);
    }
    let file = AccessFile::new(&rules(false));
    let args = ["--access-file", file.path()];
    let (gateway, _log) = Gateway::spawn(serve_frames(frames), &args, String::new());
    wait_until("no data", || {
        listed(&gateway, Some("alice-token"))
            .1
            .contains(&"SIM.SPOT.AAA".to_owned())
    });
    assert_eq!(listed(&gateway, Some("alice-token")).1, ["SIM.SPOT.AAA"]);
}
