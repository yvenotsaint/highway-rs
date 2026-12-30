//! A running gateway between a fake `hw-core`, a fake contrib adapter and HTTP clients.

mod access;
mod admin;

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use hw_proto::{encode_heartbeat, encode_kv_batch, encode_path_info};
use hw_types::flags;
use hw_types::keys::{
    KEY_BID, KEY_CONTRIB_ASOF, KEY_CONTRIB_VALUE, KEY_DECIMALS, KEY_FUNDING_RATE,
    KEY_NEXT_FUNDING_TS, KEY_SEQ, KEY_SRC_STATUS, KEY_UPDATETIME,
};
use serde_json::{json, Value};

const WAIT: Duration = Duration::from_secs(20);
const GET_HEALTH: &str = "GET /health HTTP/1.1\r\nHost: x\r\n\r\n";

struct Gateway {
    process: Child,
    addr: SocketAddr,
    /// Requests that reached the contrib adapter.
    forwarded: Receiver<String>,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.process.kill().expect("running gateway");
        self.process.wait().expect("exit status");
    }
}

/// Two instruments, sent in small pieces so that frames arrive split.
fn fake_core() -> SocketAddr {
    let mut frames = Vec::new();
    encode_path_info(&mut frames, 1, "MOEX.TQBR.SBER");
    encode_kv_batch(
        &mut frames,
        1,
        7,
        0,
        &[(KEY_DECIMALS, 2), (KEY_BID, 31_250)],
    );
    encode_path_info(&mut frames, 2, "OKX.PERP.BTCUSDT");
    let pairs = [
        (KEY_FUNDING_RATE, 12_500),
        (KEY_NEXT_FUNDING_TS, 1_766_448_000_000_000_000),
        (KEY_BID, 9),
    ];
    encode_kv_batch(&mut frames, 2, 8, flags::STALE, &pairs);
    serve_frames(frames)
}

fn last_of_fake_core(token: &str) -> (String, i64) {
    last_bid("OKX.PERP.BTCUSDT", token, 9)
}

/// For `Gateway::wait_for`: the bid of `path`, which must be the last value of the hub.
fn last_bid(path: &str, token: &str, raw: i64) -> (String, i64) {
    (format!("/v1/lvc?path={path}&key=BID&token={token}"), raw)
}

fn serve_frames(frames: Vec<u8>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("gateway");
        for piece in frames.chunks(5) {
            stream.write_all(piece).expect("frames");
            thread::sleep(Duration::from_millis(1));
        }
        // Keep the connection open for as long as the gateway lives, and answer it.
        let mut answer = Vec::new();
        encode_heartbeat(&mut answer, 1);
        while matches!(stream.read(&mut [0; 256]), Ok(n) if n > 0) {
            if stream.write_all(&answer).is_err() {
                break;
            }
        }
    });
    addr
}

/// Answers every request with `answer`, and passes the request on.
fn fake_contrib(answer: String) -> (SocketAddr, Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("gateway");
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let (mut head, mut len) = (String::new(), 0);
            while !head.ends_with("\r\n\r\n") {
                let start = head.len();
                reader.read_line(&mut head).expect("head");
                if let Some(value) = head[start..].strip_prefix("Content-Length: ") {
                    len = value.trim().parse().expect("length");
                }
            }
            let mut body = vec![0; len];
            reader.read_exact(&mut body).expect("body");
            stream.write_all(answer.as_bytes()).expect("answer");
            if tx.send(String::from_utf8(body).expect("text")).is_err() {
                break;
            }
        }
    });
    (addr, rx)
}

impl Gateway {
    fn start(token: &str) -> Self {
        let record =
            json!({"path": "desk.rate.usd", "pairs": [[KEY_BID, 5], [70_000, 1], ["x"], 3]});
        Self::with_contrib(token, format!("HTTP/1.1 200 OK\r\n\r\n{record}"))
    }

    fn with_contrib(token: &str, answer: String) -> Self {
        let args = ["--api-token", token];
        Self::with_core(fake_core(), &args, answer, &last_of_fake_core(token))
    }

    /// `last` is a request for the last value that `core` sends, and that value.
    fn with_core(core: SocketAddr, args: &[&str], answer: String, last: &(String, i64)) -> Self {
        let (gateway, _log) = Self::spawn(core, args, answer);
        gateway.wait_for(last);
        gateway
    }

    /// Wait until the value is there. A path alone is not enough: its values come later.
    fn wait_for(&self, (target, raw): &(String, i64)) {
        let give_up = Instant::now() + WAIT;
        while self.get(target).1["raw"] != *raw {
            assert!(Instant::now() < give_up, "no data from hw-core");
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// The gateway and what it writes to its log after the line with its address.
    fn spawn(core: SocketAddr, args: &[&str], answer: String) -> (Self, Receiver<String>) {
        let (contrib, forwarded) = fake_contrib(answer);
        let mut process = Command::new(env!("CARGO_BIN_EXE_hw-http-gateway"))
            .args(["--http-bind", "127.0.0.1:0"])
            .args(args)
            .args(["--hw-addr", &core.to_string()])
            .args(["--contrib-addr", &contrib.to_string()])
            .stderr(Stdio::piped())
            .spawn()
            .expect("gateway starts");
        let mut log = BufReader::new(process.stderr.take().expect("stderr"));
        let mut line = String::new();
        log.read_line(&mut line).expect("log");
        // An access file that the group may write, as some systems make every new file.
        while line.contains("WARNING") {
            line.clear();
            log.read_line(&mut line).expect("log");
        }
        let addr = line
            .split_once("http://")
            .and_then(|(_, rest)| rest.split(' ').next())
            .and_then(|addr| addr.parse().ok())
            .expect("address in the first line");
        let (tx, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in log.lines().map_while(Result::ok) {
                eprintln!("{line}");
                // Most tests do not read the log.
                drop(tx.send(line));
            }
        });
        let gateway = Self {
            process,
            addr,
            forwarded,
        };
        (gateway, lines)
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr).expect("connect");
        stream.set_read_timeout(Some(WAIT)).expect("timeout");
        // CANCEL-SAFE: a timeout fails the test.
        stream
    }

    /// The status code and body of the answer to `request`.
    fn send(&self, request: impl AsRef<[u8]>) -> (u16, String) {
        let mut stream = self.connect();
        stream.write_all(request.as_ref()).expect("request");
        answer(&mut stream).expect("answer")
    }

    fn get(&self, target: &str) -> (u16, Value) {
        let (status, body) = self.send(format!("GET {target} HTTP/1.1\r\nHost: x\r\n\r\n"));
        (status, serde_json::from_str(&body).expect("JSON"))
    }

    fn post(&self, body: &str) -> (u16, String) {
        self.send(post(body))
    }
}

fn post(body: &str) -> String {
    format!(
        "POST /v1/contrib HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// `None` if the gateway closed the connection without an answer.
fn answer(stream: &mut TcpStream) -> Option<(u16, String)> {
    let mut text = String::new();
    match stream.read_to_string(&mut text) {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::ConnectionReset && text.is_empty() => return None,
        Err(e) => panic!("{e} after {text:?}"),
    }
    let (head, body) = text.split_once("\r\n\r\n")?;
    let status = head
        .split(' ')
        .nth(1)
        .expect("status")
        .parse()
        .expect("number");
    assert!(head.contains(&format!("Content-Length: {}\r\n", body.len())));
    Some((status, body.to_string()))
}

#[test]
fn serves_values_of_one_instrument() {
    let gateway = Gateway::start("");
    let (status, mut all) = gateway.get("/v1/lvc?path=moex.tqbr.sber");
    all.as_object_mut().expect("object").remove("as_of");
    let expected = json!({"path": "MOEX.TQBR.SBER", "decimals": 2, "stale": false,
        "fields": {"DECIMALS": 2, "BID": 312.5}});
    assert_eq!((status, all), (200, expected));

    let (status, one) = gateway.get("/v1/lvc?path=OKX%2EPERP.BTCUSDT&key=funding_rate");
    assert_eq!(status, 200);
    assert_eq!(
        (&one["value"], &one["raw"]),
        (&json!(0.000_125), &json!(12_500))
    );
    assert_eq!(one["stale"], true);

    let (_, some) = gateway.get("/v1/lvc?path=OKX.PERP.BTCUSDT&keys=NEXT_FUNDING_TS,nonsense");
    assert_eq!(
        some["fields"],
        json!({"NEXT_FUNDING_TS": "2025-12-23T00:00:00Z"})
    );

    for (target, status) in [
        ("/v1/lvc", 400),
        ("/v1/lvc?path=NO.SUCH.PATH", 404),
        ("/v1/lvc?path=MOEX.TQBR.SBER&key=nonsense", 400),
        ("/v1/lvc?path=MOEX.TQBR.SBER&key=FUNDING_RATE", 404),
        ("/nowhere", 404),
    ] {
        assert_eq!(gateway.get(target).0, status, "{target}");
    }
}

#[test]
fn a_replayed_contribution_keeps_its_time_of_entry() {
    const ENTERED: i64 = 1_766_448_000_000_000_000;
    const RECEIVED: i64 = 1_767_225_600_000_000_000;
    const ENTERED_AGAIN: i64 = 1_767_225_601_000_000_000;

    let mut frames = Vec::new();
    encode_path_info(&mut frames, 1, "CONTRIB.RATE.DEMO");
    let pairs = [
        (KEY_CONTRIB_VALUE, 71_250),
        (KEY_CONTRIB_ASOF, ENTERED),
        (KEY_UPDATETIME, RECEIVED),
    ];
    encode_kv_batch(&mut frames, 1, 7, 0, &pairs);
    encode_path_info(&mut frames, 2, "DEMO.SPOT.AAA");
    let pairs = [(KEY_BID, 9), (KEY_UPDATETIME, RECEIVED)];
    encode_kv_batch(&mut frames, 2, 8, 0, &pairs);
    let record = json!({"path": "CONTRIB.RATE.DEMO", "as_of_ns": ENTERED_AGAIN,
        "pairs": [[KEY_CONTRIB_VALUE, 71_500]]});
    let answer = format!("HTTP/1.1 200 OK\r\n\r\n{record}");
    let last = last_bid("DEMO.SPOT.AAA", "", 9);
    let gateway = Gateway::with_core(serve_frames(frames), &[], answer, &last);

    let as_of = |target: &str| gateway.get(target).1["as_of"].clone();
    let contributed = "/v1/lvc?path=CONTRIB.RATE.DEMO";
    assert_eq!(as_of(contributed), "2025-12-23T00:00:00Z");
    let one_key = format!("{contributed}&key=VALUE");
    assert_eq!(as_of(&one_key), "2025-12-23T00:00:00Z");
    assert_eq!(as_of("/v1/lvc?path=DEMO.SPOT.AAA"), "2026-01-01T00:00:00Z");
    let (_, catalog) = gateway.get("/v1/catalog");
    let times: Vec<&Value> = catalog["instruments"]
        .as_array()
        .expect("list")
        .iter()
        .map(|instrument| &instrument["as_of"])
        .collect();
    assert_eq!(times, ["2025-12-23T00:00:00Z", "2026-01-01T00:00:00Z"]);

    // A new value has its own time at once, before hw-core sends it back.
    assert_eq!(gateway.post("{}").0, 200);
    assert_eq!(as_of(contributed), "2026-01-01T00:00:01Z");
}

/// A fault in 0.6.0: `as_of` stayed at the time of the first values, however often new ones came.
#[test]
fn as_of_follows_live_updates() {
    const LOADED: i64 = 1_767_225_600_000_000_000;

    let mut frames = Vec::new();
    for (inst, path) in [(1, "DEMO.SPOT.AAA"), (2, "DEMO.SPOT.BBB")] {
        encode_path_info(&mut frames, inst, path);
        let stored = [(KEY_BID, 9), (KEY_UPDATETIME, LOADED), (KEY_SEQ, 7)];
        encode_kv_batch(&mut frames, inst, 7, 0, &stored);
    }
    // Live updates have only the keys that changed. The second one says that no more come.
    encode_kv_batch(&mut frames, 2, 8, flags::STALE, &[(KEY_SRC_STATUS, 2)]);
    encode_kv_batch(&mut frames, 1, 9, 0, &[(KEY_BID, 10)]);
    let last = last_bid("DEMO.SPOT.AAA", "", 10);
    let gateway = Gateway::with_core(serve_frames(frames), &[], String::new(), &last);

    let live = gateway.get("/v1/lvc?path=DEMO.SPOT.AAA").1;
    assert!(live["as_of"].as_str() > Some("2026-01-01T00:00:00Z"));
    let fields = &live["fields"];
    assert_eq!((&fields["BID"], &fields["SEQ"]), (&json!(0.1), &json!(9)));
    assert!(fields["UPDATETIME"].as_i64() > Some(LOADED));

    let stale = gateway.get("/v1/lvc?path=DEMO.SPOT.BBB").1;
    assert_eq!(stale["stale"], true);
    assert_eq!(stale["as_of"], "2026-01-01T00:00:00Z");
}

/// All users share the gateway's login at `hw-core`, so nobody gets the data of an account.
#[test]
fn private_data_is_never_served() {
    const PRIVATE: &str = "PRIV.DEMO.A1.POS_EXAMPLE";
    let mut frames = Vec::new();
    let mut send = |inst, path: &str, bid| {
        encode_path_info(&mut frames, inst, path);
        encode_kv_batch(&mut frames, inst, 7, 0, &[(KEY_BID, bid)]);
    };
    send(1, "DEMO.SPOT.AAA", 9);
    send(2, PRIVATE, 777_001);
    send(3, "priv.demo.a1.cash_rub", 777_002);
    // A new hub can give a number to something else, in both directions.
    send(4, "DEMO.SPOT.OLD", 777_003);
    send(4, "PRIV.DEMO.A1.POS_LATER", 777_004);
    // Without a new path it still belongs to the private instrument.
    encode_kv_batch(&mut frames, 2, 8, 0, &[(KEY_BID, 777_005)]);
    encode_path_info(&mut frames, 3, "DEMO.SPOT.BBB");
    encode_kv_batch(&mut frames, 3, 7, 0, &[(KEY_BID, 10)]);
    let record = json!({"path": "priv.demo.a1.cash_usd", "pairs": [[KEY_BID, 777_006]]});
    let answer = format!("HTTP/1.1 200 OK\r\n\r\n{record}");
    let last = last_bid("DEMO.SPOT.BBB", "", 10);
    let gateway = Gateway::with_core(serve_frames(frames), &[], answer, &last);

    // The adapter for contributed values takes the path, but nobody can read it here.
    assert_eq!(gateway.post("{}").0, 200);
    let paths = |target: &str| {
        let (_, catalog) = gateway.get(target);
        let text = catalog.to_string();
        assert!(!text.contains("PRIV") && !text.contains("777"), "{text}");
        let list = catalog["instruments"].as_array().expect("list").iter();
        list.map(|one| one["path"].as_str().expect("path").to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(paths("/v1/catalog"), ["DEMO.SPOT.AAA", "DEMO.SPOT.BBB"]);
    assert!(paths("/v1/catalog?pattern=PRIV.*").is_empty());
    assert_eq!(gateway.get("/health").1["instruments"], 2);
    let value = gateway.get("/v1/lvc?path=DEMO.SPOT.BBB&key=BID").1;
    assert_eq!(value["raw"], 10);

    // The answer does not tell which private paths exist.
    let known = gateway.get(&format!("/v1/lvc?path={PRIVATE}&key=BID"));
    assert_eq!(known.0, 404);
    for path in [
        "PRIV.NO.SUCH.PATH",
        "%20priv.demo.a1.cash_usd",
        "PRIV.DEMO.A1.POS_LATER",
    ] {
        assert_eq!(
            gateway.get(&format!("/v1/lvc?path={path}")),
            known,
            "{path}"
        );
    }
}

#[test]
fn serves_the_catalog_and_the_page() {
    let gateway = Gateway::start("");
    let (_, all) = gateway.get("/v1/catalog");
    assert_eq!(
        (&all["count"], &all["connected"]),
        (&json!(2), &json!(true))
    );
    assert_eq!(all["sources"], json!(["MOEX.TQBR", "OKX.PERP"]));
    let (_, some) = gateway.get("/v1/catalog?pattern=okx.*");
    assert_eq!(some["instruments"][0]["symbol"], "BTCUSDT");
    assert_eq!(some["count"], 1);
    let (status, page) = gateway.send("GET / HTTP/1.1\r\n\r\n");
    assert!(status == 200 && page.starts_with("<!doctype html>") && page.ends_with("</html>\n"));
    assert!(gateway.get("/v1/keys").1["keys"]
        .as_array()
        .is_some_and(|k| k.len() > 10));
    let options = "OPTIONS /v1/contrib HTTP/1.1\r\n\r\n";
    assert_eq!(gateway.send(options), (204, String::new()));
}

#[test]
fn requires_the_token() {
    let gateway = Gateway::start("Secret");
    let with = |header: &str| {
        let head = format!("GET /v1/catalog HTTP/1.1\r\nHost: x\r\n{header}\r\n\r\n");
        gateway.send(head).0
    };
    for header in ["Authorization: Bearer Secret", "authorization:Secret"] {
        assert_eq!(with(header), 200, "{header}");
    }
    for header in [
        "X: Secret",
        "Authorization: Bearer secret",
        "Authorization: Bearer NotSecret",
        "Authorization: Bearer Secret2",
        "Authorization: Bearer",
    ] {
        assert_eq!(with(header), 401, "{header}");
    }
    assert_eq!(gateway.get("/v1/catalog?token=Secret").0, 200);
    assert_eq!(gateway.get("/v1/catalog?token=").0, 401);
    // Header-like text in the body is not a header.
    let body = "\r\nAuthorization: Bearer Secret\r\n";
    assert_eq!(gateway.post(body).0, 401);
    assert!(gateway.forwarded.try_recv().is_err());
}

#[test]
fn reads_the_token_from_a_file() {
    let file = std::env::temp_dir().join(format!("hw-gateway-token-{}", std::process::id()));
    let path = file.to_str().expect("text");
    std::fs::write(&file, "Secret\n").expect("token file");
    let allow = |mode| {
        let mode = std::os::unix::fs::PermissionsExt::from_mode(mode);
        std::fs::set_permissions(&file, mode).expect("token file");
    };
    allow(0o600);
    let args = ["--api-token-file", path];
    let last = last_of_fake_core("Secret");
    let gateway = Gateway::with_core(fake_core(), &args, String::new(), &last);
    assert_eq!(gateway.get("/v1/catalog").0, 401);
    assert_eq!(gateway.get("/v1/catalog?token=Secret").0, 200);

    let refusal = |args: &[&str]| {
        // An address in use ends a gateway that wrongly accepts its arguments.
        let output = Command::new(env!("CARGO_BIN_EXE_hw-http-gateway"))
            .args(["--http-bind", &gateway.addr.to_string()])
            .args(args)
            .output()
            .expect("gateway runs");
        assert!(!output.status.success(), "{args:?}");
        String::from_utf8(output.stderr).expect("text")
    };
    let both = refusal(&["--api-token-file", path, "--api-token", "Other"]);
    assert!(both.contains("cannot be used with"), "{both}");
    std::fs::write(&file, " \n").expect("token file");
    let empty = refusal(&["--api-token-file", path]);
    assert!(empty.contains("is empty"), "{empty}");
    assert!(!empty.contains("WARNING"), "{empty}");
    allow(0o644);
    let exposed = refusal(&["--api-token-file", path]);
    assert!(
        exposed.contains("others than its owner can read it"),
        "{exposed}"
    );
    std::fs::remove_file(&file).expect("token file");
    let missing = refusal(&["--api-token-file", path]);
    assert!(missing.contains("API token file"), "{missing}");
}

#[test]
fn forwards_a_body_that_arrives_in_pieces() {
    let gateway = Gateway::start("");
    let body = format!(r#"{{"note":"a\r\n\r\nb","fill":"{}"}}"#, "x".repeat(20_000));
    let mut stream = gateway.connect();
    for piece in post(&body).as_bytes().chunks(3000) {
        stream.write_all(piece).expect("piece");
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(answer(&mut stream).expect("answer").0, 200);
    assert_eq!(
        gateway.forwarded.recv_timeout(WAIT).expect("forwarded"),
        body
    );
    // CANCEL-SAFE: a timeout fails the test.
    // The accepted values show at once; malformed pairs are left out.
    let (_, stored) = gateway.get("/v1/lvc?path=DESK.RATE.USD");
    assert_eq!(stored["fields"], json!({"BID": 0.05}));
}

#[test]
fn passes_on_the_adapters_refusal() {
    let answer = "HTTP/1.1 500 Oops\r\n\r\n{\"error\":\"no\"}".to_string();
    let gateway = Gateway::with_contrib("", answer);
    assert_eq!(gateway.post("{}"), (400, r#"{"error":"no"}"#.to_string()));
    assert_eq!(gateway.get("/health").1["instruments"], 2);
}

#[test]
fn survives_malformed_requests() {
    let gateway = Gateway::start("");
    let cases: &[(&[u8], u16)] = &[
        (b"\r\n\r\n", 404),
        (b"\0\xff\xfe\r\n\r\n", 404),
        (b"GET\r\n\r\n", 200),
        (
            b"GET /v1/lvc?path=%\xe2\x82\xac&key=%4\xc3\xa9 HTTP/1.1\r\n\r\n",
            404,
        ),
        (b"GET /v1/lvc?path=\xff\xff%f HTTP/1.1\r\n\r\n", 404),
        (b"GET /v1/lvc?&&==&path HTTP/1.1\r\n\r\n", 400),
        (b"POST /v1/contrib HTTP/1.1\r\n\r\n{}", 411),
        (
            b"POST /v1/contrib HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            411,
        ),
        (
            b"POST /v1/contrib HTTP/1.1\r\nContent-Length: -5\r\n\r\n{}",
            400,
        ),
        (
            b"POST /v1/contrib HTTP/1.1\r\nContent-Length: 18446744073709551615\r\n\r\n",
            413,
        ),
    ];
    for (request, status) in cases {
        let shown = String::from_utf8_lossy(request);
        assert_eq!(gateway.send(request).0, *status, "{shown:?}");
    }
    assert!(gateway.forwarded.try_recv().is_err());
    assert_eq!(gateway.send(GET_HEALTH).0, 200);
}

#[test]
fn refuses_oversized_requests() {
    let gateway = Gateway::start("");
    let head = format!("GET /health HTTP/1.1\r\nX: {}\r\n\r\n", "x".repeat(40_000));
    assert_eq!(gateway.send(head).0, 413);
    assert_eq!(gateway.post(&"x".repeat(100_000)).0, 413);
    assert!(gateway.forwarded.try_recv().is_err());
    assert_eq!(gateway.post(&"x".repeat(32_000)).0, 200);
}

#[test]
fn answers_unfinished_requests_and_ignores_silent_clients() {
    let gateway = Gateway::start("");
    for request in ["GET /health HTTP/1.1\r\n", &post("{}")[..58]] {
        let mut stream = gateway.connect();
        stream.write_all(request.as_bytes()).expect("request");
        stream.shutdown(Shutdown::Write).expect("shutdown");
        assert_eq!(answer(&mut stream).expect("answer").0, 400, "{request:?}");
    }
    let mut silent = gateway.connect();
    silent.shutdown(Shutdown::Write).expect("shutdown");
    assert_eq!(answer(&mut silent), None);
}

#[test]
fn drops_slow_clients_and_serves_others_meanwhile() {
    let gateway = Gateway::start("");
    let started = Instant::now();
    let mut slow = gateway.connect();
    slow.write_all(b"GET /health HTTP/1.1\r\n").expect("head");
    let mut writer = slow.try_clone().expect("clone");
    // One byte at a time would keep a timeout per read from ever ending.
    thread::spawn(move || {
        while writer.write_all(b"x").is_ok() {
            thread::sleep(Duration::from_millis(200));
        }
    });
    assert_eq!(gateway.send(GET_HEALTH).0, 200);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(answer(&mut slow).expect("answer").0, 408);
    assert!(started.elapsed() < Duration::from_secs(15));
}

#[test]
fn limits_open_connections() {
    let gateway = Gateway::start("");
    let mut open: Vec<TcpStream> = (0..256).map(|_| gateway.connect()).collect();
    for stream in &mut open {
        stream.write_all(b"GET /health HTTP/1.1\r\n").expect("head");
    }
    let mut extra = gateway.connect();
    assert_eq!(answer(&mut extra), None);
    for stream in &mut open {
        stream.write_all(b"\r\n").expect("rest");
        assert_eq!(answer(stream).expect("answer").0, 200);
    }
    // The threads end just after their answers.
    let give_up = Instant::now() + WAIT;
    loop {
        let mut stream = gateway.connect();
        // A refused connection may already be closed here.
        if stream.write_all(GET_HEALTH.as_bytes()).is_ok() && answer(&mut stream).is_some() {
            break;
        }
        assert!(Instant::now() < give_up, "connections stay counted");
    }
}

#[test]
fn other_web_pages_are_refused() {
    let gateway = Gateway::start("");
    let contribution = r#"{"path":"DESK.RATE.USD","fields":{"BID":1}}"#;
    let post = |origin: &str| {
        let len = contribution.len();
        gateway.send(format!(
            "POST /v1/contrib HTTP/1.1\r\nHost: hub:7490\r\nOrigin: {origin}\r\nContent-Length: {len}\r\n\r\n{contribution}"
        ))
    };
    assert_eq!(post("https://example.org").0, 403);
    assert_eq!(post("null").0, 403);
    assert!(gateway.forwarded.try_recv().is_err());
    // The built-in page.
    assert_eq!(post("http://hub:7490").0, 200);
    assert_eq!(gateway.get("/health").0, 200);
}

#[test]
fn a_silent_hub_does_not_count_as_connected() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let hub = listener.local_addr().expect("address");
    let process = Command::new(env!("CARGO_BIN_EXE_hw-http-gateway"))
        .args(["--http-bind", "127.0.0.1:0", "--hw-addr", &hub.to_string()])
        .stderr(Stdio::piped())
        .spawn()
        .expect("gateway starts");
    let mut gateway = Gateway {
        process,
        addr: hub,
        forwarded: mpsc::channel().1,
    };
    let mut log = BufReader::new(gateway.process.stderr.take().expect("stderr"));
    let mut line = String::new();
    log.read_line(&mut line).expect("log");
    let addr = line.split_once("http://").expect("address").1;
    gateway.addr = addr
        .split(' ')
        .next()
        .expect("address")
        .parse()
        .expect("address");

    let (mut stream, _) = listener.accept().expect("gateway");
    let mut frames = Vec::new();
    encode_path_info(&mut frames, 1, "MOEX.TQBR.SBER");
    stream.write_all(&frames).expect("frames");
    let wait_for = |connected: bool| {
        let give_up = Instant::now() + WAIT;
        while gateway.get("/health").1["connected"] != connected {
            assert!(
                Instant::now() < give_up,
                "connected must become {connected}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    };
    wait_for(true);
    // The connection stays open, but nothing comes any more.
    wait_for(false);
}
