//! The streams with a listen key: what they may ask, what they cause, and what stays untouched.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use hw_types::keys::KEY_POS_CURRENT;
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

use super::fake::{
    reply, um_position, Bench, Setup, FAST, RENEWING, SELDOM_LOADED, SHORT_SILENCE, UIDS,
};
use super::{live, LONG};
use crate::api::{CM_ACCOUNT, OPT_POSITIONS, PERMISSIONS, UM_ACCOUNT};
use crate::session::Pace;

const UM: &str = "/fapi/v1/listenKey";
const CM: &str = "/dapi/v1/listenKey";
const OPTIONS: &str = "/eapi/v1/listenKey";
const MARGIN: &str = "/sapi/v2/margin/listen-key";
const PORTFOLIO_KEY: &str = "/papi/v1/listenKey";

/// What the server does with a connection.
enum Order {
    Send(String),
    /// Close with this reason.
    Close(String),
}

struct Connection {
    /// The path and the query of its address.
    address: String,
    orders: UnboundedSender<Order>,
}

type Connections = Arc<Mutex<Vec<Connection>>>;

/// The streams of all products, on this computer.
pub(super) struct KeyServer {
    pub(super) address: SocketAddr,
    connections: Connections,
    _server: JoinSet<()>,
}

impl KeyServer {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let connections = Connections::default();
        let all = Arc::clone(&connections);
        let mut server = JoinSet::new();
        server.spawn(async move {
            let mut tasks = JoinSet::new();
            while let Ok((stream, _)) = listener.accept().await {
                tasks.spawn(serve(stream, Arc::clone(&all)));
            }
        });
        Self {
            address,
            connections,
            _server: server,
        }
    }

    /// The addresses of all connections so far that have `part` in them.
    pub(super) fn addresses(&self, part: &str) -> Vec<String> {
        let all = self
            .connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let found = all.iter().filter(|c| c.address.contains(part));
        found.map(|c| c.address.clone()).collect()
    }

    /// Order the newest connection that has `part` in its address.
    fn order(&self, part: &str, order: Order) {
        let all = self
            .connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let found = all.iter().rev().find(|c| c.address.contains(part)).unwrap();
        drop(found.orders.send(order));
    }

    fn send(&self, part: &str, event: &Value) {
        self.order(part, Order::Send(event.to_string()));
    }
}

async fn serve(stream: TcpStream, all: Connections) {
    let mut address = String::new();
    let note = |request: &Request, response: Response| {
        address = request.uri().to_string();
        Ok(response)
    };
    let Ok(socket) = tokio_tungstenite::accept_hdr_async(stream, note).await else {
        return;
    };
    let (orders_in, mut orders) = unbounded_channel();
    all.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(Connection {
            address,
            orders: orders_in,
        });
    let (mut out, mut incoming) = socket.split();
    loop {
        tokio::select! {
            // CANCEL-SAFE: `recv` and `next` lose nothing when the other one wins.
            order = orders.recv() => match order {
                Some(Order::Send(text)) => drop(out.send(Message::Text(text)).await),
                Some(Order::Close(reason)) => {
                    let frame = CloseFrame { code: CloseCode::Away, reason: reason.into() };
                    drop(out.send(Message::Close(Some(frame))).await);
                }
                None => return,
            },
            // Reading answers the pings.
            message = incoming.next() => if !matches!(message, Some(Ok(_))) {
                return;
            },
        }
    }
}

/// An account with every product, so that there is a stream for each.
fn everything() -> Setup {
    let mut setup = Setup::default();
    setup.accounts[0].info["isMarginEnabled"] = json!(true);
    setup.accounts[0].info["isOptionsEnabled"] = json!(true);
    setup
}

impl Bench {
    /// Until there are `times` connections whose address has `part`.
    async fn wait_streams(&mut self, part: &str, times: usize) {
        let end = Instant::now() + Duration::from_secs(20);
        while self.key_streams.addresses(part).len() < times {
            assert!(Instant::now() < end, "{times} streams with {part}");
            self.settle(Duration::from_millis(10)).await;
        }
    }

    async fn wait_keyed(&mut self, method: &str, path: &str, times: usize) {
        let end = Instant::now() + Duration::from_secs(20);
        while self.keyed(method, path) < times {
            assert!(Instant::now() < end, "{times} {method} {path}");
            self.settle(Duration::from_millis(10)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_product_gets_a_stream_with_a_key_of_its_own() {
    let mut bench = Bench::start(everything()).await;
    for tag in ["USDM", "COINM", "OPTIONS", "MARGIN"] {
        bench.wait_streams(tag, 1).await;
        let address = bench.key_streams.addresses(tag).remove(0);
        assert!(address.starts_with('/'), "{address}");
        assert!(address.contains("INVENTEDLISTENKEY"), "{address}");
    }
    for path in [UM, CM, OPTIONS, MARGIN] {
        assert_eq!(bench.keyed("POST", path), 1, "{path}");
    }
    assert_eq!(bench.keyed("POST", PORTFOLIO_KEY), 0);
    bench.assert_no_violations();
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn portfolio_margin_has_its_one_stream() {
    let mut setup = Setup::default();
    setup.accounts[0].info["isPortfolioMarginRetailEnabled"] = json!(true);
    setup.accounts[0].info["isMarginEnabled"] = json!(true);
    setup.accounts[0].portfolio = json!({"accountType": "PM_2"});
    let mut bench = Bench::start(setup).await;
    bench.wait_streams("PORTFOLIO", 1).await;
    bench.settle(Duration::from_millis(500)).await;
    for path in [UM, CM, OPTIONS, MARGIN] {
        assert_eq!(bench.keyed("POST", path), 0, "{path}");
    }
    bench.assert_no_violations();
}

#[tokio::test(flavor = "multi_thread")]
async fn demo_has_streams_for_the_futures_and_options_only() {
    let setup = Setup {
        is_demo: true,
        ..everything()
    };
    let mut bench = Bench::start(setup).await;
    bench.wait_streams("USDM", 1).await;
    bench.wait_streams("COINM", 1).await;
    bench.wait_streams("OPTIONS", 1).await;
    bench.settle(Duration::from_millis(500)).await;
    for path in [MARGIN, PORTFOLIO_KEY] {
        assert_eq!(bench.keyed("POST", path), 0, "{path}");
    }
    bench.assert_no_violations();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_loads_its_product_only_and_orders_cause_nothing() {
    // No regular load can bring the new position.
    let setup = Setup {
        pace: &SELDOM_LOADED,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(-250_000_000))
        .await;
    bench.wait_streams("USDM", 1).await;
    bench.wait_streams("COINM", 1).await;
    // The first load, and the one when the stream is there.
    bench.wait_asked(UM_ACCOUNT.call.path, 2).await;
    bench.wait_asked(CM_ACCOUNT.call.path, 2).await;
    bench.settle(Duration::from_millis(500)).await;
    let um = bench.count(UM_ACCOUNT.call.path);
    let cm = bench.count(CM_ACCOUNT.call.path);
    bench.change(|state| {
        state.accounts[0].um_positions = vec![um_position("ETHUSDT", "BOTH", "1")];
    });
    for event in [
        "ORDER_TRADE_UPDATE",
        "TRADE_LITE",
        "MARGIN_CALL",
        "HIDDENEVENT1",
    ] {
        bench
            .key_streams
            .send("USDM", &json!({"e": event, "o": {"c": "HIDDEN"}}));
    }
    bench.settle(Duration::from_millis(500)).await;
    assert_eq!(bench.count(UM_ACCOUNT.call.path), um);
    let update = json!({"stream": "x", "data": {"e": "ACCOUNT_UPDATE", "E": 1}});
    bench.key_streams.send("USDM", &update);
    bench
        .wait(0, "POS_ETHUSDT", KEY_POS_CURRENT, live(100_000_000))
        .await;
    assert_eq!(bench.count(CM_ACCOUNT.call.path), cm);
    assert_eq!(bench.keyed("POST", UM), 1);
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_or_cut_stream_gets_a_new_key_and_a_load() {
    let setup = Setup {
        pace: &SELDOM_LOADED,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench.wait_streams("USDM", 1).await;
    bench.wait_streams("COINM", 1).await;
    bench.settle(Duration::from_millis(500)).await;
    let expired = json!({"e": "listenKeyExpired", "listenKey": "INVENTEDLISTENKEYHIDDEN"});
    for times in 2..=4 {
        let loads = bench.count(UM_ACCOUNT.call.path);
        let order = match times {
            2 => Order::Send(expired.to_string()),
            // A reason to close that has the key in it.
            3 => Order::Close(format!(
                "gone {}",
                bench.key_streams.addresses("USDM").pop().unwrap()
            )),
            _ => Order::Send("INVENTEDLISTENKEY not json".to_string()),
        };
        bench.key_streams.order("USDM", order);
        bench.wait_streams("USDM", times).await;
        bench.wait_asked(UM_ACCOUNT.call.path, loads + 1).await;
    }
    assert_eq!(bench.keyed("POST", UM), 4);
    assert_eq!(bench.key_streams.addresses("COINM").len(), 1);
    bench.assert_no_violations();
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_renewed_and_only_margin_names_it() {
    let setup = Setup {
        pace: &RENEWING,
        ..everything()
    };
    let mut bench = Bench::start(setup).await;
    for path in [UM, CM, OPTIONS, MARGIN] {
        bench.wait_keyed("PUT", path, 2).await;
    }
    for (method, path, query) in bench.state(|state| state.keyed.clone()) {
        if method == "PUT" && path == MARGIN {
            assert!(query.starts_with("listenKey="), "{query}");
        } else {
            assert_eq!(query, "", "{method} {path}");
        }
    }
    bench.assert_no_violations();
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_cannot_be_renewed_is_made_again() {
    let setup = Setup {
        pace: &RENEWING,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench.wait_streams("USDM", 1).await;
    bench.wait_streams("COINM", 1).await;
    bench.change(|state| {
        let gone = reply(500, &json!({"code": -1125, "msg": "HIDDEN text"}));
        state.instead.push((UM, 0, gone));
    });
    bench.wait_streams("USDM", 3).await;
    assert_eq!(bench.key_streams.addresses("COINM").len(), 1);
    bench.assert_no_violations();
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_listen_key_leaves_the_loads_and_the_other_streams() {
    let mut setup = Setup::default();
    let refused = reply(401, &json!({"code": -2015, "msg": "HIDDEN text"}));
    setup.instead.push((UM, 0, refused));
    let began = Instant::now();
    let mut bench = Bench::start(setup).await;
    bench.wait_streams("COINM", 1).await;
    bench.settle(LONG).await;
    // Refused is asked again after 900 ms at this pace, not at once.
    let most = usize::try_from(began.elapsed().as_millis() / 900).unwrap() + 1;
    let asked = bench.keyed("POST", UM);
    assert!(asked <= most, "{asked}, not {most}");
    assert_eq!(bench.key_streams.addresses("USDM").len(), 0);
    assert_eq!(bench.key_streams.addresses("COINM").len(), 1);
    assert_eq!(
        bench.see(0, "POS_ETHUSDT", KEY_POS_CURRENT),
        live(-250_000_000)
    );
    bench.assert_no_violations();
    bench.assert_no_secrets();
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_but_reads_after_a_check_that_fails() {
    let setup = Setup {
        pace: &RENEWING,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench.wait_keyed("PUT", UM, 1).await;
    bench.change(|state| {
        let down = reply(500, &json!({"code": -1000}));
        state.instead.push((PERMISSIONS.call.path, 0, down));
    });
    // From the failed check on, the invented exchange takes a `POST` or `PUT` for a violation.
    bench.settle(LONG).await;
    let keyed = bench.state(|state| state.keyed.len());
    bench.settle(LONG).await;
    assert_eq!(bench.state(|state| state.keyed.len()), keyed);
    bench.change(|state| state.instead.clear());
    bench.wait_streams("USDM", 2).await;
    bench.assert_no_violations();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_gets_a_right_makes_no_more_listen_keys() {
    let setup = Setup {
        pace: &RENEWING,
        ..Setup::default()
    };
    let mut bench = Bench::start(setup).await;
    bench.wait_keyed("PUT", UM, 1).await;
    bench.change(|state| state.accounts[0].rights["enableFutures"] = json!(true));
    bench.settle(LONG).await;
    let keyed = bench.state(|state| state.keyed.len());
    bench.settle(LONG).await;
    assert_eq!(bench.state(|state| state.keyed.len()), keyed);
    bench.assert_no_violations();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_stream_with_nothing_open_is_kept() {
    let mut setup = everything();
    setup.pace = &SHORT_SILENCE;
    setup.accounts[0].um_positions.clear();
    setup.accounts[0].cm_positions.clear();
    setup.accounts[0].option_positions = json!([]);
    let mut bench = Bench::start(setup).await;
    for tag in ["USDM", "COINM", "OPTIONS", "MARGIN"] {
        bench.wait_streams(tag, 1).await;
    }
    bench.settle(LONG).await;
    assert_eq!(bench.key_streams.addresses("INVENTEDLISTENKEY").len(), 4);
    bench.assert_no_violations();
}

/// Slow regular loads, so that only events make them often.
static EVENTFUL: Pace = Pace {
    load: Duration::from_millis(2_000),
    check: Duration::from_secs(600),
    event_gap: Duration::from_millis(400),
    ..FAST
};

#[tokio::test(flavor = "multi_thread")]
async fn steady_events_of_two_logins_leave_the_third_its_loads() {
    let mut setup = Setup {
        pace: &EVENTFUL,
        ..Setup::default()
    };
    let mut account = setup.accounts[0].clone();
    account.info["isFutureEnabled"] = json!(false);
    account.info["isOptionsEnabled"] = json!(true);
    setup.accounts = vec![account.clone(), account.clone(), account];
    setup.accounts[1].uid = UIDS[1];
    setup.accounts[2].uid = UIDS[3];
    let mut bench = Bench::start(setup).await;
    let item = "POS_BTC-270326-100000-C";
    for login in 0..3 {
        bench
            .wait(login, item, KEY_POS_CURRENT, live(30_000_000))
            .await;
    }
    bench.wait_streams("OPTIONS", 3).await;
    bench.settle(Duration::from_millis(500)).await;
    let path = OPT_POSITIONS.call.path;
    let before: Vec<usize> = (0..3).map(|login| bench.count_of(login, path)).collect();
    let began = Instant::now();
    // 9 s, and longer if the computer lets nothing run in between.
    for _ in 0..300 {
        for busy in ["OPTIONS0N", "OPTIONS1N"] {
            bench
                .key_streams
                .send(busy, &json!({"e": "ACCOUNT_UPDATE"}));
        }
        bench.settle(Duration::from_millis(30)).await;
        assert_eq!(bench.see(2, item, KEY_POS_CURRENT), live(30_000_000));
    }
    let loads: Vec<usize> = (0..3)
        .map(|login| bench.count_of(login, path) - before[login])
        .collect();
    // Options wait 3 times 400 ms between two loads for events.
    let most = |apart: u128| usize::try_from(began.elapsed().as_millis() / apart).unwrap() + 2;
    let is_bounded = |n: &usize| (4..=most(1_200)).contains(n);
    assert!(loads[..2].iter().all(is_bounded), "{loads:?}");
    // Its regular load, which the weight of three logins puts 8 s apart.
    assert!((1..=most(8_000)).contains(&loads[2]), "{loads:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_signature_is_learnt_and_portfolio_margin_signs_at_once() {
    let mut setup = Setup {
        pace: &RENEWING,
        ..Setup::default()
    };
    setup.accounts[0].wants_signature = vec![UM];
    let mut bench = Bench::start(setup).await;
    bench.wait_streams("USDM", 1).await;
    bench.wait_keyed("PUT", UM, 1).await;
    let keyed = bench.state(|state| state.keyed.clone());
    let of_um: Vec<&(String, String, String)> =
        keyed.iter().filter(|(_, path, _)| path == UM).collect();
    assert_eq!(of_um[0].2, "");
    assert!(of_um[1..].iter().all(|(.., q)| q.contains("signature=")));
    let of_cm = keyed.iter().filter(|(_, path, _)| path == CM);
    assert!(of_cm.clone().count() > 0 && of_cm.clone().all(|(.., q)| q.is_empty()));
    bench.assert_no_violations();
    bench.assert_no_secrets();

    let mut setup = Setup {
        pace: &RENEWING,
        ..Setup::default()
    };
    setup.accounts[0].info["isPortfolioMarginRetailEnabled"] = json!(true);
    setup.accounts[0].portfolio = json!({"accountType": "PM_2"});
    let mut portfolio = Bench::start(setup).await;
    portfolio.wait_keyed("PUT", PORTFOLIO_KEY, 1).await;
    let keyed = portfolio.state(|state| state.keyed.clone());
    for (method, path, query) in keyed {
        assert!(query.starts_with("recvWindow="), "{method} {path} {query}");
        assert!(query.contains("&signature="), "{method} {path}");
    }
    portfolio.assert_no_violations();
    portfolio.assert_no_secrets();
}
