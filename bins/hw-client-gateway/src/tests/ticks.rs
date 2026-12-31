//! A client thread whose ticks the test makes, for what depends on their order.

use std::net::IpAddr;

use hw_proto::{encode_subscribe_classes, encode_trade};
use hw_types::stream_class::CLASS_KV;
use mio::{Events, Poll};

use super::access::File;
use super::clients::Ws;
use super::*;
use crate::accept::Newcomer;
use crate::access::Access;
use crate::auth::{Ask, Verdict};
use crate::client::Client;
use crate::private::HubRun;
use crate::server::Server;
use crate::wire::CloseReason;

pub(super) struct Bench {
    pub(super) server: Server<'static>,
    settings: &'static Settings,
    pub(super) shared: &'static Shared,
    door: mpsc::SyncSender<Newcomer>,
    listener: TcpListener,
    poll: Poll,
    events: Events,
}

impl Bench {
    /// There is no hub: the test fills the store.
    pub(super) fn new(settings: Settings, access: Option<Access>) -> Self {
        let (ask, _) = crate::auth::channel();
        Self::asking(&ask, settings, access)
    }

    /// The questions about tokens go to `ask`.
    fn asking(ask: &Ask, settings: Settings, access: Option<Access>) -> Self {
        let settings: &Settings = Box::leak(Box::new(settings));
        let shared: &Shared = Box::leak(Box::new(Shared::new(LIMITS)));
        let (door, lines) = crate::lines(ask);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self {
            server: Server::new(settings, shared, lines, 0).with_access(access),
            settings,
            shared,
            door,
            listener,
            poll: Poll::new().unwrap(),
            events: Events::with_capacity(1024),
        }
    }

    pub(super) fn store(&self) -> Arc<Store> {
        self.shared.store()
    }

    pub(super) fn tick(&mut self) {
        if let Ok((stream, peer)) = self.listener.accept() {
            stream.set_nonblocking(true).unwrap();
            let address = peer.ip();
            self.shared.places.take(address, self.settings).unwrap();
            let stream = mio::net::TcpStream::from_std(stream);
            self.door.send(Newcomer { stream, address }).unwrap();
        }
        self.server.tick(&mut self.poll, &mut self.events).unwrap();
    }

    /// Tick until the other side has done `work`.
    pub(super) fn during<T: Send>(&mut self, work: impl FnOnce(SocketAddr) -> T + Send) -> T {
        let address = self.listener.local_addr().unwrap();
        std::thread::scope(|scope| {
            let other = scope.spawn(move || work(address));
            while !other.is_finished() {
                self.tick();
            }
            other.join().unwrap()
        })
    }
}

pub(super) fn logged_in(address: SocketAddr, token: &str) -> Ws {
    let mut ws = Ws::at(address);
    ws.login(token);
    assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: true, .. }));
    ws
}

#[test]
fn frames_of_the_old_run_of_the_hub_are_not_sent_after_a_restart() {
    let settings = Settings {
        allow_anonymous: true,
        ..settings()
    };
    let mut bench = Bench::new(settings, None);
    let fill = |store: &Store, name: &str, bid| {
        store.apply(0, &path(1, name), 10).unwrap();
        store.apply(0, &values(1, &[(KEY_BID, bid)]), 10).unwrap();
    };
    fill(&bench.shared.store(), "A.B", 5);
    bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_KV, "A.B");
        ws.wait_for_value(1, KEY_BID, 5);
    });
    // All of the new run is there before the thread looks again.
    fill(&bench.shared.replace_store(), "C.D", 6);
    let first = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_KV, "C.D");
        ws.find(|msg| match msg {
            ServerMsg::KvBatch { pairs, .. } => Some(pairs.clone()),
            _ => None,
        })
    });
    assert!(first.contains(&(KEY_BID, 6)), "{first:?}");
}

#[test]
fn the_connection_to_the_hub_ends_as_soon_as_the_client_is_told_to_go() {
    let file = File::with(&[("alice", "show = ['PRIV.ALICE.*']")]);
    let (mut access, _follower) = Access::follow(Watcher::open(file.0.clone()).unwrap(), 1);
    let settings = Settings {
        private: true,
        ..settings()
    };
    let mut bench = Bench::new(settings, access.pop());
    let hub = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = hub.local_addr().unwrap();
    bench.shared.set_hub(Some(HubRun { address, id: 1 }));
    let mut ws = bench.during(|address| {
        let mut ws = logged_in(address, "alice");
        ws.send(|b| encode_subscribe_classes(b, 1, 0, u128::MAX, CLASS_KV, "PRIV.*"));
        ws
    });
    let (mut session, _) = bench.during(|_| hub.accept().unwrap());
    session.set_nonblocking(true).unwrap();
    // A second login ends the connection, which stays open until the client closes it too.
    ws.login("alice");
    let mut chunk = [0; 1024];
    let deadline = Instant::now() + Duration::from_secs(20);
    while !matches!(session.read(&mut chunk), Ok(0)) {
        assert!(Instant::now() < deadline, "still connected");
        bench.tick();
    }
    assert_eq!(bench.shared.places.total(), 1, "the client went first");
}

#[test]
fn a_cut_drops_what_was_not_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut reader = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (stream, peer) = listener.accept().unwrap();
    stream.set_nonblocking(true).unwrap();
    reader.set_nonblocking(true).unwrap();
    let now = Instant::now();
    let address: IpAddr = peer.ip();
    let mut client = Client::new(1, mio::net::TcpStream::from_std(stream), address, now);
    for _ in 0..200_000 {
        encode_trade(&mut client.output.batch, 1, 1, 1, 1, 1, 1, 1, 2);
        client.output.seal();
    }
    let sent = client.flush(now).unwrap();
    assert!(client.output.pending() > 0);
    client.cut(CloseReason::AccessChanged, now);
    let (mut received, mut chunk) = (0, vec![0; 1 << 16]);
    loop {
        let is_gone = client.flush(now).is_err();
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(count) => received += count,
            Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock),
        }
        if is_gone && received >= sent {
            break;
        }
    }
    // At most the frame that says why follows.
    assert!((sent..sent + 100).contains(&received), "{sent} {received}");
}

#[test]
fn with_little_room_for_questions_every_token_is_still_checked_again() {
    const CLIENTS: usize = 8;
    let (logins, asked) = mpsc::sync_channel(CLIENTS);
    let (again, asked_again) = mpsc::sync_channel(1);
    let settings = Settings {
        // All are due all the time, as with a hub that is much too slow.
        recheck: Duration::ZERO,
        ..settings()
    };
    let mut bench = Bench::asking(&Ask { logins, again }, settings, None);
    let _clients = bench.during(move |address| {
        let enter = |i: usize| {
            let mut ws = Ws::at(address);
            ws.login(&i.to_string());
            let check = asked.recv().unwrap();
            check.answer.send((check.client, Verdict::Known)).unwrap();
            assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: true, .. }));
            ws
        };
        (0..CLIENTS).map(enter).collect::<Vec<_>>()
    });
    let mut seen = std::collections::HashSet::new();
    for _ in 0..4 * CLIENTS {
        bench.tick();
        seen.extend(asked_again.try_iter().map(|check| check.token));
    }
    assert_eq!(seen.len(), CLIENTS, "{seen:?}");
}
