//! The program with two logins, a hub for each, and the invented exchange.

use std::sync::{Arc, Mutex, Once, PoisonError};
use std::time::Duration;

use hw_crypto_priv::test_support::{FakeExchange, FakeStream, Hub, Seen};
use hw_crypto_priv::{Directory, Settings};
use hw_types::complete_load::{CASH, POSITIONS};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_POS_CURRENT, KEY_POS_VM};
use hw_types::KeyId;
use serde_json::{json, Value};
use tokio::task::JoinSet;

use super::Folder;
use crate::api::{Shared, EXCHANGE};
use crate::session::Pace;

mod cases;
mod fake;
mod messages;
mod review;

use fake::{coin, key_text, position, Fake, Instead, UIDS};

/// Everything happens at once, but in the same order as usual.
const FAST: Pace = Pace {
    beat: Duration::from_millis(10),
    check: Duration::from_millis(300),
    longest_trust: Duration::from_secs(10),
    positions: Duration::from_millis(200),
    balances: Duration::from_millis(300),
    gap: Duration::from_millis(50),
    patience: Duration::from_secs(5),
    silence: Duration::from_secs(8),
    retry: [Duration::from_millis(20), Duration::from_millis(60)],
    longest_retry: Duration::from_millis(500),
    refused: Duration::from_secs(600),
    time: Duration::from_secs(1),
    start: Duration::from_millis(1),
    after_news: Duration::from_millis(100),
    accept_anyway: Duration::from_secs(60),
    proof_retry: [Duration::from_millis(100), Duration::from_secs(1)],
    calm: Duration::from_secs(1),
};
const UNIT: i64 = 100_000_000;
/// How often the tests look, up to 20 s. The computer can be busy.
const LOOKS: usize = 1_000;
const LOOK: Duration = Duration::from_millis(20);

/// Everything that any test logs. Of the websocket library only what the program can print: below
/// that it writes whole messages.
struct Log(Mutex<String>);

static LOG: Log = Log(Mutex::new(String::new()));

impl log::Log for Log {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        !metadata.target().contains("tungstenite") || metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            all.push_str(&format!("{} {}\n", record.target(), record.args()));
        }
    }

    fn flush(&self) {}
}

fn logged(text: &str) -> bool {
    let all = LOG.0.lock().unwrap_or_else(PoisonError::into_inner);
    all.contains(text)
}

/// Wait until `is_there`.
async fn until(what: &str, mut is_there: impl FnMut() -> bool) {
    for _ in 0..LOOKS {
        if is_there() {
            return;
        }
        tokio::time::sleep(LOOK).await;
    }
    panic!("{what} has not happened");
}

struct World {
    pace: &'static Pace,
    /// The request limit of each login, if it is to be a small one.
    credits: Option<u32>,
    /// The first account shows only balances.
    is_limited: bool,
    socket: Arc<FakeStream>,
    exchange: Arc<Mutex<Fake>>,
    hubs: [Hub; 2],
    folder: Folder,
    server: FakeExchange,
    /// The sessions of the program.
    program: JoinSet<anyhow::Result<()>>,
}

impl World {
    async fn new() -> Self {
        static LOGGER: Once = Once::new();
        LOGGER.call_once(|| {
            log::set_logger(&LOG).unwrap();
            log::set_max_level(log::LevelFilter::Trace);
        });
        let exchange = Arc::new(Mutex::new(Fake::new()));
        let state = Arc::clone(&exchange);
        let hear = move |connection, text: &str| state.lock().unwrap().hear(connection, text);
        Self {
            pace: &FAST,
            credits: None,
            is_limited: false,
            socket: Arc::new(FakeStream::start(hear).await.unwrap()),
            exchange,
            hubs: [301, 302].map(|source| Hub::new(source).unwrap()),
            folder: Folder::new(),
            server: FakeExchange::start(fake::instruments).await.unwrap(),
            program: JoinSet::new(),
        }
    }

    /// Start the program. `keys` says which logins have the right secret.
    async fn start(&mut self, network: &str, keys: [bool; 2]) {
        self.stop().await;
        let sessions = crate::sessions(self.shared(network, keys), self.pace).unwrap();
        for session in sessions {
            self.program.spawn(session.run());
        }
    }

    /// The settings and files of such a start.
    fn shared(&mut self, network: &str, keys: [bool; 2]) -> Shared {
        let account = |number: usize| {
            let (uid, owner) = (UIDS[number], number + 1);
            format!("[[account]]\ncode = \"{uid}\"\nowner = \"C{owner}\"\naccount = \"DB_1\"\n")
        };
        let scope = if self.is_limited {
            "scope = \"limits\"\n"
        } else {
            ""
        };
        let accounts = [&account(0), scope, &account(1)].concat();
        let accounts = self.folder.write("accounts.toml", &accounts);
        let accounts = accounts.display();
        let mut text = format!("network = \"{network}\"\naccounts = \"{accounts}\"\n");
        for (number, (is_right, hub)) in keys.into_iter().zip(&self.hubs).enumerate() {
            let key = self
                .folder
                .write(&format!("key{number}.toml"), &key_text(number, is_right));
            text.push_str(&format!(
                "[[login]]\nname = \"a{number}\"\nregion = \"global\"\nkey_file = \"{}\"\n\
                 shm_path = \"{}\"\nsource_id = {}\n",
                key.display(),
                hub.path().display(),
                301 + number
            ));
        }
        let config = self.folder.write("deribit.toml", &text);
        let settings = Settings::load(&config, &EXCHANGE).unwrap();
        let directory = Directory::load(&settings.accounts, &EXCHANGE).unwrap();
        let shared = Shared::new(settings, directory).unwrap();
        let mut shared = shared.at(self.server.host(), self.socket.address());
        if let Some(credits) = self.credits {
            shared.credits = std::num::NonZeroU32::new(credits).unwrap();
        }
        shared
    }

    /// No session runs any more afterwards, and the rings are free. One in the middle of a step
    /// would still write, also into the ring of a new `hw-core`.
    async fn stop(&mut self) {
        self.program.abort_all();
        while let Some(ended) = self.program.join_next().await {
            assert!(ended.unwrap_err().is_cancelled());
        }
    }

    async fn started() -> Self {
        let mut world = Self::new().await;
        world.start("mainnet", [true, true]).await;
        world.wait_loaded(0).await;
        world.wait_loaded(1).await;
        world
    }

    fn change(&self, change: impl FnOnce(&mut Fake)) {
        change(&mut self.exchange.lock().unwrap());
    }

    fn instead(&self, method: &'static str, number: usize, instead: Instead) {
        self.change(|fake| {
            fake.instead.insert((method, number), instead);
        });
    }

    fn usual(&self) {
        self.change(|fake| fake.instead.clear());
    }

    /// Send a message of a channel over the connection of a login.
    fn tell(&self, number: usize, channel: &str, data: Value) {
        let message = json!({"jsonrpc": "2.0", "method": "subscription",
            "params": {"channel": channel, "data": data}});
        let connection = self.connection(number).unwrap();
        self.socket.send(connection, &message.to_string());
    }

    /// Wait for the answers that are kept back.
    async fn wait_held(&self) {
        until("a kept answer", || {
            !self.exchange.lock().unwrap().held.is_empty()
        })
        .await;
    }

    fn release(&self) {
        let held = std::mem::take(&mut self.exchange.lock().unwrap().held);
        for (connection, answer) in held {
            self.socket.send(connection, &answer);
        }
    }

    fn path(number: usize, item: &str) -> String {
        format!("PRIV.C{}.DB_1.{item}", number + 1)
    }

    fn value(&mut self, number: usize, item: &str, key: KeyId) -> Option<Seen> {
        self.hubs[number].drain();
        self.hubs[number].see(&Self::path(number, item), key)
    }

    fn see(&mut self, number: usize, item: &str) -> Option<Seen> {
        let key = match item {
            _ if item.starts_with("CASH_TOTAL") => KEY_CASH_EQUITY,
            _ if item.starts_with("CASH") => KEY_CASH_CURRENT,
            _ => KEY_POS_CURRENT,
        };
        self.value(number, item, key)
    }

    /// Wait until the hub sees this.
    async fn wait(&mut self, number: usize, item: &str, expected: Option<Seen>) {
        for _ in 0..LOOKS {
            if self.see(number, item) == expected {
                return;
            }
            tokio::time::sleep(LOOK).await;
        }
        let seen = self.see(number, item);
        panic!("{item} of {number} is {seen:?} and not {expected:?}");
    }

    async fn wait_loaded(&mut self, number: usize) {
        for _ in 0..LOOKS {
            self.hubs[number].drain();
            let kinds = if self.is_limited && number == 0 {
                CASH
            } else {
                POSITIONS | CASH
            };
            if self.hubs[number].complete() == Some(kinds) {
                return;
            }
            tokio::time::sleep(LOOK).await;
        }
        panic!("not loaded: {:?}", self.hubs[number].complete());
    }

    /// How often the key with this number has asked for `method`.
    fn asked(&self, number: usize, method: &str) -> usize {
        let fake = self.exchange.lock().unwrap();
        let of_key = fake
            .asked
            .iter()
            .filter(|(n, m)| *n == number && m == method);
        of_key.count()
    }

    /// Wait until it has asked so many more times.
    async fn wait_asked(&self, number: usize, method: &str, more: usize) {
        let wanted = self.asked(number, method) + more;
        until(method, || self.asked(number, method) >= wanted).await;
    }

    /// The newest connection of a login.
    fn connection(&self, number: usize) -> Option<usize> {
        let fake = self.exchange.lock().unwrap();
        let mut newest = fake.connections.iter().rev();
        newest
            .find(|(_, of)| **of == number)
            .map(|(connection, _)| *connection)
    }

    /// No key, secret, token, signature, account number or text of the exchange may be in the log.
    fn check_log(&self) {
        assert!(!logged("HIDDEN"));
        assert!(UIDS.iter().all(|uid| !logged(&uid.to_string())));
        let fake = self.exchange.lock().unwrap();
        assert!(!fake.signatures.is_empty());
        assert!(fake.signatures.iter().all(|s| s.len() == 64 && !logged(s)));
    }
}

fn live(size: i64) -> Option<Seen> {
    Some(Seen::Live(size * UNIT))
}

fn stale(size: i64) -> Option<Seen> {
    Some(Seen::Stale(Some(size * UNIT)))
}

const CLOSED: Option<Seen> = Some(Seen::Closed);
