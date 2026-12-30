use hw_types::account::account_status;
use hw_types::complete_load::{CASH, POSITIONS};
use hw_types::keys::{
    KEY_CASH_DEBT, KEY_POS_AVG_PRICE, KEY_POS_LIQ_PRICE, KEY_QTY_DECIMALS, KEY_STATUS,
};
use tokio::time::advance;

use super::*;
use crate::item::{balance_item, position_item, Margin, Slot};
use crate::settings::Exchange;
use crate::test_support::{Hub, Seen};
use crate::Directory;

const SOURCE: u16 = 201;
const SECOND: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Wallet {
    Contracts,
    Trading,
    Funding,
}

const ALL: [Wallet; 3] = [Wallet::Contracts, Wallet::Trading, Wallet::Funding];

impl Part for Wallet {
    fn kind(self) -> Kind {
        match self {
            Self::Contracts => Kind::Position,
            Self::Trading | Self::Funding => Kind::Cash,
        }
    }

    fn looks(self) -> u32 {
        match self {
            Self::Contracts => 2,
            Self::Trading | Self::Funding => 1,
        }
    }

    fn longest_silence(self) -> Duration {
        30 * SECOND
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Thing {
    Position(String, Slot, Margin),
    Coin(Wallet, String),
}

impl Holding for Thing {
    type Part = Wallet;

    fn part(&self) -> Wallet {
        match self {
            Self::Position(..) => Wallet::Contracts,
            Self::Coin(wallet, _) => *wallet,
        }
    }

    fn item(&self) -> String {
        match self {
            Self::Position(symbol, slot, margin) => position_item(symbol, None, *slot, *margin),
            Self::Coin(Wallet::Funding, coin) => balance_item("FUND", coin),
            Self::Coin(_, coin) => balance_item("UTA", coin),
        }
    }

    fn names(&self) -> Names {
        let (Self::Position(code, ..) | Self::Coin(_, code)) = self;
        let code = code.clone();
        Names {
            code,
            ..Names::default()
        }
    }
}

fn position(symbol: &str) -> Thing {
    Thing::Position(symbol.to_string(), Slot::Net, Margin::Cross)
}

fn coin(name: &str) -> Thing {
    Thing::Coin(Wallet::Trading, name.to_string())
}

fn open(holding: Thing, mark: u64, size: i64) -> Row<Thing> {
    let key = match holding {
        Thing::Position(..) => KEY_POS_CURRENT,
        Thing::Coin(..) => KEY_CASH_CURRENT,
    };
    let values = vec![(KEY_QTY_DECIMALS, Some(0)), (key, Some(size))];
    let (mark, state) = (Some(mark), State::Open(values));
    Row {
        holding,
        mark,
        state,
    }
}

fn row(holding: Thing, mark: u64, state: State) -> Row<Thing> {
    let mark = Some(mark);
    Row {
        holding,
        mark,
        state,
    }
}

struct Bench {
    table: Table<Thing>,
    hub: Hub,
}

impl Bench {
    fn new(scope: &str) -> Self {
        let exchange = Exchange {
            name: "invented",
            account_mark: "IV_",
            regions: &["global"],
            has_passphrase: false,
            has_ed25519: false,
        };
        let hub = Hub::new(SOURCE).unwrap();
        let file = hub.path().with_extension("toml");
        let text = "[[account]]\ncode = \"7\"\nowner = \"C001\"\naccount = \"IV_1\"\nscope = ";
        std::fs::write(&file, format!("{text}\"{scope}\"\n")).unwrap();
        let directory = Directory::load(&file, &exchange).unwrap();
        std::fs::remove_file(&file).unwrap();
        let account = directory.claim("a1", "7").unwrap();
        let out = Publisher::new(hub.path().to_path_buf(), SOURCE);
        let mut table = Table::new("a1", account, out, &ALL);
        table.begin();
        Self { table, hub }
    }

    /// With BTC 5, ETH 7 and 100 USDT.
    async fn loaded() -> Self {
        let mut bench = Self::new("full");
        for _ in 0..2 {
            bench.contracts(&[("BTC", 1, 5), ("ETH", 1, 7)]).await;
        }
        bench.load(Wallet::Trading, vec![open(coin("USDT"), 1, 100)]);
        bench.load(Wallet::Funding, Vec::new());
        assert_eq!(bench.hub.complete(), Some(POSITIONS | CASH));
        bench
    }

    fn serve(&mut self) {
        assert!(self.table.service());
        self.hub.drain();
    }

    fn update(&mut self, row: Row<Thing>) {
        self.table.update(row);
        self.serve();
    }

    fn load_as(&mut self, part: Wallet, rows: Vec<Row<Thing>>, is_whole: bool) -> Corrections {
        let asked = Instant::now();
        let load = Load {
            asked,
            rows,
            is_whole,
        };
        let corrections = self.table.load(part, load);
        self.serve();
        corrections
    }

    fn load(&mut self, part: Wallet, rows: Vec<Row<Thing>>) -> Corrections {
        self.load_as(part, rows, true)
    }

    /// A whole load of positions, a second later.
    async fn contracts(&mut self, rows: &[(&str, u64, i64)]) -> Corrections {
        advance(SECOND).await;
        let rows = rows
            .iter()
            .map(|(symbol, mark, size)| open(position(symbol), *mark, *size));
        self.load(Wallet::Contracts, rows.collect())
    }

    fn see(&self, item: &str) -> Option<Seen> {
        let key = if item.starts_with("POS_") {
            KEY_POS_CURRENT
        } else {
            KEY_CASH_CURRENT
        };
        self.hub.see(&format!("PRIV.C001.IV_1.{item}"), key)
    }
}

const fn live(size: i64) -> Option<Seen> {
    Some(Seen::Live(size))
}

const fn stale(size: i64) -> Option<Seen> {
    Some(Seen::Stale(Some(size)))
}

const CLOSED: Option<Seen> = Some(Seen::Closed);

#[tokio::test(start_paused = true)]
async fn the_newest_state_wins_whatever_comes_first() {
    let mut bench = Bench::loaded().await;
    assert_eq!(bench.see("POS_BTC"), live(5));
    let names = bench.hub.names("PRIV.C001.IV_1.POS_BTC").unwrap();
    assert_eq!(names.code, "BTC");

    let asked_before = Instant::now();
    advance(SECOND).await;
    bench.update(open(position("BTC"), 3, 6));
    // Late, and twice.
    bench.update(open(position("BTC"), 2, 9));
    bench.update(open(position("BTC"), 3, 6));
    assert_eq!(bench.see("POS_BTC"), live(6));
    // An answer from before the message, with an older row and without a new position.
    bench.update(open(position("SOL"), 1, 1));
    let rows = vec![open(position("BTC"), 1, 5), open(position("ETH"), 1, 7)];
    for _ in 0..3 {
        let (asked, rows) = (asked_before, rows.clone());
        let load = Load {
            asked,
            rows,
            is_whole: true,
        };
        assert_eq!(
            bench.table.load(Wallet::Contracts, load),
            Corrections::default()
        );
    }
    bench.serve();
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("POS_SOL")),
        (live(6), live(1))
    );
}

#[tokio::test(start_paused = true)]
async fn a_load_corrects_a_lost_message() {
    let mut bench = Bench::loaded().await;
    let corrections = bench.contracts(&[("BTC", 2, 8), ("ETH", 1, 7)]).await;
    assert_eq!((corrections.sizes, corrections.closed), (1, 0));
    assert_eq!(bench.see("POS_BTC"), live(8));
}

#[tokio::test(start_paused = true)]
async fn a_missing_holding_is_closed_only_after_enough_loads() {
    let mut bench = Bench::loaded().await;
    let only_btc = [("BTC", 1, 5)];
    assert_eq!(bench.contracts(&only_btc).await.closed, 0);
    assert_eq!(bench.see("POS_ETH"), live(7));
    // It is there again, so the count begins anew.
    bench.contracts(&[("BTC", 1, 5), ("ETH", 1, 7)]).await;
    assert_eq!(bench.contracts(&only_btc).await.closed, 0);
    // A message about it is newer than the first look.
    advance(SECOND).await;
    bench.update(open(position("ETH"), 2, 8));
    assert_eq!(bench.contracts(&only_btc).await.closed, 0);
    assert_eq!(bench.contracts(&only_btc).await.closed, 1);
    assert_eq!(bench.see("POS_ETH"), CLOSED);

    // Closed ones are not sent again and again.
    let updates = |bench: &Bench| bench.hub.updates("PRIV.C001.IV_1.POS_ETH");
    let before = updates(&bench);
    bench.contracts(&only_btc).await;
    assert_eq!(updates(&bench), before);

    // It was a mistake after all, and the mark has not changed.
    let corrections = bench.contracts(&[("BTC", 1, 5), ("ETH", 2, 8)]).await;
    assert_eq!(corrections.reopened, 1);
    assert_eq!(bench.see("POS_ETH"), live(8));

    // Opened again by the client.
    for _ in 0..2 {
        bench.contracts(&only_btc).await;
    }
    assert_eq!(bench.see("POS_ETH"), CLOSED);
    let corrections = bench.contracts(&[("BTC", 1, 5), ("ETH", 3, 1)]).await;
    assert_eq!(corrections, Corrections::default());
    assert_eq!(bench.see("POS_ETH"), live(1));
}

#[tokio::test(start_paused = true)]
async fn a_late_row_does_not_bring_back_what_a_message_has_closed() {
    let mut bench = Bench::loaded().await;
    bench.update(row(position("BTC"), 4, State::Closed));
    assert_eq!(bench.see("POS_BTC"), CLOSED);
    bench.update(open(position("BTC"), 3, 5));
    bench.contracts(&[("BTC", 4, 5), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), CLOSED);
    bench.update(open(position("BTC"), 5, 2));
    assert_eq!(bench.see("POS_BTC"), live(2));
    // One that was never there makes no path.
    bench.update(row(position("XRP"), 1, State::Closed));
    assert_eq!(bench.see("POS_XRP"), None);
}

#[tokio::test(start_paused = true)]
async fn a_row_that_is_not_understood_is_stale_but_present() {
    let mut bench = Bench::loaded().await;
    for _ in 0..3 {
        let unclear = row(position("BTC"), 1, State::Unclear);
        bench.load(
            Wallet::Contracts,
            vec![unclear, open(position("ETH"), 1, 7)],
        );
    }
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("POS_ETH")),
        (stale(5), live(7))
    );
    // The same mark, but readable now.
    bench.contracts(&[("BTC", 1, 5), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(5));

    let no_mark = Row {
        mark: None,
        ..open(position("BTC"), 0, 6)
    };
    bench.update(no_mark);
    assert_eq!(bench.see("POS_BTC"), stale(5));
    let twice = vec![open(position("BTC"), 9, 6), open(position("BTC"), 9, 7)];
    bench.load(Wallet::Contracts, twice);
    assert_eq!(bench.see("POS_BTC"), stale(5));
}

#[tokio::test(start_paused = true)]
async fn a_load_with_a_gap_closes_nothing() {
    let mut bench = Bench::loaded().await;
    for _ in 0..3 {
        advance(SECOND).await;
        let rows = vec![open(position("BTC"), 1, 5)];
        assert_eq!(bench.load_as(Wallet::Contracts, rows, false).closed, 0);
    }
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("POS_ETH")),
        (live(5), stale(7))
    );
    // A row of another wallet proves that the answer was not understood.
    let rows = vec![open(position("BTC"), 1, 5), open(coin("USDT"), 2, 1)];
    bench.load(Wallet::Contracts, rows);
    assert_eq!(
        (bench.see("POS_ETH"), bench.see("CASH_UTA_USDT")),
        (stale(7), live(100))
    );
}

#[tokio::test(start_paused = true)]
async fn a_kind_is_complete_only_when_all_of_it_is_known() {
    let mut bench = Bench::new("full");
    bench.load(Wallet::Trading, vec![open(coin("USDT"), 1, 100)]);
    bench.load_as(Wallet::Funding, Vec::new(), false);
    bench.contracts(&[("BTC", 1, 5)]).await;
    // The second look shows one more, so the first was not everything.
    bench.contracts(&[("BTC", 1, 5), ("ETH", 1, 7)]).await;
    assert_eq!(
        (bench.hub.complete(), bench.table.is_loaded()),
        (None, false)
    );
    bench.contracts(&[("BTC", 1, 5), ("ETH", 1, 7)]).await;
    // Something in the funding wallet was not understood.
    assert_eq!(bench.hub.complete(), Some(POSITIONS));
    assert!(bench.table.is_loaded());
    assert_eq!(bench.see("CASH_UTA_USDT"), live(100));
    let status = |bench: &Bench| bench.hub.see("PRIV.C001.IV_1.ACCOUNT", KEY_STATUS);
    assert_eq!(status(&bench), live(account_status::INCOMPLETE));
    // Later it is.
    bench.load(Wallet::Funding, Vec::new());
    assert_eq!(bench.hub.complete(), Some(POSITIONS | CASH));
    assert_eq!(status(&bench), live(account_status::COMPLETE));
}

#[tokio::test(start_paused = true)]
async fn after_a_loss_only_what_is_confirmed_is_live() {
    let mut bench = Bench::loaded().await;
    bench.table.lose();
    bench.serve();
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("CASH_UTA_USDT")),
        (stale(5), stale(100))
    );
    assert_eq!(bench.hub.complete(), None);

    bench.table.begin();
    bench.contracts(&[("BTC", 1, 5)]).await;
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("POS_ETH")),
        (live(5), stale(7))
    );
    bench.contracts(&[("BTC", 1, 5)]).await;
    assert_eq!(bench.see("POS_ETH"), CLOSED);
    bench.load(Wallet::Trading, vec![open(coin("USDT"), 1, 100)]);
    assert!(!bench.table.is_loaded());
    bench.load(Wallet::Funding, Vec::new());
    assert_eq!(bench.hub.complete(), Some(POSITIONS | CASH));
    assert_eq!(
        (bench.see("POS_ETH"), bench.see("CASH_UTA_USDT")),
        (CLOSED, live(100))
    );
}

#[tokio::test(start_paused = true)]
async fn silence_makes_one_part_stale_until_the_next_load() {
    let mut bench = Bench::loaded().await;
    advance(20 * SECOND).await;
    bench.load(Wallet::Trading, vec![open(coin("USDT"), 1, 100)]);
    advance(15 * SECOND).await;
    // With slower loads the limit is longer.
    assert!(!bench.table.check_silence(Wallet::Contracts, 2));
    assert!(bench.table.check_silence(Wallet::Contracts, 1));
    assert!(!bench.table.check_silence(Wallet::Contracts, 1));
    assert!(!bench.table.check_silence(Wallet::Trading, 1));
    bench.serve();
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("CASH_UTA_USDT")),
        (stale(5), live(100))
    );
    bench.contracts(&[("BTC", 1, 5), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(5));
}

#[tokio::test(start_paused = true)]
async fn directions_and_margins_have_paths_of_their_own() {
    let mut bench = Bench::loaded().await;
    let of = |slot, margin| Thing::Position("SOL".to_string(), slot, margin);
    for (slot, margin, size) in [
        (Slot::Long, Margin::Cross, 1),
        (Slot::Short, Margin::Cross, -2),
        (Slot::Long, Margin::Isolated, 3),
    ] {
        bench.update(open(of(slot, margin), 1, size));
    }
    assert_eq!(bench.see("POS_SOL_L"), live(1));
    assert_eq!(bench.see("POS_SOL_S"), live(-2));
    assert_eq!(bench.see("POS_SOL_L_I"), live(3));
    // The account changes to one position for both directions.
    for _ in 0..2 {
        bench
            .contracts(&[("BTC", 1, 5), ("ETH", 1, 7), ("SOL", 2, 2)])
            .await;
    }
    for gone in ["POS_SOL_L", "POS_SOL_S", "POS_SOL_L_I"] {
        assert_eq!(bench.see(gone), CLOSED, "{gone}");
    }
    assert_eq!(bench.see("POS_SOL"), live(2));
}

#[tokio::test(start_paused = true)]
async fn two_holdings_with_one_path_are_stale_until_one_is_gone() {
    let mut bench = Bench::loaded().await;
    bench.update(open(position("A.B"), 1, 1));
    assert_eq!(bench.see("POS_A_B"), live(1));
    bench.update(open(position("A/B"), 1, 2));
    assert_eq!(bench.see("POS_A_B"), stale(1));
    bench.update(row(position("A.B"), 2, State::Closed));
    assert_eq!(bench.see("POS_A_B"), live(2));
}

#[tokio::test(start_paused = true)]
async fn a_value_that_is_no_longer_given_is_taken_away() {
    let mut bench = Bench::loaded().await;
    let with = |mark, price| {
        let values = vec![(KEY_POS_CURRENT, Some(1)), (KEY_POS_LIQ_PRICE, price)];
        row(position("SOL"), mark, State::Open(values))
    };
    let price = |bench: &Bench, key| bench.hub.see("PRIV.C001.IV_1.POS_SOL", key);
    bench.update(with(1, Some(50)));
    assert_eq!(price(&bench, KEY_POS_LIQ_PRICE), live(50));
    bench.update(with(2, None));
    assert_eq!(price(&bench, KEY_POS_LIQ_PRICE), live(0));
    for never in [KEY_POS_AVG_PRICE, KEY_CASH_DEBT] {
        assert_eq!(price(&bench, never), None);
    }
}

#[tokio::test(start_paused = true)]
async fn an_account_for_limits_shows_no_positions() {
    let mut bench = Bench::new("limits");
    bench.load(Wallet::Trading, vec![open(coin("USDT"), 1, 100)]);
    bench.load(Wallet::Funding, Vec::new());
    bench.contracts(&[("BTC", 1, 5)]).await;
    bench.update(open(position("BTC"), 2, 6));
    assert_eq!(bench.see("POS_BTC"), None);
    assert_eq!(
        bench.hub.holdings().collect::<Vec<_>>(),
        ["PRIV.C001.IV_1.CASH_UTA_USDT"]
    );
    assert_eq!(bench.hub.complete(), Some(CASH));
}

#[tokio::test(start_paused = true)]
async fn a_restarted_hub_gets_everything_again() {
    let mut bench = Bench::loaded().await;
    bench.update(row(position("ETH"), 2, State::Closed));
    bench.hub.restart().unwrap();
    bench.serve();
    assert_eq!(
        (bench.see("POS_BTC"), bench.see("CASH_UTA_USDT")),
        (live(5), live(100))
    );
    assert_eq!(bench.see("POS_ETH"), CLOSED);
    assert_eq!(bench.hub.complete(), Some(POSITIONS | CASH));
}

#[tokio::test(start_paused = true)]
async fn it_tells_what_a_stream_lacks_and_what_a_load_leaves_open() {
    let mut bench = Bench::loaded().await;
    bench.contracts(&[("BTC", 2, 5), ("ETH", 2, 7)]).await;
    let listed = BTreeSet::from([position("BTC")]);
    let missing = bench.table.missing(Wallet::Contracts, &listed);
    assert_eq!(missing, BTreeSet::from([position("ETH")]));
    bench.table.doubt(&position("ETH"));
    bench.serve();
    assert!(matches!(bench.see("POS_ETH"), Some(Seen::Stale(_))));
    assert!(!bench.table.is_in_doubt(Wallet::Contracts));
    bench.contracts(&[("BTC", 2, 5)]).await;
    assert!(bench.table.is_in_doubt(Wallet::Contracts));
    bench.contracts(&[("BTC", 2, 5)]).await;
    assert!(!bench.table.is_in_doubt(Wallet::Contracts));
    assert!(bench.table.missing(Wallet::Contracts, &listed).is_empty());
}

fn status(bench: &Bench) -> Option<Seen> {
    bench.hub.see("PRIV.C001.IV_1.ACCOUNT", KEY_STATUS)
}

/// A deposit or a first position of a part without holdings would not be seen.
#[tokio::test(start_paused = true)]
async fn a_silent_part_without_holdings_makes_the_account_incomplete() {
    let mut bench = Bench::loaded().await;
    assert_eq!(status(&bench), live(account_status::COMPLETE));
    advance(31 * SECOND).await;
    assert!(bench.table.check_silence(Wallet::Funding, 1));
    bench.serve();
    assert_eq!(status(&bench), live(account_status::INCOMPLETE));
    bench.table.hear(Wallet::Funding);
    bench.serve();
    assert_eq!(status(&bench), live(account_status::COMPLETE));
}

#[tokio::test(start_paused = true)]
async fn an_unchanged_repeat_does_not_keep_an_ended_holding() {
    let mut bench = Bench::loaded().await;
    let only_btc = [("BTC", 1, 5)];
    for _ in 0..2 {
        bench.update(open(position("ETH"), 1, 7));
        // An older one is no news either.
        bench.update(open(position("ETH"), 0, 3));
        bench.contracts(&only_btc).await;
    }
    assert_eq!(bench.see("POS_ETH"), CLOSED);
    // It is still repeated, and stays closed.
    bench.update(open(position("ETH"), 1, 7));
    assert_eq!(bench.see("POS_ETH"), CLOSED);
    // A real change opens it again.
    bench.update(open(position("ETH"), 2, 7));
    assert_eq!(bench.see("POS_ETH"), live(7));
}

#[tokio::test(start_paused = true)]
async fn a_part_that_never_loads_ends_the_load_with_a_gap() {
    let mut bench = Bench::new("full");
    for _ in 0..3 {
        advance(11 * SECOND).await;
        // The stream has news of it, but no load comes.
        bench.table.hear(Wallet::Funding);
        bench.load(Wallet::Trading, vec![open(coin("USDT"), 1, 100)]);
        bench.contracts(&[("BTC", 1, 5)]).await;
        bench.table.check_silence(Wallet::Funding, 1);
    }
    bench.serve();
    assert!(bench.table.is_loaded());
    assert_eq!(bench.hub.complete(), Some(POSITIONS));
    assert_eq!(status(&bench), live(account_status::INCOMPLETE));
    bench.load(Wallet::Funding, Vec::new());
    assert_eq!(bench.hub.complete(), Some(POSITIONS | CASH));
    assert_eq!(status(&bench), live(account_status::COMPLETE));
}

#[tokio::test(start_paused = true)]
async fn loads_overrule_a_message_after_three_in_a_row() {
    let mut bench = Bench::loaded().await;
    advance(SECOND).await;
    bench.update(open(position("BTC"), 9, 6));
    for size in [5, 5] {
        bench.contracts(&[("BTC", 2, size), ("ETH", 1, 7)]).await;
    }
    // One that agrees starts the count again.
    bench.contracts(&[("BTC", 2, 6), ("ETH", 1, 7)]).await;
    for _ in 0..2 {
        bench.contracts(&[("BTC", 2, 5), ("ETH", 1, 7)]).await;
    }
    assert_eq!(bench.see("POS_BTC"), live(6));
    bench.contracts(&[("BTC", 2, 5), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(5));
    // The old message is repeated, and loads go on to decide.
    bench.update(open(position("BTC"), 9, 6));
    assert_eq!(bench.see("POS_BTC"), live(5));
    bench.contracts(&[("BTC", 3, 4), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(4));
    // A newer message wins again.
    bench.update(open(position("BTC"), 10, 8));
    bench.contracts(&[("BTC", 3, 4), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(8));
}

/// An adapter lists a holding without values so that it is not closed, and says nothing else.
#[tokio::test(start_paused = true)]
async fn a_row_without_values_never_overrules_a_message() {
    let mut bench = Bench::loaded().await;
    advance(SECOND).await;
    bench.update(open(position("BTC"), 9, 6));
    for _ in 0..5 {
        advance(SECOND).await;
        let kept = row(position("BTC"), 0, State::Open(Vec::new()));
        let corrections = bench.load(Wallet::Contracts, vec![kept, open(position("ETH"), 1, 7)]);
        assert_eq!(corrections, Corrections::default());
    }
    assert_eq!(bench.see("POS_BTC"), live(6));
}

/// A server that lags says three times that a holding is empty. The next good load takes that
/// back: nothing else would, until the exchange changes the holding.
#[tokio::test(start_paused = true)]
async fn a_good_load_takes_back_an_overruling_that_closed() {
    let mut bench = Bench::loaded().await;
    advance(SECOND).await;
    bench.update(open(position("BTC"), 9, 6));
    for _ in 0..3 {
        advance(SECOND).await;
        let empty = row(position("BTC"), 2, State::Closed);
        bench.load(Wallet::Contracts, vec![empty, open(position("ETH"), 1, 7)]);
    }
    assert_eq!(bench.see("POS_BTC"), CLOSED);
    // Repeats of the overruled message change nothing.
    bench.update(open(position("BTC"), 9, 6));
    assert_eq!(bench.see("POS_BTC"), CLOSED);
    bench.contracts(&[("BTC", 9, 6), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(6));
    // The server and the messages agree again, so messages count again.
    bench.update(open(position("BTC"), 9, 8));
    assert_eq!(bench.see("POS_BTC"), live(8));
}

#[tokio::test(start_paused = true)]
async fn a_good_load_takes_back_an_overruling_to_a_wrong_size() {
    let mut bench = Bench::loaded().await;
    advance(SECOND).await;
    bench.update(open(position("BTC"), 9, 6));
    for _ in 0..3 {
        bench.contracts(&[("BTC", 2, 5), ("ETH", 1, 7)]).await;
    }
    assert_eq!(bench.see("POS_BTC"), live(5));
    bench.contracts(&[("BTC", 9, 6), ("ETH", 1, 7)]).await;
    assert_eq!(bench.see("POS_BTC"), live(6));
    bench.update(open(position("BTC"), 9, 8));
    assert_eq!(bench.see("POS_BTC"), live(8));
}

#[tokio::test(start_paused = true)]
async fn a_position_that_is_really_closed_does_not_come_back_and_forth() {
    let mut bench = Bench::loaded().await;
    advance(SECOND).await;
    bench.update(open(position("BTC"), 9, 6));
    for round in 0..8 {
        advance(SECOND).await;
        let empty = row(position("BTC"), 2, State::Closed);
        bench.load(Wallet::Contracts, vec![empty, open(position("ETH"), 1, 7)]);
        bench.update(open(position("BTC"), 9, 6));
        if round >= 2 {
            assert_eq!(bench.see("POS_BTC"), CLOSED, "{round}");
        }
        // One that lacks it says the same.
        bench.contracts(&[("ETH", 1, 7)]).await;
    }
    assert_eq!(bench.see("POS_BTC"), CLOSED);
}

/// Every load takes longer than the time between two repeats of the last message.
#[tokio::test(start_paused = true)]
async fn repeats_during_every_load_do_not_keep_an_ended_holding() {
    let mut bench = Bench::loaded().await;
    for _ in 0..2 {
        advance(SECOND).await;
        let asked = Instant::now();
        advance(SECOND).await;
        bench.update(open(position("ETH"), 1, 7));
        let load = Load {
            asked,
            rows: vec![open(position("BTC"), 1, 5)],
            is_whole: true,
        };
        bench.table.load(Wallet::Contracts, load);
        bench.serve();
    }
    assert_eq!(bench.see("POS_ETH"), CLOSED);
}

/// One load closes what it lacks here, so any message since it was asked for keeps a holding,
/// also one that says nothing new.
#[tokio::test(start_paused = true)]
async fn a_repeat_during_a_load_keeps_what_one_load_alone_would_close() {
    let mut bench = Bench::loaded().await;
    advance(SECOND).await;
    let asked = Instant::now();
    advance(SECOND).await;
    bench.update(open(coin("USDT"), 1, 100));
    let load = Load {
        asked,
        rows: Vec::new(),
        is_whole: true,
    };
    bench.table.load(Wallet::Trading, load);
    bench.serve();
    assert_eq!(bench.see("CASH_UTA_USDT"), live(100));
}
