#![forbid(unsafe_code)]

//! From the tables of the exchange to values and books.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use anyhow::{ensure, Result};
use hashbrown::{HashMap, HashSet};
use hw_adapter_moex_asts::publisher::InstrumentRef;
use hw_adapter_moex_asts::record::{bad, number, required, text};
use hw_adapter_moex_asts::{Absent, Level, Mapper, Publisher, Record, Request, Scale, Trade};
use hw_mtesrl::BadValue;
use hw_types::keys as key;
use hw_types::keys::KeyId;
use hw_types::InstrumentClass;
use log::warn;
use serde::Deserialize;

const BOARDS: &str = "BOARDS";
const SECURITIES: &str = "SECURITIES";
const BOOK: &str = "EXT_ORDERBOOK";
const INDEXES: &str = "INDEXES";
const TRADES: &str = "ALL_TRADES";
/// Position of `SECURITIES` in the requests.
const SECURITIES_REQUEST: usize = 1;
const DECIMALS: &str = "DECIMALS";
/// More decimals than any price has. Larger numbers do not fit the values.
const MAX_DECIMALS: i64 = 12;

const COUNT: Scale = Scale::Digits(0);
const AMOUNT: Scale = Scale::Digits(2);
const RATE: Scale = Scale::Digits(4);

/// Columns of `SECURITIES` and the keys they are published under. A list and not a search by
/// name, because some names mean something else in `hw-core`: `VALUE`, for example, is there a
/// contributed value.
const COLUMNS: &[(&str, KeyId, Scale)] = &[
    ("STATUS", key::KEY_STATUS, Scale::Letter),
    ("TRADINGSTATUS", key::KEY_TRADINGSTATUS, Scale::Letter),
    ("TRADINGSESSION", key::KEY_TRADINGSESSION, Scale::Letter),
    ("LOTSIZE", key::KEY_LOTSIZE, COUNT),
    ("LOTDIVIDER", key::KEY_LOTDIVIDER, COUNT),
    ("MINSTEP", key::KEY_MINSTEP, Scale::Price),
    ("FACEVALUE", key::KEY_FACEVALUE, AMOUNT),
    ("MATDATE", key::KEY_MATDATE, COUNT),
    ("COUPONVALUE", key::KEY_COUPONVALUE, AMOUNT),
    ("COUPONPERIOD", key::KEY_COUPONPERIOD, COUNT),
    ("NEXTCOUPON", key::KEY_NEXTCOUPON, COUNT),
    ("ACCRUEDINT", key::KEY_ACCRUEDINT, AMOUNT),
    ("PREVPRICE", key::KEY_PREVPRICE, Scale::Price),
    ("PREVWAPRICE", key::KEY_PREVWAPRICE, Scale::Price),
    (
        "PREVLEGALCLOSEPRICE",
        key::KEY_PREVLEGALCLOSEPRICE,
        Scale::Price,
    ),
    ("BIDDEPTHT", key::KEY_BIDDEPTHT, COUNT),
    ("OFFERDEPTHT", key::KEY_OFFERDEPTHT, COUNT),
    ("NUMBIDS", key::KEY_NUMBIDS, COUNT),
    ("NUMOFFERS", key::KEY_NUMOFFERS, COUNT),
    ("OPEN", key::KEY_OPEN, Scale::Price),
    ("HIGH", key::KEY_HIGH, Scale::Price),
    ("LOW", key::KEY_LOW, Scale::Price),
    ("LAST", key::KEY_LAST, Scale::Price),
    ("CHANGE", key::KEY_CHANGE, Scale::Price),
    ("QTY", key::KEY_QTY, COUNT),
    ("TIME", key::KEY_TIME, Scale::Time),
    ("NUMTRADES", key::KEY_NUMTRADES, COUNT),
    ("VOLTODAY", key::KEY_VOLTODAY, COUNT),
    ("VALTODAY", key::KEY_VALTODAY, AMOUNT),
    ("WAPRICE", key::KEY_WAPRICE, Scale::Price),
    ("CLOSEPRICE", key::KEY_CLOSEPRICE, Scale::Price),
    ("LCLOSEPRICE", key::KEY_LCLOSEPRICE, Scale::Price),
    ("LCURRENTPRICE", key::KEY_LCURRENTPRICE, Scale::Price),
    ("MARKETPRICE", key::KEY_MARKETPRICE, Scale::Price),
    ("MARKETPRICETODAY", key::KEY_MARKETPRICETODAY, Scale::Price),
    ("YIELD", key::KEY_YIELD, RATE),
    ("DURATION", key::KEY_DURATION, COUNT),
];

/// The best prices. `hw-core` takes them from the book where there is one, so sending both
/// would let an older value win.
const BEST_COLUMNS: &[(&str, KeyId, Scale)] = &[
    ("BID", key::KEY_BID, Scale::Price),
    ("OFFER", key::KEY_OFFER, Scale::Price),
    ("BIDDEPTH", key::KEY_BIDDEPTH, COUNT),
    ("OFFERDEPTH", key::KEY_OFFERDEPTH, COUNT),
];

/// Columns of `INDEXES`.
const INDEX_COLUMNS: &[(&str, KeyId, Scale)] = &[
    ("CURRENTVALUE", key::KEY_LAST, Scale::Price),
    ("LASTVALUE", key::KEY_PREVPRICE, Scale::Price),
    ("OPENVALUE", key::KEY_OPEN, Scale::Price),
    ("MIN", key::KEY_LOW, Scale::Price),
    ("MAX", key::KEY_HIGH, Scale::Price),
    ("VALTODAY", key::KEY_VALTODAY, AMOUNT),
    ("TIME", key::KEY_TIME, Scale::Time),
];

/// The `[market]` part of the configuration.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MarketConfig {
    #[serde(default)]
    asset_class: AssetClass,
    /// Publish only these boards. Empty: no limit.
    #[serde(default)]
    boards: Vec<String>,
    /// Publish only the boards of these markets, as `BOARDS` assigns them. Empty: no limit.
    #[serde(default)]
    markets: Vec<String>,
    /// Instruments whose order book to open.
    #[serde(default)]
    books: Vec<BookConfig>,
    /// Open one table with the books of all instruments instead.
    #[serde(default)]
    all_books: bool,
    /// Levels per side to ask for. Without it the exchange sends as many as it allows.
    #[serde(default)]
    depth: Option<u8>,
    /// Publish every trade, from the start of the program on.
    #[serde(default)]
    trades: bool,
    /// Publish the indices of this market.
    #[serde(default)]
    indexes: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct BookConfig {
    board: String,
    code: String,
}

/// What the login trades. One login serves one market.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum AssetClass {
    /// Shares, and bonds where a row has a maturity date or a coupon.
    #[default]
    Securities,
    Fx,
}

/// One instrument of `SECURITIES`.
struct Security {
    instrument: InstrumentRef,
    decimals: Option<u8>,
    /// The request that brings its book.
    book: Option<usize>,
    /// A value could not be read. Changes no longer add up to a true state, so only a row
    /// with all columns, or a new load, makes the instrument good again.
    broken: bool,
    /// The latest book could not be read. The next one is a whole book again.
    book_broken: bool,
}

/// One index of `INDEXES`.
struct Index {
    instrument: InstrumentRef,
    decimals: Option<u8>,
    broken: bool,
}

/// Which trades are old. The exchange sends all trades of the day again after every login.
#[derive(Default)]
struct Trades {
    /// The highest number so far.
    last: u64,
    /// While the old trades come: publish only higher numbers than this.
    skip_to: Option<u64>,
}

pub(crate) struct MarketMapper {
    requests: Vec<Request>,
    asset_class: AssetClass,
    boards: HashSet<String, RandomState>,
    markets: HashSet<String, RandomState>,
    /// Paths with a book of their own, and the requests that bring it.
    books: HashMap<String, usize, RandomState>,
    /// The request for the books of all instruments.
    all_books: Option<usize>,
    market_of_board: HashMap<String, String, RandomState>,
    securities: HashMap<String, Security, RandomState>,
    indexes: HashMap<String, Index, RandomState>,
    trades: Trades,
    /// What was already reported, to log every problem once per load.
    reported: HashSet<String, RandomState>,
}

fn request(table: &str, params: Vec<(String, String)>, columns: &[&str]) -> Request {
    Request {
        table: table.to_string(),
        params,
        columns: columns.iter().map(ToString::to_string).collect(),
        in_parts: false,
    }
}

fn path_of(board: &str, code: &str) -> String {
    format!("MOEX.{board}.{code}")
}

impl MarketMapper {
    pub(crate) fn new(config: &MarketConfig) -> Result<Self> {
        ensure!(
            !config.all_books || config.books.is_empty(),
            "set either books or all_books"
        );
        let mut requests = vec![
            request(BOARDS, Vec::new(), &["BOARDID", "MARKETID"]),
            request(SECURITIES, Vec::new(), &["SECBOARD", "SECCODE", DECIMALS]),
        ];
        let all_books = config.all_books.then_some(requests.len());
        if config.all_books {
            requests.push(book_request(config, Vec::new()));
        }
        let mut books = HashMap::with_hasher(RandomState::new());
        for book in &config.books {
            let (board, code) = (&book.board, &book.code);
            let known = books.insert(path_of(board, code), requests.len());
            ensure!(known.is_none(), "{board} {code} is listed twice");
            let keys = [("SECBOARD", board), ("SECCODE", code)];
            let keys = keys.map(|(name, value)| (name.to_string(), value.clone()));
            requests.push(book_request(config, keys.to_vec()));
        }
        if config.indexes {
            let columns = ["INDEXCODE", "CURRENTVALUE", DECIMALS];
            requests.push(request(INDEXES, Vec::new(), &columns));
        }
        if config.trades {
            requests.push(trades_request());
        }
        Ok(Self {
            requests,
            asset_class: config.asset_class,
            boards: config.boards.iter().cloned().collect(),
            markets: config.markets.iter().cloned().collect(),
            books,
            all_books,
            market_of_board: HashMap::with_hasher(RandomState::new()),
            securities: HashMap::with_hasher(RandomState::new()),
            indexes: HashMap::with_hasher(RandomState::new()),
            trades: Trades::default(),
            reported: HashSet::with_hasher(RandomState::new()),
        })
    }

    fn report(&mut self, subject: &str, problem: &str) {
        if self.reported.insert(subject.to_string()) {
            warn!("[market] {subject}: {problem}");
        }
    }

    fn admits(&self, board: &str) -> bool {
        let in_market = || {
            let market = self.market_of_board.get(board);
            market.is_some_and(|market| self.markets.contains(market))
        };
        (self.boards.is_empty() || self.boards.contains(board))
            && (self.markets.is_empty() || in_market())
    }

    /// Learn the market of a board, and publish whether the exchange allows trading on it.
    fn on_board(&mut self, row: &dyn Record, publisher: &mut Publisher) -> Result<(), BadValue> {
        let Some(board) = text(row, "BOARDID")? else {
            return Ok(());
        };
        if let Some(market) = text(row, "MARKETID")? {
            self.market_of_board.insert(board.into(), market.into());
        }
        let status = number(row, "STATUS", Scale::Letter, None)?;
        if let Some(status) = status.filter(|_| self.admits(board)) {
            let path = format!("MOEX.BOARDS.{board}");
            match publisher.instrument(&path, InstrumentClass::Unknown) {
                Some(instrument) => publisher.set(instrument, &[(key::KEY_STATUS, status)]),
                None => self.report(&path, "not a valid path; the board is left out"),
            }
        }
        Ok(())
    }

    fn on_security(&mut self, row: &dyn Record, publisher: &mut Publisher) -> Result<(), BadValue> {
        let Some((board, code)) = key_of(row)? else {
            return Err(bad("SECCODE", "a row without its key"));
        };
        if !self.admits(board) {
            return Ok(());
        }
        let path = path_of(board, code);
        let Some(mut security) = self.find_or_add(&path, row, publisher) else {
            self.report(&path, "not a valid path; the instrument is left out");
            return Ok(());
        };
        if !security.broken || row.is_complete() {
            match read_security(row, &security) {
                Ok((decimals, pairs)) => {
                    security.decimals = Some(decimals);
                    security.broken = false;
                    if security.book_broken {
                        publisher.keep(security.instrument, &pairs);
                    } else {
                        publisher.set(security.instrument, &pairs);
                    }
                }
                Err(problem) => {
                    security.broken = true;
                    publisher.set_stale(security.instrument);
                    self.report(&path, &format!("{problem}; the instrument is stale"));
                }
            }
        }
        self.securities.insert(path, security);
        Ok(())
    }

    /// Take the security out of the map, or make a new one.
    fn find_or_add(
        &mut self,
        path: &str,
        row: &dyn Record,
        publisher: &mut Publisher,
    ) -> Option<Security> {
        if let Some(known) = self.securities.remove(path) {
            return Some(known);
        }
        Some(Security {
            instrument: publisher.instrument(path, self.class_of(row))?,
            decimals: None,
            book: self.all_books.or(self.books.get(path).copied()),
            broken: false,
            book_broken: false,
        })
    }

    fn class_of(&self, row: &dyn Record) -> InstrumentClass {
        let positive = |column| {
            let value = number(row, column, AMOUNT, Some(0));
            value.is_ok_and(|value| value.flatten().is_some_and(|value| value > 0))
        };
        match self.asset_class {
            AssetClass::Fx => InstrumentClass::Fx,
            AssetClass::Securities if positive("MATDATE") || positive("COUPONVALUE") => {
                InstrumentClass::Bond
            }
            AssetClass::Securities => InstrumentClass::Equity,
        }
    }

    /// Every book in `rows` is complete: the exchange sends a changed book as a whole.
    fn on_books(&mut self, request: usize, rows: &[&dyn Record], publisher: &mut Publisher) {
        let mut books: BTreeMap<String, Result<Sides, BadValue>> = BTreeMap::new();
        for row in rows {
            match key_of(*row) {
                Ok(Some((board, code))) => {
                    let path = path_of(board, code);
                    let decimals = self.securities.get(&path).and_then(|s| s.decimals);
                    let book = books.entry(path).or_insert_with(|| Ok(Sides::default()));
                    if let Ok(sides) = book {
                        if let Err(problem) = sides.add(*row, decimals) {
                            *book = Err(problem);
                        }
                    }
                }
                Ok(None) if row.is_empty() => {
                    for path in self.books_of(request) {
                        books.insert(path, Ok(Sides::default()));
                    }
                }
                Ok(None) => self.report(BOOK, "a row without its key"),
                Err(problem) => self.report(BOOK, &problem.to_string()),
            }
        }
        for (path, book) in books {
            self.publish_book(&path, book, publisher);
        }
    }

    /// The books that a table can hold.
    fn books_of(&self, request: usize) -> Vec<String> {
        let params = self.requests.get(request).map(|r| r.params.as_slice());
        match params {
            Some([(_, board), (_, code), ..]) => vec![path_of(board, code)],
            _ => self.securities.keys().cloned().collect(),
        }
    }

    /// Publish a book. If it cannot be read, the last good one stays and becomes stale.
    fn publish_book(
        &mut self,
        path: &str,
        book: Result<Sides, BadValue>,
        publisher: &mut Publisher,
    ) {
        let Some(security) = self.securities.get_mut(path) else {
            // Books of boards that the configuration leaves out are normal.
            if self.all_books.is_none() {
                self.report(path, "a book, but no such instrument in SECURITIES");
            }
            return;
        };
        let instrument = security.instrument;
        let book = book.and_then(|sides| {
            let decimals = security.decimals.ok_or_else(|| bad(DECIMALS, "no value"))?;
            Ok((decimals, sides))
        });
        match book {
            Ok((decimals, sides)) => {
                publisher.set_book(instrument, decimals, sides.bids(), sides.asks());
                if security.book_broken && !security.broken {
                    publisher.set(instrument, &[]);
                }
                security.book_broken = false;
            }
            Err(problem) => {
                security.book_broken = true;
                publisher.set_stale(instrument);
                self.report(path, &format!("book: {problem}; the instrument is stale"));
            }
        }
    }

    fn on_index(&mut self, row: &dyn Record, publisher: &mut Publisher) -> Result<(), BadValue> {
        let Some(code) = text(row, "INDEXCODE")? else {
            return Err(bad("INDEXCODE", "a row without its key"));
        };
        let path = format!("MOEX.IDX.{code}");
        if !self.indexes.contains_key(&path) {
            let Some(instrument) = publisher.instrument(&path, InstrumentClass::Unknown) else {
                self.report(&path, "not a valid path; the index is left out");
                return Ok(());
            };
            let index = Index {
                instrument,
                decimals: None,
                broken: false,
            };
            self.indexes.insert(path.clone(), index);
        }
        let Some(index) = self.indexes.get_mut(&path) else {
            return Ok(());
        };
        if index.broken && !row.is_complete() {
            return Ok(());
        }
        match read_values(row, index.decimals, INDEX_COLUMNS.iter()) {
            Ok((decimals, pairs)) => {
                index.decimals = Some(decimals);
                index.broken = false;
                publisher.set(index.instrument, &pairs);
            }
            Err(problem) => {
                index.broken = true;
                publisher.set_stale(index.instrument);
                self.report(&path, &format!("{problem}; the index is stale"));
            }
        }
        Ok(())
    }

    fn on_trade(&mut self, row: &dyn Record, publisher: &mut Publisher) -> Result<(), BadValue> {
        // Not a new trade, but something about an old one.
        if row.value("PRICE")?.is_none() {
            return Ok(());
        }
        let count = |column| {
            let value = required(row, column, COUNT, None)?;
            u64::try_from(value).map_err(|_| bad(column, "negative"))
        };
        let trade = count("TRADENO")?;
        let is_old = self.trades.skip_to.is_some_and(|limit| trade <= limit);
        self.trades.last = self.trades.last.max(trade);
        let Some((board, code)) = key_of(row)? else {
            return Err(bad("SECCODE", "a row without its key"));
        };
        if is_old || !self.admits(board) {
            return Ok(());
        }
        let path = path_of(board, code);
        let security = self.securities.get(&path);
        let Some((instrument, decimals)) = security.and_then(|s| Some((s.instrument, s.decimals?)))
        else {
            self.report(&path, "a trade, but no such instrument in SECURITIES");
            return Ok(());
        };
        let microseconds = number(row, "MICROSECONDS", COUNT, None)?.flatten();
        let time = required(row, "TRADETIME", COUNT, None)?;
        let trade = Trade {
            number: trade,
            price: required(row, "PRICE", Scale::Price, Some(decimals))?,
            quantity: required(row, "QUANTITY", COUNT, None)?,
            decimals,
            aggressor: match text(row, "BUYSELL")? {
                Some("B") => 1,
                Some("S") => 2,
                _ => 0,
            },
            time_ns: moscow_time(time, microseconds.unwrap_or(0), SystemTime::now())
                .ok_or_else(|| bad("TRADETIME", "not a time"))?,
        };
        publisher.trade(instrument, trade);
        Ok(())
    }
}

/// Nanoseconds since 1970 of a trade at `HHMMSS` in Moscow, on the day that ends or began
/// last. The table has no date on all markets, and only trades of the current session.
fn moscow_time(time: i64, microseconds: i64, now: SystemTime) -> Option<u64> {
    const SECOND: u64 = 1_000_000_000;
    const HOUR: u64 = 3600 * SECOND;
    const DAY: u64 = 24 * HOUR;
    const OFFSET: u64 = 3 * HOUR;
    let time = u64::try_from(time).ok()?;
    let part = |divisor: u64, limit: u64| {
        let value = time.checked_div(divisor)?.checked_rem(100)?;
        (value < limit).then_some(value)
    };
    let seconds = part(10_000, 24)?
        .checked_mul(3600)?
        .checked_add(part(100, 60)?.checked_mul(60)?)?
        .checked_add(part(1, 60)?)?;
    let microseconds = u64::try_from(microseconds)
        .ok()
        .filter(|m| *m < 1_000_000)?;
    let of_day = seconds
        .checked_mul(SECOND)?
        .checked_add(microseconds.checked_mul(1000)?)?;
    let now = now.duration_since(UNIX_EPOCH).ok()?.as_nanos();
    let now = u64::try_from(now).ok()?.checked_add(OFFSET)?;
    let midnight = now.checked_sub(now.checked_rem(DAY)?)?;
    let at = midnight.checked_add(of_day)?;
    // Clocks differ a little, but a trade far in the future was yesterday.
    let at = if at > now.checked_add(HOUR)? {
        at.checked_sub(DAY)?
    } else {
        at
    };
    at.checked_sub(OFFSET)
}

fn book_request(config: &MarketConfig, keys: Vec<(String, String)>) -> Request {
    let depth = config
        .depth
        .map(|depth| ("DEPTH".into(), depth.to_string()));
    let params = keys.into_iter().chain(depth).collect();
    let columns = ["SECBOARD", "SECCODE", "BUYSELL", "PRICE", "QUANTITY"];
    request(BOOK, params, &columns)
}

fn trades_request() -> Request {
    let columns = [
        "TRADENO",
        "TRADETIME",
        "SECBOARD",
        "SECCODE",
        "PRICE",
        "QUANTITY",
        "BUYSELL",
    ];
    Request {
        in_parts: true,
        ..request(TRADES, Vec::new(), &columns)
    }
}

impl Mapper for MarketMapper {
    fn requests(&self) -> &[Request] {
        &self.requests
    }

    fn absent(&self) -> Absent {
        Absent::StayStale
    }

    fn begin_load(&mut self) {
        self.market_of_board.clear();
        self.securities.clear();
        self.indexes.clear();
        self.reported.clear();
        // Without a number to go on, everything from before the login is old.
        self.trades.skip_to = Some(match self.trades.last {
            0 => u64::MAX,
            last => last,
        });
    }

    fn caught_up(&mut self) {
        self.trades.skip_to = None;
    }

    fn damaged(&self) -> Vec<usize> {
        let securities = self.securities.values();
        let mut damaged: BTreeSet<usize> = securities
            .filter(|security| security.book_broken)
            .filter_map(|security| security.book)
            .collect();
        if self.securities.values().any(|security| security.broken) {
            damaged.insert(SECURITIES_REQUEST);
        }
        if self.indexes.values().any(|index| index.broken) {
            damaged.extend(self.requests.iter().position(|r| r.table == INDEXES));
        }
        damaged.into_iter().collect()
    }

    /// What is broken starts again from nothing, as at the first load. It stays stale until
    /// its rows have come.
    fn begin_reload(&mut self, request: usize, publisher: &mut Publisher) {
        let table = self.requests.get(request).map(|r| r.table.as_str());
        if table == Some(INDEXES) {
            let broken = self.indexes.values_mut().filter(|index| index.broken);
            broken.for_each(|index| {
                index.broken = false;
                publisher.forget(index.instrument);
            });
        } else if request == SECURITIES_REQUEST {
            let broken = self.securities.values_mut().filter(|s| s.broken);
            broken.for_each(|security| {
                security.broken = false;
                publisher.forget(security.instrument);
            });
        } else {
            // A book without levels has no rows.
            let of_table = |s: &Security| s.book_broken && s.book == Some(request);
            let broken = self.securities.iter().filter(|(_, s)| of_table(s));
            let paths: Vec<String> = broken.map(|(path, _)| path.clone()).collect();
            for path in paths {
                self.publish_book(&path, Ok(Sides::default()), publisher);
            }
        }
    }

    fn apply(
        &mut self,
        request: usize,
        rows: &[&dyn Record],
        _replaces: bool,
        publisher: &mut Publisher,
    ) {
        let table = self.requests.get(request).map(|r| r.table.clone());
        let table = table.unwrap_or_default();
        if table == BOOK {
            self.on_books(request, rows, publisher);
            return;
        }
        for row in rows.iter().filter(|row| !row.is_empty()) {
            let result = match table.as_str() {
                BOARDS => self.on_board(*row, publisher),
                INDEXES => self.on_index(*row, publisher),
                TRADES => self.on_trade(*row, publisher),
                _ => self.on_security(*row, publisher),
            };
            if let Err(problem) = result {
                self.report(&table, &problem.to_string());
            }
        }
    }
}

/// Board and code of a row. `None` if one is missing.
fn key_of(row: &dyn Record) -> Result<Option<(&str, &str)>, BadValue> {
    Ok(text(row, "SECBOARD")?.zip(text(row, "SECCODE")?))
}

type Pairs = Vec<(KeyId, Option<i64>)>;

/// Values of a security. The best prices come from its book, if it has one.
fn read_security(row: &dyn Record, security: &Security) -> Result<(u8, Pairs), BadValue> {
    let best = if security.book.is_some() {
        &[]
    } else {
        BEST_COLUMNS
    };
    read_values(row, security.decimals, COLUMNS.iter().chain(best))
}

/// The decimals and all values of a row, or the first one that cannot be read. `known` are the
/// decimals so far.
fn read_values<'a>(
    row: &dyn Record,
    known: Option<u8>,
    columns: impl Iterator<Item = &'a (&'a str, KeyId, Scale)>,
) -> Result<(u8, Pairs), BadValue> {
    let decimals = match number(row, DECIMALS, COUNT, None)?.flatten() {
        Some(decimals) if (0..=MAX_DECIMALS).contains(&decimals) => u8::try_from(decimals).ok(),
        Some(_) => return Err(bad(DECIMALS, "out of range")),
        None => known,
    };
    let decimals = decimals.ok_or_else(|| bad(DECIMALS, "no value"))?;
    // The prices that were sent before have the old decimals.
    if known.is_some_and(|old| old != decimals) && !row.is_complete() {
        return Err(bad(DECIMALS, "changed without the prices"));
    }
    let mut pairs = vec![(key::KEY_DECIMALS, Some(i64::from(decimals)))];
    for (column, key, scale) in columns {
        if let Some(value) = number(row, column, *scale, Some(decimals))? {
            pairs.push((*key, value));
        }
    }
    Ok((decimals, pairs))
}

/// Quantity per price. An auction can have several rows with one price.
#[derive(Default)]
struct Sides {
    bids: BTreeMap<i64, i64>,
    asks: BTreeMap<i64, i64>,
}

impl Sides {
    /// Add the level of a row. A row with nothing but its key stands for an empty book, and
    /// the first load also has rows without a quantity.
    fn add(&mut self, row: &dyn Record, decimals: Option<u8>) -> Result<(), BadValue> {
        let quantity = match number(row, "QUANTITY", COUNT, None)? {
            None if row.value("PRICE")?.is_some() => {
                return Err(bad("QUANTITY", "missing in a row with a price"));
            }
            None | Some(None | Some(0)) => return Ok(()),
            Some(Some(quantity)) if quantity < 0 => return Err(bad("QUANTITY", "negative")),
            Some(Some(quantity)) => quantity,
        };
        let price = required(row, "PRICE", Scale::Price, decimals)?;
        let side = match text(row, "BUYSELL")? {
            Some("B") => &mut self.bids,
            Some("S") => &mut self.asks,
            _ => return Err(bad("BUYSELL", "neither B nor S")),
        };
        let total = side.entry(price).or_default();
        *total = total
            .checked_add(quantity)
            .ok_or_else(|| bad("QUANTITY", "the sum does not fit"))?;
        Ok(())
    }

    fn bids(&self) -> Vec<Level> {
        levels(&self.bids)
    }

    fn asks(&self) -> Vec<Level> {
        levels(&self.asks)
    }
}

fn levels(side: &BTreeMap<i64, i64>) -> Vec<Level> {
    side.iter()
        .map(|(&price, &quantity)| Level { price, quantity })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_time_of_the_day_in_moscow_becomes_a_moment() {
        // 2030-01-02 00:30:00 in Moscow, which is 21:30 of the day before in UTC.
        let now = UNIX_EPOCH + Duration::from_secs(1_893_533_400);
        let at = |time, micros| moscow_time(time, micros, now);
        let ns = 1_000_000_000;
        assert_eq!(at(2959, 250_000), Some(1_893_533_399 * ns + 250_000_000));
        // The clock of the exchange may be a little ahead.
        assert_eq!(at(3005, 0), Some(1_893_533_405 * ns));
        // Late in the evening of the day before.
        assert_eq!(at(235_000, 0), Some(1_893_531_000 * ns));
        for (time, micros) in [(240_000, 0), (6000, 0), (60, 0), (-1, 0), (0, 1_000_000)] {
            assert_eq!(at(time, micros), None, "{time} {micros}");
        }
    }
}
