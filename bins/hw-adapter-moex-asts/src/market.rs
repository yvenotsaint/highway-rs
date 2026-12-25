#![forbid(unsafe_code)]

//! From the tables of the exchange to values and books.

use std::collections::BTreeMap;

use ahash::RandomState;
use anyhow::{ensure, Result};
use hashbrown::{HashMap, HashSet};
use hw_adapter_moex_asts::publisher::InstrumentRef;
use hw_adapter_moex_asts::record::{bad, number, required, text};
use hw_adapter_moex_asts::{Absent, Level, Mapper, Publisher, Record, Request, Scale};
use hw_mtesrl::BadValue;
use hw_types::keys as key;
use hw_types::keys::KeyId;
use hw_types::InstrumentClass;
use log::warn;
use serde::Deserialize;

const BOARDS: &str = "BOARDS";
const SECURITIES: &str = "SECURITIES";
const BOOK: &str = "EXT_ORDERBOOK";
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
    has_book: bool,
    /// A value could not be read. Changes no longer add up to a true state, so only a row
    /// with all columns, or a new load, makes the instrument good again.
    broken: bool,
}

pub(crate) struct MarketMapper {
    requests: Vec<Request>,
    asset_class: AssetClass,
    boards: HashSet<String, RandomState>,
    markets: HashSet<String, RandomState>,
    /// Paths with a book of their own.
    books: HashSet<String, RandomState>,
    all_books: bool,
    market_of_board: HashMap<String, String, RandomState>,
    securities: HashMap<String, Security, RandomState>,
    /// What was already reported, to log every problem once per load.
    reported: HashSet<String, RandomState>,
}

fn request(table: &str, params: Vec<(String, String)>, columns: &[&str]) -> Request {
    Request {
        table: table.to_string(),
        params,
        columns: columns.iter().map(ToString::to_string).collect(),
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
        let mut open_book = |keys: Vec<(String, String)>| {
            let depth = config
                .depth
                .map(|depth| ("DEPTH".into(), depth.to_string()));
            let params = keys.into_iter().chain(depth).collect();
            let columns = ["SECBOARD", "SECCODE", "BUYSELL", "PRICE", "QUANTITY"];
            requests.push(request(BOOK, params, &columns));
        };
        if config.all_books {
            open_book(Vec::new());
        }
        let mut books = HashSet::with_hasher(RandomState::new());
        for book in &config.books {
            let path = path_of(&book.board, &book.code);
            ensure!(
                books.insert(path),
                "{} {} is listed twice",
                book.board,
                book.code
            );
            open_book(vec![
                ("SECBOARD".into(), book.board.clone()),
                ("SECCODE".into(), book.code.clone()),
            ]);
        }
        Ok(Self {
            requests,
            asset_class: config.asset_class,
            boards: config.boards.iter().cloned().collect(),
            markets: config.markets.iter().cloned().collect(),
            books,
            all_books: config.all_books,
            market_of_board: HashMap::with_hasher(RandomState::new()),
            securities: HashMap::with_hasher(RandomState::new()),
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

    fn on_board(&mut self, row: &dyn Record) -> Result<(), BadValue> {
        if let (Some(board), Some(market)) = (text(row, "BOARDID")?, text(row, "MARKETID")?) {
            self.market_of_board.insert(board.into(), market.into());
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
                    publisher.set(security.instrument, &pairs);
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
            has_book: self.all_books || self.books.contains(path),
            broken: false,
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

    fn publish_book(
        &mut self,
        path: &str,
        book: Result<Sides, BadValue>,
        publisher: &mut Publisher,
    ) {
        let sides = book.unwrap_or_else(|problem| {
            self.report(path, &format!("{problem}; its book is empty"));
            Sides::default()
        });
        let security = self.securities.get(path);
        match security.and_then(|security| Some((security.instrument, security.decimals?))) {
            Some((instrument, decimals)) => {
                publisher.set_book(instrument, decimals, sides.bids(), sides.asks());
            }
            // Books of boards that the configuration leaves out are normal.
            None if self.all_books => {}
            None => self.report(path, "a book, but no such instrument in SECURITIES"),
        }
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
        self.reported.clear();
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
            let result = if table == BOARDS {
                self.on_board(*row)
            } else {
                self.on_security(*row, publisher)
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

/// The decimals and all values of a row, or the first one that cannot be read.
fn read_security(row: &dyn Record, security: &Security) -> Result<(u8, Pairs), BadValue> {
    let decimals = match number(row, DECIMALS, COUNT, None)?.flatten() {
        Some(decimals) if (0..=MAX_DECIMALS).contains(&decimals) => u8::try_from(decimals).ok(),
        Some(_) => return Err(bad(DECIMALS, "out of range")),
        None => security.decimals,
    };
    let decimals = decimals.ok_or_else(|| bad(DECIMALS, "no value"))?;
    // The prices that were sent before have the old decimals.
    if security.decimals.is_some_and(|old| old != decimals) && !row.is_complete() {
        return Err(bad(DECIMALS, "changed without the prices"));
    }
    let best = if security.has_book { &[] } else { BEST_COLUMNS };
    let mut pairs = vec![(key::KEY_DECIMALS, Some(i64::from(decimals)))];
    for (column, key, scale) in COLUMNS.iter().chain(best) {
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
