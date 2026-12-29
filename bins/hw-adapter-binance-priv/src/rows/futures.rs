//! USD-M and COIN-M: coins, totals, positions and the limits of positions.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{BadNumber, Slot, State, PLACES};
use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_LIMIT_USED, KEY_LIMIT_VALUE,
    KEY_MARK_PRICE, KEY_POS_AVG_PRICE, KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_LEVERAGE,
    KEY_POS_LIQ_PRICE, KEY_POS_MM, KEY_POS_VM,
};
use hw_types::KeyId;
use serde_json::Value;

use super::{code, exact, field, list, need, open, text, whole, Field, Listed, Places, Unproven};
use crate::access::Modes;
use crate::holding::{Holding, Label, Part};

/// Binance shows profit and margins of some regions in this unit, which nothing explains.
const CREDITS: &str = "BNFCR";

/// The amounts of a coin, in the order of their tags.
const COIN_FIELDS: [(KeyId, &str); 5] = [
    (KEY_CASH_CURRENT, "walletBalance"),
    (KEY_CASH_AVAIL, "availableBalance"),
    (KEY_CASH_EQUITY, "marginBalance"),
    (KEY_POS_IM, "initialMargin"),
    (KEY_POS_MM, "maintMargin"),
];

/// The same for the totals of USD-M.
const TOTAL_FIELDS: [(KeyId, &str); 6] = [
    (KEY_CASH_CURRENT, "totalWalletBalance"),
    (KEY_CASH_AVAIL, "availableBalance"),
    (KEY_CASH_EQUITY, "totalMarginBalance"),
    (KEY_POS_VM, "totalUnrealizedProfit"),
    (KEY_POS_IM, "totalInitialMargin"),
    (KEY_POS_MM, "totalMaintMargin"),
];

/// The coins of an account answer. A coin with nothing in it is closed.
fn coins(part: Part, assets: &[Value], places: Places<'_>) -> Listed {
    let mut listed = Listed::new(part);
    for row in assets {
        let Some(name) = code(row, "asset") else {
            listed.gap("futures: a balance of an unknown coin");
            continue;
        };
        let coin = name.to_string();
        let money = places(name);
        let fields = COIN_FIELDS.map(|(key, tag)| (key, field(row, tag, money)));
        let is_empty = |tag| need(row, tag, money) == Ok(0);
        let nothing = [
            "walletBalance",
            "marginBalance",
            "initialMargin",
            "maintMargin",
        ];
        let state = if nothing.into_iter().all(is_empty) {
            State::Closed
        } else {
            open(money, fields.into())
        };
        listed.push(Holding::Coin { part, coin }, state);
    }
    listed
}

/// Without the whole answer nothing of these wallets is shown or closed.
fn refused(parts: &[Part], note: &str) -> Vec<Listed> {
    let of = |part: &Part| Listed::unreadable(*part, note.to_string());
    parts.iter().map(of).collect()
}

const USDM_PARTS: [Part; 3] = [Part::UsdmCoins, Part::UsdmPositions, Part::UsdmLimits];

/// The answers of USD-M: `account`, `positionRisk` and `symbolConfig`.
pub(crate) struct Usdm<'a> {
    pub(crate) account: &'a Value,
    pub(crate) positions: &'a Value,
    pub(crate) symbols: &'a Value,
    pub(crate) modes: Modes,
}

impl Usdm<'_> {
    pub(crate) fn read(&self, places: Places<'_>) -> Vec<Listed> {
        let Some(assets) = list(self.account, Some("assets")) else {
            return refused(&USDM_PARTS, "USD-M: the account has no list of coins");
        };
        if assets.iter().any(|row| text(row, "asset") == Some(CREDITS)) {
            let note = "USD-M: credits trading mode (BNFCR) is not supported; USD-M is left out";
            return refused(&USDM_PARTS, note);
        }
        let mut coins = coins(Part::UsdmCoins, assets, places);
        coins.unproven = Unproven::All;
        self.totals(&mut coins, places);
        let (positions, limits) = self.positions(places);
        vec![coins, positions, limits]
    }

    /// The totals in the unit of the mode. Those in the other unit are closed.
    fn totals(&self, listed: &mut Listed, places: Places<'_>) {
        let units = if self.modes.multi_assets {
            ["USD", "USDT"]
        } else {
            ["USDT", "USD"]
        };
        let total = |unit: &str| Holding::Total {
            part: Part::UsdmCoins,
            unit: unit.to_string(),
        };
        let [unit, other] = units;
        let money = places(unit);
        let fields = TOTAL_FIELDS.map(|(key, tag)| (key, field(self.account, tag, money)));
        listed.push(total(unit), open(money, fields.into()));
        listed.push(total(other), State::Closed);
    }

    pub(super) fn positions(&self, places: Places<'_>) -> (Listed, Listed) {
        let part = Part::UsdmPositions;
        let (Some(rows), Some(symbols)) = (list(self.positions, None), list(self.symbols, None))
        else {
            let note = "USD-M: the positions or their settings are not a list";
            let both = refused(&[part, Part::UsdmLimits], note);
            let mut both = both.into_iter();
            let mut next = |of| both.next().unwrap_or_else(|| Listed::new(of));
            return (next(part), next(Part::UsdmLimits));
        };
        let symbols: BTreeMap<&str, &Value> = symbols
            .iter()
            .filter_map(|row| Some((code(row, "symbol")?, row)))
            .collect();
        let mut listed = Listed::new(part);
        let mut open_rows = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for row in rows {
            let Some(found) = side(row, self.modes.hedge) else {
                listed.gap("USD-M: a position of an unknown symbol or side; none can be closed");
                continue;
            };
            seen.insert(found.symbol.to_string());
            let Some(slot) = found.slot else {
                continue;
            };
            let settings = symbols.get(found.symbol).copied();
            let state = self.position(row, slot, settings, places);
            if state != State::Closed {
                let of_symbol: &mut Vec<&Value> = open_rows.entry(found.symbol).or_default();
                of_symbol.push(row);
            }
            let currency = label(row, "marginAsset");
            listed.push(holding(part, found.symbol, slot, currency), state);
        }
        listed.unproven = Unproven::SidesOf {
            symbols: seen,
            hedge: self.modes.hedge,
        };
        let limits = limits(&open_rows, &symbols, &listed);
        (listed, limits)
    }

    fn position(
        &self,
        row: &Value,
        slot: Slot,
        settings: Option<&Value>,
        places: Places<'_>,
    ) -> State {
        let size = match signed_size(row, slot) {
            Ok(0) => return State::Closed,
            Ok(size) => size,
            Err(BadNumber) => return State::Unclear,
        };
        let Some(asset) = code(row, "marginAsset") else {
            return State::Unclear;
        };
        let money = places(asset);
        let mut fields: Vec<Field> = vec![
            (KEY_POS_CURRENT, Ok(Some(size))),
            (KEY_POS_AVG_PRICE, field(row, "entryPrice", PLACES)),
            (KEY_POS_VM, field(row, "unRealizedProfit", money)),
            (KEY_MARK_PRICE, field(row, "markPrice", PLACES)),
            (KEY_POS_LIQ_PRICE, field(row, "liquidationPrice", PLACES)),
        ];
        // With every coin as margin, Binance does not say in what these two are. What was
        // said before must not stay, so they are cleared.
        let margin = |name| match self.modes.multi_assets {
            true => Ok(None),
            false => field(row, name, money),
        };
        fields.push((KEY_POS_IM, margin("positionInitialMargin")));
        fields.push((KEY_POS_MM, margin("maintMargin")));
        let leverage = settings.map_or(Ok(None), leverage);
        fields.push((KEY_POS_LEVERAGE, leverage));
        open(money, fields)
    }
}

/// Whether an open position is not in the totals: with one coin as margin, those count USDT
/// only.
pub(crate) fn outside_totals(listed: &Listed) -> bool {
    listed.rows.iter().any(|row| match &row.holding {
        Holding::Position { currency, .. } => {
            row.state != State::Closed && !currency.0.is_empty() && currency.0 != "USDT"
        }
        Holding::Limit { .. }
        | Holding::Coin { .. }
        | Holding::Isolated { .. }
        | Holding::Total { .. } => false,
    })
}

/// One limit for each symbol with a position.
fn limits(
    open_rows: &BTreeMap<&str, Vec<&Value>>,
    symbols: &BTreeMap<&str, &Value>,
    positions: &Listed,
) -> Listed {
    let mut listed = Listed::new(Part::UsdmLimits);
    listed.is_whole = positions.is_whole;
    listed.unproven = positions.unproven.clone();
    for (symbol, rows) in open_rows {
        let mut fields: Vec<Field> = Vec::new();
        // A symbol that the settings lack has no limit; an old one must not stay.
        let limit = symbols.get(symbol).map_or(Ok(None), |settings| {
            field(settings, "maxNotionalValue", PLACES)
        });
        fields.push((KEY_LIMIT_VALUE, limit));
        // With both sides open, nothing says how they count against the limit.
        if let [row] = rows.as_slice() {
            let used = need(row, "notional", PLACES)
                .and_then(|value| value.checked_abs().ok_or(BadNumber));
            fields.push((KEY_LIMIT_USED, used.map(Some)));
        } else {
            fields.push((KEY_LIMIT_USED, Ok(None)));
        }
        let holding = Holding::Limit {
            symbol: (*symbol).to_string(),
            currency: rows
                .first()
                .map(|row| label(row, "marginAsset"))
                .unwrap_or_default(),
        };
        listed.push(holding, open(PLACES, fields));
    }
    listed
}

/// Binance has been seen to send 0, which is none.
fn leverage(row: &Value) -> Result<Option<i64>, BadNumber> {
    whole(row, "leverage").map(|leverage| (leverage > 0).then_some(leverage))
}

fn label(row: &Value, name: &str) -> Label {
    Label(code(row, name).unwrap_or_default().to_string())
}

fn holding(part: Part, symbol: &str, slot: Slot, currency: Label) -> Holding {
    Holding::Position {
        part,
        symbol: symbol.to_string(),
        slot,
        currency,
    }
}

/// Which row of a symbol this is.
pub(super) struct Side<'a> {
    pub(super) symbol: &'a str,
    /// `None` for an empty row of the other position mode, which says nothing.
    pub(super) slot: Option<Slot>,
}

/// `None` if nobody can say which position the row is.
pub(super) fn side(row: &Value, hedge: bool) -> Option<Side<'_>> {
    let symbol = code(row, "symbol")?;
    let slot = match text(row, "positionSide")? {
        "BOTH" => Slot::Net,
        "LONG" => Slot::Long,
        "SHORT" => Slot::Short,
        _ => return None,
    };
    if (slot != Slot::Net) == hedge {
        let slot = Some(slot);
        return Some(Side { symbol, slot });
    }
    // A row of the other mode is normal only without a size.
    let is_empty = exact(row, "positionAmt") == Ok(0);
    is_empty.then_some(Side { symbol, slot: None })
}

/// Long is positive, short negative. A side with the other sign is an error, never turned.
fn signed_size(row: &Value, slot: Slot) -> Result<i64, BadNumber> {
    let size = exact(row, "positionAmt")?;
    match slot {
        Slot::Long if size < 0 => Err(BadNumber),
        Slot::Short if size > 0 => Err(BadNumber),
        Slot::Net | Slot::Long | Slot::Short => Ok(size),
    }
}

/// The answers of COIN-M: `account`, `positionRisk` and the public `exchangeInfo`. Sizes are
/// contracts, money is in the coin of the contract.
pub(crate) struct Coinm<'a> {
    pub(crate) account: &'a Value,
    pub(crate) risk: &'a Value,
    pub(crate) contracts: &'a Value,
    pub(crate) modes: Modes,
}

const COINM_PARTS: [Part; 2] = [Part::CoinmCoins, Part::CoinmPositions];

impl Coinm<'_> {
    pub(crate) fn read(&self, places: Places<'_>) -> Vec<Listed> {
        let assets = list(self.account, Some("assets"));
        let positions = list(self.account, Some("positions"));
        let contracts = list(self.contracts, Some("symbols"));
        let (Some(assets), Some(positions), Some(contracts)) = (assets, positions, contracts)
        else {
            return refused(&COINM_PARTS, "COIN-M: an answer has not the known form");
        };
        let mut coins = coins(Part::CoinmCoins, assets, places);
        coins.unproven = Unproven::All;
        let mut held = self.positions(positions, &margin_coins(contracts), places);
        held.is_whole &= lists_all(positions, contracts);
        vec![coins, held]
    }

    fn positions(
        &self,
        rows: &[Value],
        margin_coins: &BTreeMap<&str, &str>,
        places: Places<'_>,
    ) -> Listed {
        let mut listed = Listed::new(Part::CoinmPositions);
        let mut seen = BTreeSet::new();
        let risk = list(self.risk, None);
        for row in rows {
            let Some(found) = side(row, self.modes.hedge) else {
                listed.gap("COIN-M: a position of an unknown symbol or side");
                continue;
            };
            seen.insert(found.symbol.to_string());
            let Some(slot) = found.slot else {
                continue;
            };
            let coin = margin_coins.get(found.symbol).copied();
            let mark = risk.and_then(|risk| risk_of(risk, found.symbol, slot, self.modes.hedge));
            let state = coin_position(row, slot, coin, mark, places);
            let currency = Label(coin.unwrap_or_default().to_string());
            let part = Part::CoinmPositions;
            listed.push(holding(part, found.symbol, slot, currency), state);
        }
        listed.unproven = Unproven::SidesOf {
            symbols: seen,
            hedge: self.modes.hedge,
        };
        listed
    }
}

/// Whether the positions have a row of every contract that exists. Binance lists each of them,
/// also with nothing in it. So a contract that is in neither has been delivered, and one that
/// exists and is missing makes the list not whole.
fn lists_all(positions: &[Value], contracts: &[Value]) -> bool {
    let listed: BTreeSet<&str> = positions
        .iter()
        .filter_map(|row| code(row, "symbol"))
        .collect();
    let is_listed = |row| code(row, "symbol").is_some_and(|symbol| listed.contains(symbol));
    !contracts.is_empty() && contracts.iter().all(is_listed)
}

/// The coin of each contract whose size is known.
fn margin_coins(contracts: &[Value]) -> BTreeMap<&str, &str> {
    let entry = |row| {
        // Without a size nobody knows what one contract is.
        whole(row, "contractSize").ok().filter(|size| *size > 0)?;
        Some((code(row, "symbol")?, code(row, "marginAsset")?))
    };
    contracts.iter().filter_map(entry).collect()
}

fn risk_of<'a>(risk: &'a [Value], symbol: &str, slot: Slot, hedge: bool) -> Option<&'a Value> {
    let is_it = |row: &&Value| {
        side(row, hedge).is_some_and(|found| found.symbol == symbol && found.slot == Some(slot))
    };
    risk.iter().find(is_it)
}

fn coin_position(
    row: &Value,
    slot: Slot,
    coin: Option<&str>,
    mark: Option<&Value>,
    places: Places<'_>,
) -> State {
    let size = match signed_size(row, slot) {
        Ok(0) => return State::Closed,
        Ok(size) => size,
        Err(BadNumber) => return State::Unclear,
    };
    // Without the contract nobody knows what one of them is.
    let Some(coin) = coin else {
        return State::Unclear;
    };
    let money = places(coin);
    let price = |name| mark.map_or(Ok(None), |risk| field(risk, name, PLACES));
    let fields = vec![
        (KEY_POS_CURRENT, Ok(Some(size))),
        (KEY_POS_AVG_PRICE, field(row, "entryPrice", PLACES)),
        (KEY_POS_VM, field(row, "unrealizedProfit", money)),
        (KEY_POS_IM, field(row, "positionInitialMargin", money)),
        (KEY_POS_MM, field(row, "maintMargin", money)),
        (KEY_POS_LEVERAGE, leverage(row)),
        (KEY_MARK_PRICE, price("markPrice")),
        (KEY_POS_LIQ_PRICE, price("liquidationPrice")),
    ];
    open(money, fields)
}

#[cfg(test)]
mod tests;
