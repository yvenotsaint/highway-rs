#![forbid(unsafe_code)]

//! The tables of the configuration, and what their rows say.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{bail, ensure, Result};
use hw_accounts::{Account, CodeType, Scope};
use hw_adapter_moex_asts::record::{bad, number, text};
use hw_adapter_moex_asts::{Record, Request, Scale};
use hw_mtesrl::{BadValue, Value};
use hw_types::keys as key;
use hw_types::keys::KeyId;
use hw_types::{complete_load, Names};
use serde::de::{Error, IgnoredAny};
use serde::{Deserialize, Deserializer};

pub(crate) type Values = BTreeMap<KeyId, Option<i64>>;

/// The `[private]` part of the configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HoldingsConfig {
    /// The file that says whose account each code of the exchange is.
    pub(crate) accounts: PathBuf,
    /// Write codes that are not in that file into the log as they are, not shortened.
    #[serde(default)]
    pub(crate) log_full_codes: bool,
    /// The setting of earlier versions, only to say what to do instead.
    #[serde(default, rename = "entity", deserialize_with = "refuse_entity")]
    _entity: (),
    /// Where the exchange says which trading day it is. Amounts of that day are `T0`.
    #[serde(default)]
    pub(crate) trade_date: Option<TradeDate>,
    pub(crate) tables: Vec<TableConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TradeDate {
    pub(crate) table: String,
    pub(crate) column: String,
}

fn refuse_entity<'de, D: Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    IgnoredAny::deserialize(deserializer)?;
    Err(D::Error::custom(
        "`entity` is no longer used: remove it, and set `accounts` to a file that names the \
         owner of every account, see deploy/hw-adapter-moex-asts-priv.accounts.example.toml",
    ))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableConfig {
    pub(crate) name: String,
    pub(crate) kind: Kind,
    /// Column with the account.
    pub(crate) account: String,
    /// Column with the currency or the security.
    item: String,
    /// The last part of the path. Cash and positions need it, a limit can have it.
    settle: Option<Settle>,
    /// Column with the day on which an amount is due.
    pub(crate) date: Option<String>,
    /// Column with the type of an amount that is due, if there are several types.
    #[serde(rename = "type")]
    due_type: Option<String>,
    /// Column that says with `Y` or `N` whether a limit is set.
    set: Option<String>,
    /// What the quantities of a position count, such as `share` or `lot`. Clients can read it.
    #[serde(default)]
    unit: String,
    /// Decimal places of the values. An amount with more of them is not published.
    pub(crate) decimals: Option<u8>,
    /// Add the rows with the same path up. Without it they make the path stale.
    #[serde(default)]
    pub(crate) sum: bool,
    /// Opening parameters.
    #[serde(default)]
    params: BTreeMap<String, String>,
    /// Which column holds which value.
    values: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    Cash,
    Position,
    /// Money that will come in or go out on a day.
    Due,
    Limit,
}

/// The last part of a path.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Settle {
    Column(String),
    /// Several columns, joined by `_`.
    Columns(Vec<String>),
    /// The same for all rows of the table.
    Label(String),
}

/// How a kind of table is published.
pub(crate) struct Layout {
    prefix: &'static str,
    /// Names in the configuration and their keys.
    pub(crate) values: &'static [(&'static str, KeyId)],
    /// The key with the decimal places, and how many there are without `decimals`.
    pub(crate) decimals: (KeyId, u8),
    /// Keys of what goes out, what comes in, and the difference.
    pub(crate) net: Option<Net>,
}

pub(crate) struct Net {
    buy: KeyId,
    sell: KeyId,
    pub(crate) net: KeyId,
}

const CASH_NET: Net = Net {
    buy: key::KEY_CASH_OBLIG_BUY,
    sell: key::KEY_CASH_OBLIG_SELL,
    net: key::KEY_CASH_NET_OBLIG,
};

const CASH: Layout = Layout {
    prefix: "CASH",
    values: &[
        ("open", key::KEY_CASH_OPEN),
        ("current", key::KEY_CASH_CURRENT),
        ("blocked", key::KEY_CASH_BLOCKED),
        ("available", key::KEY_CASH_AVAIL),
        ("collateral", key::KEY_CASH_COLLATERAL),
        ("oblig_buy", key::KEY_CASH_OBLIG_BUY),
        ("oblig_sell", key::KEY_CASH_OBLIG_SELL),
    ],
    decimals: (key::KEY_AMT_DECIMALS, 2),
    net: Some(CASH_NET),
};

const DUE: Layout = Layout {
    prefix: "DUE",
    values: &[
        ("oblig_buy", key::KEY_CASH_OBLIG_BUY),
        ("oblig_sell", key::KEY_CASH_OBLIG_SELL),
    ],
    decimals: (key::KEY_AMT_DECIMALS, 2),
    net: Some(CASH_NET),
};

/// How much of a limit is used has no name here: the exchange's own names do not say it.
const LIMIT: Layout = Layout {
    prefix: "LIMIT",
    values: &[("value", key::KEY_LIMIT_VALUE)],
    decimals: (key::KEY_AMT_DECIMALS, 2),
    net: None,
};

const POSITION: Layout = Layout {
    prefix: "POS",
    values: &[
        ("open", key::KEY_POS_OPEN),
        ("current", key::KEY_POS_CURRENT),
        ("planned", key::KEY_POS_PLANNED),
        ("blocked", key::KEY_POS_BLOCKED),
        ("oblig_buy", key::KEY_POS_OBLIG_BUY),
        ("oblig_sell", key::KEY_POS_OBLIG_SELL),
    ],
    decimals: (key::KEY_QTY_DECIMALS, 0),
    net: Some(Net {
        buy: key::KEY_POS_OBLIG_BUY,
        sell: key::KEY_POS_OBLIG_SELL,
        net: key::KEY_POS_NET_OBLIG,
    }),
};

impl Kind {
    fn layout(self) -> &'static Layout {
        match self {
            Self::Cash => &CASH,
            Self::Position => &POSITION,
            Self::Due => &DUE,
            Self::Limit => &LIMIT,
        }
    }

    pub(crate) fn code_type(self) -> CodeType {
        match self {
            Self::Cash | Self::Due | Self::Limit => CodeType::Money,
            Self::Position => CodeType::Securities,
        }
    }

    pub(crate) fn may_publish(self, account: &Account) -> bool {
        match (self, account.scope()) {
            (Self::Cash | Self::Due | Self::Limit, Scope::Full | Scope::Limits)
            | (Self::Position, Scope::Full) => true,
            (Self::Position, Scope::Limits) => false,
        }
    }

    pub(crate) fn complete_load(self) -> u64 {
        match self {
            Self::Cash => complete_load::CASH,
            Self::Position => complete_load::POSITIONS,
            Self::Due => complete_load::DUE,
            Self::Limit => complete_load::LIMITS,
        }
    }
}

pub(crate) struct Source {
    pub(crate) table: TableConfig,
    pub(crate) layout: &'static Layout,
    pub(crate) decimals: u8,
    columns: Vec<(String, KeyId)>,
}

/// The day and the type of an amount that is due.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Due {
    /// `YYYYMMDD`
    pub(crate) date: i64,
    /// Empty without a type.
    pub(crate) kind: String,
}

impl Source {
    pub(crate) fn new(table: &TableConfig) -> Result<Self> {
        let layout = table.kind.layout();
        ensure!(!table.values.is_empty(), "no values");
        table.check()?;
        let mut columns = Vec::new();
        for (name, column) in &table.values {
            let Some((_, key)) = layout.values.iter().find(|(known, _)| known == name) else {
                let names: Vec<&str> = layout.values.iter().map(|(known, _)| *known).collect();
                bail!("unknown value {name}; possible are {}", names.join(", "));
            };
            columns.push((column.clone(), *key));
        }
        Ok(Self {
            table: table.clone(),
            layout,
            decimals: table.decimals.unwrap_or(layout.decimals.1),
            columns,
        })
    }

    pub(crate) fn request(&self) -> Request {
        let mut columns = vec![self.table.account.clone(), self.table.item.clone()];
        match &self.table.settle {
            Some(Settle::Column(column)) => columns.push(column.clone()),
            Some(Settle::Columns(names)) => columns.extend(names.iter().cloned()),
            Some(Settle::Label(_)) | None => {}
        }
        let single = [&self.table.date, &self.table.due_type, &self.table.set];
        columns.extend(single.into_iter().flatten().cloned());
        columns.extend(self.columns.iter().map(|(column, _)| column.clone()));
        Request {
            table: self.table.name.clone(),
            params: self.table.params.clone().into_iter().collect(),
            columns,
            in_parts: false,
        }
    }

    /// The currency or security exactly as the exchange writes it.
    pub(crate) fn exact_item(&self, row: &dyn Record) -> Result<String, BadValue> {
        exact(row, &self.table.item)
    }

    /// What the exchange calls a holding, whose exact currency or security is `item`.
    pub(crate) fn names(&self, item: &str) -> Names {
        let item = item.to_owned();
        match self.table.kind {
            Kind::Position => Names {
                code: item,
                unit: self.table.unit.clone(),
                ..Names::default()
            },
            Kind::Cash | Kind::Due | Kind::Limit => Names {
                currency: item,
                ..Names::default()
            },
        }
    }

    /// The path of a row. For an amount that is due it is that of `T0`, because the tag of a
    /// day depends on the other days.
    pub(crate) fn path(&self, account: &Account, row: &dyn Record) -> Result<String, BadValue> {
        let item = segment(row, &self.table.item)?;
        let prefix = self.layout.prefix;
        let settle = match &self.table.settle {
            _ if self.table.kind == Kind::Due => return self.checked(account, &due_item(0, &item)),
            None => return self.checked(account, &format!("{prefix}_{item}")),
            Some(Settle::Column(column)) => segment(row, column)?,
            Some(Settle::Columns(columns)) => {
                let parts: Result<Vec<String>, BadValue> =
                    columns.iter().map(|column| segment(row, column)).collect();
                parts?.join("_")
            }
            Some(Settle::Label(label)) => label.clone(),
        };
        self.checked(account, &format!("{prefix}_{item}_{settle}"))
    }

    fn checked(&self, account: &Account, item: &str) -> Result<String, BadValue> {
        match account.path(item) {
            Ok(path) => Ok(path.as_str().to_string()),
            Err(_) => Err(bad(&self.table.item, "does not make a valid path")),
        }
    }

    /// The day and type of a row with an amount that is due. `None` for other tables.
    pub(crate) fn due(&self, row: &dyn Record) -> Result<Option<Due>, BadValue> {
        let Some(column) = &self.table.date else {
            return Ok(None);
        };
        let date = day(row, column)?.ok_or_else(|| bad(column, "no date"))?;
        let kind = match &self.table.due_type {
            Some(type_column) => segment(row, type_column)?,
            None => String::new(),
        };
        Ok(Some(Due { date, kind }))
    }

    /// The values that a row has.
    pub(crate) fn read(&self, row: &dyn Record) -> Result<Vec<(KeyId, Option<i64>)>, BadValue> {
        let mut pairs = Vec::new();
        for (column, key) in &self.columns {
            if let Some(value) = number(row, column, Scale::Exact(self.decimals), None)? {
                pairs.push((*key, value));
            }
        }
        if let Some(column) = &self.table.set {
            pairs.extend(is_set(row, column)?.map(|set| (key::KEY_STATUS, set)));
        }
        Ok(pairs)
    }

    /// Add the net obligation if both sides are known.
    pub(crate) fn add_net(&self, values: &mut Values) {
        let Some(keys) = &self.layout.net else {
            return;
        };
        let side = |key| values.get(&key).copied().flatten();
        if let Some((buy, sell)) = side(keys.buy).zip(side(keys.sell)) {
            // A purchase brings securities and costs cash.
            let net = match self.table.kind {
                Kind::Position => buy.checked_sub(sell),
                Kind::Cash | Kind::Due | Kind::Limit => sell.checked_sub(buy),
            };
            values.insert(keys.net, net);
        }
    }

    /// Add the decimal places, and all values that no row has. One that came only from a row
    /// that is gone must not stay.
    pub(crate) fn complete(&self, values: &mut Values) {
        values.insert(self.layout.decimals.0, Some(i64::from(self.decimals)));
        for (_, key) in self.layout.values {
            values.entry(*key).or_default();
        }
        if let Some(keys) = &self.layout.net {
            values.entry(keys.net).or_default();
        }
    }

    /// The values if there is nothing.
    pub(crate) fn zeros(&self) -> Values {
        let columns = self.columns.iter().map(|(_, key)| (*key, Some(0)));
        let mut values: Values = columns.collect();
        self.add_net(&mut values);
        self.complete(&mut values);
        values
    }

    /// A limit that is not set has no value, whatever the exchange sends.
    pub(crate) fn drop_unset_limit(&self, values: &mut Values) {
        let is_set = values.get(&key::KEY_STATUS).copied().flatten() == Some(1);
        if self.table.set.is_some() && !is_set {
            values.insert(key::KEY_LIMIT_VALUE, None);
        }
    }
}

impl TableConfig {
    /// Whether the settings fit the kind of table.
    fn check(&self) -> Result<()> {
        let (settle, date) = (&self.settle, &self.date);
        match self.kind {
            Kind::Cash | Kind::Position => ensure!(settle.is_some(), "settle is missing"),
            Kind::Due => {
                ensure!(date.is_some(), "date is missing");
                ensure!(settle.is_none(), "settle does not go with kind = \"due\"");
            }
            Kind::Limit => ensure!(!self.sum, "limits cannot be added up"),
        }
        if self.kind != Kind::Due {
            let has_none = date.is_none() && self.due_type.is_none();
            ensure!(has_none, "date and type need kind = \"due\"");
        }
        if self.kind != Kind::Position {
            ensure!(self.unit.is_empty(), "unit needs kind = \"position\"");
        }
        ensure!(self.unit.len() <= 32, "unit: at most 32 bytes");
        if self.kind != Kind::Limit {
            ensure!(self.set.is_none(), "set needs kind = \"limit\"");
        }
        if let Some(Settle::Columns(columns)) = settle {
            ensure!(!columns.is_empty(), "settle: no columns");
        }
        ensure!(
            self.decimals.is_none_or(|places| places <= 12),
            "decimals: at most 12"
        );
        Ok(())
    }
}

/// `DUE_T<number>_<item>`
pub(crate) fn due_item(number: usize, item: &str) -> String {
    format!("DUE_T{number}_{item}")
}

/// A day as `YYYYMMDD`. `Ok(None)`: the row does not have the column.
pub(crate) fn day(row: &dyn Record, column: &str) -> Result<Option<i64>, BadValue> {
    match number(row, column, Scale::Exact(0), None)? {
        None => Ok(None),
        Some(Some(date)) if (10_000_101..=99_991_231).contains(&date) => Ok(Some(date)),
        Some(_) => Err(bad(column, "not a date")),
    }
}

/// 1 if a limit is set and 0 if not. The outer `None`: the row does not have the column.
fn is_set(row: &dyn Record, column: &str) -> Result<Option<Option<i64>>, BadValue> {
    match row.value(column)? {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(Value::Text("Y")) => Ok(Some(Some(1))),
        Some(Value::Text("N")) => Ok(Some(Some(0))),
        Some(Value::Text(_) | Value::Number(_) | Value::Price(_)) => {
            Err(bad(column, "neither Y nor N"))
        }
    }
}

/// An account as the exchange writes it.
pub(crate) fn account_code(row: &dyn Record, column: &str) -> Result<String, BadValue> {
    exact(row, column).map_err(|_| bad(column, "no value, but it says whose row it is"))
}

/// A code as the exchange writes it, without the blanks that fill the column up.
fn exact(row: &dyn Record, column: &str) -> Result<String, BadValue> {
    match row.value(column)? {
        Some(Value::Number(number)) if number.scale == 0 => Ok(number.mantissa.to_string()),
        _ => text(row, column)?
            .map(str::to_string)
            .ok_or_else(|| bad(column, "no value, but it is part of the path")),
    }
}

/// A column as a part of a path. Characters that a path cannot have become `_`, and a plus
/// becomes `__`.
fn segment(row: &dyn Record, column: &str) -> Result<String, BadValue> {
    let text = exact(row, column)?;
    let letters = text.chars().map(|c| match c {
        '+' => "__".to_string(),
        c if c.is_ascii_alphanumeric() => c.to_string(),
        _ => "_".to_string(),
    });
    Ok(letters.collect())
}
