#![forbid(unsafe_code)]

//! Which schemas are asked for, and what each of them is used for.

use anyhow::{bail, Context, Result};
use dbn::Schema;

/// Schemas with an order book or best prices, the most detailed first. Only one of them can fill
/// the book of an instrument.
const BOOKS: [Schema; 8] = [
    Schema::Mbo,
    Schema::Mbp10,
    Schema::Mbp1,
    Schema::Cmbp1,
    Schema::Bbo1S,
    Schema::Cbbo1S,
    Schema::Bbo1M,
    Schema::Cbbo1M,
];

/// Schemas with every trade, the preferred ones first. The same trade is in each of them, so
/// only the first one that is asked for is published.
const TRADES: [Schema; 7] = [
    Schema::Trades,
    Schema::Tbbo,
    Schema::Tcbbo,
    Schema::Mbp1,
    Schema::Mbp10,
    Schema::Cmbp1,
    Schema::Mbo,
];

/// Best prices at each trade. They are used if there is no better source.
const AT_TRADES: [Schema; 2] = [Schema::Tbbo, Schema::Tcbbo];

/// Schemas with the best prices of all venues together.
const CONSOLIDATED: [Schema; 4] = [Schema::Cmbp1, Schema::Cbbo1S, Schema::Cbbo1M, Schema::Tcbbo];

const FACTS: [Schema; 3] = [Schema::Statistics, Schema::Status, Schema::Ohlcv1D];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Plan {
    /// Besides the definitions, which every session asks for.
    pub(crate) schemas: Vec<Schema>,
    /// Fills the books.
    pub(crate) book: Option<Schema>,
    /// Fills the trades.
    pub(crate) trades: Option<Schema>,
}

impl Plan {
    /// From a comma-separated list such as `mbp-10,trades`.
    pub(crate) fn parse(list: &str) -> Result<Self> {
        let mut schemas = Vec::new();
        for name in list.split(',').map(str::trim).filter(|n| !n.is_empty()) {
            let schema = name
                .parse::<Schema>()
                .ok()
                .with_context(|| format!("Databento has no schema {name:?}"))?;
            if schema != Schema::Definition && !schemas.contains(&schema) {
                schemas.push(schema);
            }
        }
        Self::new(schemas)
    }

    pub(crate) fn new(schemas: Vec<Schema>) -> Result<Self> {
        let known = |schema: &&Schema| {
            BOOKS.contains(schema) || TRADES.contains(schema) || FACTS.contains(schema)
        };
        if let Some(schema) = schemas.iter().find(|schema| !known(schema)) {
            bail!("hw-core has no place for the schema {schema}");
        }
        let books: Vec<_> = BOOKS.iter().filter(|b| schemas.contains(b)).collect();
        if let [first, second, ..] = books.as_slice() {
            bail!("{first} and {second} would both fill the same books; choose one");
        }
        if schemas.contains(&Schema::Mbp1) && schemas.contains(&Schema::Tbbo) {
            bail!("tbbo is a part of mbp-1; choose one");
        }
        let first_of = |kinds: &[Schema]| kinds.iter().copied().find(|s| schemas.contains(s));
        Ok(Self {
            book: first_of(&BOOKS).or_else(|| first_of(&AT_TRADES)),
            trades: first_of(&TRADES),
            schemas,
        })
    }

    pub(crate) fn has(&self, schema: Schema) -> bool {
        self.schemas.contains(&schema)
    }

    /// Whether the best prices are those of all venues together.
    pub(crate) fn is_consolidated(&self) -> bool {
        self.book.is_some_and(|book| CONSOLIDATED.contains(&book))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_purpose_has_one_source() {
        let sources = |list| {
            let plan = Plan::parse(list).unwrap();
            (plan.book, plan.trades)
        };
        assert_eq!(
            sources("definition, mbo ,trades,mbo"),
            (Some(Schema::Mbo), Some(Schema::Trades))
        );
        assert_eq!(
            sources("mbp-10"),
            (Some(Schema::Mbp10), Some(Schema::Mbp10))
        );
        assert_eq!(sources("tbbo"), (Some(Schema::Tbbo), Some(Schema::Tbbo)));
        assert_eq!(
            sources("tcbbo,cbbo-1s"),
            (Some(Schema::Cbbo1S), Some(Schema::Tcbbo))
        );
        assert_eq!(sources("bbo-1s"), (Some(Schema::Bbo1S), None));
        assert_eq!(sources("statistics,status,ohlcv-1d"), (None, None));
        assert!(Plan::parse("cmbp-1").unwrap().is_consolidated());
        assert!(!Plan::parse("mbp-1").unwrap().is_consolidated());
    }

    #[test]
    fn what_cannot_be_published_is_refused() {
        for list in [
            "mbp-2",
            "ohlcv-1s",
            "ohlcv-1m",
            "imbalance",
            "mbo,mbp-1",
            "mbp-1,cmbp-1",
            "mbp-1,tbbo",
        ] {
            assert!(Plan::parse(list).is_err(), "{list}");
        }
    }
}
