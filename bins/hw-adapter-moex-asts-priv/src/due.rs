#![forbid(unsafe_code)]

//! Which tag every day with an amount has: `T0`, `T1` and so on.
//!
//! The paths have tags and no dates, because `hw-core` never forgets a path: with dates it
//! would run out of room for them.

use std::collections::{BTreeMap, BTreeSet};

use crate::tables::{due_item, Due};

/// What to publish for one account and currency.
pub(crate) struct Plan<'a, R> {
    pub(crate) tags: Vec<Tag<'a, R>>,
    /// Whether there are amounts of days before today, which have no tag.
    pub(crate) has_past: bool,
}

pub(crate) struct Tag<'a, R> {
    pub(crate) path: String,
    pub(crate) date: i64,
    /// Empty if nothing is due today.
    pub(crate) rows: Vec<&'a R>,
}

/// Give a tag to every day in `rows`. `first` is the path of `T0` without a type. `T0` is always
/// there if `today` is known; without it, `T0` is the first day that has an amount. A day has
/// the same tag for all types.
pub(crate) fn plan<'a, R>(first: &str, today: Option<i64>, rows: &'a [(Due, R)]) -> Plan<'a, R> {
    let is_past = |due: &Due| today.is_some_and(|today| due.date < today);
    let mut days: BTreeMap<i64, BTreeMap<&str, Vec<&R>>> = BTreeMap::new();
    if let Some(today) = today {
        let types: BTreeSet<&str> = rows.iter().map(|(due, _)| due.kind.as_str()).collect();
        let none = types.into_iter().map(|kind| (kind, Vec::new()));
        days.insert(today, none.collect());
    }
    for (due, row) in rows.iter().filter(|(due, _)| !is_past(due)) {
        let types = days.entry(due.date).or_default();
        types.entry(&due.kind).or_default().push(row);
    }
    let (account, item) = first.rsplit_once('.').unwrap_or(("", first));
    let item = item.strip_prefix(&due_item(0, "")).unwrap_or(item);
    let mut tags = Vec::new();
    for (number, (date, types)) in days.into_iter().enumerate() {
        for (kind, of_type) in types {
            let mut path = format!("{account}.{}", due_item(number, item));
            if !kind.is_empty() {
                path = format!("{path}_{kind}");
            }
            tags.push(Tag {
                path,
                date,
                rows: of_type,
            });
        }
    }
    let has_past = rows.iter().any(|(due, _)| is_past(due));
    Plan { tags, has_past }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The last part of the path, the date and the rows of every tag.
    fn tags(today: Option<i64>, rows: &[(i64, &str)]) -> Vec<(String, i64, usize)> {
        let due = |(date, kind): &(i64, &str)| Due {
            date: *date,
            kind: (*kind).to_string(),
        };
        let rows: Vec<(Due, ())> = rows.iter().map(|row| (due(row), ())).collect();
        let plan = plan("PRIV.C001.A1.DUE_T0_RUB", today, &rows);
        let item = |path: &str| path.strip_prefix("PRIV.C001.A1.DUE_").unwrap().to_string();
        plan.tags
            .iter()
            .map(|tag| (item(&tag.path), tag.date, tag.rows.len()))
            .collect()
    }

    fn is(item: &str, date: i64, rows: usize) -> (String, i64, usize) {
        (item.to_string(), date, rows)
    }

    #[test]
    fn the_tags_follow_the_days_that_have_an_amount() {
        let days = [
            (20350619, ""),
            (20350615, ""),
            (20350618, ""),
            (20350630, ""),
        ];
        let expected = [
            is("T0_RUB", 20350615, 1),
            is("T1_RUB", 20350618, 1),
            is("T2_RUB", 20350619, 1),
            is("T3_RUB", 20350630, 1),
        ];
        assert_eq!(tags(Some(20350615), &days), expected);
        assert_eq!(tags(None, &days), expected);
    }

    #[test]
    fn today_is_there_without_an_amount_and_a_past_day_has_no_tag() {
        let days = [(20350614, ""), (20350618, "")];
        let expected = [is("T0_RUB", 20350615, 0), is("T1_RUB", 20350618, 1)];
        assert_eq!(tags(Some(20350615), &days), expected);
        let first = [is("T0_RUB", 20350614, 1), is("T1_RUB", 20350618, 1)];
        assert_eq!(tags(None, &days), first);
    }

    #[test]
    fn a_day_has_one_tag_for_all_types() {
        let days = [(20350616, "A"), (20350617, "B"), (20350616, "A")];
        let expected = [
            is("T0_RUB_A", 20350615, 0),
            is("T0_RUB_B", 20350615, 0),
            is("T1_RUB_A", 20350616, 2),
            is("T2_RUB_B", 20350617, 1),
        ];
        assert_eq!(tags(Some(20350615), &days), expected);
    }
}
