//! What one user sees.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::file::Visibility;
use crate::topic::{is_protected_path, Topic};

/// The answer of [`View::explain`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    /// Whether the path is seen.
    pub is_shown: bool,
    /// What decided it.
    pub reason: Reason,
}

/// What decided whether a path is seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    /// A rule of the user, or of `[anonymous]`.
    OwnRule(Topic),
    /// A rule of a group of the user.
    GroupRule {
        /// The group.
        group: String,
        /// The topic of the rule.
        topic: Topic,
    },
    /// No rule mentions the market path, so the file's `default` holds.
    Default,
    /// No rule mentions the private path.
    PrivateByDefault,
}

/// One rule of a [`View`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    topic: Topic,
    visibility: Visibility,
    group: Option<Arc<str>>,
}

impl Rule {
    /// The rules of one `show` and `hide` pair.
    pub(crate) fn list<'a>(
        show: &'a [Topic],
        hide: &'a [Topic],
        group: Option<&'a Arc<str>>,
    ) -> impl Iterator<Item = Self> + 'a {
        let rule = move |topic: &Topic, visibility| Self {
            topic: topic.clone(),
            visibility,
            group: group.cloned(),
        };
        let shown = show.iter().map(move |topic| rule(topic, Visibility::Show));
        shown.chain(hide.iter().map(move |topic| rule(topic, Visibility::Hide)))
    }

    /// What it is about.
    #[must_use]
    pub fn topic(&self) -> &Topic {
        &self.topic
    }

    /// Whether it shows or hides.
    #[must_use]
    pub fn visibility(&self) -> Visibility {
        self.visibility
    }

    /// The group that has it, or `None` for a rule of the user.
    #[must_use]
    pub fn group(&self) -> Option<&str> {
        self.group.as_deref()
    }

    fn applies_to(&self, path: &str) -> bool {
        // Nobody gives away accounts with a star.
        let is_star_for_private = self.visibility == Visibility::Show
            && self.topic.is_everything()
            && is_protected_path(path);
        !is_star_for_private && self.topic.covers(path)
    }
}

/// The more specific topic first, then a whole path, then `hide`. The rest only makes the order,
/// and with it equality, independent of how the file lists things.
fn sort_rules(rules: &mut Vec<Rule>) {
    rules.sort_by(|left, right| {
        let key = |rule: &Rule| {
            (
                Reverse(rule.topic.length()),
                rule.topic.is_parent(),
                rule.visibility == Visibility::Show,
            )
        };
        key(left)
            .cmp(&key(right))
            .then_with(|| left.topic.cmp(&right.topic))
            .then_with(|| left.group.cmp(&right.group))
    });
    rules.dedup_by(|next, kept| next.topic == kept.topic && next.visibility == kept.visibility);
}

/// The name that rules use. The hub takes `MOEX.ROPD.X` as another name for `MOEX.ROPT.X`, and
/// no rule can name it, so the rules of `ROPT` hold for it.
fn canonical(path: &str) -> Cow<'_, str> {
    const ALIAS: &str = "MOEX.ROPD.";
    match path.split_at_checked(ALIAS.len()) {
        Some((start, symbol)) if start.eq_ignore_ascii_case(ALIAS) => {
            Cow::Owned(format!("MOEX.ROPT.{symbol}"))
        }
        Some(_) | None => Cow::Borrowed(path),
    }
}

/// Where the answers of two views can differ, see [`View::differences`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Differences {
    /// The topics of the rules that only one of the views has. `None` for all paths.
    topics: Option<Vec<Topic>>,
}

impl Differences {
    /// Any path may be concerned.
    #[must_use]
    pub fn everywhere() -> Self {
        Self { topics: None }
    }

    /// `false` if both views surely say the same about `path`.
    #[must_use]
    pub fn may_concern(&self, path: &str) -> bool {
        let path = canonical(path);
        self.topics
            .as_ref()
            .is_none_or(|topics| topics.iter().any(|topic| topic.covers(&path)))
    }
}

/// What one user sees. Equal views show the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct View {
    default: Visibility,
    own: Vec<Rule>,
    groups: Vec<Rule>,
}

impl View {
    pub(crate) fn new(default: Visibility, mut own: Vec<Rule>, mut groups: Vec<Rule>) -> Self {
        sort_rules(&mut own);
        sort_rules(&mut groups);
        Self {
            default,
            own,
            groups,
        }
    }

    /// The rules in the order in which they are tried. A rule that several groups have comes once.
    pub fn rules(&self) -> impl Iterator<Item = &Rule> {
        self.own.iter().chain(&self.groups)
    }

    /// Where `other` can say something else than this view. When rules change, views often have
    /// the same differences, so the paths concerned can be looked for once for many users.
    #[must_use]
    pub fn differences(&self, other: &Self) -> Differences {
        if self.default != other.default {
            return Differences::everywhere();
        }
        // A path is decided by the rules that cover it, in the same order in both views. If they
        // are the same, so is the answer. Which group has a rule makes no difference.
        let key = |rule: &'_ Rule| {
            let is_shown = rule.visibility == Visibility::Show;
            (rule.topic.clone(), is_shown, rule.group.is_none())
        };
        let ours: BTreeSet<_> = self.rules().map(key).collect();
        let theirs: BTreeSet<_> = other.rules().map(key).collect();
        let mut topics: Vec<Topic> = ours
            .symmetric_difference(&theirs)
            .map(|(topic, ..)| topic.clone())
            .collect();
        topics.dedup();
        Differences {
            topics: Some(topics),
        }
    }

    /// The first rule that covers `path`: own rules before group rules.
    fn rule_for(&self, path: &str) -> Option<&Rule> {
        let path = canonical(path);
        self.rules().find(|rule| rule.applies_to(&path))
    }

    fn is_shown_without_rule(&self, path: &str) -> bool {
        !is_protected_path(path) && self.default == Visibility::Show
    }

    /// Whether `path` is seen. Ignores case, and allocates only for `MOEX.ROPD`.
    #[must_use]
    pub fn shows(&self, path: &str) -> bool {
        self.rule_for(path).map_or_else(
            || self.is_shown_without_rule(path),
            |rule| rule.visibility == Visibility::Show,
        )
    }

    /// Whether `path` is seen, and why.
    #[must_use]
    pub fn explain(&self, path: &str) -> Decision {
        let reason = match self.rule_for(path) {
            Some(Rule {
                topic,
                group: Some(group),
                ..
            }) => Reason::GroupRule {
                group: group.to_string(),
                topic: topic.clone(),
            },
            Some(rule) => Reason::OwnRule(rule.topic.clone()),
            None if is_protected_path(path) => Reason::PrivateByDefault,
            None => Reason::Default,
        };
        Decision {
            is_shown: self.shows(path),
            reason,
        }
    }

    /// Whether every market path is shown. `false` when in doubt.
    #[must_use]
    pub fn shows_all_market_data(&self) -> bool {
        let mut rules = self.own.iter().chain(&self.groups);
        let hides_market_data = rules
            .clone()
            .any(|rule| rule.visibility == Visibility::Hide && !rule.topic.is_private());
        // A `hide` of `*` is caught above, so a `*` found here is a `show`.
        !hides_market_data
            && (self.default == Visibility::Show || rules.any(|rule| rule.topic.is_everything()))
    }
}
