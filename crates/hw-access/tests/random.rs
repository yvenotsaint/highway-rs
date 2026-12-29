//! Random rules against a slow, plain model of the rule.

use hw_access::{AccessPolicy, Topic, View};

const SEED: u64 = 0x005e_ed0f_acce_55ed;
const CASES: usize = 1_600;

const PATHS: [&str; 14] = [
    "AA.CC.S",
    "AA.CC.SS",
    "AA.CC.S-1",
    "AA.DD.S",
    "BB.CC.S",
    "BB.DD.T",
    "PRIV.AA.C1.S",
    "PRIV.AA.C1.SS",
    "PRIV.AA.C10.S",
    "PRIV.BB.C1.S",
    "PRIVATE.CC.S",
    "PRIVATE.DD.S",
    "priv.aa.c1.s",
    "aa.cc.ss",
];

const TOPICS: [&str; 20] = [
    "*",
    "AA.*",
    "BB.*",
    "AA.CC.*",
    "AA.DD.*",
    "AA.CC.S*",
    "AA.CC.SS*",
    "AA.CC.S",
    "AA.CC.SS",
    "BB.CC.S",
    "PRIV.*",
    "PRIV.AA.*",
    "PRIV.AA.C1.*",
    "PRIV.AA.C1.S*",
    "PRIV.AA.C1.S",
    "PRIV.AA.C10.*",
    "PRIVATE.*",
    "PRIVATE.CC.*",
    "PRIVATE.CC.S",
    "PRIV.BB.C1.S",
];

struct Generator(u64);

impl Generator {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }

    /// `(topic, is_show)`, no topic twice in one owner.
    fn rules(&mut self) -> Vec<(&'static str, bool)> {
        let count = self.below(6);
        let mut rules: Vec<(&str, bool)> = Vec::new();
        for _ in 0..count {
            let topic = TOPICS[self.below(TOPICS.len() as u64) as usize];
            if rules.iter().all(|(other, _)| *other != topic) {
                rules.push((topic, self.below(2) == 0));
            }
        }
        rules
    }
}

fn lists(rules: &[(&str, bool)]) -> String {
    let list = |wanted: bool| {
        let topics: Vec<String> = rules
            .iter()
            .filter(|(_, is_show)| *is_show == wanted)
            .map(|(topic, _)| format!("\"{topic}\""))
            .collect();
        topics.join(",")
    };
    format!("show = [{}]\nhide = [{}]\n", list(true), list(false))
}

fn is_protected(path: &str) -> bool {
    path.starts_with("PRIV.") || path.starts_with("PRIVATE.")
}

/// The answer of one set of rules: the longest fitting topic, a whole path before a parent, and
/// `hide` if the two are still equal. `None` if nothing fits.
fn model_of_rules(rules: &[(&str, bool)], path: &str) -> Option<bool> {
    let mut best: Option<((usize, bool), bool)> = None;
    for &(topic, is_show) in rules {
        let (prefix, is_whole) = match topic.strip_suffix('*') {
            Some(prefix) => (prefix, false),
            None => (topic, true),
        };
        let fits = if is_whole {
            path == prefix
        } else {
            path.starts_with(prefix)
        };
        if !fits || (topic == "*" && is_show && is_protected(path)) {
            continue;
        }
        let rank = (prefix.len(), is_whole);
        best = match best {
            Some((other, answer)) if other > rank => Some((other, answer)),
            Some((other, answer)) if other == rank => Some((other, answer && is_show)),
            _ => Some((rank, is_show)),
        };
    }
    best.map(|(_, answer)| answer)
}

#[test]
fn views_agree_with_the_model() {
    let mut generator = Generator(SEED);
    let mut decisions = 0usize;
    let mut shown = 0usize;
    let mut before: Option<std::sync::Arc<View>> = None;
    let (mut changed, mut untouched) = (0usize, 0usize);
    for case in 0..CASES {
        let is_show_by_default = generator.below(2) == 0;
        let own = generator.rules();
        let groups: Vec<Vec<(&str, bool)>> =
            (0..generator.below(4)).map(|_| generator.rules()).collect();
        let default = if is_show_by_default { "show" } else { "hide" };
        let mut text = format!("version = 1\ndefault = \"{default}\"\n");
        for (index, rules) in groups.iter().enumerate() {
            text += &format!("[[group]]\nname = \"g{index}\"\n{}", lists(rules));
        }
        let names: Vec<String> = (0..groups.len()).map(|i| format!("\"g{i}\"")).collect();
        let reversed: Vec<String> = names.iter().rev().cloned().collect();
        for (user, members) in [("u", names), ("r", reversed)] {
            text += &format!(
                "[[user]]\nname = \"{user}\"\ngroups = [{}]\n{}",
                members.join(","),
                lists(&own)
            );
        }
        let policy = AccessPolicy::from_text(&text).expect(&text);
        let identity = policy.user("u").expect("u");
        assert_eq!(identity.view, policy.user("r").expect("r").view);
        if let Some(before) = before.replace(identity.view.clone()) {
            let differences = before.differences(&identity.view);
            assert_eq!(differences, identity.view.differences(&before));
            for path in PATHS {
                let is_changed = before.shows(path) != identity.view.shows(path);
                assert!(
                    differences.may_concern(path) || !is_changed,
                    "seed {SEED:#x}, case {case}, {path}: {differences:?}"
                );
                changed += usize::from(is_changed);
                untouched += usize::from(!differences.may_concern(path));
            }
        }
        let union: Vec<(&str, bool)> = groups.concat();
        for path in PATHS {
            let upper = path.to_ascii_uppercase();
            let expected = model_of_rules(&own, &upper)
                .or_else(|| model_of_rules(&union, &upper))
                .unwrap_or(!is_protected(&upper) && is_show_by_default);
            let context = format!("seed {SEED:#x}, case {case}, {path}\n{text}");
            assert_eq!(identity.view.shows(path), expected, "{context}");
            assert_eq!(identity.view.explain(path).is_shown, expected, "{context}");
            if identity.view.shows_all_market_data() && !is_protected(&upper) {
                assert!(expected, "{context}");
            }
            decisions += 1;
            shown += usize::from(expected);
        }
    }
    assert!(
        changed > 1_000 && untouched > 1_000,
        "{changed} {untouched}"
    );
    // Both answers must be common, or the rules hardly overlap.
    assert!(decisions >= 20_000, "seed {SEED:#x}: {decisions}");
    assert!(shown > decisions / 5 && shown < decisions * 4 / 5);
    assert!(TOPICS.iter().all(|topic| topic.parse::<Topic>().is_ok()));
}
