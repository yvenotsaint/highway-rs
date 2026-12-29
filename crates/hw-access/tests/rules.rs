//! The rule model, topics and logins.

use hw_access::{
    sha256_hex, AccessFile, AccessPolicy, Reason, TokenHash, Topic, TopicError, View, Visibility,
};

fn policy(text: &str) -> AccessPolicy {
    AccessPolicy::from_text(text).unwrap_or_else(|error| panic!("{error}\n{text}"))
}

fn topic(text: &str) -> Topic {
    text.parse()
        .unwrap_or_else(|error| panic!("{text}: {error}"))
}

/// The view of a user with the group `equities` and the given own lines.
fn view_with(group: &str, own: &str) -> std::sync::Arc<View> {
    let text = format!(
        "version = 1\ndefault = \"hide\"\n[[group]]\nname = \"equities\"\n{group}\n\
         [[user]]\nname = \"alice\"\ngroups = [\"equities\"]\n{own}\n"
    );
    policy(&text).user("alice").expect("alice").view
}

#[test]
fn the_examples_of_the_plan() {
    let equities = "show = [\"MOEX.*\"]\nhide = [\"MOEX.RFUD.*\"]";
    let star = "show = [\"*\"]";
    for (group, own, path, is_shown) in [
        (equities, "", "MOEX.TQBR.SBER", true),
        (equities, "", "MOEX.RFUD.SIH7", false),
        (
            equities,
            "show = [\"MOEX.RFUD.SIH7\"]",
            "MOEX.RFUD.SIH7",
            true,
        ),
        (equities, "hide = [\"MOEX.*\"]", "MOEX.TQBR.SBER", false),
        (equities, "", "BYBIT.LINEAR.BTCUSDT", false),
        (star, "", "PRIV.C001.A1.CASH_USD", false),
        (
            star,
            "show = [\"PRIV.C001.*\"]",
            "PRIV.C001.A1.CASH_USD",
            true,
        ),
    ] {
        let view = view_with(group, own);
        assert_eq!(view.shows(path), is_shown, "{group} | {own} | {path}");
        assert_eq!(view.explain(path).is_shown, is_shown);
    }
}

#[test]
fn the_other_name_of_an_option_follows_its_rules() {
    let hides = view_with("show = [\"*\"]\nhide = [\"MOEX.ROPT.*\"]", "");
    let shows = view_with("show = [\"MOEX.ROPT.X\"]", "");
    for path in ["MOEX.ROPT.X", "MOEX.ROPD.X", "moex.ropd.x"] {
        assert!(!hides.shows(path) && shows.shows(path), "{path}");
        assert!(!hides.explain(path).is_shown, "{path}");
    }
    assert!(!shows.shows("MOEX.ROPD.Y") && hides.shows("MOEX.ROPD"));
}

#[test]
fn differences_name_what_a_change_concerns() {
    let old = view_with("show = [\"MOEX.*\"]", "show = [\"SIM.*\"]");
    let new = view_with(
        "show = [\"MOEX.*\"]\nhide = [\"MOEX.ROPT.*\"]",
        "show = [\"SIM.*\"]",
    );
    let differences = old.differences(&new);
    for path in ["MOEX.ROPT.X", "MOEX.ROPD.X", "moex.ropd.x"] {
        assert!(differences.may_concern(path), "{path}");
    }
    for path in ["MOEX.TQBR.SBER", "SIM.SPOT.X", "PRIV.C001.A1.X"] {
        assert!(!differences.may_concern(path), "{path}");
    }
    // The same rule, but of the group and no longer of the user, has another rank.
    let moved = view_with("show = [\"MOEX.*\", \"SIM.*\"]", "");
    assert!(old.differences(&moved).may_concern("SIM.SPOT.X"));
    assert!(!old.differences(&old).may_concern("SIM.SPOT.X"));
}

#[test]
fn private_data_needs_a_rule_that_names_it() {
    let view = view_with("show = [\"*\"]", "");
    for path in [
        "PRIV.C1.A.X",
        "priv.c1.a.x",
        "PRIVATE.X.Y",
        "Private.x.y",
        "PRIV.\u{e9}",
    ] {
        assert!(!view.shows(path), "{path}");
        assert_eq!(view.explain(path).reason, Reason::PrivateByDefault);
    }
    let owner = view_with("", "show = [\"PRIV.C1.*\", \"PRIVATE.DESK.*\"]");
    assert!(owner.shows("priv.c1.a.x"));
    assert!(owner.shows("PRIVATE.DESK.NOTE"));
    assert!(!owner.shows("PRIV.C10.A.X"));
    let hidden = view_with("show = [\"PRIV.*\"]", "hide = [\"*\"]");
    assert!(!hidden.shows("PRIV.C1.A.X"));
}

#[test]
fn an_own_rule_goes_before_a_more_specific_group_rule() {
    let view = view_with("show = [\"MOEX.TQBR.SBER\"]", "hide = [\"MOEX.*\"]");
    assert!(!view.shows("MOEX.TQBR.SBER"));
    assert_eq!(
        view.explain("moex.tqbr.sber").reason,
        Reason::OwnRule(topic("MOEX.*"))
    );
    let view = view_with("show = [\"MOEX.*\"]", "");
    assert_eq!(
        view.explain("MOEX.TQBR.SBER").reason,
        Reason::GroupRule {
            group: "equities".into(),
            topic: topic("MOEX.*")
        }
    );
    assert_eq!(view.explain("SIM.SPOT.X").reason, Reason::Default);
}

#[test]
fn groups_that_disagree_hide_and_their_order_does_not_matter() {
    let build = |groups: &str| {
        let text = format!(
            "version = 1\ndefault = \"hide\"\n\
             [[group]]\nname = \"a\"\nshow = [\"MOEX.TQBR.*\"]\n\
             [[group]]\nname = \"b\"\nhide = [\"MOEX.TQBR.*\"]\n\
             [[user]]\nname = \"bob\"\ngroups = [{groups}]\n"
        );
        policy(&text).user("BOB").expect("bob")
    };
    let first = build("\"a\", \"b\"");
    let second = build("\"B\", \"A\"");
    assert!(!first.view.shows("MOEX.TQBR.SBER"));
    assert_eq!(first, second);
}

#[test]
fn covering_ignores_case_and_respects_the_dot() {
    for (parent, path, is_covered) in [
        ("MOEX.*", "moex.tqbr.sber", true),
        ("MOEX.*", "MOEX", false),
        ("MOEX.*", "MOEXX.TQBR.SBER", false),
        ("*", "anything", true),
        ("BYBIT.OPT.BTC-*", "BYBIT.OPT.BTC-1", true),
        ("BYBIT.OPT.BTC-*", "BYBIT.OPT.BTC", false),
        ("PRIV.C1.*", "PRIV.C10.A.X", false),
        ("MOEX.TQBR.SBER", "moex.tqbr.sber", true),
        ("MOEX.TQBR.SBER", "MOEX.TQBR.SBERP", false),
        ("MOEX.*", "MOE\u{20ac}.X.Y", false),
    ] {
        assert_eq!(
            topic(parent).covers(path),
            is_covered,
            "{parent} over {path}"
        );
    }
}

#[test]
fn good_topics_are_written_in_upper_case() {
    for text in [
        "*",
        "moex.*",
        "MOEX.TQBR.*",
        "moex.tqbr.sber",
        "BYBIT.OPT.BTC-*",
        "PRIV.*",
        "PRIV.C001.*",
        "priv.c001.a1.*",
        "PRIV.C001.A1.CASH_*",
        "priv.c001.a1.cash_usd",
        "PRIVATE.*",
        "PRIVATE.XY.*",
        "private.xy.z",
    ] {
        let parsed = topic(text);
        assert_eq!(parsed.to_string(), text.to_ascii_uppercase());
        assert_eq!(
            parsed.is_private(),
            text.to_ascii_uppercase().starts_with("PRIV")
        );
    }
    let longest = format!("BYBIT.OPT.{}*", "Z".repeat(32));
    assert_eq!(topic(&longest).to_string(), longest);
}

#[test]
fn faulty_topics_are_refused_and_shown() {
    let too_long = format!("BYBIT.OPT.{}*", "Z".repeat(33));
    for text in [
        "MOEX.TQ*",
        "PRIV.C1*",
        "PRIV*",
        "MOEX*",
        "*.X",
        "A*B.*",
        "**",
        "PRIV.C1.A*",
        ".",
        ".*",
        "MOEX..*",
        "PRIV.A.B",
        "PRIVATE.X.*",
        "PRIV.AB.CD",
        "PRIV.A.B.C.*",
        "PRIV.AB.CD.EF.*",
        "MOEX.TQBR.SBER.*",
        "BYBIT.OPT.BTC *",
        "MOEX.TQBR .*",
        "MOEX.TQBR",
        "M.*",
        &too_long,
    ] {
        let error = text.parse::<Topic>().expect_err(text);
        assert!(error.to_string().contains(text), "{error}");
    }
    assert!("".parse::<Topic>().is_err());
}

#[test]
fn order_books_and_the_alias_say_what_to_write() {
    for (text, instead) in [
        ("OB.MOEX.TQBR.*", "MOEX.TQBR.*"),
        ("ob1.moex.tqbr.sber", "MOEX.TQBR.SBER"),
        ("OB50.MOEX.*", "MOEX.*"),
    ] {
        let error = text.parse::<Topic>().expect_err(text);
        assert!(matches!(&error, TopicError::OrderBook { instead: found, .. } if found == instead));
    }
    for (text, instead) in [
        ("MOEX.ROPD.*", "MOEX.ROPT.*"),
        ("moex.ropd.si1", "MOEX.ROPT.SI1"),
    ] {
        let error = text.parse::<Topic>().expect_err(text);
        assert!(matches!(&error, TopicError::Ropd { instead: found, .. } if found == instead));
    }
    assert!("OB51.ABC.*".parse::<Topic>().is_ok());
}

#[test]
fn logins() {
    let text = format!(
        "version = 1\ndefault = \"show\"\n[anonymous]\nhide = [\"MOEX.*\"]\n\
         [[admin]]\nname = \"ops\"\ntoken_sha256 = [\"{}\"]\n\
         [[user]]\nname = \"Alice\"\ntoken_sha256 = [\"{}\", \" {} \"]\ncontribute = true\n\
         [[user]]\nname = \"carol\"\ntoken_sha256 = [\"{}\"]\ndisabled = true\n",
        sha256_hex(b"admin-example"),
        sha256_hex(b"old-example"),
        sha256_hex(b"new-example").to_uppercase(),
        sha256_hex(b"carol-example"),
    );
    let policy = policy(&text);
    for token in ["old-example", "new-example"] {
        let identity = policy.login(&TokenHash::of(token)).expect(token);
        assert_eq!(identity.user.as_deref(), Some("Alice"));
        assert!(identity.can_contribute);
    }
    assert_eq!(policy.login(&TokenHash::of("carol-example")), None);
    assert!(policy.user("carol").is_some());
    for token in ["", "   ", "unknown", "admin-example"] {
        let identity = policy.login(&TokenHash::of(token)).expect(token);
        assert_eq!(identity.user, None, "{token:?}");
        assert!(!identity.can_contribute);
        assert!(!identity.view.shows("MOEX.TQBR.SBER"));
    }
    assert_eq!(policy.admin(&TokenHash::of("admin-example")), Some("ops"));
    assert_eq!(policy.admin(&TokenHash::of("old-example")), None);

    let closed = self::policy("version = 1\ndefault = \"show\"\n");
    assert_eq!(closed.login(&TokenHash::of("")), None);
    assert_eq!(closed.login(&TokenHash::of("unknown")), None);
}

#[test]
fn a_blank_token_is_no_user_even_if_its_hash_is_listed() {
    let text = format!(
        "version = 1\ndefault = \"show\"\n[[user]]\nname = \"u\"\ntoken_sha256 = [\"{}\"]\n",
        sha256_hex(b"  ")
    );
    assert_eq!(policy(&text).login(&TokenHash::of("  ")), None);
}

#[test]
fn whether_all_market_data_is_shown() {
    for (default, own, is_all) in [
        ("show", "", true),
        ("show", "hide = [\"PRIV.*\", \"PRIVATE.XY.*\"]", true),
        ("show", "hide = [\"MOEX.TQBR.SBER\"]", false),
        ("show", "hide = [\"*\"]", false),
        ("hide", "", false),
        ("hide", "show = [\"MOEX.*\"]", false),
        ("hide", "show = [\"*\"]", true),
        ("hide", "show = [\"*\"]\nhide = [\"SIM.*\"]", false),
    ] {
        let text = format!("version = 1\ndefault = \"{default}\"\n[[user]]\nname = \"u\"\n{own}\n");
        let view = policy(&text).user("u").expect("u").view;
        assert_eq!(view.shows_all_market_data(), is_all, "{default} {own}");
    }
}

#[test]
fn a_file_survives_writing_and_reading() {
    let text = format!(
        "version = 1\ndefault = \"hide\"\n[anonymous]\n\
         [[admin]]\nname = \"ops\"\ntoken_sha256 = [\"{}\"]\n\
         [[group]]\nname = \"equities\"\nshow = [\"MOEX.*\"]\nhide = [\"MOEX.RFUD.*\"]\n\
         [[user]]\nname = \"alice\"\ngroups = [\"equities\"]\nshow = [\"PRIV.C001.*\"]\n\
         contribute = true\ndisabled = true\n[[user]]\nname = \"bob\"\n",
        sha256_hex(b"admin-example")
    );
    let file: AccessFile = toml::from_str(&text).expect("parse");
    assert_eq!(file.default, Visibility::Hide);
    assert!(file.anonymous.is_some());
    let written = toml::to_string(&file).expect("serialize");
    let again: AccessFile = toml::from_str(&written).expect(&written);
    assert_eq!(file, again, "{written}");
    assert!(!written.contains("contribute = false"), "{written}");
}

#[test]
fn debug_output_has_no_hashes() {
    let hash = sha256_hex(b"example");
    let other = sha256_hex(b"other-example");
    let text = format!(
        "version = 1\ndefault = \"hide\"\n[[admin]]\nname = \"ops\"\ntoken_sha256 = [\"{other}\"]\n\
         [[user]]\nname = \"alice\"\ntoken_sha256 = [\"{hash}\"]\n"
    );
    let file: AccessFile = toml::from_str(&text).expect("parse");
    let policy = AccessPolicy::from_file(&file).expect("policy");
    let debug = format!(
        "{file:?} {policy:?} {:?} {:?}",
        TokenHash::of("example"),
        policy.login(&TokenHash::of("example"))
    );
    assert!(!debug.contains(&hash) && !debug.contains(&other), "{debug}");
    assert!(debug.contains("TokenHash(..)"));
}
