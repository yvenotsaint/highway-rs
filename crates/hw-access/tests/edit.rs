//! Each edit on a file in memory, and the edits as JSON.

use hw_access::{AccessFile, AccessPolicy, Edit, EditError, Setting, Topic, Visibility, Who};

const HASH: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const OTHER_HASH: &str = "2222222222222222222222222222222222222222222222222222222222222222";

fn sample() -> AccessFile {
    let text = format!(
        "version = 1\ndefault = \"hide\"\n\
         [[admin]]\nname = \"Ops\"\ntoken_sha256 = [\"{OTHER_HASH}\"]\n\
         [[group]]\nname = \"Equities\"\nshow = [\"MOEX.*\"]\n\
         [[user]]\nname = \"Alice\"\ngroups = [\"equities\"]\nshow = [\"BYBIT.*\"]\n"
    );
    toml::from_str(&text).expect("sample")
}

fn applied(edits: &[Edit]) -> AccessFile {
    let mut file = sample();
    for edit in edits {
        edit.apply(&mut file).expect("apply");
    }
    AccessPolicy::from_file(&file).expect("valid");
    file
}

fn refused(edit: Edit) -> EditError {
    let mut file = sample();
    let error = edit.apply(&mut file).expect_err("refused");
    assert_eq!(file, sample(), "a refused edit changes nothing");
    error
}

fn topic(text: &str) -> Topic {
    text.parse().expect("topic")
}

fn set(who: Who, text: &str, visibility: Setting) -> Edit {
    Edit::SetTopic {
        who,
        topic: topic(text),
        visibility,
    }
}

fn member(group: &str, user: &str, is_member: bool) -> Edit {
    Edit::SetMember {
        group: group.into(),
        user: user.into(),
        member: is_member,
    }
}

fn tokens(hash: &str, keep_old: bool) -> Edit {
    Edit::SetTokens {
        user: "alice".into(),
        token_sha256: vec![hash.into()],
        keep_old,
    }
}

fn alice() -> Who {
    Who::User("ALICE".into())
}

#[test]
fn groups_users_and_members() {
    let file = applied(&[
        Edit::AddGroup { name: "fx".into() },
        Edit::AddUser { name: "bob".into() },
        member("FX", "Bob", true),
        member("fx", "bob", true),
        member("EQUITIES", "bob", true),
    ]);
    assert_eq!(file.users[1].groups, ["fx", "Equities"]);
    assert!(file.users[1].token_sha256.is_empty());

    let file = applied(&[
        member("equities", "alice", false),
        member("equities", "alice", false),
        Edit::RemoveGroup {
            name: "EQUITIES".into(),
        },
        Edit::RemoveUser {
            name: "alice".into(),
        },
    ]);
    assert!(file.groups.is_empty() && file.users.is_empty());
}

#[test]
fn a_topic_rule_is_replaced_in_the_entry_that_is_there() {
    let file = applied(&[set(alice(), "bybit.*", Setting::Hide)]);
    assert_eq!(file.users[0].name, "Alice");
    assert!(file.users[0].show.is_empty());
    assert_eq!(file.users[0].hide, [topic("BYBIT.*")]);

    let file = applied(&[
        set(alice(), "BYBIT.*", Setting::Inherit),
        set(alice(), "OKX.*", Setting::Inherit),
        set(Who::Group("equities".into()), "MOEX.RFUD.*", Setting::Hide),
        set(Who::Group("equities".into()), "MOEX.RFUD.*", Setting::Show),
    ]);
    assert!(file.users[0].show.is_empty() && file.users[0].hide.is_empty());
    assert_eq!(file.groups[0].show, [topic("MOEX.*"), topic("MOEX.RFUD.*")]);
    assert!(file.groups[0].hide.is_empty());
}

#[test]
fn anonymous_is_added_and_removed_with_its_rules() {
    let allow = |allowed| Edit::SetAnonymous { allowed };
    let rule = set(Who::Anonymous, "SIM.*", Setting::Show);
    let file = applied(&[allow(true), rule.clone(), allow(true)]);
    assert_eq!(file.anonymous.expect("anonymous").show, [topic("SIM.*")]);
    assert!(applied(&[allow(true), rule.clone(), allow(false)])
        .anonymous
        .is_none());
    assert_eq!(refused(rule), EditError::NoAnonymous);
    let inherit = set(Who::Anonymous, "SIM.*", Setting::Inherit);
    assert_eq!(refused(inherit), EditError::NoAnonymous);
}

#[test]
fn tokens_and_switches() {
    let file = applied(&[tokens(HASH, false), tokens(&"3".repeat(64), true)]);
    assert_eq!(
        file.users[0].token_sha256,
        [HASH.to_string(), "3".repeat(64)]
    );
    let file = applied(&[tokens(HASH, true), tokens(&"3".repeat(64), false)]);
    assert_eq!(file.users[0].token_sha256, ["3".repeat(64)]);

    let file = applied(&[
        Edit::SetDisabled {
            user: "alice".into(),
            disabled: true,
        },
        Edit::SetContribute {
            user: "alice".into(),
            contribute: true,
        },
        Edit::SetDefault {
            default: Visibility::Show,
        },
    ]);
    assert!(file.users[0].disabled && file.users[0].contribute);
    assert_eq!(file.default, Visibility::Show);
}

#[test]
fn admins_are_added_and_removed_also_the_last() {
    let file = applied(&[
        Edit::AddAdmin {
            name: "second".into(),
            token_sha256: vec![HASH.into()],
        },
        Edit::RemoveAdmin { name: "ops".into() },
        Edit::RemoveAdmin {
            name: "SECOND".into(),
        },
    ]);
    assert!(file.admins.is_empty());
}

#[test]
fn what_is_not_there_or_is_there_already_is_refused() {
    let name = || "nobody".to_string();
    let unknown_user = EditError::UnknownUser(name());
    assert_eq!(refused(Edit::RemoveUser { name: name() }), unknown_user);
    assert_eq!(refused(member("equities", "nobody", false)), unknown_user);
    assert_eq!(
        refused(set(Who::User(name()), "MOEX.*", Setting::Inherit)),
        unknown_user
    );
    let unknown_group = EditError::UnknownGroup(name());
    assert_eq!(refused(Edit::RemoveGroup { name: name() }), unknown_group);
    assert_eq!(refused(member("nobody", "alice", true)), unknown_group);
    assert_eq!(
        refused(Edit::RemoveAdmin { name: name() }),
        EditError::UnknownAdmin(name())
    );
    assert_eq!(
        refused(Edit::AddUser {
            name: "ALICE".into()
        }),
        EditError::UserExists("ALICE".into())
    );
    assert_eq!(
        refused(Edit::AddGroup {
            name: "equities".into()
        }),
        EditError::GroupExists("equities".into())
    );
    assert_eq!(
        refused(Edit::AddAdmin {
            name: "OPS".into(),
            token_sha256: Vec::new()
        }),
        EditError::AdminExists("OPS".into())
    );
    assert_eq!(
        refused(Edit::RemoveGroup {
            name: "Equities".into()
        }),
        EditError::GroupHasMembers {
            group: "Equities".into(),
            members: 1
        }
    );
}

fn assert_json(json: &str, edit: &Edit) {
    let read: Edit = serde_json::from_str(json).expect(json);
    assert_eq!(&read, edit);
    assert_eq!(serde_json::to_string(edit).expect("write"), json);
}

#[test]
fn edits_of_names_and_switches_have_these_json_forms() {
    let name = || "x".to_string();
    assert_json(
        r#"{"op":"add_group","name":"x"}"#,
        &Edit::AddGroup { name: name() },
    );
    assert_json(
        r#"{"op":"remove_group","name":"x"}"#,
        &Edit::RemoveGroup { name: name() },
    );
    assert_json(
        r#"{"op":"add_user","name":"x"}"#,
        &Edit::AddUser { name: name() },
    );
    assert_json(
        r#"{"op":"remove_user","name":"x"}"#,
        &Edit::RemoveUser { name: name() },
    );
    assert_json(
        r#"{"op":"remove_admin","name":"x"}"#,
        &Edit::RemoveAdmin { name: name() },
    );
    assert_json(
        r#"{"op":"set_member","group":"g","user":"u","member":true}"#,
        &member("g", "u", true),
    );
    assert_json(
        r#"{"op":"set_disabled","user":"x","disabled":true}"#,
        &Edit::SetDisabled {
            user: name(),
            disabled: true,
        },
    );
    assert_json(
        r#"{"op":"set_contribute","user":"x","contribute":false}"#,
        &Edit::SetContribute {
            user: name(),
            contribute: false,
        },
    );
}

#[test]
fn edits_of_the_whole_file_have_these_json_forms() {
    assert_json(
        r#"{"op":"set_default","default":"hide"}"#,
        &Edit::SetDefault {
            default: Visibility::Hide,
        },
    );
    assert_json(
        r#"{"op":"set_anonymous","allowed":true}"#,
        &Edit::SetAnonymous { allowed: true },
    );
}

#[test]
fn edits_of_topics_and_tokens_have_these_json_forms() {
    let topic_edit = |who: &str, visibility: &str| {
        format!(r#"{{"op":"set_topic","who":{who},"topic":"MOEX.*","visibility":"{visibility}"}}"#)
    };
    assert_json(
        &topic_edit(r#"{"user":"alice"}"#, "show"),
        &set(Who::User("alice".into()), "MOEX.*", Setting::Show),
    );
    assert_json(
        &topic_edit(r#"{"group":"equities"}"#, "hide"),
        &set(Who::Group("equities".into()), "MOEX.*", Setting::Hide),
    );
    assert_json(
        &topic_edit(r#""anonymous""#, "inherit"),
        &set(Who::Anonymous, "MOEX.*", Setting::Inherit),
    );
    assert_json(
        &format!(
            r#"{{"op":"set_tokens","user":"alice","token_sha256":["{HASH}"],"keep_old":true}}"#
        ),
        &tokens(HASH, true),
    );
    assert_json(
        &format!(r#"{{"op":"add_admin","name":"x","token_sha256":["{HASH}"]}}"#),
        &Edit::AddAdmin {
            name: "x".into(),
            token_sha256: vec![HASH.into()],
        },
    );
}

#[test]
fn json_with_anything_else_is_refused() {
    for json in [
        r#"{"op":"add_group","name":"x","extra":1}"#,
        r#"{"op":"set_anonymous","allowed":true,"name":"x"}"#,
        r#"{"op":"set_topic","who":{"user":"a","group":"b"},"topic":"MOEX.*","visibility":"show"}"#,
        r#"{"op":"set_topic","who":{"admin":"a"},"topic":"MOEX.*","visibility":"show"}"#,
        r#"{"op":"set_topic","who":"anonymous","topic":"MOEX.TQ*","visibility":"show"}"#,
        r#"{"op":"drop_all"}"#,
        r#"{"name":"x"}"#,
    ] {
        assert!(serde_json::from_str::<Edit>(json).is_err(), "{json}");
    }
}

#[test]
fn debug_and_display_count_tokens_and_hide_hashes() {
    let edit = tokens(HASH, false);
    assert_eq!(
        edit.to_string(),
        "set_tokens user=alice tokens=1 keep_old=false"
    );
    assert!(!format!("{edit:?}").contains(HASH));
    let pasted = Edit::AddUser { name: HASH.into() };
    assert_eq!(pasted.to_string(), "add_user user=<hidden>");
}
