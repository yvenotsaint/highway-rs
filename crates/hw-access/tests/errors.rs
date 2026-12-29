//! Every way in which a file is refused.

use hw_access::{sha256_hex, AccessError, AccessPolicy, ParseProblem, Subject};

const HEAD: &str = "version = 1\ndefault = \"show\"\n";

fn error_of(text: &str) -> AccessError {
    AccessPolicy::from_text(text).expect_err(text)
}

fn with_head(body: &str) -> AccessError {
    error_of(&format!("{HEAD}{body}"))
}

fn user() -> Subject {
    Subject::User("u".into())
}

#[test]
fn faults_of_the_format() {
    assert_eq!(
        error_of("version = 2\ndefault = \"show\"\n"),
        AccessError::UnknownVersion { version: 2 }
    );
    for (text, expected) in [
        (
            "version = 1\n",
            ParseProblem::MissingField("default".into()),
        ),
        (
            "default = \"show\"\n",
            ParseProblem::MissingField("version".into()),
        ),
        (
            "version = 1\ndefault = \"maybe\"\n",
            ParseProblem::NotShowOrHide,
        ),
        (
            "version = 1\ndefault = \"show\"\n[[user]]\nname = \"u\"\nhdie = []\n",
            ParseProblem::UnknownField("hdie".into()),
        ),
        (
            "version = 1\ndefault = \"show\"\nusers = []\n",
            ParseProblem::UnknownField("users".into()),
        ),
    ] {
        assert!(
            matches!(&error_of(text), AccessError::Syntax { problem, .. } if *problem == expected),
            "{text}: {}",
            error_of(text)
        );
    }
    let error = with_head("[[user]]\nname = \"u\"\nshow = [\"MOEX.TQ*\"]\n").to_string();
    assert!(error.starts_with("line 5: topic `MOEX.TQ*`"), "{error}");
}

#[test]
fn faults_of_names_and_lists() {
    let long = "n".repeat(65);
    for name in ["", "a b", "\u{e9}", long.as_str()] {
        let error = with_head(&format!("[[user]]\nname = \"{name}\"\n"));
        assert!(
            matches!(error, AccessError::InvalidName { .. }),
            "{name}: {error}"
        );
    }
    for table in ["user", "group", "admin"] {
        let error = with_head(&format!(
            "[[{table}]]\nname = \"x\"\n[[{table}]]\nname = \"X\"\n"
        ));
        assert!(
            matches!(error, AccessError::DuplicateName { .. }),
            "{error}"
        );
    }
    assert_eq!(
        with_head("[[user]]\nname = \"u\"\ngroups = [\"none\"]\n"),
        AccessError::UnknownGroup {
            subject: user(),
            group: "none".into()
        }
    );
    for table in [
        "[anonymous]",
        "[[group]]\nname = \"g\"",
        "[[user]]\nname = \"u\"",
    ] {
        let error = with_head(&format!(
            "{table}\nshow = [\"MOEX.*\"]\nhide = [\"moex.*\"]\n"
        ));
        assert!(matches!(error, AccessError::ShowAndHide { .. }), "{error}");
    }
    let topics: Vec<String> = (0..1001).map(|n| format!("\"MOEX.TQBR.S{n}\"")).collect();
    let list = |count: usize| {
        format!(
            "{HEAD}[[user]]\nname = \"u\"\nhide = [{}]\n",
            topics[..count].join(",")
        )
    };
    assert!(AccessPolicy::from_text(&list(1000)).is_ok());
    assert_eq!(
        error_of(&list(1001)),
        AccessError::TooManyTopics {
            subject: user(),
            count: 1001
        }
    );
}

#[test]
fn faults_of_hashes() {
    let hashes = |list: &str| {
        with_head(&format!(
            "[[user]]\nname = \"u\"\ntoken_sha256 = [{list}]\n"
        ))
    };
    let empty = sha256_hex(b"");
    for list in [
        "\"\"".to_string(),
        format!("\"{empty}\""),
        format!("\"{}\"", empty.to_uppercase()),
    ] {
        assert_eq!(hashes(&list), AccessError::EmptyHash { subject: user() });
    }
    let good = sha256_hex(b"example");
    for list in ["\"REPLACE_ME\"".to_string(), format!("\"{}\"", &good[1..])] {
        assert_eq!(
            hashes(&list),
            AccessError::MalformedHash { subject: user() }
        );
    }
    assert_eq!(
        hashes(&format!("\"{good}\", \"{good}\"")),
        AccessError::DuplicateHash {
            first: user(),
            second: user()
        }
    );
    assert_eq!(
        with_head(&format!(
            "[[admin]]\nname = \"a\"\ntoken_sha256 = [\"{good}\"]\n\
             [[user]]\nname = \"u\"\ntoken_sha256 = [\"{good}\"]\n"
        )),
        AccessError::DuplicateHash {
            first: Subject::Admin("a".into()),
            second: user()
        }
    );
}

#[test]
fn no_error_repeats_a_hash() {
    let hash = sha256_hex(b"example");
    let user = "[[user]]\nname = \"u\"\n";
    for body in [
        format!("{user}token_sha256 = [\"{hash}\"\n"),
        format!("{user}token_sha256 = [\"{hash}]\n"),
        format!("{user}token_sha256 = \"{hash}\"\n"),
        format!("{user}token_sha256 = [{hash}]\n"),
        format!("{user}show = [\"{hash}\"]\n"),
        format!("{user}groups = [\"{hash}\"]\n"),
        format!("{user}\"{hash}\" = 1\n"),
        format!("{user}contribute = \"{hash}\"\n"),
        format!("[[user]]\nname = \"{hash}\"\nhdie = 1\n"),
        format!("[[user]]\nname = \"{hash}\"\ngroups = [\"g\"]\n"),
        format!("default = \"{hash}\"\n"),
    ] {
        let error = with_head(&body);
        let text = format!("{error} {error:?}");
        assert!(!text.contains(&hash[..16]), "{body}: {text}");
    }
}
