use super::*;

/// Writes `text` to a file of its own and reads it with `load`.
fn load_with(
    load: fn(&Path) -> Result<AccountMap, AccountsError>,
    text: &str,
) -> Result<AccountMap, AccountsError> {
    // Every test has a thread of its own.
    let thread = std::thread::current().id();
    let name = format!("hw-accounts-{}-{thread:?}.toml", std::process::id());
    let path = std::env::temp_dir().join(name);
    fs::write(&path, text).unwrap();
    let loaded = load(&path);
    fs::remove_file(&path).unwrap();
    loaded
}

fn clients(text: &str) -> Result<AccountMap, AccountsError> {
    load_with(AccountMap::load_clients, text)
}

fn shares(text: &str) -> Result<AccountMap, AccountsError> {
    load_with(AccountMap::load_money_and_securities, text)
}

fn entry(code: &str, owner: &str, account: &str, more: &str) -> String {
    format!("[[account]]\ncode = {code:?}\nowner = {owner:?}\naccount = {account:?}\n{more}\n")
}

/// The message of a refusal. It must not contain a code; all codes here have `SECRET`.
fn refusal(loaded: Result<AccountMap, AccountsError>) -> String {
    let error = loaded.unwrap_err();
    let mut text = format!("{error} {error:?}");
    if let Some(cause) = std::error::Error::source(&error) {
        text = format!("{text} {cause}");
    }
    assert!(!text.to_uppercase().contains("SECRET"), "{text}");
    text
}

#[test]
fn codes_that_differ_only_in_case_or_signs_stay_apart() {
    let codes = ["ab001", "AB001", "AB 001", "AB-001", "AB+001"];
    let owners = ["C001", "C002", "C003", "C004", "C005"];
    let text: String = codes
        .iter()
        .zip(owners)
        .map(|(code, owner)| entry(code, owner, "MXD_1", ""))
        .collect();
    let map = clients(&text).unwrap();
    assert_eq!(map.code_count(), 5);
    for (code, owner) in codes.iter().zip(owners) {
        let account = map.find(CodeType::Client, code).unwrap();
        assert_eq!((account.owner(), account.name()), (owner, "MXD_1"));
        assert_eq!(account.scope(), Scope::Full);
        let path = account.path("POS_EXAMPLE").unwrap();
        assert_eq!(path.as_str(), format!("PRIV.{owner}.MXD_1.POS_EXAMPLE"));
    }
    for code in ["Ab001", "ab001 ", "", "AB_001"] {
        assert_eq!(map.find(CodeType::Client, code), None, "{code:?}");
    }
    assert_eq!(map.find(CodeType::Money, "ab001"), None);
    assert!(!format!("{map:?}").contains("001"));
}

#[test]
fn money_and_securities_may_share_an_account_and_a_code() {
    let text = [
        entry("L01", "C001", "MXS_1", "type = \"money\""),
        entry("L01", "C001", "MXS_1", "type = \"securities\""),
        entry(
            "L02",
            "C002",
            "MXS_1",
            "type = \"money\"\nscope = \"limits\"",
        ),
    ]
    .concat();
    let map = shares(&text).unwrap();
    assert_eq!(map.code_count(), 3);
    let money = map.find(CodeType::Money, "L02").unwrap();
    assert_eq!((money.owner(), money.scope()), ("C002", Scope::Limits));
    assert!(map.find(CodeType::Securities, "L01").is_some());
    assert_eq!(map.find(CodeType::Securities, "L02"), None);
}

#[test]
fn a_repeated_code_or_account_is_refused_with_both_lines() {
    let same_code = [
        entry("SECRET1", "C001", "A1", ""),
        entry("SECRET1", "C002", "A1", ""),
    ]
    .concat();
    assert!(refusal(clients(&same_code)).contains("lines 2 and 7: the same code twice"));
    // In a path, upper and lower case are the same.
    let same_account = [
        entry("SECRET1", "C001", "A1", ""),
        entry("SECRET2", "c001", "a1", ""),
    ]
    .concat();
    let text = refusal(clients(&same_account));
    assert!(text.contains("lines 2 and 7: two codes for the same owner and account"));
}

#[test]
fn the_type_must_fit_the_market() {
    let without = entry("SECRET1", "C001", "A1", "");
    let with = entry("SECRET1", "C001", "A1", "type = \"money\"");
    assert!(refusal(shares(&without)).contains("line 2: this adapter needs type = "));
    assert!(refusal(clients(&with)).contains("line 2: this adapter needs an entry without type"));
}

#[test]
fn bad_codes_and_names_are_refused() {
    for code in ["", " SECRET1", "SECRET1 ", "\t"] {
        let text = refusal(clients(&entry(code, "C001", "A1", "")));
        assert!(text.contains("line 2: the code is empty or has spaces"));
    }
    for (owner, account) in [
        ("C", "A1"),
        ("C123456789012", "A1"),
        ("C001", ""),
        ("C001", "A1234567890123456"),
        ("C-01", "A1"),
        ("C001.X", "A1"),
        ("C001", "A.1"),
        (" C001", "A1"),
        ("C001", "A1 "),
        ("*", "A1"),
        ("\u{421}001", "A1"),
    ] {
        let text = refusal(clients(&entry("SECRET1", owner, account, "")));
        assert!(text.contains("line 2: owner must"), "{owner} {account}");
    }
}

#[test]
fn no_client_can_have_the_name_of_the_adapters_own_records() {
    for owner in ["OPS", "ops"] {
        let text = refusal(clients(&entry("a", owner, "A1", "")));
        assert!(text.contains("line 2: the owner OPS is reserved"), "{text}");
    }
}

#[test]
fn unreadable_files_are_refused_without_quoting_them() {
    for (text, line) in [
        ("[[account]]\ncode = SECRET1\n", 2),
        ("[[account]]\n\ncode = \"SECRET1\n", 3),
        ("[[account]]\nowner = \"C001\"\nSECRET1 = 1\n", 3),
        (
            "[[account]]\ncode = \"SECRET1\"\nowner = \"C001\"\naccount = \"A1\"\nscope = \"SECRET\"\n",
            5,
        ),
        ("[[account]]\ncode = \"SECRET1\"\nowner = \"C001\"\n", 1),
        ("[[SECRET]]\n", 1),
    ] {
        let shown = refusal(clients(text));
        let expected = format!("line {line}: not readable");
        assert!(shown.contains(&expected), "{text}: {shown}");
    }
    // A code without quotes that looks like a number.
    let number = refusal(clients("[[account]]\ncode = 7654321\n"));
    assert!(number.contains("line 2") && !number.contains("7654321"));
}

#[test]
fn empty_and_missing_files_are_refused() {
    for text in ["", "# only a comment\n", "account = []\n"] {
        assert!(matches!(clients(text), Err(AccountsError::Empty)));
    }
    let missing = AccountMap::load_clients(Path::new("/no/such/accounts.toml"));
    assert!(refusal(missing).contains("/no/such/accounts.toml"));
}

#[test]
fn an_item_that_does_not_fit_makes_no_path() {
    let map = clients(&entry("ab001", "C12345678901", "A123456789012345", "")).unwrap();
    let account = map.find(CodeType::Client, "ab001").unwrap();
    assert!(account.path("POS_EXAMPLE").is_ok());
    for item in ["", "A.B", "POS EXAMPLE", &"X".repeat(32)] {
        assert!(account.path(item).is_err(), "{item}");
    }
}
