use std::net::SocketAddr;

use hw_crypto_priv::{Secret, Signer};

use hw_crypto_priv::{Directory, Settings};

use super::listen::{Product, PRODUCTS};
use super::READING_POSTS;
use super::*;

#[test]
fn the_program_only_reads() {
    assert_eq!(
        CALLS.map(|endpoint| endpoint.call.path),
        [
            "/api/v3/time",
            "/sapi/v1/account/apiRestrictions",
            "/sapi/v1/account/info",
            "/sapi/v1/portfolio/account",
            "/api/v3/account",
            "/fapi/v3/account",
            "/fapi/v3/positionRisk",
            "/fapi/v1/symbolConfig",
            "/fapi/v1/accountConfig",
            "/dapi/v1/account",
            "/dapi/v1/positionRisk",
            "/dapi/v1/exchangeInfo",
            "/sapi/v1/margin/account",
            "/sapi/v1/margin/isolated/account",
            "/eapi/v1/marginAccount",
            "/eapi/v1/position",
            "/papi/v1/account",
            "/papi/v1/balance",
            "/papi/v1/um/positionRisk",
            "/papi/v1/cm/positionRisk",
            "/papi/v2/um/account",
            "/papi/v1/cm/account",
            "/papi/v1/um/accountConfig",
            "/fapi/v1/exchangeInfo",
            "/sapi/v1/simple-earn/flexible/position",
            "/sapi/v1/simple-earn/locked/position",
            "/sapi/v1/asset/get-p2p-asset",
            "/sapi/v1/asset/wallet/balance",
        ]
    );
    for endpoint in CALLS {
        assert!(endpoint.call.weight <= endpoint.venue.pool().share());
    }
}

#[test]
fn one_call_reads_with_post_and_no_path_changes_anything() {
    assert_eq!(
        READING_POSTS.map(|call| call.path),
        ["/sapi/v1/asset/get-funding-asset"]
    );
    let changing = [
        "set",
        "subscribe",
        "redeem",
        "transfer",
        "borrow",
        "repay",
        "order",
    ];
    let gets = CALLS.map(|endpoint| endpoint.call.path);
    let posts = READING_POSTS.map(|call| call.path);
    let keys = PRODUCTS.map(|product| product.call().path);
    for path in gets.into_iter().chain(posts).chain(keys) {
        let found = path.split('/').find(|part| changing.contains(part));
        assert_eq!(found, None, "{path}");
    }
}

/// The only `POST` and `PUT` besides a request that reads: the listen keys.
#[test]
fn the_listen_keys_are_the_only_other_requests() {
    assert_eq!(
        PRODUCTS.map(|product| (product.venue(), product.call().path)),
        [
            (Venue::Usdm, "/fapi/v1/listenKey"),
            (Venue::Coinm, "/dapi/v1/listenKey"),
            (Venue::Options, "/eapi/v1/listenKey"),
            (Venue::Sapi, "/sapi/v2/margin/listen-key"),
            (Venue::Portfolio, "/papi/v1/listenKey"),
        ]
    );
}

#[test]
fn every_stream_address_has_a_slash_after_the_host() {
    let address = |is_demo, product: Product| {
        let host = product.stream_host(is_demo)?;
        Some(product.address(host, "KEY1"))
    };
    let of = |is_demo| PRODUCTS.map(|product| address(is_demo, product));
    let um = "/private/ws?listenKey=KEY1&events=ACCOUNT_UPDATE/ACCOUNT_CONFIG_UPDATE";
    let mainnet = [
        format!("wss://fstream.binance.com{um}"),
        "wss://dstream.binance.com/ws/KEY1".to_string(),
        "wss://fstream.binance.com/private/ws/KEY1".to_string(),
        "wss://fstream.binance.com/private/ws/KEY1".to_string(),
        "wss://fstream.binance.com/pm/ws/KEY1".to_string(),
    ];
    assert_eq!(of(false), mainnet.map(Some));
    let [usdm, coinm, rest @ ..] = of(true);
    assert_eq!(usdm, Some(format!("wss://demo-fstream.binance.com{um}")));
    assert_eq!(
        coinm.as_deref(),
        Some("wss://demo-dstream.binance.com/ws/KEY1")
    );
    let [options, others @ ..] = rest;
    let expected = "wss://fstream.binancefuture.com/private/ws/KEY1";
    assert_eq!(options.as_deref(), Some(expected));
    assert!(others.iter().all(Option::is_none));
}

#[test]
fn the_rights_are_never_skipped_on_the_mainnet() {
    let loopback = Host::Loopback(SocketAddr::from(([127, 0, 0, 1], 1)));
    for venue in VENUES {
        let real = venue.host(false).unwrap();
        for network in [Network::Mainnet, Network::Testnet, Network::Demo] {
            assert!(!can_skip_rights(network, [real]), "{venue:?}");
            // One real host among demo hosts is enough.
            let mixed = [loopback, real];
            assert!(!can_skip_rights(network, mixed), "{venue:?}");
        }
        for host in venue.host(true).into_iter().chain([loopback]) {
            assert!(!can_skip_rights(Network::Mainnet, [host]), "{venue:?}");
            assert!(can_skip_rights(Network::Demo, [host]), "{venue:?}");
        }
    }
}

#[test]
fn demo_options_are_at_the_testnet_and_portfolio_margin_has_no_demo() {
    let testnet = Host::Exchange("testnet.binancefuture.com");
    assert_eq!(Venue::Options.host(true), Some(testnet));
    assert_eq!(Venue::Portfolio.host(true), None);
    assert!(stream_url(true).contains("demo-ws-api"));
    assert!(!stream_url(false).contains("demo"));
}

/// The example of the documentation of the signature.
#[test]
fn a_subscription_is_signed_over_sorted_parameters() {
    let secret = Secret::from("INVENTEDSECRET0001".to_string());
    let text =
        format!("apiKey=INVENTEDKEY0001&filter={FILTER}&recvWindow=5000&timestamp=1798700000000");
    let signature = Signer::hmac_sha256(&secret).sign(&text).to_hex();
    assert_eq!(
        signature,
        "7b9cbd4a45471f0b115c9052507648dd89a86bf7e65a0c11bb029b816a1e4123"
    );
}

#[test]
fn a_query_is_signed_as_the_documented_example() {
    let secret = Secret::from("INVENTEDSECRET0001".to_string());
    let signature = Signer::hmac_sha256(&secret).sign("recvWindow=5000&timestamp=1798700000000");
    assert_eq!(
        signature.to_hex(),
        "e11e43ac857937a401f353311bf8fdf53effd091e88a1b3d04b8780a99411179"
    );
}

#[test]
fn a_signature_of_base64_is_percent_encoded() {
    assert_eq!(percent_encoded("ab+c/d=="), "ab%2Bc%2Fd%3D%3D");
}

#[test]
fn codes_are_sorted_by_what_helps() {
    let of = |status, code| refusal("/x", status, code);
    assert!(matches!(of(400, -1021), ApiError::Time { .. }));
    assert!(matches!(of(400, -1022), ApiError::Signature { .. }));
    for code in [-2014, -2015, -2017] {
        assert!(matches!(of(401, code), ApiError::Key { .. }), "{code}");
    }
    assert!(matches!(of(401, 0), ApiError::Key { .. }));
    for (status, code) in [(400, -1003), (429, 0), (418, 0)] {
        assert!(matches!(of(status, code), ApiError::TooMany { .. }));
    }
    for code in [-3003, -4109] {
        assert!(matches!(of(400, code), ApiError::NoProduct { .. }));
    }
    assert!(matches!(of(400, -21001), ApiError::NotPortfolio { .. }));
    for (status, code) in [(503, 0), (500, -1007), (400, -1008), (400, -1016), (403, 0)] {
        assert!(matches!(of(status, code), ApiError::Failed { .. }));
    }
}

#[test]
fn an_error_with_status_200_and_nonsense_are_no_answers() {
    assert!(read("/x", 200, b"{\"uid\":1}").is_ok());
    assert!(read("/x", 200, b"[]").is_ok());
    assert!(read("/x", 200, b"<html>").is_err());
    let refused = read("/x", 200, b"{\"code\":-2015,\"msg\":\"HIDDEN\"}");
    let text = refused.unwrap_err().to_string();
    assert!(!text.contains("HIDDEN"), "{text}");
}

fn shared(network: &str) -> Shared {
    let folder = std::env::temp_dir().join(format!(
        "hw-binance-priv-hosts-{}-{network}",
        std::process::id()
    ));
    std::fs::create_dir_all(&folder).unwrap();
    let accounts = folder.join("accounts.toml");
    std::fs::write(
        &accounts,
        "[[account]]\ncode = \"1\"\nowner = \"C001\"\naccount = \"BN_1\"\n",
    )
    .unwrap();
    let text = format!(
        "network = \"{network}\"\naccounts = \"{}\"\n[[login]]\nname = \"a\"\nregion = \"global\"\n\
         key_file = \"/nonexistent\"\nshm_path = \"/dev/shm/x.ring\"\nsource_id = 1\n",
        accounts.display()
    );
    let settings = folder.join("settings.toml");
    std::fs::write(&settings, text).unwrap();
    let settings = Settings::load(&settings, &EXCHANGE).unwrap();
    let directory = Directory::load(&settings.accounts, &EXCHANGE).unwrap();
    std::fs::remove_dir_all(&folder).unwrap();
    Shared::new(settings, directory).unwrap()
}

#[test]
fn the_mainnet_has_every_host_and_checks_the_rights() {
    let shared = shared("mainnet");
    let names: Vec<Host> = VENUES.iter().map(|venue| shared.hosts[venue]).collect();
    let expected = [
        "api.binance.com",
        "api.binance.com",
        "fapi.binance.com",
        "dapi.binance.com",
        "eapi.binance.com",
        "papi.binance.com",
    ];
    assert_eq!(names, expected.map(Host::Exchange));
    assert_eq!(shared.stream_url, "wss://ws-api.binance.com:443/ws-api/v3");
    assert!(shared.checks_rights());
}

#[test]
fn demo_has_only_demo_hosts() {
    let shared = shared("demo");
    let names: Vec<Host> = shared.hosts.values().copied().collect();
    let expected = [
        "demo-api.binance.com",
        "demo-api.binance.com",
        "demo-fapi.binance.com",
        "demo-dapi.binance.com",
        "testnet.binancefuture.com",
    ];
    assert_eq!(names, expected.map(Host::Exchange));
    assert_eq!(shared.stream_url, "wss://demo-ws-api.binance.com/ws-api/v3");
    assert!(!shared.checks_rights());
}
