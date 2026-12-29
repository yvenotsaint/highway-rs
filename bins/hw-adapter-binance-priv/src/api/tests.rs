use std::net::SocketAddr;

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
        ]
    );
    for endpoint in CALLS {
        assert!(endpoint.call.weight <= endpoint.venue.pool().share());
    }
}

#[test]
fn the_rights_are_never_skipped_on_the_mainnet() {
    let loopback = Host::Loopback(SocketAddr::from(([127, 0, 0, 1], 1)));
    for venue in VENUES {
        let real = venue.host(false);
        for network in [Network::Mainnet, Network::Testnet, Network::Demo] {
            assert!(!can_skip_rights(network, [real]), "{venue:?}");
            // One real host among demo hosts is enough.
            let mixed = [venue.host(true), real];
            assert!(!can_skip_rights(network, mixed), "{venue:?}");
        }
        for host in [venue.host(true), loopback] {
            assert!(!can_skip_rights(Network::Mainnet, [host]), "{venue:?}");
            assert!(can_skip_rights(Network::Demo, [host]), "{venue:?}");
        }
    }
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
