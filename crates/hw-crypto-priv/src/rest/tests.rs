use std::error::Error;
use std::num::NonZeroU32;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::clock::ExchangeClock;

const BALANCE: Call = Call {
    path: "/api/v5/account/balance",
    weight: 1,
};
const BAN: &[Refusal] = &[Refusal {
    status: 418,
    least: Duration::from_secs(120),
}];

/// An exchange that gives each connection the next of `answers`. Returns what it was asked.
async fn exchange(answers: &[&str]) -> (Rest, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = Host::Loopback(listener.local_addr().unwrap());
    let answers: Vec<String> = answers.iter().map(ToString::to_string).collect();
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        for answer in answers {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
            }
            stream.write_all(answer.as_bytes()).await.unwrap();
            requests.push(String::from_utf8(request).unwrap());
        }
        requests
    });
    let limit = NonZeroU32::new(100).unwrap();
    let budget = Arc::new(Budget::new(limit, Duration::from_secs(60)));
    (Rest::new(host, budget, BAN).unwrap(), server)
}

fn answer(status: &str, headers: &str, body: &str) -> String {
    let length = body.len();
    format!(
        "HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n{headers}\r\n{body}"
    )
}

fn plain() -> Result<Request, RestError> {
    Ok(Request::default())
}

/// The error and all its causes, as a log would show them.
fn all_texts(error: &RestError) -> String {
    let mut text = format!("{error} {error:?}");
    let mut cause = error.source();
    while let Some(inner) = cause {
        text.push_str(&format!(" {inner} {inner:?}"));
        cause = inner.source();
    }
    text
}

#[tokio::test]
async fn a_request_goes_out_exactly_as_it_was_signed() {
    let ok = answer("200 OK", "x-used: 7\r\n", "{\"code\":\"0\"}");
    let (rest, server) = exchange(&[&ok]).await;
    let sign = || Request::new("ccy=BTC,USDT&cursor=a%2Cb%3D").header("OK-ACCESS-SIGN", "abc+/=");
    let answer = rest.get(&BALANCE, sign).await.unwrap();
    assert_eq!(
        (answer.status, &answer.body[..]),
        (200, &b"{\"code\":\"0\"}"[..])
    );
    assert_eq!(answer.header("X-Used"), Some("7"));
    assert!(answer.sent <= answer.received);
    assert_eq!(rest.budget().paused_for(), None);
    let requests = server.await.unwrap();
    let start = "GET /api/v5/account/balance?ccy=BTC,USDT&cursor=a%2Cb%3D HTTP/1.1\r\n";
    assert!(requests[0].starts_with(start), "{}", requests[0]);
    assert!(
        requests[0].contains("ok-access-sign: abc+/=\r\n"),
        "{}",
        requests[0]
    );
}

#[tokio::test]
async fn an_address_that_would_change_is_not_sent() {
    let (rest, server) = exchange(&[]).await;
    for query in ["a=b c", "a=\"b\"", "a=b#c", "a=\u{e9}", "a=b\n"] {
        let refused = rest.get(&BALANCE, || Ok(Request::new(query))).await;
        let refused = refused.unwrap_err();
        assert!(matches!(refused, RestError::BadAddress { .. }), "{query}");
    }
    for path in ["api", "/a/../b", "/a?b", ".invented.example/a"] {
        let refused = rest.get(&Call { path, weight: 1 }, plain).await;
        assert!(refused.is_err(), "{path}");
    }
    let refused = Request::default().header("OK-ACCESS-KEY", "HIDDEN\n");
    assert!(!all_texts(&refused.unwrap_err()).contains("HIDDEN"));
    server.await.unwrap();
}

#[test]
fn only_plain_names_and_this_computer_are_hosts() {
    let host = |name| Host::Exchange(name).base();
    assert_eq!(
        host("www.invented.example").unwrap(),
        "https://www.invented.example"
    );
    for bad in ["", "a/b", "a:80", "user@a", "a?b"] {
        assert!(host(bad).is_err(), "{bad}");
    }
    let elsewhere = Host::Loopback("192.0.2.1:80".parse().unwrap());
    assert!(elsewhere.base().is_err());
}

#[tokio::test]
async fn refusals_stop_all_requests() {
    let limit = answer("429 Too Many Requests", "retry-after: 30\r\n", "");
    let ban = answer("418 I'm a teapot", "", "");
    for (reply, seconds) in [(&limit, 30), (&ban, 120)] {
        let (rest, server) = exchange(&[reply]).await;
        let answer = rest.get(&BALANCE, plain).await.unwrap();
        assert!(answer.status > 400);
        let wait = rest.budget().paused_for().unwrap();
        let expected = Duration::from_secs(seconds - 5)..=Duration::from_secs(seconds);
        assert!(expected.contains(&wait), "{wait:?}");
        server.await.unwrap();
    }
}

#[tokio::test]
async fn no_error_shows_the_query_and_no_redirect_is_followed() {
    let to = "location: /elsewhere\r\n";
    let redirect = answer("302 Found", to, "");
    let cut = "HTTP/1.1 200 OK\r\ncontent-length: 99\r\n\r\n{";
    let (rest, server) = exchange(&[&redirect, cut]).await;
    let signed = || Ok(Request::new("signature=HIDDEN"));
    assert_eq!(rest.get(&BALANCE, signed).await.unwrap().status, 302);
    let incomplete = rest.get(&BALANCE, signed).await.unwrap_err();
    assert_eq!(server.await.unwrap().len(), 2);
    let no_connection = rest.get(&BALANCE, signed).await.unwrap_err();
    for error in [incomplete, no_connection] {
        assert!(matches!(error, RestError::Failed(_)));
        assert!(
            !all_texts(&error).contains("HIDDEN"),
            "{}",
            all_texts(&error)
        );
    }
}

#[tokio::test]
async fn nothing_is_sent_without_the_time_of_the_exchange() {
    let (rest, server) = exchange(&[]).await;
    let clock = ExchangeClock::default();
    let sign = || Ok(Request::new(format!("timestamp={}", clock.now_ms()?)));
    let refused = rest.get(&BALANCE, sign).await.unwrap_err();
    assert!(matches!(refused, RestError::Clock(ClockError::NotMeasured)));
    server.await.unwrap();
}

const FUNDING: ReadingPost = ReadingPost {
    path: "/sapi/v1/asset/get-funding-asset",
    weight: 3,
};
const STREAM_KEY: ListenKeyCall = ListenKeyCall {
    path: "/fapi/v1/listenKey",
    weight: 2,
};
const LISTEN_KEY: &str = "INVENTEDlistenKEY0123456789";

fn listen_key(text: &str) -> Secret {
    Secret::from(text.to_string())
}

fn signed() -> Result<Request, RestError> {
    Request::new("timestamp=1&signature=HIDDEN").header("X-MBX-APIKEY", "INVENTED")
}

#[tokio::test]
async fn each_kind_of_call_goes_out_with_its_method_and_without_a_body() {
    let ok = answer("200 OK", "", "{}");
    let (rest, server) = exchange(&[&ok, &ok, &ok]).await;
    rest.post_read(&FUNDING, signed).await.unwrap();
    rest.create_listen_key(&STREAM_KEY, signed).await.unwrap();
    let with_key = |parameter: &str| Ok(Request::new(format!("{parameter}&timestamp=1")));
    let key = listen_key(LISTEN_KEY);
    let renewed = rest.renew_listen_key(&STREAM_KEY, &key, with_key).await;
    assert_eq!(renewed.unwrap().status, 200);
    let requests = server.await.unwrap();
    let starts = [
        "POST /sapi/v1/asset/get-funding-asset?timestamp=1&signature=HIDDEN HTTP/1.1\r\n",
        "POST /fapi/v1/listenKey?timestamp=1&signature=HIDDEN HTTP/1.1\r\n",
        "PUT /fapi/v1/listenKey?listenKey=INVENTEDlistenKEY0123456789&timestamp=1 HTTP/1.1\r\n",
    ];
    for (request, start) in requests.iter().zip(starts) {
        assert!(request.starts_with(start), "{request}");
        assert!(request.contains("content-length: 0\r\n"), "{request}");
    }
    assert!(requests[0].contains("x-mbx-apikey: INVENTED\r\n"));
}

#[tokio::test]
async fn a_header_of_the_adapter_cannot_announce_a_body() {
    let ok = answer("200 OK", "", "");
    let (rest, server) = exchange(&[&ok]).await;
    let sign = || Request::default().header("content-length", "5");
    rest.post_read(&FUNDING, sign).await.unwrap();
    let requests = server.await.unwrap();
    assert!(
        requests[0].contains("content-length: 0\r\n"),
        "{}",
        requests[0]
    );
    assert!(
        !requests[0].contains("content-length: 5"),
        "{}",
        requests[0]
    );
}

#[tokio::test]
async fn a_listen_key_that_could_add_to_the_query_is_not_sent() {
    let (rest, server) = exchange(&[]).await;
    let long = "a".repeat(257);
    for bad in ["", "a&b=c", "a=b", "a b", "a%26", "a#", "a/b", &long] {
        let sign = |_: &str| -> Result<Request, RestError> { panic!("nothing to sign") };
        let key = listen_key(bad);
        let refused = rest.renew_listen_key(&STREAM_KEY, &key, sign).await;
        let refused = refused.unwrap_err();
        assert!(matches!(refused, RestError::BadListenKey { .. }), "{bad}");
        assert!(all_texts(&refused).len() < 200);
    }
    server.await.unwrap();
}

#[tokio::test]
async fn no_error_of_post_and_put_shows_a_key_or_a_query() {
    let redirect = answer("307 Temporary Redirect", "location: /elsewhere\r\n", "");
    let cut = "HTTP/1.1 200 OK\r\ncontent-length: 99\r\n\r\n{";
    let (rest, server) = exchange(&[&redirect, cut]).await;
    let key = listen_key(LISTEN_KEY);
    let sign = |parameter: &str| {
        Request::new(format!("{parameter}&signature=HIDDEN")).header("X-MBX-APIKEY", "HIDDEN")
    };
    // The redirect is an answer like any other and is not followed.
    let moved = rest.renew_listen_key(&STREAM_KEY, &key, sign).await;
    assert_eq!(moved.unwrap().status, 307);
    let incomplete = rest.renew_listen_key(&STREAM_KEY, &key, sign).await;
    assert_eq!(server.await.unwrap().len(), 2);
    let no_connection = rest.renew_listen_key(&STREAM_KEY, &key, sign).await;
    let created = rest.create_listen_key(&STREAM_KEY, signed).await;
    let read = rest.post_read(&FUNDING, signed).await;
    for result in [incomplete, no_connection, created, read] {
        let error = result.unwrap_err();
        assert!(matches!(error, RestError::Failed(_)));
        let shown = all_texts(&error);
        assert!(!shown.contains("HIDDEN"), "{shown}");
        assert!(!shown.contains(LISTEN_KEY), "{shown}");
    }
}

#[tokio::test]
async fn post_and_put_share_the_budget_and_the_refusals() {
    let ban = answer("418 I'm a teapot", "", "");
    let (rest, server) = exchange(&[&ban]).await;
    rest.post_read(&FUNDING, signed).await.unwrap();
    assert!(rest.budget().paused_for().is_some());
    assert_eq!(rest.budget().used_percent(), 3);
    server.await.unwrap();

    let (rest, server) = exchange(&[]).await;
    let heavy = ReadingPost {
        weight: 101,
        ..FUNDING
    };
    let refused = rest.post_read(&heavy, signed).await.unwrap_err();
    assert!(matches!(refused, RestError::TooHeavy(_)));
    server.await.unwrap();
}
