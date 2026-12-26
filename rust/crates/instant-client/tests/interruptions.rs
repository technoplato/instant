//! Why what a client writes and asks is not reaching the server, and since
//! when: `Reactor::interruption`, for a host that tells its user. And each
//! try to connect and each end, once: `Reactor::connection_events`, for a
//! host that keeps a log.
//!
//! Every test makes the trouble itself, on this machine: a port nobody
//! listens on, a server that goes silent, one that answers HTTP and no
//! WebSocket, one that refuses the session, one that sets a limit, and a
//! device whose host says it has no network.

mod support;

use instant_client::{Cause, ClientOptions, ConnectionConfig, ConnectionEvent, Interruption, Reactor};
use instant_client::reactor::ConnectionStatus;
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64
}

/// Quick to notice silence and to connect again.
fn quick() -> ClientOptions {
    ClientOptions::default()
        .with_liveness(ms(100), ms(400))
        .with_backoff(ms(20), ms(60))
        .with_retry(ms(10), ms(40))
}

async fn started(addr: SocketAddr) -> Reactor {
    let config = ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://{addr}/runtime/session"));
    let reactor = Reactor::with_options(config, quick());
    reactor.start().await.expect("start");
    reactor
}

/// Wait until `reactor` says why, and it is as `right` says.
async fn interrupted(reactor: &Reactor, what: &str, right: impl Fn(&Interruption) -> bool) -> Interruption {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let now = reactor.interruption();
        if let Some(now) = now.clone().filter(|now| right(now)) {
            return now;
        }
        assert!(Instant::now() < deadline, "never: {what}; it says {now:?}");
        tokio::time::sleep(ms(5)).await;
    }
}

async fn reaches(reactor: &Reactor, wanted: ConnectionStatus) {
    let mut status = reactor.subscribe_connection_status();
    let reached = tokio::time::timeout(Duration::from_secs(5), status.wait_for(|now| *now == wanted)).await.is_ok();
    assert!(reached, "never {wanted:?}; it is {:?}", reactor.connection_status());
}

/// An error of the server's that answers the opening of the session.
fn refuse_the_session(mock: &Mock, status: i64, kind: &str, message: &str, hint: Value) {
    mock.send(Ctl::SendRaw(json!({
        "op": "error", "status": status, "type": kind, "message": message, "hint": hint,
        "original-event": {"op": "init", "app-id": "app"},
    })));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_nobody_answers_at_is_unreachable_since_the_first_attempt() {
    let addr = Mock::free_addr().await;
    let before = now_ms();
    let reactor = started(addr).await;
    let first = interrupted(&reactor, "the refused connection", |now| now.cause == Cause::Server).await;
    assert!((before..=now_ms()).contains(&first.since_ms), "{first:?}");
    assert_eq!(first.retry_at_ms, None);
    assert!(first.detail.contains("connect failed"), "{first:?}");

    // However many attempts follow, it began with the first.
    tokio::time::sleep(ms(300)).await;
    let later = reactor.interruption().expect("still nobody there");
    assert_eq!((later.cause, later.since_ms), (Cause::Server, first.since_ms));

    let _mock = Mock::start_at(addr, Opts::default()).await;
    reaches(&reactor, ConnectionStatus::Authenticated).await;
    assert_eq!(reactor.interruption(), None, "nothing is in the way once there is a session");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_answers_http_and_no_socket_is_unreachable() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let mut asked = [0u8; 4096];
            let _ = tcp.read(&mut asked).await;
            let _ = tcp.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n").await;
        }
    });
    let reactor = started(addr).await;
    let why = interrupted(&reactor, "the 503", |now| now.cause == Cause::Server).await;
    assert!(why.detail.contains("503"), "{why:?}");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_that_goes_silent_is_the_link() {
    let mock = Mock::start(Opts::default()).await;
    let reactor = started(mock.addr).await;
    reaches(&reactor, ConnectionStatus::Authenticated).await;
    assert_eq!(reactor.interruption(), None);

    // It hangs, and nothing answers when the client comes again.
    mock.stop_listening().await;
    mock.send(Ctl::HangAll);
    let silent = interrupted(&reactor, "the silence", |now| now.cause == Cause::Link).await;
    assert!(silent.detail.contains("no frame"), "{silent:?}");
    let refused = interrupted(&reactor, "the refused attempt after it", |now| now.cause == Cause::Server).await;
    assert_eq!(refused.since_ms, silent.since_ms, "one interruption, told by its newest failure");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_the_server_limits_is_asked_for_again_when_it_says() {
    let mock = Mock::start(Opts { drop_init_ok: true, ..Opts::default() }).await;
    let reactor = started(mock.addr).await;
    reaches(&reactor, ConnectionStatus::Opened).await;
    let limited_at = now_ms();
    refuse_the_session(&mock, 400, "rate-limited", "too many sessions", json!({"retry-after": 1}));
    let why = interrupted(&reactor, "the limit", |now| now.cause == Cause::RateLimited).await;
    let retry_at = why.retry_at_ms.expect("the server said when");
    assert!((limited_at + 1_000..=now_ms() + 1_000).contains(&retry_at), "{why:?}, limited at {limited_at}");
    assert!(why.detail.contains("too many sessions"), "{why:?}");

    // Another way to the same server is no reason to come any sooner.
    reactor.reroute();
    let m = mock.clone();
    let again = wait_until(5_000, move || m.conn_count() == 2).await;
    assert!(again.is_some(), "never asked again");
    assert!(now_ms() >= retry_at, "asked again before the server said to");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_the_server_does_not_accept_is_the_sign_in() {
    let mock = Mock::start(Opts { drop_init_ok: true, ..Opts::default() }).await;
    let reactor = started(mock.addr).await;
    reaches(&reactor, ConnectionStatus::Opened).await;
    refuse_the_session(&mock, 401, "unauthorized", "who are you", Value::Null);
    let why = interrupted(&reactor, "the refused session", |now| now.cause == Cause::SignIn).await;
    // Its words, and the kind of answer it says it is: an app that waits for
    // its user to be gone looks for that.
    assert!(why.detail.contains("who are you (unauthorized)"), "{why:?}");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_with_no_network_says_so_until_it_is_connected_again() {
    let mock = Mock::start(Opts::default()).await;
    let config = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let reactor = Reactor::with_options(config, quick());
    reactor.set_route(false);
    reactor.start().await.expect("start");
    let at_launch = interrupted(&reactor, "no network at the start", |now| now.cause == Cause::NoNetwork).await;
    assert!(matches!(reactor.connection_status(), ConnectionStatus::Errored(_)), "{:?}", reactor.connection_status());
    assert_eq!(mock.conn_count(), 0, "an attempt was made with no network to make it over");

    // It comes back, and there is a session: nothing is in the way.
    reactor.set_route(true);
    reaches(&reactor, ConnectionStatus::Authenticated).await;
    assert_eq!(reactor.interruption(), None);

    // It goes under an open connection. Nothing is said until that ends.
    reactor.set_route(false);
    tokio::time::sleep(ms(50)).await;
    assert_eq!(reactor.interruption(), None, "the open connection still carries");
    mock.send(Ctl::CloseAll);
    let later = interrupted(&reactor, "no network after the drop", |now| now.cause == Cause::NoNetwork).await;
    assert!(later.since_ms > at_launch.since_ms, "an interruption of its own");

    // The network is there again and the server is not: one interruption
    // since the drop, told by what is in the way now.
    mock.stop_listening().await;
    reactor.set_route(true);
    let refused = interrupted(&reactor, "the refused attempt", |now| now.cause == Cause::Server).await;
    assert_eq!(refused.since_ms, later.since_ms);

    // A client its host paused is not interrupted.
    reactor.pause().await;
    assert_eq!(reactor.interruption(), None);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_try_to_connect_and_each_end_is_told_once() {
    use ConnectionEvent::{Ended, Failed, Opened, Opening};
    let addr = Mock::free_addr().await;
    let config = ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://{addr}/runtime/session"));
    let reactor = Reactor::with_options(config, quick());
    let mut told = reactor.connection_events().expect("nobody listens yet");
    let mut next = async || {
        let next = tokio::time::timeout(Duration::from_secs(5), told.recv()).await;
        next.expect("something more is told in time").expect("the client goes on telling")
    };
    reactor.start().await.expect("start");

    // Nobody is there: the first try, and the next one.
    assert_eq!(next().await, Opening { again: false });
    let first = next().await;
    assert!(matches!(&first, Failed { again: false, why, .. } if why.cause == Cause::Server), "{first:?}");
    assert_eq!(next().await, Opening { again: true });
    let second = next().await;
    assert!(matches!(&second, Failed { again: true, why, .. } if why.cause == Cause::Server), "{second:?}");

    // Somebody is: after some more tries, a session.
    let mock = Mock::start_at(addr, Opts::default()).await;
    loop {
        assert_eq!(next().await, Opening { again: true });
        match next().await {
            Failed { again: true, .. } => {}
            Opened { .. } => break,
            other => panic!("{other:?} after a try"),
        }
    }

    // It ends by itself, and is made again.
    mock.send(Ctl::DropAll);
    let ended = next().await;
    assert!(matches!(&ended, Ended { why } if why.cause == Cause::Link), "{ended:?}");
    assert_eq!(next().await, Opening { again: true });
    assert!(matches!(next().await, Opened { .. }));

    // The host ends it, which is no news to it, and has it made anew.
    reactor.pause().await;
    reactor.resume();
    assert_eq!(next().await, Opening { again: false });
    assert!(matches!(next().await, Opened { .. }));

    // The host wants another in its place.
    reactor.reconnect();
    assert_eq!(next().await, Opening { again: true });
    assert!(matches!(next().await, Opened { .. }));

    // With no network none is tried, and so none fails.
    reactor.set_route(false);
    mock.send(Ctl::DropAll);
    assert!(matches!(next().await, Ended { .. }));
    interrupted(&reactor, "no network after the drop", |now| now.cause == Cause::NoNetwork).await;
    reactor.set_route(true);
    assert_eq!(next().await, Opening { again: true });
    assert!(matches!(next().await, Opened { .. }));

    // Paused with no network: what the host ended is not said to have ended
    // for the want of one.
    reactor.pause().await;
    reactor.set_route(false);
    reactor.resume();
    interrupted(&reactor, "no network after the pause", |now| now.cause == Cause::NoNetwork).await;
    reactor.set_route(true);
    assert_eq!(next().await, Opening { again: false });
    assert!(matches!(next().await, Opened { .. }));
    reactor.stop().await;
    tokio::time::sleep(ms(100)).await;
    assert!(told.try_recv().is_err(), "nor is what ends because the host stops the client");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_on_an_open_connection_is_told_until_the_server_answers_again() {
    let mock = Mock::start(Opts { hold_transacts: true, ..Opts::default() }).await;
    let reactor = started(mock.addr).await;
    reaches(&reactor, ConnectionStatus::Authenticated).await;
    let write = reactor
        .enqueue_write(json!([["add-triple", "t1", attr_id("todos", "title"), "kept"]]))
        .await
        .expect("held");
    let m = mock.clone();
    wait_until(5_000, move || !m.frames_with_op("transact").is_empty()).await.expect("sent");

    let mut told = reactor.subscribe_connection_status();
    told.borrow_and_update();
    let limited_at = now_ms();
    mock.send(Ctl::SendRaw(json!({
        "op": "error", "status": 400, "type": "rate-limited", "message": "too many writes",
        "hint": {"retry-after": 0.2}, "client-event-id": write.event_id(),
    })));
    tokio::time::timeout(Duration::from_secs(5), told.changed()).await.expect("whoever watches is woken").unwrap();
    let why = reactor.interruption().expect("the limit");
    assert_eq!(why.cause, Cause::RateLimited);
    assert!(why.retry_at_ms.is_some_and(|at| at >= limited_at + 200), "{why:?}");
    assert_eq!(why.detail, "too many writes");
    assert_eq!(reactor.connection_status(), ConnectionStatus::Authenticated, "the connection stands");

    let m = mock.clone();
    wait_until(5_000, move || m.frames_with_op("transact").len() == 2).await.expect("sent again");
    told.borrow_and_update();
    mock.send(Ctl::ReplyTransact { idx: 1, ok: true });
    tokio::time::timeout(Duration::from_secs(5), told.changed()).await.expect("whoever watches is woken").unwrap();
    assert_eq!(reactor.interruption(), None);
    reactor.stop().await;
}
