//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  COMPRESSED MESSAGES (RFC 7692, permessage-deflate)                         │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  The server sends a query's whole result as one text message: megabytes of  │
//! │  JSON whose rows repeat each other. A browser, and the system's WebSocket   │
//! │  on an Apple device, ask the server to compress each message, and the       │
//! │  server does. This client's own socket did not ask, so it carried about     │
//! │  sixteen times the bytes for the same rows.                                 │
//! │                                                                             │
//! │  These tests say what asking means: the offer in the opening handshake,     │
//! │  a compressed message read whole (one frame or several, any character),     │
//! │  the client's own messages compressed, a server that declines, a peer that  │
//! │  forgets its window, a message that inflates past the client's limit, and   │
//! │  how many bytes ten thousand rows take on the wire.                         │
//! │                                                                             │
//! │  The peer is a relay in front of the fake server (support/deflate_relay):   │
//! │  it speaks permessage-deflate to the client and plain frames to the fake    │
//! │  server, and counts every byte either way. It compresses and inflates with  │
//! │  another DEFLATE implementation than the client's (miniz_oxide), and        │
//! │  frames by hand, so the two sides agree only if both follow the RFCs.       │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/socket_deflate.rs                            │
//! └─────────────────────────────────────────────────────────────────────────────┘

#[path = "support/deflate_relay.rs"]
mod deflate_relay;
mod support;

use deflate_relay::{Relay, Wire};
use futures_util::StreamExt;
use instant_client::{ClientOptions, ConnectionConfig, ConnectionStatus, InstantAsync};
use instant_core::instatx::tx;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::time::Duration;
use support::*;

// ---------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------

/// Text with characters of one, two, three and four bytes: straight and
/// curly quotes, an accent, a dash, CJK, an emoji, and an emoji of several
/// code points joined.
fn every_character(n: usize) -> String {
    format!("line {n}: \u{201c}it\u{2019}s d\u{e9}j\u{e0} vu\u{201d} \u{2014} \u{65e5}\u{672c}\u{8a9e} \u{1f600} \u{1f469}\u{200d}\u{1f680} na\u{ef}ve caf\u{e9}")
}

async fn connect(url: &str, options: ClientOptions) -> InstantAsync {
    // The client's totals are compared with the relay's to the byte, so the
    // client sends no ping of its own while a test counts.
    let options = options.with_liveness(Duration::from_secs(120), Duration::from_secs(240));
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    InstantAsync::with_options(cfg, options).await.expect("connect through the relay")
}

/// The first result of `todos` with at least `rows` rows.
async fn todos_of(client: &InstantAsync, rows: usize) -> Value {
    let mut todos = client.subscribe(&json!({"todos": {}})).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let result = todos.next().await.expect("stream open").expect("no query error");
            if result["todos"].as_array().is_some_and(|all| all.len() >= rows) {
                return result;
            }
        }
    })
    .await
    .expect("the rows arrive")
}

fn titles_by_id(result: &Value) -> std::collections::BTreeMap<String, String> {
    result["todos"]
        .as_array()
        .expect("todos")
        .iter()
        .map(|row| (row["id"].as_str().unwrap().to_string(), row["title"].as_str().unwrap().to_string()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compressed_results_reach_the_subscriber_whole_and_the_clients_writes_go_out_compressed() {
    const ROWS: usize = 3_000;
    let mock = Mock::start(Opts::default()).await;
    for n in 0..ROWS {
        mock.put("todos", &format!("row-{n:05}"), json!({"title": every_character(n), "n": n}));
    }
    let relay = Relay::start(&mock.url(), Wire::agreeing()).await;
    let client = connect(&relay.url(), ClientOptions::default()).await;

    // Down: three thousand rows in one compressed frame, every character kept.
    let result = todos_of(&client, ROWS).await;
    let titles = titles_by_id(&result);
    assert_eq!(titles.len(), ROWS);
    for n in 0..ROWS {
        assert_eq!(titles[&format!("row-{n:05}")], every_character(n), "row {n}");
    }

    // Up: a write with the same characters, as the fake server reads it.
    let written = every_character(424242);
    let chunk = tx("todos", "written-here").update(instant_core::value::Value::from(json!({"title": written})));
    client.transact_chunks(std::slice::from_ref(&chunk)).await.expect("the write is taken");
    let sent = mock.frames_with_op("transact");
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].1.to_string().contains(&serde_json::to_string(&written).unwrap()),
        "the server read the title as it was written: {}",
        sent[0].1
    );

    let seen = &relay.seen;
    assert_eq!(seen.faults(), Vec::<String>::new());
    assert_eq!(
        seen.offers.lock().unwrap().clone(),
        vec![Some("permessage-deflate".to_string())],
        "the client offers the extension with no parameter"
    );
    assert!(seen.compressed_to_client.load(Ordering::SeqCst) >= 3, "init-ok, the result and the write's answer");
    assert!(seen.compressed_from_client.load(Ordering::SeqCst) >= 3, "init, the query and the write");
    assert_eq!(seen.plain_from_client.load(Ordering::SeqCst), 0, "every message of the client's went compressed");

    // The client counts the same bytes the relay does.
    let socket = client.liveness().await.socket;
    assert!(socket.compressed);
    assert_eq!(socket.wire_bytes_in, seen.wire_to_client.load(Ordering::SeqCst));
    assert_eq!(socket.wire_bytes_out, seen.wire_from_client.load(Ordering::SeqCst));
    assert_eq!(socket.text_bytes_in, seen.text_to_client.load(Ordering::SeqCst));
    assert_eq!(socket.text_bytes_out, seen.text_from_client.load(Ordering::SeqCst));
    println!(
        "MEASURED compressed session: down {} of {} bytes, up {} of {} bytes",
        socket.wire_bytes_in, socket.text_bytes_in, socket.wire_bytes_out, socket.text_bytes_out
    );
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compressed_message_cut_into_frames_with_a_ping_between_them_is_read_whole() {
    const ROWS: usize = 500;
    let mock = Mock::start(Opts::default()).await;
    for n in 0..ROWS {
        mock.put("todos", &format!("row-{n:05}"), json!({"title": every_character(n)}));
    }
    let wire = Wire { pieces: 7, ping_between: true, ..Wire::agreeing() };
    let relay = Relay::start(&mock.url(), wire).await;
    let client = connect(&relay.url(), ClientOptions::default()).await;

    let titles = titles_by_id(&todos_of(&client, ROWS).await);
    assert_eq!(titles.len(), ROWS);
    for n in 0..ROWS {
        assert_eq!(titles[&format!("row-{n:05}")], every_character(n), "row {n}");
    }

    // Every Ping sent between two pieces is answered with its own payload.
    let seen = &relay.seen;
    let answered = wait_until(5_000, || {
        let pongs = seen.pongs.lock().unwrap();
        pongs.iter().any(|p| p == b"between-1") && pongs.iter().any(|p| p == b"between-6")
    })
    .await;
    assert!(answered.is_some(), "pongs: {:?}", seen.pongs.lock().unwrap());
    assert_eq!(seen.faults(), Vec::<String>::new());
    assert_eq!(client.liveness().await.connections, 1, "no frame ended the socket");
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_declines_is_spoken_to_in_plain_frames() {
    const ROWS: usize = 500;
    let mock = Mock::start(Opts::default()).await;
    for n in 0..ROWS {
        mock.put("todos", &format!("row-{n:05}"), json!({"title": every_character(n)}));
    }
    let relay = Relay::start(&mock.url(), Wire::declining()).await;
    let client = connect(&relay.url(), ClientOptions::default()).await;

    let titles = titles_by_id(&todos_of(&client, ROWS).await);
    for n in 0..ROWS {
        assert_eq!(titles[&format!("row-{n:05}")], every_character(n), "row {n}");
    }
    let written = every_character(7);
    let chunk = tx("todos", "written-here").update(instant_core::value::Value::from(json!({"title": written})));
    client.transact_chunks(std::slice::from_ref(&chunk)).await.expect("the write is taken");

    let seen = &relay.seen;
    assert_eq!(seen.faults(), Vec::<String>::new(), "nothing of the client's was compressed");
    assert_eq!(seen.offers.lock().unwrap().clone(), vec![Some("permessage-deflate".to_string())]);
    assert_eq!(seen.compressed_from_client.load(Ordering::SeqCst), 0);
    assert!(seen.plain_from_client.load(Ordering::SeqCst) >= 3);
    let socket = client.liveness().await.socket;
    assert!(!socket.compressed);
    assert_eq!(socket.wire_bytes_in, seen.wire_to_client.load(Ordering::SeqCst));
    assert!(socket.wire_bytes_in > socket.text_bytes_in, "plain frames carry the text and their headers");
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_told_not_to_compress_offers_nothing() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "one", json!({"title": every_character(1)}));
    let relay = Relay::start(&mock.url(), Wire::agreeing()).await;
    let client = connect(&relay.url(), ClientOptions::default().with_compression(false)).await;

    let titles = titles_by_id(&todos_of(&client, 1).await);
    assert_eq!(titles["one"], every_character(1));
    let seen = &relay.seen;
    assert_eq!(seen.offers.lock().unwrap().clone(), vec![None]);
    assert_eq!(seen.compressed_to_client.load(Ordering::SeqCst), 0);
    assert_eq!(seen.faults(), Vec::<String>::new());
    assert!(!client.liveness().await.socket.compressed);
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_forgets_its_window_after_each_message_is_understood_and_can_read_the_client() {
    const ROWS: usize = 200;
    let mock = Mock::start(Opts::default()).await;
    for n in 0..ROWS {
        mock.put("todos", &format!("row-{n:05}"), json!({"title": every_character(n)}));
    }
    let wire = Wire {
        answer: Some("permessage-deflate; server_no_context_takeover; client_no_context_takeover"),
        forgets: true,
        ..Wire::agreeing()
    };
    let relay = Relay::start(&mock.url(), wire).await;
    let client = connect(&relay.url(), ClientOptions::default()).await;

    let titles = titles_by_id(&todos_of(&client, ROWS).await);
    assert_eq!(titles.len(), ROWS);
    // Twenty writes that repeat each other: a client that kept its window
    // would point back into a message this peer has forgotten.
    for n in 0..20 {
        let chunk = tx("todos", format!("written-{n:02}"))
            .update(instant_core::value::Value::from(json!({"title": every_character(99)})));
        client.transact_chunks(std::slice::from_ref(&chunk)).await.expect("the write is taken");
    }
    let seen = &relay.seen;
    assert_eq!(seen.faults(), Vec::<String>::new());
    assert_eq!(mock.frames_with_op("transact").len(), 20);
    assert!(seen.compressed_from_client.load(Ordering::SeqCst) >= 22);
    assert!(client.liveness().await.socket.compressed);
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_inflates_past_the_limit_ends_the_socket_and_is_counted() {
    let mock = Mock::start(Opts::default()).await;
    // 4 MiB of one letter: a few kilobytes on the wire.
    mock.put("todos", "big", json!({"title": "x".repeat(4 << 20)}));
    let relay = Relay::start(&mock.url(), Wire::agreeing()).await;
    let options = ClientOptions::default()
        .with_max_message_size(256 * 1024)
        .with_backoff(Duration::from_millis(50), Duration::from_millis(200));
    let client = connect(&relay.url(), options).await;
    let _todos = client.subscribe(&json!({"todos": {}})).await;

    let mut live = client.liveness().await;
    for _ in 0..400 {
        if live.counters.messages_over_limit >= 1 && live.last_error.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        live = client.liveness().await;
    }
    assert!(live.counters.messages_over_limit >= 1, "the refused message is counted");
    let last_error = live.last_error.expect("the refusal is the connection's last error");
    assert!(last_error.contains("262144") && last_error.contains("limit"), "the error names the limit: {last_error}");
    let (text, wire) = *relay.seen.largest_to_client.lock().unwrap();
    assert!(wire < 64 * 1024 && text > 4 << 20, "the message was {wire} bytes on the wire for {text} of text");
    client.close().await;
}

/// One row of a transcript, shaped as the rows of the end-to-end benchmark
/// are: an id, a sequence number, a revision, a time, a speaker and a line
/// of words.
fn transcript_row(n: usize) -> Value {
    const WORDS: &str = "scribe realtime transcript audio speaker delta sqlite outbox frame socket window query \
                         result refresh session ledger";
    let all: Vec<&str> = WORDS.split(' ').collect();
    // A different run of words for every row, from a fixed generator.
    let mut state = (n as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let words: Vec<&str> = (0..12)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            all[(state >> 33) as usize % all.len()]
        })
        .collect();
    json!({
        "seq": n,
        "revision": 1,
        "updatedAt": 1_797_440_000_000u64 + n as u64 * 1000 + 1,
        "speaker": format!("speaker-{}", n % 4),
        "title": format!("line-{n}-r1: {}", words.join(" ")),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_thousand_rows_cross_in_at_most_15_percent_of_their_json() {
    const ROWS: usize = 10_000;
    // The fake server's catalog has no such fields; they are named here.
    let field = |name: &str| {
        json!({
            "id": attr_id("todos", name), "value-type": "blob", "cardinality": "one",
            "forward-identity": [format!("f-todos-{name}"), "todos", name], "unique?": false, "index?": false,
        })
    };
    let extra_attrs = ["seq", "revision", "updatedAt", "speaker"].map(field).to_vec();
    let mock = Mock::start(Opts { extra_attrs, ..Opts::default() }).await;
    for n in 0..ROWS {
        mock.put("todos", &uuid::Uuid::new_v4().to_string(), transcript_row(n));
    }
    let relay = Relay::start(&mock.url(), Wire::agreeing()).await;
    let client = connect(&relay.url(), ClientOptions::default()).await;

    let result = todos_of(&client, ROWS).await;
    let rows = result["todos"].as_array().expect("todos");
    assert_eq!(rows.len(), ROWS);
    let mut seqs: Vec<u64> = rows.iter().map(|row| row["seq"].as_u64().expect("seq")).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, (0..ROWS as u64).collect::<Vec<_>>(), "every row once");
    for row in rows.iter().step_by(997) {
        let n = row["seq"].as_u64().unwrap() as usize;
        assert_eq!(row["title"], transcript_row(n)["title"], "row {n}");
    }

    let (text, wire) = *relay.seen.largest_to_client.lock().unwrap();
    println!(
        "MEASURED first result of {ROWS} rows: {wire} bytes on the wire for {text} bytes of JSON ({:.1}%)",
        wire as f64 * 100.0 / text as f64
    );
    assert!(text > 2 << 20, "the result is megabytes of JSON: {text}");
    assert!(wire * 100 <= text * 15, "{wire} bytes on the wire is over 15% of {text}");

    // The whole session, as the client counts it: once it has heard the last
    // of what was sent to it, for the server also answers that the query is
    // let go of.
    let sent_to_it = || {
        let (wire, text) = (&relay.seen.wire_to_client, &relay.seen.text_to_client);
        (wire.load(Ordering::SeqCst), text.load(Ordering::SeqCst))
    };
    let mut socket = client.liveness().await.socket;
    for _ in 0..500 {
        if (socket.wire_bytes_in, socket.text_bytes_in) == sent_to_it() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        socket = client.liveness().await.socket;
    }
    assert_eq!((socket.wire_bytes_in, socket.text_bytes_in), sent_to_it());
    assert!(socket.wire_bytes_in * 100 <= socket.text_bytes_in * 15);
    assert_eq!(relay.seen.faults(), Vec::<String>::new());
    assert_eq!(client.liveness().await.status, ConnectionStatus::Authenticated);
    client.close().await;
}
