//! Streams, frame by frame, as the server and the TypeScript client speak
//! them (`client/packages/core/src/Stream.ts`).
//!
//! The fake server is scripted here: each test reads the frames the client
//! sent and sends the server's frames by hand, so the test is the protocol.

mod support;

use instant_client::reactor::StreamEvent;
use instant_client::streams::Streams;
use instant_client::{ClientOptions, ConnectionConfig, Reactor};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn client(mock: &Mock) -> (Arc<Reactor>, Streams) {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let options = ClientOptions::default().with_backoff(Duration::from_millis(20), Duration::from_millis(60));
    let reactor = Arc::new(Reactor::with_options(cfg, options));
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
    let streams = Streams::for_reactor(reactor.clone());
    (reactor, streams)
}

/// The `n`th frame with this op the server has received, once it has.
async fn frame(mock: &Mock, op: &str, n: usize) -> (usize, Value) {
    let waited = wait_until(5000, || mock.frames_with_op(op).len() > n).await;
    assert!(waited.is_some(), "no {op} frame number {n}: {:?}", mock.frames_with_op(op));
    mock.frames_with_op(op)[n].clone()
}

fn event_id(frame: &Value) -> String {
    frame["client-event-id"].as_str().expect("an event id").to_string()
}

async fn next(read: &mut instant_client::streams::ReadStream) -> StreamEvent {
    tokio::time::timeout(Duration::from_secs(5), read.next())
        .await
        .expect("an event in time")
        .expect("the stream is still open")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_stream_starts_with_a_token_appends_at_byte_offsets_and_ends_when_flushed() {
    let mock = Mock::start(Opts::default()).await;
    let (reactor, streams) = client(&mock).await;

    let creating = tokio::spawn(async move { streams.create_write_stream("client-1", None).await });
    let (_, start) = frame(&mock, "start-stream", 0).await;
    assert_eq!(start["client-id"], "client-1");
    assert!(start["reconnect-token"].as_str().is_some_and(|t| !t.is_empty()));
    mock.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&start), "stream-id": "s1", "offset": 0
    })));
    let mut stream = creating.await.unwrap().expect("started");
    assert_eq!(stream.stream_id(), "s1");

    // Offsets count bytes: "héllo" is six.
    stream.write("héllo").await.unwrap();
    stream.write(" world").await.unwrap();
    let (_, first) = frame(&mock, "append-stream", 0).await;
    let (_, second) = frame(&mock, "append-stream", 1).await;
    assert_eq!((first["stream-id"].clone(), first["chunks"].clone(), first["offset"].clone()), (json!("s1"), json!(["héllo"]), json!(0)));
    assert_eq!((second["chunks"].clone(), second["offset"].clone()), (json!([" world"]), json!(6)));
    assert_eq!(first["done"], json!(false));

    // Closing sends the end, and waits until the server has it on disk.
    let closing = tokio::spawn(stream.close());
    let (_, end) = frame(&mock, "append-stream", 2).await;
    assert_eq!((end["chunks"].clone(), end["offset"].clone(), end["done"].clone()), (json!([]), json!(12), json!(true)));
    assert!(!closing.is_finished(), "not done before the server says so");
    mock.send(Ctl::SendRaw(json!({"op": "stream-flushed", "stream-id": "s1", "offset": 12, "done": true})));
    tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .expect("closed in time")
        .unwrap()
        .expect("closed");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_reconnect_the_writer_shows_its_token_and_resends_only_what_was_not_flushed() {
    let mock = Mock::start(Opts::default()).await;
    let (reactor, streams) = client(&mock).await;

    let creating = tokio::spawn(async move { streams.create_write_stream("client-1", None).await });
    let (_, start) = frame(&mock, "start-stream", 0).await;
    mock.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&start), "stream-id": "s1", "offset": 0
    })));
    let mut stream = creating.await.unwrap().unwrap();
    stream.write("aaa").await.unwrap();
    stream.write("bbb").await.unwrap();
    frame(&mock, "append-stream", 1).await;
    mock.send(Ctl::SendRaw(json!({"op": "stream-flushed", "stream-id": "s1", "offset": 3, "done": false})));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The socket drops. On the next one the writer starts the stream again
    // with the token it made at first: that is what makes it the same writer.
    mock.send(Ctl::DropAll);
    let (conn, restart) = frame(&mock, "start-stream", 1).await;
    assert_eq!(conn, 1);
    assert_eq!(restart["reconnect-token"], start["reconnect-token"]);
    assert_eq!(restart["client-id"], "client-1");

    // The server has three bytes. Only what it lacks is sent again, and what
    // was written before it answered, though nobody holds the stream now.
    stream.write("ccc").await.unwrap();
    drop(stream);
    mock.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&restart), "stream-id": "s1", "offset": 3
    })));
    let (conn, resent) = frame(&mock, "append-stream", 2).await;
    assert_eq!(conn, 1);
    assert_eq!((resent["chunks"].clone(), resent["offset"].clone()), (json!(["bbb", "ccc"]), json!(3)));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_the_server_fails_starts_the_stream_again_from_what_the_server_holds() {
    let mock = Mock::start(Opts::default()).await;
    let (reactor, streams) = client(&mock).await;

    let creating = tokio::spawn(async move { streams.create_write_stream("client-1", None).await });
    let (_, start) = frame(&mock, "start-stream", 0).await;
    mock.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&start), "stream-id": "s1", "offset": 0
    })));
    let mut stream = creating.await.unwrap().unwrap();
    stream.write("one ").await.unwrap();
    stream.write("two").await.unwrap();
    frame(&mock, "append-stream", 1).await;

    mock.send(Ctl::SendRaw(json!({"op": "append-failed", "stream-id": "s1"})));
    let (_, restart) = frame(&mock, "start-stream", 1).await;
    assert_eq!(restart["reconnect-token"], start["reconnect-token"]);
    mock.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&restart), "stream-id": "s1", "offset": 0
    })));
    let (_, resent) = frame(&mock, "append-stream", 2).await;
    assert_eq!((resent["chunks"].clone(), resent["offset"].clone()), (json!(["one ", "two"]), json!(0)));
    drop(stream);
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_stream_is_fed_by_its_own_subscription_and_resumes_past_what_it_has_seen() {
    let mock = Mock::start(Opts::default()).await;
    let (reactor, streams) = client(&mock).await;

    let mut read = streams.create_read_stream(Some("s1"), None, None).await;
    let (_, subscribe) = frame(&mock, "subscribe-stream", 0).await;
    assert_eq!(subscribe["stream-id"], "s1");
    assert!(subscribe.get("offset").is_none(), "from the start: no offset is sent");
    let first = event_id(&subscribe);

    // A frame for some other subscription is not this reader's.
    mock.send(Ctl::SendRaw(json!({
        "op": "stream-append", "client-event-id": "someone-else", "stream-id": "s1", "offset": 0, "content": "not mine"
    })));
    mock.send(Ctl::SendRaw(json!({
        "op": "stream-append", "client-event-id": first, "stream-id": "s1", "offset": 0, "content": "hello "
    })));
    assert!(matches!(next(&mut read).await, StreamEvent::Data(text) if text == "hello "));

    // The socket drops. The reader subscribes again, from the byte it is at.
    mock.send(Ctl::DropAll);
    let (conn, again) = frame(&mock, "subscribe-stream", 1).await;
    assert_eq!(conn, 1);
    assert_eq!(again["offset"], json!(6));
    let second = event_id(&again);
    assert_ne!(second, first);

    // The server answers from byte 3. The three bytes already read are
    // skipped, not delivered twice.
    mock.send(Ctl::SendRaw(json!({
        "op": "stream-append", "client-event-id": second, "stream-id": "s1", "offset": 3, "content": "lo world"
    })));
    assert!(matches!(next(&mut read).await, StreamEvent::Data(text) if text == "world"));
    mock.send(Ctl::SendRaw(json!({
        "op": "stream-append", "client-event-id": second, "stream-id": "s1", "offset": 11, "done": true
    })));
    assert!(matches!(next(&mut read).await, StreamEvent::Done));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_the_server_has_flushed_to_files_is_fetched_before_the_rest() {
    // The part of a stream already on disk arrives as links to files.
    let files = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = format!("http://{}/part-1", files.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = files.accept().await else { return };
            let mut request = [0u8; 2048];
            let _ = socket.read(&mut request).await;
            let body = "from a file, ";
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(reply.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });

    let mock = Mock::start(Opts::default()).await;
    let (reactor, streams) = client(&mock).await;
    let mut read = streams.create_read_stream(None, Some("client-1"), None).await;
    let (_, subscribe) = frame(&mock, "subscribe-stream", 0).await;
    assert_eq!(subscribe["client-id"], "client-1");

    mock.send(Ctl::SendRaw(json!({
        "op": "stream-append", "client-event-id": event_id(&subscribe), "stream-id": "s1", "offset": 0,
        "files": [{"url": link, "size": 13}], "content": "then the tail", "done": true
    })));
    assert!(matches!(next(&mut read).await, StreamEvent::Data(text) if text == "from a file, "));
    assert!(matches!(next(&mut read).await, StreamEvent::Data(text) if text == "then the tail"));
    assert!(matches!(next(&mut read).await, StreamEvent::Done));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_read_reaches_its_reader_and_a_dropped_reader_unsubscribes() {
    let mock = Mock::start(Opts::default()).await;
    let (reactor, streams) = client(&mock).await;

    let mut refused = streams.create_read_stream(Some("private"), None, None).await;
    let (_, subscribe) = frame(&mock, "subscribe-stream", 0).await;
    mock.send(Ctl::SendRaw(json!({
        "op": "stream-append", "client-event-id": event_id(&subscribe), "stream-id": "private",
        "offset": 0, "error": "Permission denied"
    })));
    assert!(matches!(next(&mut refused).await, StreamEvent::Error(why) if why == "Permission denied"));

    let dropped = streams.create_read_stream(Some("s2"), None, None).await;
    let (_, subscribe) = frame(&mock, "subscribe-stream", 1).await;
    drop(dropped);
    let (_, unsubscribe) = frame(&mock, "unsubscribe-stream", 0).await;
    assert_eq!(unsubscribe["subscribe-event-id"], json!(event_id(&subscribe)));
    reactor.stop().await;
}

// ---------------------------------------------------------------------------
// A write stream that outlives its process
// ---------------------------------------------------------------------------

use instant_client::durable::{Durable, DurableOptions};
use instant_client::persist::StreamWriter;
use instant_client::ClientError;

fn temp_store(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("instant-client-stream-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

/// A client with its store in the file at `path`: one process's worth. The
/// next process is the next call with the same path.
async fn process(url: &str, path: &std::path::Path) -> (Arc<Reactor>, Streams, Durable) {
    let durable = Durable::open(path, DurableOptions::default()).expect("open the store");
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(url);
    let options = ClientOptions::default().with_backoff(Duration::from_millis(20), Duration::from_millis(60));
    let reactor = Arc::new(Reactor::open(cfg, options, durable.clone()).await.expect("open the client"));
    reactor.start().await.expect("start");
    let streams = Streams::for_reactor(reactor.clone());
    (reactor, streams, durable)
}

/// Writes `text` to a kept stream. It returns once the text is on disk,
/// whatever the server says, or with none there.
async fn written(stream: &mut instant_client::streams::WriteStream, text: &str) {
    tokio::time::timeout(Duration::from_secs(5), stream.write(text))
        .await
        .expect("a write returns once it is kept")
        .expect("kept");
}

/// What the store holds of write streams: each writer, and its chunks.
async fn kept(durable: &Durable) -> Vec<(StreamWriter, Vec<(u64, String)>)> {
    durable
        .run(|tx| {
            tx.load_stream_writers()?
                .into_iter()
                .map(|writer| Ok((tx.load_stream_chunks(&writer.client_id)?, writer)))
                .map(|held| held.map(|(chunks, writer)| (writer, chunks)))
                .collect()
        })
        .await
        .expect("read the store")
}

async fn until(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never true within 5 s: {what}");
}

/// The stream as a server holds it after these appends. Like the real
/// server, it takes an append only at the byte it is at: one that repeats or
/// skips bytes fails here.
fn as_the_server_holds_it(appends: &[Value]) -> String {
    let mut held = String::new();
    for frame in appends {
        assert_eq!(
            frame["offset"].as_u64(),
            Some(held.len() as u64),
            "an append at the wrong byte: {frame}, when the server holds {held:?}"
        );
        for chunk in frame["chunks"].as_array().into_iter().flatten() {
            held.push_str(chunk.as_str().expect("a chunk is text"));
        }
    }
    held
}

fn appends(mock: &Mock) -> Vec<Value> {
    mock.frames_with_op("append-stream").into_iter().map(|(_, frame)| frame).collect()
}

/// A stream opened by one process, written to with and without a
/// connection, and left unfinished when the process ends.
async fn a_stream_left_unfinished(name: &str) -> (Mock, std::path::PathBuf, String) {
    let server = Mock::start(Opts::default()).await;
    let path = temp_store(name);
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");

    let creating = tokio::spawn(async move { streams.create_write_stream("client-1", None).await });
    let (_, start) = frame(&server, "start-stream", 0).await;
    let token = start["reconnect-token"].as_str().expect("a token").to_string();
    // The token is on disk before the server has answered.
    let held = kept(&durable).await;
    assert_eq!((held[0].0.reconnect_token.as_str(), held[0].0.stream_id.as_deref()), (token.as_str(), None));
    server.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&start), "stream-id": "s1", "offset": 0
    })));
    let mut stream = creating.await.unwrap().expect("started");
    assert_eq!(kept(&durable).await[0].0.stream_id.as_deref(), Some("s1"));

    // Two chunks reach the server. It flushes the first.
    stream.write("aaa").await.unwrap();
    stream.write("bbb").await.unwrap();
    frame(&server, "append-stream", 1).await;
    assert_eq!(kept(&durable).await[0].1, vec![(0, "aaa".to_string()), (3, "bbb".to_string())]);
    server.send(Ctl::SendRaw(json!({"op": "stream-flushed", "stream-id": "s1", "offset": 3, "done": false})));
    until("the flushed chunk leaves the store", async || {
        kept(&durable).await[0].1 == vec![(3, "bbb".to_string())]
    })
    .await;

    // The server goes away. A third chunk is written: kept, and not sent.
    server.stop_listening().await;
    server.send(Ctl::DropAll);
    until("the client sees the connection end", async || {
        reactor.connection_status() != instant_client::reactor::ConnectionStatus::Authenticated
    })
    .await;
    stream.write("ccc").await.unwrap();
    assert_eq!(kept(&durable).await[0].1, vec![(3, "bbb".to_string()), (6, "ccc".to_string())]);

    // The process ends with the stream unfinished.
    drop(stream);
    reactor.stop().await;
    assert_eq!(appends(&server).len(), 2, "only the two chunks written while connected were sent");
    (server, path, token)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_stream_is_carried_on_by_the_next_process_with_nothing_lost_or_sent_twice() {
    let (first_server, path, token) = a_stream_left_unfinished("carried-on").await;

    // The next process, with no server yet. The stream is there to write to
    // at once: text written now is kept, and waits.
    let url = first_server.url();
    let (reactor, streams, durable) = process(&url, &path).await;
    let mut resumed = streams.resume_write_streams().await.expect("resume");
    assert_eq!(resumed.len(), 1);
    let mut stream = resumed.remove(0);
    assert_eq!((stream.client_id(), stream.stream_id()), ("client-1", "s1"));
    written(&mut stream, "ddd").await;
    // Asking again brings no second writer for the same stream.
    assert!(streams.resume_write_streams().await.unwrap().is_empty());

    // A server answers. The writer opens the stream as the writer it was,
    // with the token the first process made.
    let server = Mock::start_at(first_server.addr, Opts::default()).await;
    let (_, restart) = frame(&server, "start-stream", 0).await;
    assert_eq!((restart["client-id"].as_str(), restart["reconnect-token"].as_str()), (Some("client-1"), Some(token.as_str())));

    // The server holds six bytes ("aaa" and "bbb"). The writer sends what it
    // lacks, from that byte, and nothing it has.
    server.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&restart), "stream-id": "s1", "offset": 6
    })));
    let (_, resent) = frame(&server, "append-stream", 0).await;
    assert_eq!((resent["chunks"].clone(), resent["offset"].clone()), (json!(["ccc", "ddd"]), json!(6)));

    // It ends as any stream does, and then the store holds nothing of it.
    let closing = tokio::spawn(stream.close());
    let (_, end) = frame(&server, "append-stream", 1).await;
    assert_eq!((end["chunks"].clone(), end["offset"].clone(), end["done"].clone()), (json!([]), json!(12), json!(true)));
    server.send(Ctl::SendRaw(json!({"op": "stream-flushed", "stream-id": "s1", "offset": 12, "done": true})));
    tokio::time::timeout(Duration::from_secs(5), closing).await.expect("closed in time").unwrap().expect("closed");
    until("the finished stream leaves the store", async || kept(&durable).await.is_empty()).await;

    // Every byte written, in either process, reached a server once.
    let every_append: Vec<Value> = appends(&first_server).into_iter().chain(appends(&server)).collect();
    assert_eq!(as_the_server_holds_it(&every_append), "aaabbbcccddd");
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_carried_on_while_connected_opens_at_once_and_resends_nothing_the_server_holds() {
    let (first_server, path, token) = a_stream_left_unfinished("carried-on-connected").await;

    let server = Mock::start_at(first_server.addr, Opts::default()).await;
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
    let mut resumed = streams.resume_write_streams().await.expect("resume");
    let mut stream = resumed.remove(0);

    let (_, restart) = frame(&server, "start-stream", 0).await;
    assert_eq!(restart["reconnect-token"].as_str(), Some(token.as_str()));
    // This server holds everything the first process was given, "ccc" too.
    server.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&restart), "stream-id": "s1", "offset": 9
    })));
    written(&mut stream, "ddd").await;
    let (_, next) = frame(&server, "append-stream", 0).await;
    assert_eq!((next["chunks"].clone(), next["offset"].clone()), (json!(["ddd"]), json!(9)), "nothing the server holds is sent again");

    // Flushed up to here: the store keeps only the mark of how far.
    server.send(Ctl::SendRaw(json!({"op": "stream-flushed", "stream-id": "s1", "offset": 12, "done": false})));
    until("the store holds the mark alone", async || kept(&durable).await[0].1 == vec![(12, String::new())]).await;
    drop(stream);
    reactor.stop().await;

    // A third process writes on from that byte, with no connection.
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    server.stop_listening().await;
    server.send(Ctl::DropAll);
    let mut stream = streams.resume_write_streams().await.unwrap().remove(0);
    until("the connection is gone", async || {
        reactor.connection_status() != instant_client::reactor::ConnectionStatus::Authenticated
    })
    .await;
    written(&mut stream, "eee").await;
    until("the chunk is kept at the byte the server is at", async || {
        kept(&durable).await[0].1 == vec![(12, "eee".to_string())]
    })
    .await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_is_kept_while_the_server_has_not_said_how_much_of_the_stream_it_holds() {
    let (first_server, path, _) = a_stream_left_unfinished("carried-on-unanswered").await;
    let server = Mock::start_at(first_server.addr, Opts::default()).await;
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    let mut stream = streams.resume_write_streams().await.expect("resume").remove(0);
    let (_, restart) = frame(&server, "start-stream", 0).await;

    // It has not answered: the text is on disk at once, and none is sent.
    written(&mut stream, "ddd").await;
    let chunks = |held: &[(u64, &str)]| held.iter().map(|(at, text)| (*at, text.to_string())).collect::<Vec<_>>();
    assert_eq!(kept(&durable).await[0].1, chunks(&[(3, "bbb"), (6, "ccc"), (9, "ddd")]));
    assert!(appends(&server).is_empty());

    // It holds three bytes more than the store does: a power cut can take
    // the store's last save. What was written since goes behind them, and
    // the store has it where the server will.
    server.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&restart), "stream-id": "s1", "offset": 12
    })));
    let (_, sent) = frame(&server, "append-stream", 0).await;
    assert_eq!((sent["chunks"].clone(), sent["offset"].clone()), (json!(["ddd"]), json!(12)));
    assert_eq!(kept(&durable).await[0].1, chunks(&[(12, "ddd")]));
    written(&mut stream, "eee").await;
    let (_, next) = frame(&server, "append-stream", 1).await;
    assert_eq!((next["chunks"].clone(), next["offset"].clone()), (json!(["eee"]), json!(15)));
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_that_was_being_ended_is_ended_by_the_next_process() {
    let server = Mock::start(Opts::default()).await;
    let path = temp_store("ending");
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");
    let creating = tokio::spawn(async move { streams.create_write_stream("client-1", None).await });
    let (_, start) = frame(&server, "start-stream", 0).await;
    server.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&start), "stream-id": "s1", "offset": 0
    })));
    let mut stream = creating.await.unwrap().unwrap();
    stream.write("aaa").await.unwrap();
    frame(&server, "append-stream", 0).await;

    // The stream is aborted, and the process ends before the server has
    // said the end is on disk.
    let ending = tokio::spawn(stream.abort("changed my mind"));
    until("the end is kept", async || {
        let held = kept(&durable).await;
        held[0].0.done && held[0].0.abort_reason.as_deref() == Some("changed my mind")
    })
    .await;
    reactor.stop().await;
    assert!(ending.await.unwrap().is_err(), "the first process never heard the stream was finished");

    // The next process ends it, for the same reason, whether or not anyone
    // holds the stream's handle.
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    drop(streams.resume_write_streams().await.unwrap());
    let (_, restart) = frame(&server, "start-stream", 1).await;
    server.send(Ctl::SendRaw(json!({
        "op": "start-stream-ok", "client-event-id": event_id(&restart), "stream-id": "s1", "offset": 3
    })));
    let ends: Vec<Value> = {
        until("the end is sent", async || {
            server.frames_with_op("append-stream").iter().any(|(conn, f)| *conn == 1 && f["done"] == json!(true))
        })
        .await;
        server.frames_with_op("append-stream").into_iter().filter(|(conn, _)| *conn == 1).map(|(_, f)| f).collect()
    };
    assert_eq!(ends.len(), 1, "the three bytes the server holds are not sent again: {ends:?}");
    assert_eq!(
        (ends[0]["chunks"].clone(), ends[0]["offset"].clone(), ends[0]["abort-reason"].clone()),
        (json!([]), json!(3), json!("changed my mind"))
    );
    server.send(Ctl::SendRaw(json!({"op": "stream-flushed", "stream-id": "s1", "offset": 3, "done": true})));
    until("the ended stream leaves the store", async || kept(&durable).await.is_empty()).await;
    reactor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_the_server_will_not_open_again_leaves_the_store_and_a_held_name_is_not_made_twice() {
    let (first_server, path, _token) = a_stream_left_unfinished("not-opened-again").await;
    let server = Mock::start_at(first_server.addr, Opts::default()).await;
    let (reactor, streams, durable) = process(&server.url(), &path).await;
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("attrs");

    // The store holds a stream of this name: making it anew would ask the
    // server for it with another token, which the server refuses for good.
    let again = streams.create_write_stream("client-1", None).await;
    assert!(
        matches!(&again, Err(ClientError::Other(why)) if why.contains("resume_write_streams")),
        "a held stream is carried on, not made again"
    );
    assert_eq!(server.frames_with_op("start-stream").len(), 0);

    let stream = streams.resume_write_streams().await.unwrap().remove(0);
    let (_, restart) = frame(&server, "start-stream", 0).await;
    server.send(Ctl::SendRaw(json!({
        "op": "error", "status": 400, "type": "validation-failed", "client-event-id": event_id(&restart),
        "original-event": restart, "message": "Stream is closed."
    })));
    until("the stream leaves the store", async || kept(&durable).await.is_empty()).await;
    let closed = tokio::time::timeout(Duration::from_secs(5), stream.close()).await.expect("answered");
    assert!(closed.is_err(), "its holder is told the stream is over: {closed:?}");
    reactor.stop().await;
}
