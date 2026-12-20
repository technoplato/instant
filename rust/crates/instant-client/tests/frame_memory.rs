//! What a connection still holds after the server has sent it a large frame.
//!
//! A query's first answer is one frame, and megabytes of it are ordinary: a
//! session of a few thousand transcript lines is 5 MB. The client reads the
//! frame, puts its rows in the query's store, and should then hold the rows
//! and nothing of the frame. This test counts what it does hold.
//!
//! Every byte this process allocates is counted, so the server is another
//! process: its copy of the frame and its socket's buffers are not the
//! client's. The frame is one the client does not know (it keeps nothing of
//! it), so what is left afterwards is what the socket kept.

use futures_util::{SinkExt, StreamExt};
use instant_client::{ClientOptions, ConnectionConfig, Reactor};
use serde_json::{json, Value};
use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;

/// Counts the bytes this process has allocated and not freed.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    let now = LIVE.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        grew(new_size);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The bytes held once the process has gone quiet: the least seen over a
/// short while, so that a timer or a ping in passing is not counted.
async fn held() -> usize {
    let mut least = usize::MAX;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        least = least.min(LIVE.load(Ordering::Relaxed));
    }
    least
}

const SERVER: &str = "INSTANT_TEST_FRAME_MEMORY_SERVER";
const FRAME: usize = 5 << 20;

/// A frame of about `bytes` bytes that the client reads and keeps nothing of.
fn frame_of(bytes: usize) -> String {
    json!({"op": "an-op-this-client-does-not-know", "text": "x".repeat(bytes)}).to_string()
}

/// A query's result of about `bytes` bytes, for a query the client is not
/// subscribed to: it reads every row and keeps none.
fn result_of(bytes: usize) -> String {
    let text = "x".repeat(100);
    let triples: Vec<Value> = (0..bytes / 130)
        .map(|n| json!([format!("e{n:07}"), "a-1", text, 1]))
        .collect();
    json!({
        "op": "refresh-ok",
        "processed-tx-id": 1,
        "computations": [{
            "instaql-query": {"nobody-asked": {}},
            "instaql-result": [{"data": {"datalog-result": {"join-rows": [triples]}}, "child-nodes": []}],
        }],
    })
    .to_string()
}

/// The server, in a process of its own. The test below runs this test
/// binary again with the variable set and this test alone selected; run
/// with the rest of the suite, without it, it does nothing.
///
/// It says which port it listens on, answers the client's `init`, and then
/// sends what its input asks for: `FRAMES <bytes> <count>`, or
/// `RESULT <bytes>`.
#[test]
fn the_server_in_another_process() {
    if std::env::var(SERVER).is_err() {
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut out = std::io::stdout();
        writeln!(out, "\nPORT {}", listener.local_addr().unwrap().port()).unwrap();
        out.flush().unwrap();
        let (tcp, _) = listener.accept().await.unwrap();
        let (mut write, mut read) = tokio_tungstenite::accept_async(tcp).await.unwrap().split();

        let (asked, mut asks) = tokio::sync::mpsc::unbounded_channel::<String>();
        std::thread::spawn(move || {
            for line in std::io::stdin().lines() {
                if asked.send(line.unwrap_or_default()).is_err() {
                    break;
                }
            }
        });
        loop {
            tokio::select! {
                message = read.next() => match message {
                    Some(Ok(Message::Text(text))) => {
                        let frame: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                        if frame["op"] == "init" {
                            let ok = json!({
                                "op": "init-ok", "session-id": "s", "client-id": "c", "attrs": [],
                                "auth": {"user": null, "admin?": true, "app": {"id": "app"}},
                                "client-event-id": frame["client-event-id"],
                            });
                            write.send(Message::Text(ok.to_string().into())).await.unwrap();
                        }
                    }
                    Some(Ok(_)) => {}
                    _ => return,
                },
                Some(ask) = asks.recv() => {
                    let mut words = ask.split_whitespace();
                    let kind = words.next();
                    let bytes: usize = words.next().and_then(|w| w.parse().ok()).unwrap_or(0);
                    let count: usize = words.next().and_then(|w| w.parse().ok()).unwrap_or(1);
                    match kind {
                        Some("FRAMES") => {
                            for _ in 0..count {
                                write.send(Message::Text(frame_of(bytes).into())).await.unwrap();
                            }
                        }
                        Some("RESULT") => {
                            write.send(Message::Text(result_of(bytes).into())).await.unwrap();
                        }
                        _ => {}
                    }
                }
            }
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_a_frame_of_five_megabytes_the_connection_holds_no_megabytes_of_it() {
    let mut server = Command::new(std::env::current_exe().expect("this test binary"))
        .args(["the_server_in_another_process", "--exact", "--nocapture", "--test-threads=1"])
        .env(SERVER, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("run the server");
    let mut ask = server.stdin.take().expect("the server's input");
    let stdout = server.stdout.take().expect("the server's output");
    let port = tokio::task::spawn_blocking(move || {
        BufReader::new(stdout)
            .lines()
            .map_while(|line| line.ok())
            .find_map(|line| line.strip_prefix("PORT ").map(str::to_string))
    })
    .await
    .unwrap()
    .expect("the server said its port");

    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&format!("ws://127.0.0.1:{port}/runtime/session"));
    let reactor = Reactor::with_options(cfg, ClientOptions::default());
    reactor.start().await.expect("start");
    reactor.wait_for_attrs(Duration::from_secs(10)).await.expect("connected");
    let frames_read = async |count: u64| {
        for _ in 0..1000 {
            if reactor.liveness().await.counters.unknown_ops >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the client did not read {count} frames in 10 s");
    };

    // Connected and quiet: what the client holds with no frame read.
    let before = held().await;

    // One frame of 5 MB.
    PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    writeln!(ask, "FRAMES {FRAME} 1").unwrap();
    ask.flush().unwrap();
    frames_read(1).await;
    let after_the_frame = held().await;
    let peak = PEAK.load(Ordering::Relaxed);

    // Then the traffic of a live session: 300 frames of 1 KB. The socket
    // goes on reading into what is left of the block it read the large
    // frame into, some 64 KiB, and lets go of the block when that is used.
    writeln!(ask, "FRAMES 1024 300").unwrap();
    ask.flush().unwrap();
    frames_read(301).await;
    let after_traffic = held().await;

    // And a second large frame, with the same traffic after it: it does not
    // add to what is held.
    writeln!(ask, "FRAMES {FRAME} 1").unwrap();
    writeln!(ask, "FRAMES 1024 300").unwrap();
    ask.flush().unwrap();
    frames_read(602).await;
    let after_a_second = held().await;

    let kib = |bytes: usize| bytes.saturating_sub(before) / 1024;
    println!(
        "MEASURED a frame of {} KiB: at most {} KiB held while it was read, {} KiB once it was read, {} KiB after 300 more frames of 1 KiB, {} KiB after a second such frame and 300 more",
        FRAME / 1024,
        kib(peak),
        kib(after_the_frame),
        kib(after_traffic),
        kib(after_a_second)
    );
    // Once the session goes on, nothing the size of the frame is left: what
    // the socket keeps is a read buffer of its usual size.
    for (when, held) in [("after the traffic", after_traffic), ("after a second frame", after_a_second)] {
        assert!(
            kib(held) < 512,
            "{} KiB of a {} KiB frame is still held {when}",
            kib(held),
            FRAME / 1024
        );
    }

    // A query's result of the same size, as a first answer is: its rows are
    // read where they lie in the frame's text. The frame after it is how the
    // test knows the result was read.
    let quiet = held().await;
    PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    writeln!(ask, "RESULT {FRAME}").unwrap();
    writeln!(ask, "FRAMES 1024 300").unwrap();
    ask.flush().unwrap();
    frames_read(902).await;
    let result_peak = PEAK.load(Ordering::Relaxed).saturating_sub(quiet) / 1024;
    let after_a_result = held().await;
    println!(
        "MEASURED a query result of {} KiB that nobody is subscribed to: at most {result_peak} KiB held while it was read, {} KiB after it and 300 more frames",
        FRAME / 1024,
        kib(after_a_result)
    );
    assert!(kib(after_a_result) < 512, "{} KiB is still held after a result", kib(after_a_result));
    // While it is read the frame is held once: the block the socket read it
    // into, with the table of where each row lies in it. A copy of its text
    // for the reader would make that two of the frame and more.
    assert!(
        result_peak < 2 * FRAME / 1024,
        "{result_peak} KiB held while a result of {} KiB was read: more than two of it",
        FRAME / 1024
    );

    reactor.stop().await;
    let _ = server.kill();
    let _ = server.wait();
}
