//! The fixture player: a scripted Instant server for one client, in this
//! process, on 127.0.0.1 only. It answers `init`, `add-query`, `transact` and
//! `join-room` with the fixture's frames and pushes the frames a run asks for.
//!
//! For a run of refresh deltas it plays the same lines as a server that
//! sends deltas does: the first answer carries `version: 1`, and step K is
//! pushed as an `instaql-delta` from version K to K + 1 that adds the one
//! line step K's whole result adds ([`delta_frame`]). The fixture's files are
//! not changed; the delta is cut from them as each step is staged.
//!
//! It runs on its own thread with its own single-threaded runtime, and that
//! thread is left out of the allocation count, so a run counts the client and
//! not the player.

use super::fixture::{step_file, Fixture};
use super::meter;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Instant;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

/// What a run may do to a frame before it is sent, to prove a wrong client fails.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Fault {
    #[default]
    None,
    /// The newest line's text is changed in the frame, as a server or client
    /// that kept a stale line would show it.
    StaleNewestLine,
}

enum Command {
    /// Read a fixture file and hold it, ready to send.
    Load {
        name: String,
        fault: Fault,
        done: oneshot::Sender<Result<usize, String>>,
    },
    /// Read a step's whole result and hold the delta that leads to it.
    LoadDelta {
        step: usize,
        fault: Fault,
        done: oneshot::Sender<Result<usize, String>>,
    },
    /// Send the held frame; answers with the instant just before the send.
    SendStaged { sent: oneshot::Sender<Instant> },
    Report { done: oneshot::Sender<PlayerReport> },
}

#[derive(Debug, Clone, Default)]
pub struct PlayerReport {
    /// Frames received from the client, by `op`.
    pub ops: BTreeMap<String, usize>,
    /// Every `transact` frame the client sent, whole.
    pub transacts: Vec<Value>,
    pub frames_in: u64,
    pub bytes_in: u64,
    pub frames_out: u64,
    pub bytes_out: u64,
}

pub struct Player {
    pub addr: SocketAddr,
    commands: mpsc::UnboundedSender<Command>,
}

impl Player {
    /// Starts the player's thread and returns once it listens.
    pub fn start(fixture: Fixture) -> Result<Player, String> {
        Player::start_with(fixture, false)
    }

    /// [`Player::start`]; with `versions`, the first answer is numbered
    /// (`version: 1`), as a server numbers it for a session that asked for
    /// refresh deltas.
    pub fn start_with(fixture: Fixture, versions: bool) -> Result<Player, String> {
        let init_ok = fixture.read("init-ok.json")?;
        let join_room_ok = fixture.read("join-room-ok.json")?;
        let text_attr = text_attribute_id(&init_ok)?;
        let mut transact_oks = Vec::new();
        for step in 1..=fixture.manifest.steps {
            transact_oks.push(fixture.read(&step_file("transact-ok", step))?);
        }
        let (commands, command_rx) = mpsc::unbounded_channel();
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("live-line-player".into())
            .spawn(move || {
                meter::exclude_this_thread();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("the player's runtime");
                runtime.block_on(serve(
                    Script {
                        fixture,
                        init_ok,
                        join_room_ok,
                        transact_oks,
                        text_attr,
                        versions,
                    },
                    command_rx,
                    addr_tx,
                ));
            })
            .map_err(|e| format!("cannot start the player's thread: {e}"))?;
        let addr = addr_rx
            .recv()
            .map_err(|_| "the player stopped before it listened".to_string())??;
        Ok(Player { addr, commands })
    }

    pub fn url(&self) -> String {
        format!("ws://{}/runtime/session", self.addr)
    }

    /// Reads `name` from the fixture (hash checked) and holds it; returns its size.
    pub async fn load(&self, name: &str, fault: Fault) -> Result<usize, String> {
        let (done, rx) = oneshot::channel();
        self.commands
            .send(Command::Load {
                name: name.to_string(),
                fault,
                done,
            })
            .map_err(|_| "the player stopped".to_string())?;
        rx.await.map_err(|_| "the player stopped".to_string())?
    }

    /// Reads step `step`'s whole result (hash checked) and holds the delta
    /// that leads to it from the step before; returns the delta's size.
    pub async fn load_delta(&self, step: usize, fault: Fault) -> Result<usize, String> {
        let (done, rx) = oneshot::channel();
        self.commands
            .send(Command::LoadDelta { step, fault, done })
            .map_err(|_| "the player stopped".to_string())?;
        rx.await.map_err(|_| "the player stopped".to_string())?
    }

    /// Sends the held frame. The receiver yields the instant just before the send.
    pub fn send_staged(&self) -> Result<oneshot::Receiver<Instant>, String> {
        let (sent, rx) = oneshot::channel();
        self.commands
            .send(Command::SendStaged { sent })
            .map_err(|_| "the player stopped".to_string())?;
        Ok(rx)
    }

    pub async fn report(&self) -> Result<PlayerReport, String> {
        let (done, rx) = oneshot::channel();
        self.commands
            .send(Command::Report { done })
            .map_err(|_| "the player stopped".to_string())?;
        rx.await.map_err(|_| "the player stopped".to_string())
    }
}

struct Script {
    fixture: Fixture,
    init_ok: String,
    join_room_ok: String,
    transact_oks: Vec<String>,
    text_attr: String,
    /// Whether the first answer is numbered.
    versions: bool,
}

/// The id of the `text` attribute in `init-ok`'s catalog.
fn text_attribute_id(init_ok: &str) -> Result<String, String> {
    let frame: Value = serde_json::from_str(init_ok).map_err(|e| format!("init-ok.json: {e}"))?;
    frame["attrs"]
        .as_array()
        .and_then(|attrs| {
            attrs.iter().find(|a| a["forward-identity"][2] == "text").and_then(|a| a["id"].as_str())
        })
        .map(str::to_string)
        .ok_or_else(|| "init-ok.json names no text attribute".to_string())
}

/// A reply with the request's `client-event-id`, as the server echoes it:
/// spliced in as the frame's first key, the rest of the bytes untouched.
pub fn with_event_id(frame: &str, request: &Value) -> String {
    match request.get("client-event-id") {
        Some(id) if frame.starts_with('{') => format!("{{\"client-event-id\":{id},{}", &frame[1..]),
        _ => frame.to_string(),
    }
}

/// A frame with `version: 1` on it, spliced in as its first key.
fn with_version(frame: &str) -> String {
    match frame.strip_prefix('{') {
        Some(rest) => format!("{{\"version\":1,{rest}"),
        None => frame.to_string(),
    }
}

/// The last row of a whole result's `join-rows`, as it lies in the frame's
/// text, and how many rows there are. The text is walked once, with nothing
/// built: a benchmark frame is megabytes, and the player's memory is the
/// process's.
fn newest_row(frame: &str) -> Result<(usize, &str), String> {
    const KEY: &str = "\"join-rows\":[";
    let start = frame.find(KEY).ok_or("the frame has no join-rows")? + KEY.len();
    let bytes = frame.as_bytes();
    let (mut depth, mut in_string, mut escaped) = (0usize, false, false);
    let (mut rows, mut row_start, mut newest) = (0usize, start, None);
    for (at, byte) in bytes.iter().enumerate().skip(start) {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                if depth == 0 {
                    row_start = at;
                }
                depth += 1;
            }
            b']' | b'}' if depth == 0 => {
                // The end of join-rows itself.
                return newest.map(|row| (rows, row)).ok_or_else(|| "the frame's join-rows are empty".to_string());
            }
            b']' | b'}' => {
                depth -= 1;
                if depth == 0 {
                    rows += 1;
                    newest = Some(&frame[row_start..=at]);
                }
            }
            _ => {}
        }
    }
    Err("the frame's join-rows do not end".to_string())
}

/// A frame's `processed-tx-id`, read where it lies with nothing built.
fn processed_tx_id(frame: &str) -> Option<i64> {
    const KEY: &str = "\"processed-tx-id\":";
    let rest = &frame[frame.find(KEY)? + KEY.len()..];
    let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    rest[..digits].parse().ok()
}

/// The `refresh-ok` a delta-sending server pushes for step `step`: what the
/// result gained since the step before, which is the one line step `step`'s
/// whole result (`whole`) ends with. From version `step` to `step + 1`: the
/// first answer was version 1.
pub fn delta_frame(whole: &str, query: &Value, lines_before: usize, step: usize) -> Result<String, String> {
    let (rows, added) = newest_row(whole)?;
    if rows != lines_before + 1 {
        return Err(format!(
            "step {step}'s result has {rows} rows, not the {} that one more line makes",
            lines_before + 1
        ));
    }
    let processed = processed_tx_id(whole)
        .map(|id| format!("\"processed-tx-id\":{id},"))
        .unwrap_or_default();
    Ok(format!(
        "{{\"op\":\"refresh-ok\",{processed}\"computations\":[{{\"instaql-query\":{query},\"version\":{},\
\"instaql-delta\":{{\"base-version\":{step},\"added\":{added},\"removed\":[],\"removed-entities\":[]}}}}]}}",
        step + 1
    ))
}

/// Changes the newest line's text in a `refresh-ok` or `add-query-ok` frame,
/// or the interim text in a presence frame.
fn stale(frame: &str, text_attr: &str) -> Result<String, String> {
    let mut value: Value = serde_json::from_str(frame).map_err(|e| e.to_string())?;
    if let Some(peers) = value.get_mut("data").and_then(Value::as_object_mut) {
        for peer in peers.values_mut() {
            if let Some(Value::String(interim)) = peer.pointer_mut("/data/interim") {
                interim.push_str(" stale");
            }
        }
        return Ok(value.to_string());
    }
    // A delta's added triples are its newest (and only) row.
    const ADDED: &str = "/computations/0/instaql-delta/added";
    let newest = if value.pointer(ADDED).is_some() {
        value
            .pointer_mut(ADDED)
            .and_then(Value::as_array_mut)
            .ok_or("the delta adds no triples")?
    } else {
        value
            .pointer_mut("/computations/0/instaql-result/0/data/datalog-result/join-rows")
            .and_then(Value::as_array_mut)
            .ok_or("the frame has no join rows to make stale")?
            .last_mut()
            .and_then(Value::as_array_mut)
            .ok_or("no newest row")?
    };
    for triple in newest {
        if triple[1] == text_attr {
            triple[2] = Value::String(format!("{} stale", triple[2].as_str().unwrap_or("")));
        }
    }
    Ok(value.to_string())
}

async fn serve(
    script: Script,
    mut commands: mpsc::UnboundedReceiver<Command>,
    addr_tx: std::sync::mpsc::Sender<Result<SocketAddr, String>>,
) {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(e) => {
            let _ = addr_tx.send(Err(format!("the player cannot listen on 127.0.0.1: {e}")));
            return;
        }
    };
    let addr = listener.local_addr().expect("a bound listener has an address");
    assert!(addr.ip().is_loopback(), "the player listens on loopback only");
    let _ = addr_tx.send(Ok(addr));

    let mut report = PlayerReport::default();
    let mut staged: Option<String> = None;
    let mut add_queries_answered = 0usize;
    // One connection at a time: a calibration socket first, then the client.
    loop {
        let (tcp, _) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(pair) => pair,
                Err(_) => return,
            },
            command = commands.recv() => match command {
                Some(command) => {
                    offline(command, &script, &mut staged, &report);
                    continue;
                }
                None => return,
            },
        };
        let _ = tcp.set_nodelay(true);
        let Ok(socket) = tokio_tungstenite::accept_async(tcp).await else { continue };
        let (mut write, mut read) = socket.split();
        loop {
            tokio::select! {
                message = read.next() => {
                    let text = match message {
                        Some(Ok(Message::Text(text))) => text.to_string(),
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                        Some(Ok(_)) => continue,
                    };
                    report.frames_in += 1;
                    report.bytes_in += text.len() as u64;
                    let Ok(request) = serde_json::from_str::<Value>(&text) else { continue };
                    let op = request["op"].as_str().unwrap_or("").to_string();
                    *report.ops.entry(op.clone()).or_default() += 1;
                    let reply: Option<String> = match op.as_str() {
                        "init" => Some(with_event_id(&script.init_ok, &request)),
                        // The query is answered once. A client that asks again (after a frame
                        // it could not apply) is counted, and is told nothing new.
                        "add-query" if add_queries_answered == 0 => {
                            add_queries_answered += 1;
                            match script.fixture.read("add-query-ok.json") {
                                Ok(frame) if script.versions => Some(with_event_id(&with_version(&frame), &request)),
                                Ok(frame) => Some(with_event_id(&frame, &request)),
                                Err(_) => None,
                            }
                        }
                        "transact" => {
                            report.transacts.push(request.clone());
                            script
                                .transact_oks
                                .get(report.transacts.len() - 1)
                                .map(|frame| with_event_id(frame, &request))
                        }
                        "join-room" => Some(with_event_id(&script.join_room_ok, &request)),
                        "set-presence" => Some(with_event_id(
                            &format!("{{\"op\":\"set-presence-ok\",\"room-id\":{}}}", request["room-id"]),
                            &request,
                        )),
                        "remove-query" => Some(with_event_id(
                            &format!("{{\"op\":\"remove-query-ok\",\"q\":{}}}", request["q"]),
                            &request,
                        )),
                        // Calibration only: the cost of one small round trip on this socket.
                        "echo" => Some("{\"op\":\"echo-ok\"}".to_string()),
                        _ => None,
                    };
                    if let Some(reply) = reply {
                        report.frames_out += 1;
                        report.bytes_out += reply.len() as u64;
                        if write.send(Message::Text(reply.into())).await.is_err() { break }
                    }
                }
                command = commands.recv() => match command {
                    Some(Command::SendStaged { sent }) => {
                        let Some(frame) = staged.take() else { continue };
                        report.frames_out += 1;
                        report.bytes_out += frame.len() as u64;
                        let message = Message::Text(frame.into());
                        let _ = sent.send(Instant::now());
                        if write.send(message).await.is_err() { break }
                    }
                    Some(command) => offline(command, &script, &mut staged, &report),
                    None => return,
                },
            }
        }
    }
}

/// The commands that need no socket.
fn offline(command: Command, script: &Script, staged: &mut Option<String>, report: &PlayerReport) {
    match command {
        Command::Load { name, fault, done } => {
            let frame = script.fixture.read(&name).and_then(|frame| match fault {
                Fault::None => Ok(frame),
                Fault::StaleNewestLine => stale(&frame, &script.text_attr),
            });
            let _ = done.send(frame.map(|frame| {
                let size = frame.len();
                *staged = Some(frame);
                size
            }));
        }
        Command::LoadDelta { step, fault, done } => {
            let manifest = &script.fixture.manifest;
            let frame = script
                .fixture
                .read(&step_file("refresh-ok", step))
                .and_then(|whole| delta_frame(&whole, &manifest.query, manifest.lines + step - 1, step))
                .and_then(|frame| match fault {
                    Fault::None => Ok(frame),
                    Fault::StaleNewestLine => stale(&frame, &script.text_attr),
                });
            let _ = done.send(frame.map(|frame| {
                let size = frame.len();
                *staged = Some(frame);
                size
            }));
        }
        Command::Report { done } => {
            let _ = done.send(report.clone());
        }
        // Nothing is connected: the frame stays held.
        Command::SendStaged { .. } => {}
    }
}
