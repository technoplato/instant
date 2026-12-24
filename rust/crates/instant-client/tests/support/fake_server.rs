//! ┌───────────────────────────────────────────────────────────────────────────────┐
//! │  FAKE INSTANT SERVER (test support)                                           │
//! ├───────────────────────────────────────────────────────────────────────────────┤
//! │  A fake Instant server for tests. It speaks just enough of the session        │
//! │  protocol (init, add-query, remove-query, transact, rooms) for                │
//! │  instant-client's reactor, and lets a test close, drop or hang the socket,    │
//! │  push refresh-ok frames, and script error and transact replies.               │
//! │                                                                               │
//! │  It listens on 127.0.0.1 only, each on a port of its own, so no test that     │
//! │  uses it leaves this machine or meets another test's. Its frames were checked │
//! │  against the real server's (init-ok, add-query-ok, refresh-ok, and error with │
//! │  `original-event`).                                                           │
//! │                                                                               │
//! │  WHY: before this, no test in the workspace opened a socket, so none covered  │
//! │  a drop, a reconnect, two subscriptions or an error.                          │
//! │                                                                               │
//! │  HISTORY: git log --oneline --follow --                                       │
//! │    crates/instant-client/tests/support/fake_server.rs                         │
//! └───────────────────────────────────────────────────────────────────────────────┘

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

pub(crate) const NAMESPACES: &[&str] = &["todos", "notes"];
pub(crate) const FIELDS: &[&str] = &["id", "title", "status", "n"];

pub(crate) fn attr_id(ns: &str, field: &str) -> String {
    format!("a-{ns}-{field}")
}

pub(crate) fn attrs_json() -> Value {
    let mut v = vec![];
    for ns in NAMESPACES {
        for f in FIELDS {
            v.push(json!({
                "id": attr_id(ns, f),
                "value-type": "blob",
                "cardinality": "one",
                "forward-identity": [format!("f-{ns}-{f}"), ns, f],
                "unique?": *f == "id",
                "index?": *f == "id",
            }));
        }
    }
    Value::Array(v)
}

/// The fixed catalog and `extra` after it.
fn attrs_with(extra: &[Value]) -> Value {
    let mut attrs = attrs_json();
    if let Value::Array(all) = &mut attrs {
        all.extend(extra.iter().cloned());
    }
    attrs
}

/// The name the server gives a catalog: another for another one.
pub(crate) fn name_of(attrs: &Value) -> String {
    let mut hasher = DefaultHasher::new();
    attrs.to_string().hash(&mut hasher);
    format!("catalog-{:x}", hasher.finish())
}

/// ns -> id -> fields (without "id")
pub(crate) type Db = BTreeMap<String, BTreeMap<String, BTreeMap<String, Value>>>;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EndKind {
    CloseFrame,
    Eof,
    Error(String),
    ServerClosed,
    ServerDropped,
}

#[derive(Debug, Clone)]
pub(crate) struct ConnRecord {
    pub(crate) opened_at: Instant,
    pub(crate) frames: Vec<(Instant, Value)>,
    pub(crate) ended: Option<(Instant, EndKind)>,
    pub(crate) pongs: usize,
    /// Pings the client sent on this connection.
    pub(crate) pings: usize,
    /// When the server actually sent `leave-room-ok` on this connection.
    pub(crate) leave_ok_sent_at: Option<Instant>,
}

#[derive(Debug, Clone)]
pub(crate) enum Ctl {
    /// Send refresh-ok to every live connection, one computation per
    /// subscribed query whose namespace is in `only` (all when empty).
    Refresh { only: Vec<String> },
    /// Same as `Refresh`, with a caller-specified `processed-tx-id`.
    RefreshWithTx { only: Vec<String>, tx_id: i64 },
    CloseAll,
    DropAll,
    HangAll,
    Ping,
    /// Reply to the pending transact at index `idx` (in arrival order).
    ReplyTransact { idx: usize, ok: bool },
    /// Reply to the pending transact at index `idx` with this error.
    ReplyTransactWith { idx: usize, status: i64, kind: String, message: String },
    SendRaw(Value),
    SendText(String),
}

#[derive(Default, Clone)]
pub(crate) struct Opts {
    /// Reply to add-query with an error frame when its namespace is this.
    pub(crate) error_for_ns: Option<String>,
    /// Hold transact replies until the test sends ReplyTransact.
    pub(crate) hold_transacts: bool,
    /// Refuse every init with this message, as the real server refuses a bad
    /// or revoked admin token (an `error` frame; the socket stays open).
    pub(crate) refuse_init: Option<String>,
    /// Delay before sending `leave-room-ok` (non-blocking so a premature close
    /// by the client is caught immediately).
    pub(crate) leave_delay: Duration,
    /// Never reply to `leave-room` (tests bounded leave timeout).
    pub(crate) drop_leave_ok: bool,
    /// Delay before completing `init` and sending `init-ok`; any non-`init`
    /// frame arriving before `init-ok` is rejected with a 400 error, matching
    /// real Instant `session.clj` where `:init` and `:join-room`/`:add-query`
    /// run on separate receive-q worker groups.
    pub(crate) init_delay: Duration,
    /// Never send `init-ok` while still answering WebSocket pings (tests
    /// pre-`init-ok` connect_timeout deadline).
    pub(crate) drop_init_ok: bool,
    /// Delay before sending `set-presence-ok`.
    pub(crate) set_presence_delay: Duration,
    /// Reply to `set-presence` with an `error` frame echoing `client-event-id`.
    pub(crate) error_on_set_presence: bool,
    /// Never reply to `add-query` (tests in-flight resubscribe dedup).
    pub(crate) drop_add_query_ok: bool,
    /// Number each `add-query-ok` result (`version: 1`), as a server does for
    /// a session that asked for refresh deltas.
    pub(crate) send_versions: bool,
    /// Refuse, as a permission rule does, every transact with a step on an
    /// entity whose id starts with this. A frame is one transaction, so one
    /// such step refuses the whole frame and nothing in it is applied.
    pub(crate) refuse_writes_touching: Option<String>,
    /// The user `init-ok` names, as the server names the user a refresh
    /// token belongs to.
    pub(crate) user: Option<Value>,
    /// Attributes `init-ok` names beside the fixed ones: a link, say, which
    /// the fixed catalog has none of.
    pub(crate) extra_attrs: Vec<Value>,
    /// A server that gives its catalog no name, as they were at first: it
    /// says the whole of it to everyone who comes.
    pub(crate) names_no_catalog: bool,
}

pub(crate) struct MockState {
    pub(crate) db: Db,
    pub(crate) conns: Vec<ConnRecord>,
    pub(crate) tx_counter: i64,
    /// How many hellos had the whole catalog in them.
    pub(crate) catalogs_said: usize,
}

#[derive(Clone)]
pub(crate) struct Mock {
    pub(crate) addr: SocketAddr,
    pub(crate) state: Arc<Mutex<MockState>>,
    pub(crate) ctl: broadcast::Sender<Ctl>,
    /// The task that accepts connections, so a test can end it.
    accept: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
}

impl Mock {
    pub(crate) async fn start(opts: Opts) -> Mock {
        Self::start_at(Self::free_addr().await, opts).await
    }

    /// A loopback address nothing listens on: a client that connects to it is
    /// refused, until a test starts a server there with `start_at`, and again
    /// once that one stops.
    ///
    /// Each is given once, and lies below the ports a system gives out by
    /// itself (from 32768 on Linux, from 49152 on macOS). One of those, let go
    /// of here, is soon another test's: Linux picks them at random.
    pub(crate) async fn free_addr() -> SocketAddr {
        static GIVEN: AtomicU32 = AtomicU32::new(0);
        loop {
            // Two processes that run side by side start far apart.
            let nth = std::process::id().wrapping_mul(1_009).wrapping_add(GIVEN.fetch_add(1, Ordering::Relaxed));
            let at = SocketAddr::from(([127, 0, 0, 1], 12_000 + (nth % 20_000) as u16));
            if TcpListener::bind(at).await.is_ok() {
                return at;
            }
        }
    }

    /// Start on a given loopback address.
    pub(crate) async fn start_at(at: SocketAddr, opts: Opts) -> Mock {
        assert!(at.ip().is_loopback(), "the fake server listens on loopback only");
        let listener = TcpListener::bind(at).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockState {
            db: Db::new(),
            conns: vec![],
            tx_counter: 100,
            catalogs_said: 0,
        }));
        let (ctl, _) = broadcast::channel(1024);
        let mock = Mock { addr, state, ctl, accept: Arc::new(Mutex::new(None)) };
        let m2 = mock.clone();
        let accepting = tokio::spawn(async move {
            loop {
                let (tcp, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => return,
                };
                let m = m2.clone();
                let opts = opts.clone();
                tokio::spawn(async move {
                    m.serve_conn(tcp, opts).await;
                });
            }
        });
        *mock.accept.lock().unwrap() = Some(accepting.abort_handle());
        mock
    }

    /// Stop accepting connections: the address refuses from now on, as a
    /// server that has gone away does. Connections already open stay until
    /// the test ends them.
    pub(crate) async fn stop_listening(&self) {
        if let Some(accepting) = self.accept.lock().unwrap().take() {
            accepting.abort();
        }
        // Let the runtime drop the listener before the caller connects.
        for _ in 0..50 {
            if tokio::net::TcpStream::connect(self.addr).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub(crate) fn url(&self) -> String {
        format!("ws://{}/runtime/session", self.addr)
    }

    pub(crate) fn put(&self, ns: &str, id: &str, fields: Value) {
        let mut s = self.state.lock().unwrap();
        let mut map = BTreeMap::new();
        for (k, v) in fields.as_object().unwrap() {
            map.insert(k.clone(), v.clone());
        }
        s.db.entry(ns.to_string()).or_default().insert(id.to_string(), map);
    }

    pub(crate) fn delete(&self, ns: &str, id: &str) {
        let mut s = self.state.lock().unwrap();
        if let Some(t) = s.db.get_mut(ns) {
            t.remove(id);
        }
    }

    pub(crate) fn conn_count(&self) -> usize {
        self.state.lock().unwrap().conns.len()
    }

    pub(crate) fn conns(&self) -> Vec<ConnRecord> {
        self.state.lock().unwrap().conns.clone()
    }

    /// Frames with the given op received on any connection, in order.
    pub(crate) fn frames_with_op(&self, op: &str) -> Vec<(usize, Value)> {
        let s = self.state.lock().unwrap();
        let mut out = vec![];
        for (i, c) in s.conns.iter().enumerate() {
            for (_, f) in &c.frames {
                if f.get("op").and_then(|o| o.as_str()) == Some(op) {
                    out.push((i, f.clone()));
                }
            }
        }
        out
    }

    pub(crate) fn send(&self, c: Ctl) {
        let _ = self.ctl.send(c);
    }

    /// How many hellos had the whole catalog in them.
    pub(crate) fn catalogs_said(&self) -> usize {
        self.state.lock().unwrap().catalogs_said
    }

    fn result_for(&self, q: &Value) -> Value {
        let s = self.state.lock().unwrap();
        result_for_db(&s.db, q)
    }

    async fn serve_conn(&self, tcp: tokio::net::TcpStream, opts: Opts) {
        // Before the handshake is answered: a test that sees its client
        // connected may send an order at once.
        let mut ctl_rx = self.ctl.subscribe();
        let ws = match tokio_tungstenite::accept_async(tcp).await {
            Ok(ws) => ws,
            Err(_) => return,
        };
        let idx = {
            let mut s = self.state.lock().unwrap();
            s.conns.push(ConnRecord {
                opened_at: Instant::now(),
                frames: vec![],
                ended: None,
                pongs: 0,
                pings: 0,
                leave_ok_sent_at: None,
            });
            s.conns.len() - 1
        };
        let (mut write, mut read) = ws.split();
        let (delayed_tx, mut delayed_rx) = tokio::sync::mpsc::unbounded_channel::<(bool, Value)>();
        let mut authed = opts.init_delay.is_zero() && !opts.drop_init_ok;
        let mut subs: Vec<Value> = vec![];
        let mut held_transacts: Vec<Value> = vec![];
        let mut rooms: BTreeMap<String, Value> = BTreeMap::new();
        let sess_id = uuid::Uuid::new_v4().to_string();
        let end = |me: &Mock, k: EndKind| {
            let mut s = me.state.lock().unwrap();
            if s.conns[idx].ended.is_none() {
                s.conns[idx].ended = Some((Instant::now(), k));
            }
        };
        loop {
            tokio::select! {
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(t))) => {
                            let v: Value = match serde_json::from_str(&t) { Ok(v) => v, Err(_) => continue };
                            self.state.lock().unwrap().conns[idx].frames.push((Instant::now(), v.clone()));
                            let op = v.get("op").and_then(|o| o.as_str()).unwrap_or("").to_string();
                            let mut replies: Vec<Value> = vec![];
                            if op != "init" && !authed {
                                replies.push(json!({
                                    "op": "error", "status": 400,
                                    "type": "validation-failed",
                                    "original-event": v.clone(),
                                    "message": "session not initialized before op",
                                }));
                            } else {
                            match op.as_str() {
                                "init" => match &opts.refuse_init {
                                    Some(message) => replies.push(json!({
                                        "op": "error", "status": 400, "type": "record-not-found",
                                        "original-event": {"op": "init", "app-id": v["app-id"]},
                                        "message": message,
                                    })),
                                    None => {
                                        if opts.drop_init_ok {
                                            // Leave the socket open and keep answering Pings,
                                            // never sending init-ok.
                                        } else {
                                            let mut ok = with_event_id(
                                                json!({
                                                    "op": "init-ok", "session-id": sess_id, "client-id": "c",
                                                    "auth": {"user": opts.user.clone(), "admin?": opts.user.is_none(), "app": {"id": "app"}},
                                                }),
                                                &v,
                                            );
                                            let attrs = attrs_with(&opts.extra_attrs);
                                            let name = name_of(&attrs);
                                            if !opts.names_no_catalog {
                                                ok["attrs-hash"] = json!(name);
                                            }
                                            if !opts.names_no_catalog && v["attrs-hash"] == name.as_str() {
                                                ok["attrs-unchanged?"] = json!(true);
                                            } else {
                                                ok["attrs"] = attrs;
                                                self.state.lock().unwrap().catalogs_said += 1;
                                            }
                                            if opts.init_delay.is_zero() {
                                                authed = true;
                                                replies.push(ok);
                                            } else {
                                                let tx = delayed_tx.clone();
                                                let d = opts.init_delay;
                                                tokio::spawn(async move {
                                                    tokio::time::sleep(d).await;
                                                    let _ = tx.send((false, ok));
                                                });
                                            }
                                        }
                                    }
                                },
                                "add-query" => {
                                    let q = v["q"].clone();
                                    let ns = namespace_of(&q);
                                    if opts.error_for_ns.as_deref() == Some(ns.as_str()) {
                                        replies.push(json!({
                                            "op": "error", "status": 400,
                                            "original-event": v.clone(),
                                            "type": "validation-failed",
                                            "message": format!("bad query on {ns}"),
                                        }));
                                    } else {
                                        if !subs.contains(&q) { subs.push(q.clone()); }
                                        if !opts.drop_add_query_ok {
                                            let result = self.result_for(&q);
                                            let mut ok = json!({"op": "add-query-ok", "q": q, "result": result, "processed-tx-id": 1});
                                            if opts.send_versions {
                                                ok["version"] = json!(1);
                                            }
                                            replies.push(ok);
                                        }
                                    }
                                }
                                "remove-query" => {
                                    let q = v["q"].clone();
                                    subs.retain(|x| x != &q);
                                    replies.push(json!({"op": "remove-query-ok", "q": q}));
                                }
                                "transact" => {
                                    let refused = opts.refuse_writes_touching.as_deref().is_some_and(|prefix| {
                                        v["tx-steps"].as_array().into_iter().flatten().any(|step| {
                                            step.get(1).and_then(|e| e.as_str()).is_some_and(|e| e.starts_with(prefix))
                                        })
                                    });
                                    if refused {
                                        replies.push(json!({
                                            "op": "error", "status": 400, "type": "permission-denied",
                                            "original-event": v.clone(),
                                            "message": "Permission denied: not perms-pass?",
                                            "hint": {"expected": "perms-pass?"},
                                            "trace-id": "a-trace",
                                        }));
                                    } else if opts.hold_transacts {
                                        held_transacts.push(v.clone());
                                    } else {
                                        let txid = { let mut s = self.state.lock().unwrap(); s.tx_counter += 1; s.tx_counter };
                                        replies.push(json!({"op": "transact-ok", "tx-id": txid}));
                                    }
                                }
                                "join-room" => {
                                    let room = v["room-id"].as_str().unwrap_or("").to_string();
                                    let data = v.get("data").cloned().unwrap_or(Value::Null);
                                    rooms.insert(room.clone(), data.clone());
                                    replies.push(json!({"op": "join-room-ok", "room-id": room}));
                                    replies.push(json!({"op": "refresh-presence", "room-id": room,
                                        "data": {sess_id.clone(): {"data": data, "peer-id": sess_id}}}));
                                }
                                "set-presence" => {
                                    let room = v["room-id"].as_str().unwrap_or("").to_string();
                                    let data = v.get("data").cloned().unwrap_or(Value::Null);
                                    rooms.insert(room.clone(), data.clone());
                                    if opts.error_on_set_presence {
                                        replies.push(json!({
                                            "op": "error",
                                            "status": 400,
                                            "type": "permission-denied",
                                            "original-event": v.clone(),
                                            "message": "set-presence refused",
                                        }));
                                    } else if opts.set_presence_delay.is_zero() {
                                        replies.push(json!({"op": "set-presence-ok", "room-id": room}));
                                    } else {
                                        let reply = with_event_id(
                                            json!({"op": "set-presence-ok", "room-id": room}),
                                            &v,
                                        );
                                        let tx = delayed_tx.clone();
                                        let d = opts.set_presence_delay;
                                        tokio::spawn(async move {
                                            tokio::time::sleep(d).await;
                                            let _ = tx.send((false, reply));
                                        });
                                    }
                                }
                                "leave-room" => {
                                    let room = v["room-id"].as_str().unwrap_or("").to_string();
                                    rooms.remove(&room);
                                    if !opts.drop_leave_ok {
                                        let reply = with_event_id(
                                            json!({"op": "leave-room-ok", "room-id": room}),
                                            &v,
                                        );
                                        if opts.leave_delay.is_zero() {
                                            replies.push(reply);
                                        } else {
                                            let tx = delayed_tx.clone();
                                            let d = opts.leave_delay;
                                            tokio::spawn(async move {
                                                tokio::time::sleep(d).await;
                                                let _ = tx.send((true, reply));
                                            });
                                        }
                                    }
                                }
                                _ => {}
                            }
                            }
                            // The real server echoes the request's client-event-id on every reply.
                            let replies: Vec<Value> = replies.into_iter().map(|r| with_event_id(r, &v)).collect();
                            for r in replies {
                                let is_leave_ok = r.get("op").and_then(|o| o.as_str()) == Some("leave-room-ok");
                                if write.send(Message::Text(r.to_string().into())).await.is_err() { end(self, EndKind::Error("send".into())); return; }
                                if is_leave_ok {
                                    self.state.lock().unwrap().conns[idx].leave_ok_sent_at = Some(Instant::now());
                                }
                            }
                        }
                        Some(Ok(Message::Pong(_))) => { self.state.lock().unwrap().conns[idx].pongs += 1; }
                        // tungstenite answers a Ping with a Pong by itself, on the next write or read.
                        Some(Ok(Message::Ping(_))) => { self.state.lock().unwrap().conns[idx].pings += 1; let _ = write.flush().await; }
                        Some(Ok(Message::Close(_))) => { end(self, EndKind::CloseFrame); return; }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => { end(self, EndKind::Error(e.to_string())); return; }
                        None => { end(self, EndKind::Eof); return; }
                    }
                }
                Some((is_leave_ok, delayed)) = delayed_rx.recv() => {
                    if delayed.get("op").and_then(|o| o.as_str()) == Some("init-ok") {
                        authed = true;
                    }
                    if write.send(Message::Text(delayed.to_string().into())).await.is_err() {
                        end(self, EndKind::Error("send".into()));
                        return;
                    }
                    if is_leave_ok {
                        self.state.lock().unwrap().conns[idx].leave_ok_sent_at = Some(Instant::now());
                    }
                }
                c = ctl_rx.recv() => {
                    let c = match c { Ok(c) => c, Err(_) => continue };
                    match c {
                        Ctl::Refresh { only } => {
                            let mut comps = vec![];
                            for q in &subs {
                                let ns = namespace_of(q);
                                if only.is_empty() || only.contains(&ns) {
                                    comps.push(json!({"instaql-query": q, "instaql-result": self.result_for(q)}));
                                }
                            }
                            if !comps.is_empty() {
                                let f = json!({"op": "refresh-ok", "computations": comps, "processed-tx-id": 2});
                                if write.send(Message::Text(f.to_string().into())).await.is_err() { end(self, EndKind::Error("send".into())); return; }
                            }
                        }
                        Ctl::RefreshWithTx { only, tx_id } => {
                            let mut comps = vec![];
                            for q in &subs {
                                let ns = namespace_of(q);
                                if only.is_empty() || only.contains(&ns) {
                                    comps.push(json!({"instaql-query": q, "instaql-result": self.result_for(q)}));
                                }
                            }
                            if !comps.is_empty() {
                                let f = json!({"op": "refresh-ok", "computations": comps, "processed-tx-id": tx_id});
                                if write.send(Message::Text(f.to_string().into())).await.is_err() { end(self, EndKind::Error("send".into())); return; }
                            }
                        }
                        Ctl::CloseAll => {
                            let _ = write.send(Message::Close(None)).await;
                            end(self, EndKind::ServerClosed);
                            // Drain until the client answers or 1 s passes.
                            let _ = tokio::time::timeout(Duration::from_secs(1), async { while let Some(Ok(_)) = read.next().await {} }).await;
                            return;
                        }
                        Ctl::DropAll => { end(self, EndKind::ServerDropped); return; }
                        Ctl::HangAll => {
                            // Leave the loop, then keep the TCP connection open,
                            // reading nothing and answering nothing.
                            break;
                        }
                        Ctl::Ping => { let _ = write.send(Message::Ping(vec![1, 2, 3].into())).await; }
                        Ctl::ReplyTransact { idx: i, ok } => {
                            if i < held_transacts.len() {
                                let f = if ok {
                                    let txid = { let mut s = self.state.lock().unwrap(); s.tx_counter += 1; s.tx_counter };
                                    json!({"op": "transact-ok", "tx-id": txid})
                                } else {
                                    json!({"op": "error", "status": 400, "original-event": held_transacts[i].clone(),
                                           "type": "permission-denied", "message": format!("transact #{i} refused")})
                                };
                                let f = with_event_id(f, &held_transacts[i]);
                                let _ = write.send(Message::Text(f.to_string().into())).await;
                            }
                        }
                        Ctl::ReplyTransactWith { idx: i, status, kind, message } => {
                            if i < held_transacts.len() {
                                let f = with_event_id(
                                    json!({"op": "error", "status": status, "type": kind, "message": message,
                                           "original-event": held_transacts[i].clone()}),
                                    &held_transacts[i],
                                );
                                let _ = write.send(Message::Text(f.to_string().into())).await;
                            }
                        }
                        Ctl::SendRaw(v) => { let _ = write.send(Message::Text(v.to_string().into())).await; }
                        Ctl::SendText(t) => { let _ = write.send(Message::Text(t.into())).await; }
                    }
                }
            }
        }
        // Only HangAll breaks out of the loop: hold both halves and go silent.
        let _keep = (write, read, ctl_rx);
        std::future::pending::<()>().await;
    }
}

/// A reply with the request's `client-event-id` on it, when the request had one.
fn with_event_id(mut reply: Value, request: &Value) -> Value {
    if let (Some(id), Some(obj)) = (request.get("client-event-id"), reply.as_object_mut()) {
        obj.insert("client-event-id".to_string(), id.clone());
    }
    reply
}

/// What a query reads first. `$$ruleParams` is for the app's rules alone.
fn namespace_of(q: &Value) -> String {
    let mut keys = q.as_object().into_iter().flat_map(|o| o.keys());
    keys.find(|key| !key.starts_with("$$")).cloned().unwrap_or_default()
}

/// Simple evaluator: `{ns: {}}` or `{ns: {"$": {"where": {field: value}}}}`.
pub(crate) fn result_for_db(db: &Db, q: &Value) -> Value {
    let mut triples = vec![];
    let ts = 1_700_000_000_000i64;
    if let Some(obj) = q.as_object() {
        for (ns, sub) in obj {
            let wh = sub.get("$").and_then(|d| d.get("where")).and_then(|w| w.as_object()).cloned();
            if let Some(rows) = db.get(ns) {
                for (id, fields) in rows {
                    if let Some(w) = &wh {
                        if !w.iter().all(|(k, v)| fields.get(k) == Some(v)) {
                            continue;
                        }
                    }
                    triples.push(json!([id, attr_id(ns, "id"), id, ts]));
                    for (k, v) in fields {
                        triples.push(json!([id, attr_id(ns, k), v, ts]));
                    }
                }
            }
        }
    }
    json!([{"data": {"datalog-result": {"join-rows": [triples]}}, "child-nodes": []}])
}

pub(crate) fn row_ids(v: &Value, ns: &str) -> Vec<String> {
    let mut ids: Vec<String> = v
        .get(ns)
        .and_then(|a| a.as_array())
        .map(|a| a.iter().filter_map(|r| r.get("id").and_then(|i| i.as_str()).map(String::from)).collect())
        .unwrap_or_default();
    ids.sort();
    ids
}

/// Poll `pred` every 15 ms until it returns true, or return `None` after `max_ms`.
pub(crate) async fn wait_until(max_ms: u64, mut pred: impl FnMut() -> bool) -> Option<Duration> {
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_millis(max_ms) {
        if pred() {
            return Some(t0.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    None
}
