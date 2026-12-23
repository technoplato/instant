//! A client whose server is the test. Every answer, every frame and every
//! word on a write is handed to it as the server's own, in the order and
//! with the numbers the test gives them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::{json, Value};

use super::tests::{attribute, hello, open, with_no_server};
use super::*;
use crate::durable::Durable;
use crate::protocol::ServerMessage;
use crate::reactor::tests::deliver;

pub(super) fn board(n: u32) -> String {
    format!("00000000-0000-4000-a000-{n:012}")
}

/// The number of a note, or of a board, by its id.
pub(super) fn number_of(id: &str) -> u32 {
    id[24..].parse().expect("an id made here")
}

pub(super) fn is_board(id: &str) -> bool {
    id[19..].starts_with('a')
}

/// Notes say whose they are, where they stand and which board they are on. A
/// board says which notes are pinned to it: that link lies in its own row.
pub(super) fn catalog() -> Vec<Value> {
    let mut all: Vec<Value> = [
        ("notes", "id"),
        ("notes", "owner"),
        ("notes", "at"),
        ("notes", "text"),
        ("boards", "id"),
        ("boards", "name"),
    ]
    .map(|(space, name)| attribute(space, name, "blob", "one"))
    .into();
    let mut on = attribute("notes", "board", "ref", "one");
    on["reverse-identity"] = json!(["r-notes-board", "boards", "notes"]);
    let mut pins = attribute("boards", "pins", "ref", "many");
    pins["reverse-identity"] = json!(["r-boards-pins", "notes", "pinnedTo"]);
    all.extend([on, pins]);
    all
}

/// What an answer says of one entity.
pub(super) fn says(id: &str, facts: Vec<(&str, Value)>) -> Vec<Value> {
    let space = if is_board(id) { "boards" } else { "notes" };
    let own = (format!("{space}/id"), json!(id));
    let facts = facts.into_iter().map(|(attr, value)| (attr.to_string(), value));
    std::iter::once(own).chain(facts).map(|(attr, value)| json!([id, attr, value, 1])).collect()
}

/// An answer: its rows, and where its page ends when it is cut.
pub(super) fn answer(rows: Vec<Vec<Value>>, info: Option<Value>) -> Value {
    let mut data = json!({"datalog-result": {"join-rows": [rows.concat()]}});
    if let Some(info) = info {
        data["page-info"] = json!({"notes": info});
    }
    json!([{"data": data}])
}

pub(super) fn numbers<'a>(ids: impl Iterator<Item = &'a Eid>) -> Vec<u32> {
    let all: BTreeSet<u32> = ids.map(|id| number_of(&id.to_text().expect("an id made here"))).collect();
    all.into_iter().collect()
}

/// A client whose server is the test, and its store.
pub(super) struct Device {
    pub reactor: Arc<Reactor>,
    pub durable: Durable,
}

impl Device {
    /// With a session open.
    pub async fn new() -> Device {
        let (reactor, durable) = with_no_server(catalog()).await;
        let device = Device { reactor: Arc::new(reactor), durable };
        deliver(&device.reactor, hello(catalog())).await;
        device
    }

    /// With no session, on a store that may have been used before.
    pub async fn offline(path: &Path) -> Device {
        let (reactor, durable) = open(path).await;
        reactor.declare_attrs(serde_json::from_value(json!(catalog())).expect("a catalog")).await;
        Device { reactor, durable }
    }

    pub async fn online(path: &Path) -> Device {
        let device = Device::offline(path).await;
        deliver(&device.reactor, hello(catalog())).await;
        device
    }

    /// The server's first answer to a question over this session, which
    /// holds everything up to `upto`.
    pub async fn answered(&self, question: &Value, result: Value, upto: i64) {
        self.reactor.subscribe(question.clone()).await;
        self.answers(question, result, upto).await;
    }

    /// The server answers a question it was asked.
    pub async fn answers(&self, question: &Value, result: Value, upto: i64) {
        let (q, processed_tx_id) = (question.clone(), Some(upto));
        let message = ServerMessage::AddQueryOk { q, result, processed_tx_id, version: None, processed_isn: None };
        deliver(&self.reactor, message).await;
    }

    /// The server goes on to `upto`, and says which answers are others now.
    pub async fn goes_on(&self, others: Vec<(&Value, Value)>, upto: i64) {
        let others: Vec<Value> = others
            .into_iter()
            .map(|(question, result)| json!({"instaql-query": question, "instaql-result": result}))
            .collect();
        let message = ServerMessage::RefreshOk {
            computations: Some(json!(others)),
            attrs: None,
            processed_tx_id: Some(upto),
            processed_isn: None,
        };
        deliver(&self.reactor, message).await;
    }

    /// The server took the oldest write that waits.
    pub async fn takes(&self, tx_id: Option<i64>) {
        deliver(&self.reactor, ServerMessage::TransactOk { tx_id, isn: None }).await;
    }

    pub async fn writes(&self, steps: Value) -> String {
        self.reactor.enqueue_write(steps).await.expect("a write that waits").event_id().to_string()
    }

    /// Nobody here asks this any more.
    pub async fn closes(&self, question: &Value) {
        self.reactor.unsubscribe(question).await;
    }

    /// The store has done all it was sent.
    pub async fn settles(&self) {
        self.durable.read(|_| Ok(())).await.expect("the store's thread");
    }

    /// What the host is told to read again, once the store has settled.
    /// `None`: everything it holds.
    pub async fn told(&self) -> Option<Vec<u32>> {
        self.settles().await;
        let changed = self.reactor.take_device_changes().await;
        (!changed.all).then(|| numbers(changed.ids.iter()))
    }

    /// What the device holds of a note or a board: each attribute by its
    /// label, with its values. Empty when it holds nothing.
    pub async fn row(&self, id: &str) -> BTreeMap<String, Vec<Value>> {
        self.settles().await;
        let space = if is_board(id) { "boards" } else { "notes" };
        let scope = Scope::of(space).with(&format!("{space}/id"), json!(id));
        let rows = self.reactor.device_read(scope).await.expect("read");
        let mut row = BTreeMap::new();
        for fact in rows.entities.iter().flat_map(|(_, facts)| facts.iter()) {
            let (_, label) = fact.attr.split_once('/').expect("namespace/label");
            let value = fact.value.to_json();
            row.entry(label.to_string()).or_insert_with(Vec::new).push(value);
        }
        row
    }
}
