//! A client whose server is the test. Every answer, every frame and every
//! word on a write is handed to it as the server's own, in the order and
//! with the numbers the test gives them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::{json, Value};

use super::tests::{attribute, hello, note, open, with_no_server};
use super::*;
use crate::durable::Durable;
use crate::persist::device::part_tests;
use crate::persist::page::Order;
use crate::protocol::ServerMessage;
use crate::reactor::query_hash;
use crate::reactor::tests::{deliver, deliver_over, session_of};

pub(super) fn board(n: u32) -> String {
    format!("00000000-0000-4000-a000-{n:012}")
}

/// The question a text asks: the text without the number of its asking.
pub(super) fn question_in(mut text: Value) -> Value {
    let parts = text.as_object_mut().expect("a question");
    if let Some(rules) = parts.get_mut("$$ruleParams").and_then(Value::as_object_mut) {
        if rules.remove("askedAgain").is_some() && rules.is_empty() {
            parts.remove("$$ruleParams");
        }
    }
    text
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

/// A note of mine, at the place of its number.
pub(super) fn of_mine(n: u32) -> Vec<Value> {
    says(&note(n), vec![("notes/owner", json!("me")), ("notes/at", json!(n))])
}

/// The same with all there is of it.
pub(super) fn whole(n: u32) -> Vec<Value> {
    let mut all = of_mine(n);
    all.push(json!([note(n), "notes/text", format!("note {n}"), 1]));
    all
}

pub(super) fn by_place(descending: bool) -> Order {
    Order { attr: "notes/at".to_string(), descending, one: true }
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

/// The notes and boards of a read by ids that the question it was for shows.
/// All that are here, when it was for none.
pub(super) fn shown(rows: &Rows) -> Vec<u32> {
    let left_out: &[usize] = match &rows.left_out[..] {
        [] => &[],
        [Some(left_out)] => left_out,
        other => panic!("it was for one question, and that is known: {other:?}"),
    };
    let entities = rows.entities.iter().enumerate();
    numbers(entities.filter(|(at, _)| !left_out.contains(at)).map(|(_, (id, _))| id))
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

    /// The text a question was asked under last.
    pub async fn text(&self, question: &Value) -> Value {
        self.reactor.state.read().await.askings.text(&query_hash(question), question)
    }

    /// The server answers a question it was asked.
    pub async fn answers(&self, question: &Value, result: Value, upto: i64) {
        let (q, processed_tx_id) = (self.text(question).await, Some(upto));
        let message = ServerMessage::AddQueryOk { q, result, processed_tx_id, version: None, processed_isn: None };
        deliver(&self.reactor, message).await;
    }

    /// Another session opens. Each question that is open is asked over it, as
    /// the client's own loop does, and its server has answered none.
    pub async fn opens_a_session(&self) {
        deliver(&self.reactor, hello(catalog())).await;
        self.reactor.state.write().await.asks_all();
    }

    /// Another session opens, and its server answers a question that is open.
    pub async fn answered_anew(&self, question: &Value, result: Value, upto: i64) {
        self.opens_a_session().await;
        self.answers(question, result, upto).await;
    }

    /// The server goes on to `upto`, and says which answers are others now.
    pub async fn goes_on(&self, others: Vec<(&Value, Value)>, upto: i64) {
        let mut under_their_texts = Vec::new();
        for (question, result) in others {
            under_their_texts.push((self.text(question).await, result));
        }
        self.hears_of(under_their_texts, upto).await;
    }

    /// The same, of the texts that the questions were asked under then.
    pub async fn hears_of(&self, others: Vec<(Value, Value)>, upto: i64) {
        let said = |(text, result)| json!({"instaql-query": text, "instaql-result": result});
        let message = ServerMessage::RefreshOk {
            computations: Some(others.into_iter().map(said).collect()),
            attrs: None,
            attrs_hash: None,
            processed_tx_id: Some(upto),
            processed_isn: None,
        };
        deliver(&self.reactor, message).await;
    }

    /// The server took the oldest write that waits.
    pub async fn takes(&self, tx_id: Option<i64>) {
        deliver(&self.reactor, ServerMessage::TransactOk { tx_id, isn: None }).await;
    }

    /// The server refuses a write, by its name.
    pub async fn is_refused(&self, write: &str) {
        let error = ServerMessage::Error {
            message: Some("it is not yours to give".into()),
            hint: None,
            original_event: None,
            status: Some(400),
            kind: Some("permission-denied".into()),
            trace_id: None,
        };
        deliver_over(&session_of(&self.reactor).await, Some(write), error).await;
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

    /// The disk takes no change of the answer that is kept under this hash.
    pub async fn disk_refuses(&self, hash: &str) {
        let refused = format!(
            "CREATE TEMP TRIGGER no BEFORE UPDATE ON main.queries WHEN OLD.hash = '{hash}' \
             BEGIN SELECT RAISE(ABORT, 'no'); END"
        );
        self.durable.run(move |tx| tx.exec(&refused, ()).map(|_| ())).await.expect("a trigger");
    }

    pub async fn disk_takes_all_again(&self) {
        self.durable.run(|tx| tx.exec("DROP TRIGGER temp.no", ()).map(|_| ())).await.expect("no trigger");
    }

    /// What the host is told to read again, once the store has settled.
    /// `None`: everything it holds.
    pub async fn told(&self) -> Option<Vec<u32>> {
        self.settles().await;
        let changed = self.reactor.take_device_changes().await;
        (!changed.all).then(|| numbers(changed.ids.iter()))
    }

    /// What a host is handed of `scope`. One that uses a part of it is
    /// handed that part of the same ([`part_tests`]).
    pub async fn reads_scope(&self, scope: Scope) -> Rows {
        let read = || async { self.reactor.device_read(scope.clone()).await.expect("read") };
        let whole = read().await;
        // A read that goes on from rows that are shown may come to one that
        // leads to another of the rows it was given, which is shown from then
        // on: the same read starts at that one too.
        let mut stands = whole.clone();
        while scope.asked.as_ref().is_some_and(|asked| asked.shown) {
            let again = read().await;
            let is_all = again.entities.len() == stands.entities.len();
            stands = again;
            if is_all {
                break;
            }
        }
        let fields = part_tests::a_choice(&stands);
        let named = part_tests::naming(&scope, &mut || Some(fields.clone()));
        let part = self.reactor.device_read(named).await.expect("read in part");
        part_tests::hold(&stands, &fields, &BTreeSet::new(), &part, || format!("{scope:?}"));
        whole
    }

    /// The same, of the entities `ids` name, for the questions kept under
    /// `asked`.
    pub async fn reads_by_id(&self, ids: Vec<String>, asked: Vec<String>) -> Rows {
        let whole = self.reactor.device_entities(ids.clone(), asked.clone()).await.expect("read by ids");
        let fields = part_tests::a_choice(&whole);
        let part = self.reactor.device_entities_projected(ids, asked.clone(), Some(fields.clone())).await;
        let part = part.expect("read by ids in part");
        part_tests::hold(&whole, &fields, &BTreeSet::new(), &part, || format!("by ids, for {asked:?}"));
        whole
    }

    pub async fn read(&self, scope: Scope) -> Vec<u32> {
        let rows = self.reads_scope(scope).await;
        numbers(rows.entities.iter().map(|(id, _)| id))
    }

    /// Of these notes, those that are here, or that a question shows.
    pub async fn by_id(&self, notes: &[u32], question: Option<&Value>) -> Vec<u32> {
        let ids: Vec<String> = notes.iter().map(|n| note(*n)).collect();
        let asked = question.into_iter().map(query_hash).collect();
        shown(&self.reads_by_id(ids, asked).await)
    }

    /// What the device holds of a note or a board: each attribute by its
    /// label, with its values. Empty when it holds nothing.
    pub async fn row(&self, id: &str) -> BTreeMap<String, Vec<Value>> {
        self.settles().await;
        let space = if is_board(id) { "boards" } else { "notes" };
        let scope = Scope::of(space).with(&format!("{space}/id"), json!(id));
        let rows = self.reads_scope(scope).await;
        let mut row = BTreeMap::new();
        for fact in rows.entities.iter().flat_map(|(_, facts)| facts.iter()) {
            let (_, label) = fact.attr.split_once('/').expect("namespace/label");
            let value = fact.value.to_json();
            row.entry(label.to_string()).or_insert_with(Vec::new).push(value);
        }
        row
    }
}
