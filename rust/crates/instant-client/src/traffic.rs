//! What went over the wire, by the kind of message and by the question.
//!
//! Whoever asks where a client's bytes went wants to hear which question
//! brought them: a page that is said again whole at every change, or many
//! small questions that are asked anew over each connection. So a message is
//! counted where a transport sends or reads it, under its `op`, and an answer
//! once more under the question it answers: a `refresh-ok` under that of each
//! of its computations, with the computation's own bytes, an `add-query-ok`
//! with the whole message.
//!
//! The bytes are those of the text, before it is compressed and after it is
//! inflated. What the network carried for all of it is in
//! [`SocketTotals`](crate::connection::SocketTotals).
//!
//! A question stands here by its shape ([`shape_of`]), and never by a value
//! that is in it: counts go into logs, and nobody's id belongs there.

use crate::counts::under;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::{Mutex, MutexGuard};

/// Some messages, and the bytes of their text.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Carried {
    pub messages: u64,
    pub bytes: u64,
}

/// What went each way since the client was made, over every connection and
/// whoever owned its socket.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Traffic {
    /// By `op`: `transact`, `add-query`, and so on.
    pub sent: BTreeMap<String, Carried>,
    /// By `op`: `transact-ok`, `refresh-ok`, and so on. `unread` is a text
    /// that was no message.
    pub received: BTreeMap<String, Carried>,
    /// What the answers to each question took, by its shape ([`shape_of`]).
    /// There is no end to those, for a shape has its page size in it and an
    /// app takes page sizes from its data: past the first few hundred they
    /// count as `other`.
    pub answers: BTreeMap<String, Carried>,
}

impl Traffic {
    /// What a text counts as that is no message.
    pub(crate) const UNREAD: &'static str = "unread";

    pub(crate) fn received(&mut self, op: &str, bytes: usize) {
        count(&mut self.received, op, bytes);
    }

    /// An answer to `question` took these of the bytes that came in.
    pub(crate) fn answered(&mut self, question: &Value, bytes: usize) {
        count(&mut self.answers, &shape_of(question), bytes);
    }
}

fn count(counts: &mut BTreeMap<String, Carried>, name: &str, bytes: usize) {
    let carried = under(counts, name);
    carried.messages += 1;
    carried.bytes += bytes as u64;
}

/// The count, which the transports add to and anybody reads.
#[derive(Debug, Default)]
pub(crate) struct TrafficMeter(Mutex<Traffic>);

impl TrafficMeter {
    pub(crate) fn counts(&self) -> MutexGuard<'_, Traffic> {
        // Whoever panicked over it left a count that is whole.
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A message of this client's went out.
    pub(crate) fn sent(&self, op: &str, bytes: usize) {
        count(&mut self.counts().sent, op, bytes);
    }
}

/// What a question is called where it is counted: its namespaces, each with
/// its page size and the attributes its `where` tests, and none of the values
/// it compares. `notes/64[board]` is a page of sixty-four notes of one board.
/// What is no question is `unknown`.
pub fn shape_of(question: &Value) -> String {
    let mut parts: Vec<_> = question
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(name, part)| !crate::reactor::is_the_number_of_an_asking(name, part))
        .collect();
    parts.sort_unstable_by_key(|(name, _)| name.as_str());
    let mut shape = String::new();
    for (name, part) in parts {
        if !shape.is_empty() {
            shape.push('+');
        }
        shape.push_str(name);
        let Some(options) = part.get("$").and_then(Value::as_object) else { continue };
        let size = ["limit", "first", "last"].iter().find_map(|key| options.get(*key)?.as_f64());
        if let Some(size) = size {
            let _ = write!(shape, "/{}", size as i64);
        }
        let mut tested = BTreeSet::new();
        if let Some(condition) = options.get("where") {
            tested_by(condition, &mut tested);
        }
        if !tested.is_empty() {
            let _ = write!(shape, "[{}]", tested.into_iter().collect::<Vec<_>>().join(","));
        }
    }
    if shape.is_empty() {
        shape.push_str("unknown");
    }
    shape
}

/// The attributes a condition tests: its keys, and those inside `and` and
/// `or`.
fn tested_by<'q>(condition: &'q Value, names: &mut BTreeSet<&'q str>) {
    match condition {
        Value::Object(tests) => {
            for (name, test) in tests {
                if name == "and" || name == "or" {
                    tested_by(test, names);
                } else {
                    names.insert(name);
                }
            }
        }
        Value::Array(parts) => parts.iter().for_each(|part| tested_by(part, names)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn carried(messages: u64, bytes: usize) -> Carried {
        Carried { messages, bytes: bytes as u64 }
    }

    fn named<const N: usize>(counts: [(&str, Carried); N]) -> BTreeMap<String, Carried> {
        counts.into_iter().map(|(name, carried)| (name.to_owned(), carried)).collect()
    }

    fn read(texts: &[&str]) -> Traffic {
        let meter = TrafficMeter::default();
        for text in texts {
            crate::frames::take_borrowed_text_frame(text, &meter);
        }
        let counts = meter.counts().clone();
        counts
    }

    #[test]
    fn a_shape_names_the_page_and_the_attributes_and_no_value() {
        for (question, shape) in [
            (json!({"notes": {}}), "notes"),
            (
                json!({"notes": {"$": {"limit": 64, "order": {"at": "desc"}, "where": {"board": "e0f8636a"}}}}),
                "notes/64[board]",
            ),
            (
                json!({"boards": {"$": {"first": 12, "where": {"or": [{"owner": "u-1"}, {"title": {"$gt": "x"}}]}}}}),
                "boards/12[owner,title]",
            ),
            (json!({"b": {}, "a": {"$": {"last": 3}}}), "a/3+b"),
            (
                json!({"notes": {"$": {"where": {"and": [{"id": "n-1"}, {"gone": {"$isNull": true}}]}}, "board": {}}}),
                "notes[gone,id]",
            ),
            (json!([1]), "unknown"),
            (json!({}), "unknown"),
            (Value::Null, "unknown"),
        ] {
            assert_eq!(shape_of(&question), shape, "{question}");
        }
    }

    /// A question that is asked again has the number of its asking among the
    /// values for the app's permission rules. It is the same question.
    #[test]
    fn a_question_asked_again_has_the_shape_it_had() {
        let again = json!({"notes": {}, "$$ruleParams": {"askedAgain": 3}});
        assert_eq!(shape_of(&again), "notes");
        let with_a_rule_of_its_own = json!({"notes": {}, "$$ruleParams": {"askedAgain": 3, "key": "k"}});
        assert_eq!(shape_of(&with_a_rule_of_its_own), "$$ruleParams+notes");
    }

    /// One text, one message, whatever is in it.
    #[test]
    fn a_message_is_counted_under_its_op_with_the_text_it_came_in() {
        let (ok, unknown, broken) =
            (r#"{"op":"transact-ok","tx-id":7}"#, r#"{ "op": "of-another-day", "x": {"y": 1} }"#, "{broken");
        let traffic = read(&[ok, ok, unknown, broken, "[]"]);
        assert_eq!(
            traffic.received,
            named([
                ("of-another-day", carried(1, unknown.len())),
                ("transact-ok", carried(2, 2 * ok.len())),
                ("unread", carried(1, broken.len())),
            ])
        );
        assert_eq!(traffic.answers, BTreeMap::new(), "none of them answers a question");
    }

    /// The first answer to a question is all of its message, and so is the
    /// word that it is asked already.
    #[test]
    fn a_first_answer_is_counted_whole_under_its_question() {
        let text = r#"{"op":"add-query-ok","q":{"notes":{"$":{"limit":8,"where":{"board":"b-1"}}}},"result":[]}"#;
        let asked = r#"{"op":"add-query-exists","q":{"boards":{}}}"#;
        assert_eq!(
            read(&[text, asked]).answers,
            named([("boards", carried(1, asked.len())), ("notes/8[board]", carried(1, text.len()))])
        );
    }

    /// Each computation of a refresh is counted with its own bytes, wherever
    /// the message's other parts stand and however it is spaced.
    #[test]
    fn a_refresh_is_counted_by_each_question_it_answers() {
        let page = concat!(
            r#"{"instaql-query":{"notes":{"$":{"limit":16,"where":{"board":"b-1"}}}},"#,
            r#""instaql-result":[{"data":{"datalog-result":{"join-rows":[[["n-1","a-1","a } in a text",7]]]}}}]}"#
        );
        let all = r#"{ "instaql-result": [], "instaql-query": {"boards": {}} }"#;
        let nothing = "null";
        for text in [
            format!(r#"{{"op":"refresh-ok","processed-tx-id":7,"computations":[{page},{all}]}}"#),
            format!(r#"{{"op":"refresh-ok","computations":[{page},{all}],"attrs":[{{"id":"a"}}]}}"#),
            format!(" {{ \"computations\" : [ {page} , {nothing} ,\n {all} ] , \"op\" : \"refresh-ok\" }} "),
        ] {
            let traffic = read(&[&text]);
            assert_eq!(traffic.received, named([("refresh-ok", carried(1, text.len()))]), "{text}");
            assert_eq!(
                traffic.answers,
                named([("boards", carried(1, all.len())), ("notes/16[board]", carried(1, page.len()))]),
                "{text}"
            );
        }
        let none = r#"{"op":"refresh-ok","computations":[],"processed-tx-id":7}"#;
        assert_eq!(read(&[none]).answers, BTreeMap::new());
    }

    /// Several messages in one text are counted each with its own bytes, and
    /// what stands around them with the first: together they are the text.
    #[test]
    fn the_messages_of_a_batch_add_up_to_its_text() {
        let all = r#"{"instaql-query":{"boards":{}},"instaql-result":[]}"#;
        let refresh = format!(r#"{{"op":"refresh-ok","computations":[{all}]}}"#);
        let answer = r#"{"op":"add-query-ok","q":{"notes":{}},"result":[]}"#;
        let ok = r#"{"op":"transact-ok","tx-id":7}"#;
        let text = format!("[{ok}, {refresh} ,{answer}]");
        let traffic = read(&[&text]);
        assert_eq!(
            traffic.received,
            named([
                ("add-query-ok", carried(1, answer.len())),
                ("refresh-ok", carried(1, refresh.len())),
                ("transact-ok", carried(1, text.len() - refresh.len() - answer.len())),
            ])
        );
        assert_eq!(
            traffic.answers,
            named([("boards", carried(1, all.len())), ("notes", carried(1, answer.len()))])
        );
    }
}
