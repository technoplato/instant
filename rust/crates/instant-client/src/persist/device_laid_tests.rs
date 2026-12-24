//! The rows unanswered writes touch are kept from one read to the next
//!: a read after one more write lays that write alone, and reads
//! what laying every write again would.
//!
//! The cost is counted, not timed: how many times an entity's triples were
//! replaced in the store the writes are laid in (`instant_core::probe`), which
//! is the same number on any machine under any load.

use std::collections::HashSet;

use serde_json::json;

use super::*;
use crate::persist::Store;

const REC: &str = "11111111-1111-4111-8111-111111111111";

fn line(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn fact(attr: &str, value: serde_json::Value) -> Fact {
    Fact { attr: Arc::from(attr), value: SVal::from_value(&Value::from_json(&value)), time: 7 }
}

/// A recording holds one link for each of its lines, as a notes app's does.
fn catalog() -> AttrsStore {
    let attrs: Vec<instant_core::attrs::InstantDBAttr> = serde_json::from_value(json!([
        {"id": "a-rec-id", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f1", "recordings", "id"]},
        {"id": "a-rec-title", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f2", "recordings", "title"]},
        {"id": "a-rec-count", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f3", "recordings", "count"]},
        {"id": "a-rec-meta", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f4", "recordings", "meta"]},
        {"id": "a-rec-lines", "value-type": "ref", "cardinality": "many",
         "forward-identity": ["f5", "recordings", "lines"],
         "reverse-identity": ["r5", "segments", "recording"]},
        {"id": "a-seg-id", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f6", "segments", "id"]},
        {"id": "a-seg-text", "value-type": "blob", "cardinality": "one",
         "forward-identity": ["f7", "segments", "text"]},
        {"id": "a-seg-tags", "value-type": "blob", "cardinality": "many",
         "forward-identity": ["f8", "segments", "tags"]},
    ]))
    .unwrap();
    AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None)
}

fn step(parts: serde_json::Value) -> Vec<Value> {
    parts.as_array().expect("a step is a list").iter().map(Value::from_json).collect()
}

fn write(steps: Vec<serde_json::Value>) -> Arc<Laying> {
    Arc::new(Laying::of(steps.into_iter().map(step).collect()))
}

/// The recording with `links` lines, and each line.
fn seeded(links: usize) -> Store {
    let mut store = Store::open_in_memory().expect("open");
    let mut recording = vec![
        fact("recordings/id", json!(REC)),
        fact("recordings/title", json!("a talk")),
        fact("recordings/count", json!(0)),
        fact("recordings/meta", json!({"lang": "en"})),
        // An attribute the catalog does not have: carried beside the store.
        fact("recordings/legacy", json!("kept as it is")),
    ];
    let mut entities = Vec::new();
    for n in 0..links {
        recording.push(fact("recordings/lines", json!(line(n))));
        if n < 8 {
            entities.push((
                eid(&line(n)),
                vec![fact("segments/id", json!(line(n))), fact("segments/text", json!(format!("line {n}")))],
            ));
        }
    }
    entities.push((eid(REC), recording));
    store.write(|tx| tx.device_import(entities)).expect("import");
    store
}

/// What a read by ids asks of the waiting writes, as the reactor says it.
fn picked_for(waiting: &[Arc<Laying>], wanted: &HashSet<&str>) -> Vec<bool> {
    waiting
        .iter()
        .map(|write| {
            write.steps.iter().any(|step| match step.get(1) {
                Some(Value::String(id)) => {
                    wanted.contains(id.as_str()) || step.first().and_then(Value::as_str) == Some("delete-entity")
                }
                Some(_) => true,
                None => false,
            })
        })
        .collect()
}

type Held = Vec<(String, serde_json::Value)>;

fn held(facts: &[Fact]) -> Held {
    facts.iter().map(|fact| (fact.attr.to_string(), fact.value.to_json())).collect()
}

fn text(id: &Eid) -> String {
    id.to_text().unwrap_or_default()
}

/// Every entity an `Over` holds a state for, in its order, times left out:
/// a triple a waiting write adds is given a new time each time it is laid.
fn states(over: &Over) -> Vec<(String, Option<Held>)> {
    over.states.iter().map(|(id, state)| (text(id), state.as_deref().map(held))).collect()
}

fn rows(rows: &Rows) -> (Vec<(String, Held)>, Vec<String>) {
    (
        rows.entities.iter().map(|(id, facts)| (text(id), held(facts))).collect(),
        rows.gone.iter().map(text).collect(),
    )
}

#[test]
fn a_read_after_one_more_write_lays_that_write_alone() {
    const LINKS: usize = 600;
    const WRITES: usize = 60;
    let mut store = seeded(LINKS);
    let catalog = catalog();
    let mut waiting: Vec<Arc<Laying>> = Vec::new();
    let mut sets: Vec<u64> = Vec::new();
    let mut compares: Vec<u64> = Vec::new();
    for n in 1..=WRITES {
        // One number of the recording changes, and nothing is sent.
        waiting.push(write(vec![json!(["add-triple", REC, "a-rec-count", n])]));
        let picked = vec![true; waiting.len()];
        let mut attrs = catalog.clone();
        instant_core::probe::reset();
        let read = store
            .read(|tx| {
                let over = tx.lay_over_kept(&mut attrs, &waiting, &picked, &[eid(REC)])?;
                tx.device_entities(&[eid(REC)], &over)
            })
            .unwrap();
        sets.push(instant_core::probe::row_sets());
        compares.push(instant_core::probe::link_compares());
        let facts = &read.entities[0].1;
        let count: Vec<_> = facts.iter().filter(|f| &*f.attr == "recordings/count").map(|f| f.value.to_json()).collect();
        assert_eq!(count, [json!(n)], "the newest write is the one read");
        assert_eq!(facts.iter().filter(|f| &*f.attr == "recordings/lines").count(), LINKS);
    }
    let batch = |of: &[u64], at: usize| -> u64 { of[at * 20..(at + 1) * 20].iter().sum() };
    eprintln!(
        "COST unsent: three batches of 20 changes to a row of {LINKS} links replaced a row {} / {} / {} times \
         and compared {} / {} / {} links",
        batch(&sets, 0),
        batch(&sets, 1),
        batch(&sets, 2),
        batch(&compares, 0),
        batch(&compares, 1),
        batch(&compares, 2),
    );
    assert!(
        batch(&sets, 2) <= batch(&sets, 0),
        "the third batch of unsent writes replaced the row {} times, the first {}: \
         each read lays every waiting write again",
        batch(&sets, 2),
        batch(&sets, 0),
    );
    assert!(
        batch(&compares, 2) <= batch(&compares, 0),
        "the third batch compared {} links, the first {}",
        batch(&compares, 2),
        batch(&compares, 0),
    );
}

#[test]
fn what_the_device_takes_is_read_under_the_writes_that_still_wait() {
    let mut store = seeded(3);
    let catalog = catalog();
    let waiting = vec![write(vec![json!(["add-triple", REC, "a-rec-count", 5])])];
    let read = |store: &mut Store, waiting: &[Arc<Laying>]| -> Held {
        let mut attrs = catalog.clone();
        let picked = vec![true; waiting.len()];
        let read = store
            .read(|tx| {
                let over = tx.lay_over_kept(&mut attrs, waiting, &picked, &[eid(REC)])?;
                tx.device_entities(&[eid(REC)], &over)
            })
            .unwrap();
        held(&read.entities[0].1).into_iter().filter(|(attr, _)| attr != "recordings/lines").collect()
    };
    let before = read(&mut store, &waiting);
    assert!(before.contains(&("recordings/count".into(), json!(5))));
    assert!(before.contains(&("recordings/title".into(), json!("a talk"))));

    // The server took a write of another device: the row under the waiting
    // write is another now.
    let mut attrs = catalog.clone();
    let theirs = vec![vec![step(json!(["add-triple", REC, "a-rec-title", "renamed"]))]];
    store.write(|tx| tx.device_apply(&mut attrs, &theirs)).unwrap();
    let after = read(&mut store, &waiting);
    assert!(after.contains(&("recordings/title".into(), json!("renamed"))), "the row as the device holds it now");
    assert!(after.contains(&("recordings/count".into(), json!(5))), "and the waiting write over it");
    assert!(after.contains(&("recordings/legacy".into(), json!("kept as it is"))));

    // The waiting write is refused and leaves the line: the row reads as held.
    let none = read(&mut store, &[]);
    assert!(none.contains(&("recordings/count".into(), json!(0))));
}

/// A generator that gives the same numbers every run.
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// The entities the writes of the test below name: the recording, its first
/// lines, and two the device holds nothing of.
fn some_id(dice: &mut Dice) -> String {
    match dice.below(10) {
        0..=3 => REC.to_string(),
        4..=7 => line(dice.below(8)),
        _ => line(900 + dice.below(2)),
    }
}

fn plain_step(dice: &mut Dice) -> serde_json::Value {
    let id = some_id(dice);
    let n = dice.below(4);
    match dice.below(9) {
        0 => json!(["add-triple", id, "a-rec-title", format!("title {n}")]),
        1 => json!(["add-triple", id, "a-rec-count", n]),
        2 => json!(["add-triple", id, "a-rec-lines", line(dice.below(12))]),
        3 => json!(["retract-triple", id, "a-rec-lines", line(dice.below(12))]),
        4 => json!(["deep-merge-triple", id, "a-rec-meta", {"n": n}]),
        5 => json!(["add-triple", id, "a-seg-text", format!("text {n}")]),
        6 => json!(["add-triple", id, "a-seg-tags", format!("tag {n}")]),
        7 => json!(["retract-triple", id, "a-seg-tags", format!("tag {n}")]),
        _ => json!(["retract-triple", id, "a-rec-title", format!("title {n}")]),
    }
}

/// A step that reads more than the entity it names, or changes another.
fn other_step(dice: &mut Dice) -> serde_json::Value {
    let id = some_id(dice);
    match dice.below(4) {
        0 => json!(["delete-entity", id, "recordings"]),
        1 => json!(["delete-entity", id, "segments"]),
        2 => json!(["add-triple", ["a-seg-text", "line 1"], "a-seg-text", "found by its text"]),
        _ => json!(["add-triple", id, "a-rec-title", "only if new", {"mode": "create"}]),
    }
}

#[test]
fn kept_rows_read_as_the_writes_laid_whole() {
    let mut dice = Dice(0x3790_2026_1224);
    let mut store = seeded(10);
    let mut catalog = catalog();
    let mut waiting: Vec<Arc<Laying>> = Vec::new();
    let (mut kept_reads, mut whole_reads) = (0, 0);
    for round in 0..600 {
        // A long line is taken from or refused from: with it short, a write
        // that deletes or looks up does not wait in it for the whole walk,
        // and both ways of laying are walked.
        let roll = if waiting.len() > 6 { 60 + dice.below(20) } else { dice.below(100) };
        match roll {
            // A write of entities named by their ids enters the line.
            0..=47 => {
                let steps = (0..1 + dice.below(3)).map(|_| plain_step(&mut dice)).collect();
                waiting.push(write(steps));
            }
            // One that deletes, finds its entity by a value, or has a mode.
            48..=51 => {
                let mut steps = vec![plain_step(&mut dice)];
                steps.insert(dice.below(2), other_step(&mut dice));
                waiting.push(write(steps));
            }
            // The server took the oldest: the device's rows change under the rest.
            52..=71 => {
                if !waiting.is_empty() {
                    let taken = waiting.remove(0);
                    let mut attrs = catalog.clone();
                    store.write(|tx| tx.device_apply(&mut attrs, &[taken.steps.clone()])).unwrap();
                }
            }
            // The server refused one, anywhere in the line.
            72..=79 => {
                if !waiting.is_empty() {
                    let at = dice.below(waiting.len());
                    waiting.remove(at);
                }
            }
            // The server took a write of another device.
            80..=85 => {
                let theirs = vec![vec![step(plain_step(&mut dice))]];
                let mut attrs = catalog.clone();
                store.write(|tx| tx.device_apply(&mut attrs, &theirs)).unwrap();
            }
            // The catalog came again: the same attributes, another catalog.
            86..=89 => catalog = self::catalog(),
            // Nothing: the same writes are read again.
            _ => {}
        }
        if waiting.iter().all(|write| write.is_plain()) {
            kept_reads += 1;
        } else {
            whole_reads += 1;
        }
        let steps: Vec<Vec<Vec<Value>>> = waiting.iter().map(|write| write.steps.clone()).collect();

        // A page reads under every waiting write.
        if dice.below(3) > 0 {
            let all = vec![true; waiting.len()];
            let mut attrs = catalog.clone();
            let kept = store.read(|tx| Ok(states(&*tx.lay_over_kept(&mut attrs, &waiting, &all, &[])?))).unwrap();
            let mut attrs = catalog.clone();
            let whole = store
                .read(|tx| {
                    if steps.is_empty() {
                        return Ok(Vec::new());
                    }
                    Ok(states(&tx.lay_over(&mut attrs, &steps, &[])?))
                })
                .unwrap();
            assert_eq!(kept, whole, "round {round}: every entity the {} waiting writes touch", waiting.len());
        }

        // A read by ids reads under the writes that name one of them.
        if dice.below(3) > 0 {
            let wanted: Vec<String> = (0..1 + dice.below(3)).map(|_| some_id(&mut dice)).collect();
            let ids: Vec<Eid> = wanted.iter().map(|id| eid(id)).collect();
            let picked = picked_for(&waiting, &wanted.iter().map(String::as_str).collect());
            let mut attrs = catalog.clone();
            let kept = store
                .read(|tx| {
                    let over = tx.lay_over_kept(&mut attrs, &waiting, &picked, &ids)?;
                    Ok(rows(&tx.device_entities(&ids, &over)?))
                })
                .unwrap();
            let asked: Vec<Vec<Vec<Value>>> =
                steps.iter().zip(&picked).filter(|(_, picked)| **picked).map(|(steps, _)| steps.clone()).collect();
            let mut attrs = catalog.clone();
            let whole = store
                .read(|tx| {
                    let over = match asked.is_empty() {
                        true => Over::nothing(),
                        false => tx.lay_over(&mut attrs, &asked, &ids)?,
                    };
                    Ok(rows(&tx.device_entities(&ids, &over)?))
                })
                .unwrap();
            assert_eq!(kept, whole, "round {round}: {wanted:?} under {} waiting writes", waiting.len());
        }
    }
    // Both ways of laying were walked, or the test proves less than it says.
    eprintln!("WALK unsent: {kept_reads} rounds with every waiting write kept, {whole_reads} laid whole");
    assert!(kept_reads > 100 && whole_reads > 50, "{kept_reads} rounds kept, {whole_reads} laid whole");
}
