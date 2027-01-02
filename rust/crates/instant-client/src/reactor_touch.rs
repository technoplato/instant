//! Which queries a write can change (#3468).
//!
//! ```text
//!   write ──steps──▶ Touched {namespaces}      query ──keys, links, where──▶ Reads {namespaces}
//!                          └──────────── meet? ──────────────┘
//!                                yes: the write goes on that query's store, and the query is computed again
//!                                no:  the query is left alone; its answer is the same with or without the write
//! ```
//!
//! Every pending write used to go on the store of every subscribed query, and
//! each write that came or went sent every query back through its rebase and
//! its answer. With 95 queries open on the phone, one transcript line woke 95
//! of them. A write can only change the answer of a query that reads a
//! namespace the write touches, so a query is given, and woken by, only the
//! writes that can change it.
//!
//! When in doubt the answer is "it can": a step this cannot place (an
//! attribute it does not know, a change of the catalog, a delete that does not
//! say of what) touches everything, and a query whose shape it cannot read reads
//! everything.

use super::PendingMutation;
use instant_core::attrs::AttrsStore;
use instant_core::value::Value as CoreValue;
use serde_json::Value;
use std::collections::HashSet;

/// The namespaces some writes touch.
#[derive(Debug, Default, Clone)]
pub(super) struct Touched {
    /// A step that could not be placed: every query may change.
    all: bool,
    namespaces: HashSet<String>,
}

impl Touched {
    /// What `writes` touch, read by `attrs`.
    pub(super) fn by<'a>(
        attrs: &AttrsStore,
        writes: impl IntoIterator<Item = &'a PendingMutation>,
    ) -> Touched {
        let mut touched = Touched::default();
        for write in writes {
            touched.extend(&write.touches(attrs));
            if touched.all {
                break;
            }
        }
        touched
    }

    /// What one write's steps touch.
    pub(super) fn of_steps(attrs: &AttrsStore, steps: &[Vec<CoreValue>]) -> Touched {
        let mut touched = Touched::default();
        for step in steps {
            touched.add_step(attrs, step);
            if touched.all {
                break;
            }
        }
        touched
    }

    /// Add what `other` touches.
    pub(super) fn extend(&mut self, other: &Touched) {
        self.all |= other.all;
        if !self.all {
            self.namespaces.extend(other.namespaces.iter().cloned());
        }
    }

    fn add_step(&mut self, attrs: &AttrsStore, step: &[CoreValue]) {
        match step.first().and_then(CoreValue::as_str) {
            Some("add-triple" | "deep-merge-triple" | "retract-triple") => {
                match step
                    .get(2)
                    .and_then(CoreValue::as_str)
                    .and_then(|id| attrs.get_attr(id))
                {
                    Some(attr) => {
                        // A link changes the rows at both of its ends.
                        self.namespaces.insert(attr.fwd_etype().to_owned());
                        if let Some(rev) = attr.rev_etype() {
                            self.namespaces.insert(rev.to_owned());
                        }
                    }
                    None => self.all = true,
                }
            }
            Some("delete-entity") => match step.get(2).and_then(CoreValue::as_str) {
                Some(namespace) => self.add_delete(attrs, namespace),
                // Of what it is a row, and so what goes with it, is not said.
                None => self.all = true,
            },
            // A catalog change can change any query's plan.
            Some("add-attr" | "delete-attr" | "update-attr") => self.all = true,
            // A step the store does not apply (rule params…) changes no answer.
            _ => {}
        }
    }

    /// A row of `namespace` goes: it, the links at either end of it, and the
    /// rows that the catalog says go with it, each in the same way.
    fn add_delete(&mut self, attrs: &AttrsStore, namespace: &str) {
        let cascades = |rule: &Option<String>| rule.as_deref() == Some("cascade");
        let mut going: Vec<&str> = vec![namespace];
        // What a row owns goes with it whatever it is deleted as, and one id
        // can be a row of several namespaces.
        going.extend(attrs.attrs.values().filter(|attr| cascades(&attr.on_delete_reverse)).filter_map(|attr| attr.rev_etype()));
        let mut gone: HashSet<&str> = HashSet::new();
        while let Some(namespace) = going.pop() {
            if !gone.insert(namespace) {
                continue;
            }
            self.namespaces.insert(namespace.to_owned());
            for attr in attrs.attrs.values() {
                let (holder, held) = (attr.fwd_etype(), attr.rev_etype());
                if holder == namespace {
                    self.namespaces.extend(held.map(str::to_owned));
                }
                if held == Some(namespace) {
                    self.namespaces.insert(holder.to_owned());
                    if cascades(&attr.on_delete) {
                        going.push(holder);
                    }
                }
            }
        }
    }

    /// Whether these writes can change the answer of a query that reads `reads`.
    pub(super) fn meets(&self, reads: &Reads) -> bool {
        if self.all || reads.all {
            return true;
        }
        reads
            .namespaces
            .iter()
            .any(|ns| self.namespaces.contains(ns))
    }

    /// Whether these writes can change the answer of a query that reads
    /// `reads`: not when they touch nothing.
    pub(super) fn may_change(&self, reads: &Reads) -> bool {
        self.all || (!self.namespaces.is_empty() && self.meets(reads))
    }
}

/// The namespaces a query's answer is read from: its top-level keys, the
/// namespaces its links reach, and those its `where` paths pass through.
#[derive(Debug, Default)]
pub(super) struct Reads {
    all: bool,
    namespaces: HashSet<String>,
}

impl Reads {
    pub(super) fn of(query: &Value, attrs: &AttrsStore) -> Reads {
        let Some(q) = query.as_object() else {
            return Reads {
                all: true,
                namespaces: HashSet::new(),
            };
        };
        let mut reads = Reads::default();
        for (ns, form) in q {
            if ns == "$$ruleParams" {
                continue;
            }
            reads.namespaces.insert(ns.clone());
            reads.form(ns, form, attrs);
        }
        reads
    }

    fn form(&mut self, ns: &str, form: &Value, attrs: &AttrsStore) {
        let Some(form) = form.as_object() else { return };
        for (key, child) in form {
            if key == "$" {
                if let Some(clauses) = child.get("where") {
                    self.clauses(ns, clauses, attrs);
                }
                continue;
            }
            // A link the catalog does not hold has no rows to read.
            if let Some(target) = link_target(attrs, ns, key) {
                self.namespaces.insert(target.clone());
                self.form(&target, child, attrs);
            }
        }
    }

    fn clauses(&mut self, ns: &str, clauses: &Value, attrs: &AttrsStore) {
        let Some(clauses) = clauses.as_object() else {
            return;
        };
        for (key, value) in clauses {
            if key == "or" || key == "and" {
                for alternative in value.as_array().into_iter().flatten() {
                    self.clauses(ns, alternative, attrs);
                }
                continue;
            }
            // `owner.profile.handle`: every link the path passes through.
            let mut at = ns.to_owned();
            for segment in key.split('.') {
                match link_target(attrs, &at, segment) {
                    Some(target) => {
                        self.namespaces.insert(target.clone());
                        at = target;
                    }
                    None => break,
                }
            }
        }
    }
}

/// The namespace a link named `label` on `ns` reaches, either way round.
fn link_target(attrs: &AttrsStore, ns: &str, label: &str) -> Option<String> {
    if let Some(attr) = attrs.fwd_ident(ns, label) {
        return attr.rev_etype().map(str::to_owned);
    }
    attrs
        .rev_ident(ns, label)
        .map(|attr| attr.fwd_etype().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use instant_core::attrs::InstantDBAttr;
    use std::collections::HashMap;

    fn attr(id: &str, ns: &str, label: &str, link_to: Option<(&str, &str)>) -> InstantDBAttr {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "value-type": if link_to.is_some() { "ref" } else { "blob" },
            "cardinality": "one",
            "forward-identity": [format!("f-{id}"), ns, label],
            "reverse-identity": link_to.map(|(rns, rlabel)| serde_json::json!([format!("r-{id}"), rns, rlabel])),
        }))
        .expect("an attribute")
    }

    fn catalog() -> AttrsStore {
        let attrs = [
            attr("seg-text", "transcriptionSegments", "text", None),
            attr(
                "seg-rec",
                "transcriptionSegments",
                "recording",
                Some(("recordings", "segments")),
            ),
            attr("rec-title", "recordings", "title", None),
            attr(
                "rec-owner",
                "recordings",
                "owner",
                Some(("$users", "recordings")),
            ),
            attr("user-email", "$users", "email", None),
            attr("tag-name", "tags", "name", None),
        ];
        AttrsStore::new(
            attrs
                .into_iter()
                .map(|a| (a.id.clone(), a))
                .collect::<HashMap<_, _>>(),
            None,
        )
    }

    fn step(op: &str, attr: &str) -> Vec<CoreValue> {
        vec![
            CoreValue::from(op),
            CoreValue::from("e1"),
            CoreValue::from(attr),
            CoreValue::from("v"),
        ]
    }

    #[test]
    fn a_line_touches_its_namespace_and_both_ends_of_a_link() {
        let attrs = catalog();
        let text = Touched::of_steps(&attrs, &[step("add-triple", "seg-text")]);
        assert!(!text.all);
        assert_eq!(
            text.namespaces,
            HashSet::from(["transcriptionSegments".to_owned()])
        );
        let link = Touched::of_steps(&attrs, &[step("add-triple", "seg-rec")]);
        assert_eq!(
            link.namespaces,
            HashSet::from(["transcriptionSegments".to_owned(), "recordings".to_owned()])
        );
    }

    #[test]
    fn what_cannot_be_placed_touches_everything() {
        let attrs = catalog();
        assert!(Touched::of_steps(&attrs, &[step("add-triple", "no-such-attr")]).all);
        assert!(
            Touched::of_steps(
                &attrs,
                &[vec![
                    CoreValue::from("delete-entity"),
                    CoreValue::from("e1")
                ]]
            )
            .all
        );
        assert!(Touched::of_steps(&attrs, &[vec![CoreValue::from("add-attr")]]).all);
        let none = AttrsStore::new(HashMap::new(), None);
        assert!(Touched::of_steps(&none, &[step("add-triple", "seg-text")]).all);
    }

    /// A delete that says of what: the row's own namespace, both ends of its
    /// links, and the same of what goes with it. No more.
    #[test]
    fn a_delete_touches_what_goes_with_it_and_what_links_there() {
        let delete = |attrs: &AttrsStore, ns: &str| {
            let step = ["delete-entity", "e1", ns].map(CoreValue::from).to_vec();
            let touched = Touched::of_steps(attrs, &[step]);
            assert!(!touched.all);
            let mut namespaces: Vec<String> = touched.namespaces.into_iter().collect();
            namespaces.sort();
            namespaces
        };
        let attrs = catalog();
        assert_eq!(delete(&attrs, "tags"), ["tags"]);
        assert_eq!(delete(&attrs, "$users"), ["$users", "recordings"]);
        assert_eq!(delete(&attrs, "transcriptionSegments"), ["recordings", "transcriptionSegments"]);

        // A recording goes with its owner, and its lines with it.
        let with = |id: &str, rule: fn(&mut InstantDBAttr)| {
            let mut all: HashMap<String, InstantDBAttr> = (*attrs.attrs).clone();
            rule(all.get_mut(id).expect("an attribute"));
            AttrsStore::new(all, None)
        };
        let all = ["$users", "recordings", "transcriptionSegments"];
        let owned = with("rec-owner", |attr| attr.on_delete = Some("cascade".into()));
        assert_eq!(delete(&owned, "$users"), all);
        // The other way round, a line takes its recording along, whatever
        // else has the line's id.
        let owns = with("seg-rec", |attr| attr.on_delete_reverse = Some("cascade".into()));
        assert_eq!(delete(&owns, "transcriptionSegments"), all);
        assert_eq!(delete(&owns, "tags"), ["$users", "recordings", "tags", "transcriptionSegments"]);
    }

    #[test]
    fn a_query_reads_its_keys_its_links_and_its_where_paths() {
        let attrs = catalog();
        let line = Touched::of_steps(&attrs, &[step("add-triple", "seg-text")]);
        let email = Touched::of_steps(&attrs, &[step("add-triple", "user-email")]);

        let tags = serde_json::json!({"tags": {}});
        assert!(
            !line.may_change(&Reads::of(&tags, &attrs)),
            "tags never read a line"
        );

        let lines = serde_json::json!({"transcriptionSegments": {}});
        assert!(line.may_change(&Reads::of(&lines, &attrs)));

        // Recordings with their segments nested: a line changes them.
        let nested = serde_json::json!({"recordings": {"segments": {}}});
        assert!(line.may_change(&Reads::of(&nested, &attrs)));
        assert!(!email.may_change(&Reads::of(&nested, &attrs)));

        // A where path through two links reaches $users.
        let by_owner = serde_json::json!({"transcriptionSegments": {"$": {"where": {"or": [{"recording.owner.email": "x"}]}}}});
        assert!(email.may_change(&Reads::of(&by_owner, &attrs)));

        // A query this cannot read is read whole.
        assert!(line.may_change(&Reads::of(&serde_json::json!("not an object"), &attrs)));
    }
}
