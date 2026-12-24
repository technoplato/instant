//! The attributes this client knows, and by whose word.
//!
//! ```text
//!   the server's      what the last session said, kept on disk: writes are
//!       │             sent by it, and answers read by it
//!       │   the host's own    declared as an app starts: a new version names
//!       │       │             what no session has said yet
//!       ▼       ▼
//!   all of them: the server's, and what the host declares that it lacks.
//!   What is shown is read by these: rows, lists, and the writes that wait.
//! ```
//!
//! What a device holds is so shown whatever the server said last, and
//! whoever is signed in: the attributes are the app's, not the user's.
//!
//! A server may give what it says a name (`attrs-hash`). A client that names
//! what it holds as it connects is not told all of it again, which is the
//! longest thing a server says. So a name stands for exactly what the server
//! said, or there is none.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use instant_core::attrs::{AttrsStore, Ident, InstantDBAttr};
use instant_core::value::Value as CoreValue;

/// The attributes of a catalog, by id. What is one object is one catalog.
pub(super) type Attributes = Arc<HashMap<String, InstantDBAttr>>;

pub(super) struct Catalogs {
    server: Option<AttrsStore>,
    /// The server's name for exactly those.
    name: Option<String>,
    declared: Option<AttrsStore>,
    all: AttrsStore,
}

impl Default for Catalogs {
    fn default() -> Self {
        Catalogs { server: None, name: None, declared: None, all: AttrsStore::new(HashMap::new(), None) }
    }
}

impl Catalogs {
    /// The server's. `None` until a session has said it, on this device.
    pub(super) fn server(&self) -> Option<&AttrsStore> {
        self.server.as_ref()
    }

    /// What the server calls [`Self::server`], to be named to it.
    pub(super) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// What the app has, as far as anyone said: the server, or the host
    /// while no session has. `None` while nobody has.
    pub(super) fn stated(&self) -> Option<&AttrsStore> {
        self.server.as_ref().or(self.declared.as_ref())
    }

    /// Every attribute known: none while nobody said any, and a write that
    /// is read by those does nothing.
    pub(super) fn all(&self) -> &AttrsStore {
        &self.all
    }

    /// [`Self::all`], for a reader that makes its lookup tables. It changes
    /// no attribute.
    pub(super) fn all_mut(&mut self) -> &mut AttrsStore {
        &mut self.all
    }

    /// The server says its attributes, and its name for them. The ones it
    /// said before stay the same object, so that nothing read by them is read
    /// again. Returns whether they are others.
    pub(super) fn server_says(&mut self, attrs: AttrsStore, name: Option<String>) -> bool {
        self.name = name;
        if self.server.as_ref().is_some_and(|held| held.attrs == attrs.attrs) {
            return false;
        }
        self.server = Some(attrs);
        self.put_together();
        true
    }

    pub(super) fn host_declares(&mut self, attrs: AttrsStore) {
        self.declared = Some(attrs);
        self.put_together();
    }

    /// The attributes these steps make are the server's from here on.
    /// Returns whether it lacked one.
    pub(super) fn learn(&mut self, steps: &[Vec<CoreValue>]) -> bool {
        let Some(server) = &mut self.server else { return false };
        let before = server.attrs.clone();
        super::absorb_add_attr_steps(server, steps);
        let learned = !Arc::ptr_eq(&before, &server.attrs);
        if learned {
            self.name = None;
            self.put_together();
        }
        learned
    }

    fn put_together(&mut self) {
        self.all = match (&self.server, &self.declared) {
            (Some(server), Some(declared)) => with_what_it_lacks(server, declared),
            (Some(one), None) | (None, Some(one)) => one.clone(),
            (None, None) => return,
        };
    }
}

/// `server`, and every attribute of `declared` it has none of the name of. A
/// link has two names, and the server may have it the other way about.
fn with_what_it_lacks(server: &AttrsStore, declared: &AttrsStore) -> AttrsStore {
    let has = |(_, ns, label): &Ident| server.fwd_ident(ns, label).or(server.rev_ident(ns, label)).is_some();
    let lacks = |attr: &&InstantDBAttr| {
        server.get_attr(&attr.id).is_none()
            && !has(&attr.forward_identity)
            && !attr.reverse_identity.as_ref().is_some_and(has)
    };
    let mut lacking = declared.attrs.values().filter(lacks).peekable();
    let mut all = server.clone();
    if lacking.peek().is_some() {
        Arc::make_mut(&mut all.attrs).extend(lacking.map(|attr| (attr.id.clone(), attr.clone())));
        all.reset_indexes();
    }
    all
}

/// What was last worked out by a catalog, kept for as long as it is asked
/// for by the same one.
pub(super) struct ReadBy<T>(Mutex<Option<(Attributes, T)>>);

impl<T> Default for ReadBy<T> {
    fn default() -> Self {
        ReadBy(Mutex::new(None))
    }
}

impl<T: Clone> ReadBy<T> {
    pub(super) fn get(&self, attrs: &AttrsStore, work_out: impl FnOnce() -> T) -> T {
        let mut kept = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match &*kept {
            Some((by, held)) if Arc::ptr_eq(by, &attrs.attrs) => held.clone(),
            _ => {
                let now = work_out();
                *kept = Some((attrs.attrs.clone(), now.clone()));
                now
            }
        }
    }

    /// What it was the last time anyone asked.
    pub(super) fn last(&self) -> Option<T> {
        let kept = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        kept.as_ref().map(|(_, held)| held.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attr(id: &str, forward: [&str; 2], reverse: Option<[&str; 2]>) -> InstantDBAttr {
        let name = |[ns, label]: [&str; 2]| serde_json::json!([format!("{id} {ns}"), ns, label]);
        let mut attr = serde_json::json!({
            "id": id, "value-type": if reverse.is_some() { "ref" } else { "blob" }, "cardinality": "one",
            "forward-identity": name(forward),
        });
        if let Some(reverse) = reverse {
            attr["reverse-identity"] = name(reverse);
        }
        serde_json::from_value(attr).expect("an attribute")
    }

    fn catalog(attrs: impl IntoIterator<Item = InstantDBAttr>) -> AttrsStore {
        AttrsStore::new(attrs.into_iter().map(|attr| (attr.id.clone(), attr)).collect(), None)
    }

    fn ids<'a>(attrs: impl Into<Option<&'a AttrsStore>>) -> Vec<String> {
        let mut ids: Vec<String> = attrs.into().map_or_else(Vec::new, |attrs| attrs.attrs.keys().cloned().collect());
        ids.sort();
        ids
    }

    /// The server's word stands wherever it has one, under either name of a
    /// link, and what it has not said is there beside it.
    #[test]
    fn what_the_server_lacks_is_there_beside_what_it_said() {
        let declared = || {
            catalog([
                attr("pages/title", ["pages", "title"], None),
                attr("pages/color", ["pages", "color"], None),
                attr("pages/notebook", ["pages", "notebook"], Some(["notebooks", "pages"])),
                attr("pages/author", ["pages", "author"], Some(["people", "pages"])),
            ])
        };
        let mut catalogs = Catalogs::default();
        assert!(catalogs.stated().is_none() && ids(catalogs.all()).is_empty());
        catalogs.host_declares(declared());
        assert_eq!(ids(catalogs.all()), ["pages/author", "pages/color", "pages/notebook", "pages/title"]);
        assert!(catalogs.server().is_none());
        assert_eq!(ids(catalogs.stated()), ids(catalogs.all()));

        let said = || {
            catalog([
                attr("a", ["pages", "title"], None),
                attr("b", ["notebooks", "pages"], Some(["pages", "notebook"])),
                attr("c", ["pages", "old"], None),
            ])
        };
        assert!(catalogs.server_says(said(), None));
        assert_eq!(ids(catalogs.all()), ["a", "b", "c", "pages/author", "pages/color"]);
        assert_eq!((ids(catalogs.server()), ids(catalogs.stated())), (ids(&said()), ids(&said())));

        let before = catalogs.all().attrs.clone();
        assert!(!catalogs.server_says(said(), None), "the same said again");
        assert!(Arc::ptr_eq(&before, &catalogs.all().attrs), "changes nothing");
    }

    /// With nothing of the host's to add, there is one catalog and no copy.
    #[test]
    fn a_host_that_declares_what_the_server_has_adds_nothing() {
        let mut catalogs = Catalogs::default();
        catalogs.server_says(catalog([attr("a", ["pages", "title"], None)]), Some("one".to_string()));
        catalogs.host_declares(catalog([attr("pages/title", ["pages", "title"], None)]));
        assert!(Arc::ptr_eq(&catalogs.all().attrs, &catalogs.server().expect("the server's").attrs));

        let step = |id: &str, label: &str| {
            let made = serde_json::to_value(attr(id, ["pages", label], None)).expect("json");
            vec![CoreValue::from("add-attr"), super::super::json_to_core_value(made)]
        };
        assert!(!catalogs.learn(&[step("again", "title")]), "it has one of that name");
        assert_eq!(catalogs.name(), Some("one"));
        assert!(catalogs.learn(&[step("d", "size")]));
        assert_eq!(catalogs.name(), None, "no server gave those a name");
        assert_eq!(ids(catalogs.server()), ["a", "d"]);
        assert_eq!(ids(catalogs.all()), ["a", "d"]);
    }
}
