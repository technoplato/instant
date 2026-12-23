//! What the client says through `tracing`, for a test to read.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, OnceLock};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// One line, as it was said.
#[derive(Debug, Clone)]
pub struct Line {
    pub level: Level,
    /// The line's own name. One that has none says where it stands.
    pub name: &'static str,
    /// What it says, its `message` among it.
    pub fields: BTreeMap<&'static str, String>,
    /// The thread that said it.
    pub thread: Option<String>,
}

impl Visit for Line {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields.insert(field.name(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.fields.insert(field.name(), format!("{value:?}"));
    }
}

/// Every line said where it listens. A clone holds the same lines.
#[derive(Debug, Clone, Default)]
pub struct Said(Arc<Mutex<Vec<Line>>>);

impl Said {
    /// Hears every thread of this program from now on. One for all its
    /// tests, which run side by side: each asks for what is said of its own
    /// writes.
    pub fn by_anyone() -> Said {
        static HEARD: OnceLock<Said> = OnceLock::new();
        let heard = HEARD.get_or_init(|| {
            let said = Said::default();
            tracing::subscriber::set_global_default(said.clone()).expect("nobody listens yet");
            said
        });
        heard.clone()
    }

    /// Hears what this thread says while it does `work`.
    ///
    /// The program has another listener besides. Where a program has one
    /// alone, `tracing` asks the thread that says a line first whether anybody
    /// listens, and remembers the answer: a line another test said to nobody
    /// would be heard by nobody after.
    pub fn hears<T>(&self, work: impl FnOnce() -> T) -> T {
        Said::by_anyone();
        tracing::subscriber::with_default(self.clone(), work)
    }

    pub fn lines(&self) -> Vec<Line> {
        self.0.lock().unwrap().clone()
    }

    /// The lines of this name, in the order they were said.
    pub fn named(&self, name: &str) -> Vec<Line> {
        self.lines().into_iter().filter(|line| line.name == name).collect()
    }

    /// Those of them that are about this write.
    pub fn of(&self, name: &str, write: &str) -> Vec<Line> {
        let is_about = |line: &Line| line.fields.values().any(|value| value.contains(write));
        self.named(name).into_iter().filter(is_about).collect()
    }
}

impl Subscriber for Said {
    fn enabled(&self, line: &Metadata<'_>) -> bool {
        line.is_event() && *line.level() <= Level::INFO
    }

    fn event(&self, said: &Event<'_>) {
        let mut line = Line {
            level: *said.metadata().level(),
            name: said.metadata().name(),
            fields: BTreeMap::new(),
            thread: std::thread::current().name().map(str::to_owned),
        };
        said.record(&mut line);
        self.0.lock().unwrap().push(line);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}
