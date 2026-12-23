//! What the client says of its own work, handed to the host as it is said.
//!
//! The client's crates say what they do through `tracing`. In a host's
//! process nobody listens to that, so that a store that could not keep
//! something, or an answer nobody could read, was said to no one.
//!
//! ```text
//!   tracing::warn!(…) on   a thread of the client's runtime  ┐
//!                          the store's thread                ├▶ FfiSignals::said(line)
//!                          the host's own, inside a call     ┘
//! ```
//!
//! A line is handed over where it is said, and nothing waits: one said while
//! the store opens, or as it closes, is as sure to come as any other. Two
//! clients in one process each hear their own.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::OnceLock;
use tracing::dispatcher::DefaultGuard;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::NoSubscriber;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber};

/// How much a line of the client's log matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiLogLevel {
    /// What the client does as it should.
    Info,
    /// The same, for what whoever reads the log looks for.
    Notice,
    /// Something is not as it should be, and the client goes on from it.
    Warning,
    /// Something was not done.
    Error,
}

/// One line of the client's log.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FfiLogLine {
    pub level: FfiLogLevel,
    /// The line's own name, which stays when its words change:
    /// `outbox.mutation.retired`. Not every line has one.
    pub event: Option<String>,
    pub message: String,
    /// What it says besides, by name.
    pub fields: HashMap<String, String>,
    /// Where it was said.
    pub file: Option<String>,
    pub line: Option<u32>,
}

/// Hands each line of the client's to `told`, on the thread that said it.
pub(crate) fn listening(told: impl Fn(FfiLogLine) + Send + Sync + 'static) -> Dispatch {
    // `tracing` remembers of each line whether anybody listens to it. Where a
    // process has one listener alone, it asks the thread that says the line
    // first and no other: were that one of the host's, which hears nobody, the
    // line would be silent from then on. Where it has two it asks them all.
    // This one hears nothing, and stays.
    static ANOTHER: OnceLock<Dispatch> = OnceLock::new();
    ANOTHER.get_or_init(|| Dispatch::new(NoSubscriber::default()));
    Dispatch::new(HostLog(told))
}

thread_local! {
    static HEARD_BY: RefCell<Option<DefaultGuard>> = const { RefCell::new(None) };
}

/// From now on, and for as long as this thread runs, `log` hears it.
pub(crate) fn hear_this_thread(log: &Dispatch) {
    let heard = tracing::dispatcher::set_default(log);
    HEARD_BY.with(|by| *by.borrow_mut() = Some(heard));
}

struct HostLog<T>(T);

impl<T: Fn(FfiLogLine) + Send + Sync + 'static> Subscriber for HostLog<T> {
    fn enabled(&self, line: &Metadata<'_>) -> bool {
        line.is_event() && *line.level() <= Level::INFO && line.target().starts_with("instant_")
    }

    fn event(&self, said: &Event<'_>) {
        let mut words = Words::default();
        said.record(&mut words);
        let line = said.metadata();
        // One nobody named is called by where it stands.
        let event = Some(line.name()).filter(|name| !name.starts_with("event "));
        self.0(FfiLogLine {
            level: match *line.level() {
                Level::ERROR => FfiLogLevel::Error,
                Level::WARN => FfiLogLevel::Warning,
                _ if words.is_notice => FfiLogLevel::Notice,
                _ => FfiLogLevel::Info,
            },
            event: event.map(str::to_owned),
            message: words.message,
            fields: words.fields,
            file: line.file().map(str::to_owned),
            line: line.line(),
        });
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::INFO)
    }

    // The client says lines, and measures no spans.
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// What a line says.
#[derive(Default)]
struct Words {
    message: String,
    /// `notice = true`: `tracing` has no level between information and a
    /// warning.
    is_notice: bool,
    fields: HashMap<String, String>,
}

impl Words {
    fn add(&mut self, field: &Field, value: String) {
        match field.name() {
            "message" => self.message = value,
            name => {
                self.fields.insert(name.to_owned(), value);
            }
        }
    }
}

impl Visit for Words {
    fn record_bool(&mut self, field: &Field, value: bool) {
        match field.name() {
            "notice" => self.is_notice = value,
            _ => self.add(field, value.to_string()),
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.add(field, value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.add(field, format!("{value:?}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn a_line_comes_whole_and_only_the_clients_do() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let log = listening({
            let lines = lines.clone();
            move |line| lines.lock().unwrap().push(line)
        });
        tracing::dispatcher::with_default(&log, || {
            let nobody: Option<&str> = None;
            tracing::error!(name: "store.work-failed", work = "keep a write", error = %"disk full", by = nobody, "not kept");
            tracing::warn!(writes = 3, "after {} tries", 2);
            tracing::info!(name: "outbox.mutation.retired", notice = true, slots = 4_i64, "let go of");
            tracing::info!("as it should");
            tracing::debug!("of no use to a host");
            tracing::error!(target: "another_crate", "not the client's");
        });
        let lines = lines.lock().unwrap();
        let said: Vec<_> = lines
            .iter()
            .map(|line| {
                let mut fields: Vec<String> = line.fields.iter().map(|(name, value)| format!("{name}={value}")).collect();
                fields.sort();
                (line.level, line.event.as_deref(), line.message.as_str(), fields.join(" "))
            })
            .collect();
        assert_eq!(
            said,
            [
                (FfiLogLevel::Error, Some("store.work-failed"), "not kept", "error=disk full work=keep a write".to_owned()),
                (FfiLogLevel::Warning, None, "after 2 tries", "writes=3".to_owned()),
                (FfiLogLevel::Notice, Some("outbox.mutation.retired"), "let go of", "slots=4".to_owned()),
                (FfiLogLevel::Info, None, "as it should", String::new()),
            ]
        );
        assert!(lines.iter().all(|line| line.file.as_deref().is_some_and(|file| file.ends_with("log.rs")) && line.line.is_some()));
    }

    /// A thread of the host's hears nobody. What is said there is lost, and
    /// that alone: wherever the line is said after, it is heard.
    #[test]
    fn a_line_said_first_where_nobody_listens_is_heard_after() {
        fn say() {
            tracing::warn!("said twice");
        }
        let lines = Arc::new(Mutex::new(Vec::new()));
        let log = listening({
            let lines = lines.clone();
            move |line| lines.lock().unwrap().push(line)
        });
        std::thread::spawn(say).join().expect("it was said");
        tracing::dispatcher::with_default(&log, say);
        assert_eq!(lines.lock().unwrap().len(), 1);
    }
}
