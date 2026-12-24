//! What a failure says: whether the request it answers is worth making
//! again, and what stands between this client and the server.
//!
//! ```text
//!   the server's error ──▶ ServerError ─┬─▶ Failure   of a write, or of a query
//!                                       └─▶ Cause ─┐
//!   a socket's error ─────────────────────▶ Cause ─┴─▶ Interruption, for the host to tell
//! ```
//!
//! A request the server fails in passing is made again over the connection
//! that is open, after a pause that doubles ([`pause`]), for as long as it
//! takes: a server in trouble for a minute costs a write nothing and takes
//! nothing off a screen. One the server refuses is not made again.

use crate::connection::ClientOptions;
use crate::error::ClientError;
use instant_core::utils::dates::coerce_to_date_ms;
use serde_json::Value;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::io::ErrorKind;
use std::time::Duration;

// ---------------------------------------------------------------------------
// What the server's error means for a request
// ---------------------------------------------------------------------------

/// What the server's answer to a request means for the request.
///
/// The first three are final: the same request made again gets the same
/// answer. Only `Transient` is worth making again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Failure {
    /// A permission rule refused it.
    PermissionDenied,
    /// The request itself is not valid: a value of the wrong type, an
    /// attribute the schema lacks, a row that breaks a uniqueness or a check
    /// rule.
    Invalid,
    /// Refused for another reason that trying again will not change.
    Refused,
    /// The server could not do it right now: a rate limit, a timeout, a
    /// failure on its side.
    Transient,
}

impl Failure {
    /// What an error of the server's means for a request that changes
    /// something, by the status and the type it came with. An error over HTTP
    /// ([`ClientError::Http`]) carries both.
    pub fn classify(status: Option<i64>, server_type: Option<&str>) -> Failure {
        ServerError::new(status, server_type.map(String::from), None, None, 0).of_a_write()
    }
}

/// Why the server has no answer to a query, or none newer than the rows it
/// stands beside ([`crate::QueryData::failure`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryFailure {
    /// `Transient` is asked again by the client until the server answers.
    pub means: Failure,
    /// The server's words.
    pub message: String,
    pub status: Option<i64>,
    /// Its `type`: `permission-denied`, `validation-failed`…
    pub server_type: Option<String>,
    /// What it says of the cause.
    pub hint: Option<Value>,
    /// What the server's own records name its answer by.
    pub trace_id: Option<String>,
}

impl QueryFailure {
    /// One in this client's words: the server said no more.
    pub fn new(means: Failure, message: impl Into<String>) -> QueryFailure {
        QueryFailure { means, message: message.into(), status: None, server_type: None, hint: None, trace_id: None }
    }
}

impl From<&ServerError> for QueryFailure {
    fn from(error: &ServerError) -> QueryFailure {
        QueryFailure {
            means: error.of_a_query(),
            message: error.message.clone(),
            status: error.status,
            server_type: error.kind.clone(),
            hint: error.hint.clone(),
            trace_id: error.trace_id.clone(),
        }
    }
}

impl fmt::Display for QueryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// An error the server answered a request with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerError {
    pub(crate) status: Option<i64>,
    /// Its `type`: `permission-denied`, `rate-limited`, ...
    pub(crate) kind: Option<String>,
    pub(crate) message: String,
    /// When the server said to try again, as Unix milliseconds.
    pub(crate) retry_at_ms: Option<i64>,
    /// What it says of the cause, for whoever is told of the error.
    pub(crate) hint: Option<Value>,
    /// What the server's own records name this answer by.
    pub(crate) trace_id: Option<String>,
}

/// Its message, and the type it names in brackets.
impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Some(kind) => write!(f, "{} ({kind})", self.message),
            None => f.write_str(&self.message),
        }
    }
}

impl ServerError {
    /// The error as it arrived at `now_ms`. Its `hint` says when to try
    /// again: `retry-at`, a time, or `retry-after`, seconds from now.
    pub(crate) fn new(
        status: Option<i64>,
        kind: Option<String>,
        message: Option<String>,
        hint: Option<Value>,
        now_ms: i64,
    ) -> ServerError {
        let at = |hint: &Value| coerce_to_date_ms(hint.get("retry-at")?.as_str()?).ok();
        let after = |hint: &Value| {
            let seconds = hint.get("retry-after")?.as_f64().filter(|s| s.is_finite() && *s >= 0.0)?;
            Some(now_ms.saturating_add((seconds * 1_000.0).round() as i64))
        };
        ServerError {
            retry_at_ms: hint.as_ref().and_then(|hint| at(hint).or_else(|| after(hint))),
            message: message.unwrap_or_else(|| {
                format!("the server sent an error without a message (status {status:?}, type {kind:?})")
            }),
            status,
            kind,
            hint,
            trace_id: None,
        }
    }

    /// What it means for a write. An error of no kind this client knows is
    /// final: a write offered for ever would hold up the ones behind it.
    pub(crate) fn of_a_write(&self) -> Failure {
        if let Some(known) = self.by_type() {
            known
        } else if self.is_permission() {
            Failure::PermissionDenied
        } else if matches!(self.status, Some(408 | 425 | 429 | 500..=599))
            || self.type_has(&["timeout", "network", "service-unavailable", "temporarily-unavailable"])
            || says_it_passes(&self.message)
        {
            Failure::Transient
        } else {
            Failure::Refused
        }
    }

    /// What it means for a query. An error of no kind this client knows is
    /// taken to pass: asking again costs a frame now and then, and a query
    /// given up would never show its rows.
    pub(crate) fn of_a_query(&self) -> Failure {
        if let Some(known) = self.by_type() {
            known
        } else if matches!(self.status, Some(408 | 429 | 500..=599)) || self.type_has(&["timeout", "timed-out"]) {
            Failure::Transient
        } else if self.is_permission() {
            Failure::PermissionDenied
        } else if self.type_has(&["validation", "invalid"]) {
            Failure::Invalid
        } else if matches!(self.status, Some(400..=499)) {
            Failure::Refused
        } else {
            Failure::Transient
        }
    }

    /// Whether the server says it is asked too often. Over the socket that
    /// is a type, with status 400; over HTTP a 429, which is also how it
    /// answers a request that took too long.
    pub(crate) fn is_rate_limit(&self) -> bool {
        match self.kind.as_deref() {
            Some("rate-limited") => true,
            Some("timeout") => false,
            _ => self.status == Some(429),
        }
    }

    /// What it says of the connection, when it answers the opening of one.
    pub(crate) fn cause(&self) -> Cause {
        if self.is_rate_limit() {
            Cause::RateLimited
        } else if self.status == Some(401) {
            Cause::SignIn
        } else if matches!(self.status, Some(500..=599))
            || matches!(self.kind.as_deref(), Some("timeout" | "operation-timed-out"))
        {
            Cause::Server
        } else {
            Cause::Other
        }
    }

    /// What the server's own types mean. They decide before the status does:
    /// it sends a rate limit over the socket with status 400.
    fn by_type(&self) -> Option<Failure> {
        Some(match self.kind.as_deref()? {
            "permission-denied" | "permission-evaluation-failed" => Failure::PermissionDenied,
            "rate-limited" | "timeout" | "operation-timed-out" | "app-read-only" => Failure::Transient,
            "validation-failed"
            | "record-not-unique"
            | "record-not-found"
            | "record-expired"
            | "record-foreign-key-invalid"
            | "record-check-violation"
            | "sql-raise"
            | "param-missing"
            | "param-malformed" => Failure::Invalid,
            _ => return None,
        })
    }

    fn is_permission(&self) -> bool {
        match self.status {
            Some(401 | 403) => true,
            Some(500..=599) => false,
            _ => {
                self.type_has(&["permission", "unauthorized", "forbidden"])
                    || self.says(&["permission denied", "not permitted", "unauthorized", "forbidden"])
            }
        }
    }

    fn type_has(&self, words: &[&str]) -> bool {
        self.kind.as_deref().is_some_and(|kind| has_any(kind, words))
    }

    fn says(&self, words: &[&str]) -> bool {
        has_any(&self.message, words)
    }
}

/// Whether an error's words alone say that it passes. A Swift client's store
/// goes by the same ones for a write it is to send again by itself.
pub(crate) fn says_it_passes(message: &str) -> bool {
    has_any(
        message,
        &[
            "operation timed out",
            "transaction timed out",
            "service unavailable",
            "temporarily unavailable",
            "could not resolve",
        ],
    )
}

fn has_any(text: &str, words: &[&str]) -> bool {
    let text = text.to_ascii_lowercase();
    words.iter().any(|word| text.contains(word))
}

/// `base` doubled `times` times, and never more than `longest`.
pub(crate) fn doubled(base: Duration, times: u32, longest: Duration) -> Duration {
    base.saturating_mul(1u32.checked_shl(times).unwrap_or(u32::MAX)).min(longest)
}

/// How long to wait before making a request again that the server has now
/// failed `failures` times in a row: [`ClientOptions::retry_base`], doubled
/// for each failure after the first up to [`ClientOptions::retry_max`], less
/// up to half of it at random, so that clients that failed together do not
/// all come back together. Never less than until the time the server gave.
pub(crate) fn pause(options: &ClientOptions, failures: u32, retry_at_ms: Option<i64>, now_ms: i64) -> Duration {
    pause_up_to(options.retry_max, options, failures, retry_at_ms, now_ms)
}

/// The same, with a longest pause of the caller's. After no failure there is
/// none but the one the server asked for.
pub(crate) fn pause_up_to(
    longest: Duration,
    options: &ClientOptions,
    failures: u32,
    retry_at_ms: Option<i64>,
    now_ms: i64,
) -> Duration {
    let longest = failures.checked_sub(1).map_or(Duration::ZERO, |more| doubled(options.retry_base, more, longest));
    // The keys a hash map takes for itself are random, and differ each time.
    let random = RandomState::new().build_hasher().finish() as f64 / u64::MAX as f64;
    longest
        .mul_f64(0.5 + random / 2.0)
        .max(retry_at_ms.map_or(Duration::ZERO, |at| until(at, now_ms)))
}

/// How long from `now_ms` to `at_ms`, both Unix milliseconds: nothing once
/// it has passed.
fn until(at_ms: i64, now_ms: i64) -> Duration {
    Duration::from_millis(at_ms.saturating_sub(now_ms).max(0) as u64)
}

// ---------------------------------------------------------------------------
// What stands between the client and the server
// ---------------------------------------------------------------------------

/// Why what this device writes and asks is not reaching the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cause {
    /// The device has no network, as its host says
    /// ([`crate::Reactor::set_route`]).
    NoNetwork,
    /// The connection was lost, or carries nothing.
    Link,
    /// The server is not there, or does not take the connection.
    Server,
    /// The server is asked too often.
    RateLimited,
    /// The server does not accept who this client is signed in as.
    SignIn,
    Other,
}

impl Cause {
    /// What an error of the socket's says.
    pub(crate) fn of(error: &ClientError) -> Cause {
        use tungstenite::Error as Socket;
        match error {
            ClientError::Interrupted { cause, .. } => *cause,
            ClientError::WebSocket(Socket::Io(error)) => Cause::of_io(error.kind()),
            ClientError::WebSocket(Socket::ConnectionClosed | Socket::AlreadyClosed) => Cause::Link,
            ClientError::WebSocket(Socket::Url(_)) => Cause::Other,
            // It answered, and not as a server of this protocol does.
            ClientError::WebSocket(_) => Cause::Server,
            ClientError::ConnectionClosed | ClientError::NotConnected | ClientError::Timeout(_) => Cause::Link,
            _ => Cause::Other,
        }
    }

    pub(crate) fn of_io(kind: ErrorKind) -> Cause {
        match kind {
            ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
            | ErrorKind::BrokenPipe
            | ErrorKind::TimedOut
            | ErrorKind::UnexpectedEof
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::NetworkDown => Cause::Link,
            // Refused, no such name, a certificate that does not hold.
            _ => Cause::Server,
        }
    }
}

/// What keeps this device's writes and questions from the server
/// ([`crate::Reactor::interruption`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interruption {
    pub cause: Cause,
    /// When it began, as Unix milliseconds: at the first failure since the
    /// client was last connected, however many have followed.
    pub since_ms: i64,
    /// When the server said to try again, as Unix milliseconds.
    pub retry_at_ms: Option<i64>,
    /// The newest failure, in words.
    pub detail: String,
}

impl fmt::Display for Interruption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}

impl Interruption {
    /// One that begins now.
    pub(crate) fn new(cause: Cause, detail: impl Into<String>) -> Interruption {
        Interruption {
            cause,
            since_ms: crate::persist::now_ms(),
            retry_at_ms: None,
            detail: detail.into(),
        }
    }

    /// The one a server's error begins, told as `detail`.
    pub(crate) fn by_server(error: &ServerError, detail: impl Into<String>) -> Interruption {
        Interruption {
            retry_at_ms: error.is_rate_limit().then_some(error.retry_at_ms).flatten(),
            ..Interruption::new(error.cause(), detail)
        }
    }

    /// How long until the time the server set, if it set one.
    pub(crate) fn retry_in(&self) -> Duration {
        self.retry_at_ms.map_or(Duration::ZERO, |at| until(at, crate::persist::now_ms()))
    }

    /// This failure as the newest of an interruption `earlier` began.
    pub(crate) fn continuing(mut self, earlier: Option<&Interruption>) -> Interruption {
        if let Some(earlier) = earlier {
            self.since_ms = self.since_ms.min(earlier.since_ms);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn error(status: impl Into<Option<i64>>, kind: impl Into<Option<&'static str>>, message: &str) -> ServerError {
        ServerError::new(status.into(), kind.into().map(String::from), Some(message.into()), None, 0)
    }

    #[test]
    fn what_a_servers_error_means_for_a_write_and_for_a_query() {
        use Failure::*;
        let cases = [
            // What the server itself sends, by its type.
            (error(400, "permission-denied", "no"), PermissionDenied, PermissionDenied),
            (error(400, "permission-evaluation-failed", "no"), PermissionDenied, PermissionDenied),
            (error(400, "validation-failed", "bad"), Invalid, Invalid),
            (error(400, "record-not-unique", "bad"), Invalid, Invalid),
            (error(400, "rate-limited", "slow down"), Transient, Transient),
            (error(429, "timeout", "took too long"), Transient, Transient),
            (error(500, "sql-exception", "restarting"), Transient, Transient),
            (error(500, "permission-checker", "failed"), Transient, Transient),
            // By the status, with a type of another's.
            (error(403, "nope", "no"), PermissionDenied, PermissionDenied),
            (error(401, None, "no"), PermissionDenied, PermissionDenied),
            (error(408, None, "slow"), Transient, Transient),
            (error(429, None, "slow"), Transient, Transient),
            (error(503, None, "down"), Transient, Transient),
            (error(400, "mystery", "bad"), Refused, Refused),
            (error(400, "invalid-query", "bad"), Refused, Invalid),
            // By the words, when nothing else is said.
            (error(None, None, "Permission denied: not perms-pass?"), PermissionDenied, PermissionDenied),
            (error(None, None, "the operation timed out"), Transient, Transient),
            // Said by nobody: a write is final, a query is asked again.
            (error(None, None, "hm"), Refused, Transient),
        ];
        for (error, of_a_write, of_a_query) in cases {
            assert_eq!((error.of_a_write(), error.of_a_query()), (of_a_write, of_a_query), "{error:?}");
        }
    }

    #[test]
    fn when_the_server_said_to_try_again() {
        let told = |hint: Value| ServerError::new(Some(400), None, None, Some(hint), 1_000).retry_at_ms;
        assert_eq!(told(json!({"retry-after": 2})), Some(3_000));
        assert_eq!(told(json!({"retry-after": 0.25})), Some(1_250));
        assert_eq!(told(json!({"retry-after": -1})), None);
        assert_eq!(told(json!({"retry-at": "1970-01-01T00:01:00Z"})), Some(60_000));
        assert_eq!(told(json!({"retry-at": "1970-01-01T00:01:00.5Z"})), Some(60_500));
        assert_eq!(told(json!({"retry-at": "1970-01-01T00:01:00.123456789Z"})), Some(60_123));
        assert_eq!(told(json!({"retry-at": "soon", "retry-after": 1})), Some(2_000));
        assert_eq!(told(json!("later")), None);
    }

    #[test]
    fn a_pause_doubles_to_its_longest_and_never_ends_before_the_server_said() {
        let options = ClientOptions::default().with_retry(Duration::from_millis(250), Duration::from_secs(5));
        for (failures, longest) in [(1, 250), (2, 500), (3, 1_000), (5, 4_000), (6, 5_000), (60, 5_000), (u32::MAX, 5_000)] {
            for _ in 0..50 {
                let waits = pause(&options, failures, None, 0).as_millis();
                assert!((longest / 2..=longest).contains(&waits), "{waits} ms after {failures} failures");
            }
        }
        assert_eq!(pause(&options, 1, Some(61_000), 1_000), Duration::from_secs(60));
        assert_eq!(pause(&options, 0, None, 1_000), Duration::ZERO, "nothing has failed");
        assert_eq!(pause(&options, 0, Some(61_000), 1_000), Duration::from_secs(60));
        let a_minute = Duration::from_secs(60);
        let longer = pause_up_to(a_minute, &options, 9, None, 0);
        assert!((a_minute / 2..=a_minute).contains(&longer), "{longer:?} with a longest of its own");
        assert!(pause(&options, 6, Some(1_001), 1_000) >= Duration::from_millis(2_500), "a time already near");
        assert!(pause(&options, 1, Some(0), 1_000) <= Duration::from_millis(250), "a time gone by");
        let several: std::collections::HashSet<Duration> = (0..20).map(|_| pause(&options, 6, None, 0)).collect();
        assert!(several.len() > 1, "clients that failed together come back together");
    }

    #[test]
    fn an_interruption_is_told_by_its_newest_failure_and_began_with_its_first() {
        let first = Interruption { since_ms: 10, ..Interruption::new(Cause::Link, "gone") };
        let next = Interruption { since_ms: 20, retry_at_ms: Some(99), ..Interruption::new(Cause::RateLimited, "slow down") };
        assert_eq!(next.clone().continuing(None), next);
        assert_eq!(next.clone().continuing(Some(&first)), Interruption { since_ms: 10, ..next });
    }
}
