//! ┌─────────────────────────────────────────────────────────┐
//! │  PRESENCE LIFECYCLE & FAILURE REPORTING                 │
//! │  Signals, panic hook, clean shutdown, work-loop beats   │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                         │
//! │  1. `wait_for_shutdown_signal()`                        │
//! │     Cross-platform: Ctrl+C + SIGTERM/SIGHUP (Unix)      │
//! │     or ctrl_close/ctrl_shutdown (Windows).              │
//! │  2. `shutdown_with_presence()`                          │
//! │     Publishes final status (confirmed up to 300ms),     │
//! │     leaves all active rooms waiting for `leave-room-ok` │
//! │     (bounded), then closes the socket cleanly.          │
//! │  3. `install_presence_panic_hook()`                     │
//! │     Reports `{"status": "failed", "reason": ...}` from  │
//! │     any thread (including Tokio worker tasks) and exits │
//! │     non-zero (101) so a dead work loop never zombies.   │
//! │  4. `PresenceHeartbeat`                                 │
//! │     Driven explicitly by the work loop (`beat()`),      │
//! │     never by the socket ping task, so a stuck work loop │
//! │     stops advancing `beat` / `beatAtMs` immediately.    │
//! │                                                         │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Client reliability audit showed a panicked task   │
//! │  left the socket answering pings forever, and closing   │
//! │  without waiting for `leave-room-ok` left 10-57s ghosts.│
//! │                                                         │
//! │  TESTED BY: tests/presence_life.rs                      │
//! └─────────────────────────────────────────────────────────┘

use crate::async_api::InstantAsync;
use serde_json::{Map, Value};
use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct PresencePanicTarget {
    client: Arc<InstantAsync>,
    room_type: String,
    room_id: String,
    base_fields: Map<String, Value>,
    runtime: tokio::runtime::Handle,
    flush_timeout: Duration,
}

static PRESENCE_PANIC_TARGET: Mutex<Option<Arc<PresencePanicTarget>>> = Mutex::new(None);
static PRESENCE_PANIC_HOOK_INSTALLED: Once = Once::new();
static PRESENCE_PANIC_ENTERED: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// Depth counter suppressing [`install_presence_panic_hook`]'s fatal exit
    /// on the current thread while running inside a supervised/caught panic
    /// scope (such as `instant-functions` handler execution).
    static SUPPRESS_PANIC_EXIT: Cell<usize> = const { Cell::new(0) };
    /// Per-thread recursion guard preventing infinite recursion if the panic
    /// hook itself panics on the same thread.
    static IN_PANIC_HOOK: Cell<bool> = const { Cell::new(false) };
}

/// RAII guard that suppresses [`install_presence_panic_hook`]'s fatal
/// `process::exit(101)` on the current thread while active.
///
/// Nestable. Intended for scopes where a panic will be caught and handled
/// (e.g., `std::panic::catch_unwind` or supervised `tokio::spawn` tasks).
pub struct PanicExitSuppressGuard(());

impl PanicExitSuppressGuard {
    /// Suppress [`install_presence_panic_hook`]'s fatal exit on the current
    /// thread until the returned guard is dropped.
    pub fn enter() -> Self {
        SUPPRESS_PANIC_EXIT.with(|c| c.set(c.get().saturating_add(1)));
        Self(())
    }
}

impl Drop for PanicExitSuppressGuard {
    fn drop(&mut self) {
        SUPPRESS_PANIC_EXIT.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

/// Poll `fut` while suppressing [`install_presence_panic_hook`]'s fatal exit on
/// every `poll` invocation, so panics inside a supervised task caught via
/// `tokio::spawn(...).await` unwind cleanly instead of terminating the process.
///
/// The guard is only active synchronously inside `Future::poll`, never across
/// `.await` suspension points, so unrelated tasks sharing the same Tokio worker
/// thread remain protected by the presence panic hook.
pub fn suppress_presence_panic_exit<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    struct Suppressed<F>(F);

    impl<F: Future> Future for Suppressed<F> {
        type Output = F::Output;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let _guard = PanicExitSuppressGuard::enter();
            // SAFETY: `Suppressed` does not move `self.0`; it only projects a
            // pinned mutable reference to poll it.
            let inner = unsafe { self.map_unchecked_mut(|s| &mut s.0) };
            inner.poll(cx)
        }
    }

    Suppressed(fut)
}

/// Default bounded flush timeout for publishing final/failed presence before
/// leaving or exiting.
pub const DEFAULT_PRESENCE_FLUSH_TIMEOUT: Duration = Duration::from_millis(300);

/// Exit code used by [`install_presence_panic_hook`] after reporting failure.
pub const PANIC_EXIT_CODE: i32 = 101;

/// Wait for an OS shutdown signal and return its name.
///
/// - On Unix: `SIGINT` (Ctrl+C), `SIGTERM`, or `SIGHUP`.
/// - On Windows: `SIGINT` (Ctrl+C), `CTRL_CLOSE`, or `CTRL_SHUTDOWN`.
/// - On other platforms: `SIGINT` (Ctrl+C).
pub async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sighup = signal(SignalKind::hangup()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = async {
                match sigterm.as_mut() {
                    Some(s) => { s.recv().await; }
                    None => std::future::pending::<()>().await,
                }
            } => "SIGTERM",
            _ = async {
                match sighup.as_mut() {
                    Some(s) => { s.recv().await; }
                    None => std::future::pending::<()>().await,
                }
            } => "SIGHUP",
        }
    }

    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_close, ctrl_shutdown};
        let mut close_sig = ctrl_close().ok();
        let mut shutdown_sig = ctrl_shutdown().ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = async {
                match close_sig.as_mut() {
                    Some(s) => { s.recv().await; }
                    None => std::future::pending::<()>().await,
                }
            } => "CTRL_CLOSE",
            _ = async {
                match shutdown_sig.as_mut() {
                    Some(s) => { s.recv().await; }
                    None => std::future::pending::<()>().await,
                }
            } => "CTRL_SHUTDOWN",
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

/// Publish an optional final presence (waiting briefly for `set-presence-ok`),
/// then cleanly leave all active rooms (waiting for `leave-room-ok` up to
/// `ClientOptions::leave_timeout`) and close the socket.
pub async fn shutdown_with_presence(
    client: &InstantAsync,
    room_type: &str,
    room_id: &str,
    final_presence: Option<&Value>,
) {
    if let Some(payload) = final_presence {
        let _ = client
            .publish_presence_confirmed(room_type, room_id, payload, DEFAULT_PRESENCE_FLUSH_TIMEOUT)
            .await;
    }
    client.close().await;
}

/// Install a process-wide panic hook that publishes
/// `{"status": "failed", "reason": ...}` (merged with `base_fields`) to the
/// daemon's presence room, waits up to `flush_timeout` for `set-presence-ok`,
/// and then exits with code [`PANIC_EXIT_CODE`] (101).
///
/// Safe to invoke when any thread or spawned Tokio task panics — it schedules
/// the flush onto `runtime` and waits via a plain `std::sync::mpsc` channel
/// rather than nested `block_on`, so even a panic inside a Tokio worker task
/// reports failure immediately and terminates the process instead of leaving a
/// zombie socket answering server pings.
///
/// **Runtime requirement:** `runtime` MUST be a **multi-thread** Tokio runtime
/// (`tokio::runtime::Builder::new_multi_thread()` / `flavor = "multi_thread"`
/// with at least 2 worker threads). On a `current_thread` runtime, blocking the
/// single worker thread inside the panic hook would starve the runtime from
/// driving the spawned flush task until `flush_timeout` expires.
///
/// **Caught-task panics:** Panics that occur inside [`PanicExitSuppressGuard`]
/// or [`suppress_presence_panic_exit`] (such as `instant-functions` supervised
/// trigger handlers) invoke the previous panic hook and unwind normally without
/// calling `std::process::exit`.
///
/// **Concurrent panics:** If a second thread panics while the first panicking
/// thread is flushing its failure presence, the second thread parks briefly
/// beyond `flush_timeout` so the first thread can finish its bounded flush
/// before exiting.
///
/// **Repeated installation:** Safe to call multiple times in one process. The
/// panic-hook wrapper is installed once, and subsequent calls atomically
/// replace the process-wide flush target instead of chaining hooks.
pub fn install_presence_panic_hook(
    client: Arc<InstantAsync>,
    room_type: impl Into<String>,
    room_id: impl Into<String>,
    base_fields: Map<String, Value>,
    runtime: tokio::runtime::Handle,
    flush_timeout: Duration,
) {
    let target = Arc::new(PresencePanicTarget {
        client,
        room_type: room_type.into(),
        room_id: room_id.into(),
        base_fields,
        runtime,
        flush_timeout,
    });
    let _old = {
        let mut slot = PRESENCE_PANIC_TARGET
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        slot.replace(target)
    };

    PRESENCE_PANIC_HOOK_INSTALLED.call_once(|| {
        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            // Supervised/caught panic scopes (e.g. instant-functions handlers)
            // unwind cleanly without killing the daemon process.
            if SUPPRESS_PANIC_EXIT.with(|c| c.get() > 0) {
                prev_hook(info);
                return;
            }

            // Guard against recursive panics on the same thread during shutdown.
            if IN_PANIC_HOOK.with(|c| c.replace(true)) {
                std::process::exit(PANIC_EXIT_CODE);
            }

            prev_hook(info);

            let Some(target) = PRESENCE_PANIC_TARGET
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
            else {
                std::process::exit(PANIC_EXIT_CODE);
            };

            // If another thread already entered the fatal flush path, park briefly
            // longer than its bounded flush so we don't abort the process before it
            // delivers `status: "failed"`, then exit as a safety backstop.
            if PRESENCE_PANIC_ENTERED.swap(true, Ordering::SeqCst) {
                std::thread::sleep(
                    target
                        .flush_timeout
                        .saturating_add(Duration::from_millis(250)),
                );
                std::process::exit(PANIC_EXIT_CODE);
            }

            let payload_msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = info.payload().downcast_ref::<String>() {
                s.clone()
            } else {
                "panic".to_string()
            };
            let reason = match info.location() {
                Some(loc) => format!("{payload_msg} ({}:{}:{})", loc.file(), loc.line(), loc.column()),
                None => payload_msg,
            };

            let mut fields = target.base_fields.clone();
            fields.insert("status".to_string(), Value::String("failed".to_string()));
            fields.insert("reason".to_string(), Value::String(reason));
            let payload = Value::Object(fields);

            let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
            let client = target.client.clone();
            let rt_room_type = target.room_type.clone();
            let rt_room_id = target.room_id.clone();
            let rt = target.runtime.clone();
            let flush_timeout = target.flush_timeout;
            // Dispatch from a fresh OS thread so `rt.spawn` injects into Tokio's
            // global queue rather than the panicking worker thread's private,
            // non-stealable LIFO slot (which is about to block in `recv_timeout`).
            let _ = std::thread::Builder::new()
                .name("instant-panic-flush".into())
                .spawn(move || {
                    rt.spawn(async move {
                        let _ = client
                            .publish_presence_confirmed(
                                &rt_room_type,
                                &rt_room_id,
                                &payload,
                                flush_timeout,
                            )
                            .await;
                        let _ = tx.send(());
                    });
                });
            let _ = rx.recv_timeout(flush_timeout.saturating_add(Duration::from_millis(50)));
            std::process::exit(PANIC_EXIT_CODE);
        }));
    });
}

/// Work-loop-driven presence heartbeat.
///
/// Only advances `beat` and `beatAtMs` when the caller's work loop explicitly
/// invokes [`beat`](Self::beat) or [`beat_with`](Self::beat_with). Unlike the
/// WebSocket ping/pong task, a wedged work loop stops calling `beat()`, so
/// observers see a stale `beatAtMs` immediately.
pub struct PresenceHeartbeat {
    client: Arc<InstantAsync>,
    room_type: String,
    room_id: String,
    base: Map<String, Value>,
    beat: u64,
    last_beat_at: Option<Instant>,
}

impl PresenceHeartbeat {
    /// Create a new heartbeat publishing to `(room_type, room_id)` with static
    /// `base` fields (such as `role`, `pid`, `host`).
    pub fn new(
        client: Arc<InstantAsync>,
        room_type: impl Into<String>,
        room_id: impl Into<String>,
        base: Map<String, Value>,
    ) -> Self {
        Self {
            client,
            room_type: room_type.into(),
            room_id: room_id.into(),
            base,
            beat: 0,
            last_beat_at: None,
        }
    }

    /// Emit one heartbeat tick from the work loop and return the new beat count.
    pub async fn beat(&mut self) -> u64 {
        self.beat_with(None).await
    }

    /// Emit one heartbeat tick merged with optional per-tick `extra` fields.
    pub async fn beat_with(&mut self, extra: Option<Map<String, Value>>) -> u64 {
        self.beat = self.beat.saturating_add(1);
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let mut payload = self.base.clone();
        payload
            .entry("status".to_string())
            .or_insert_with(|| Value::String("available".to_string()));
        if let Some(extra_fields) = extra {
            for (k, v) in extra_fields {
                payload.insert(k, v);
            }
        }
        payload.insert("beat".to_string(), Value::from(self.beat));
        payload.insert("beatAtMs".to_string(), Value::from(now_ms));

        self.client
            .publish_presence(&self.room_type, &self.room_id, &Value::Object(payload))
            .await;
        self.last_beat_at = Some(Instant::now());
        self.beat
    }

    /// How many beats the work loop has published so far.
    pub fn count(&self) -> u64 {
        self.beat
    }

    /// Time elapsed since the work loop last published a beat.
    pub fn last_beat_age(&self) -> Option<Duration> {
        self.last_beat_at.map(|t| t.elapsed())
    }
}
