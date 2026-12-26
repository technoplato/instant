//! A socket the host owns: the client's wire, carried by somebody else.
//!
//! On Apple's watch a process may not open a BSD socket, and on every Apple
//! system `URLSession` is the stack that knows about a proxy, a VPN, a
//! cellular link and a sleeping radio. So a host (Swift's
//! `URLSessionWebSocketTask`, Kotlin's OkHttp) may own the WebSocket and
//! lend it to the client. The client then links no TLS and no socket code
//! (the crate's `native-socket` feature off), and everything above the
//! socket (the session protocol, the outbox, the stores) is this crate as
//! it is with its own socket: the reactor cannot tell the two apart.
//!
//! ```text
//!   reactor ──connect──▶ HostSockets ──open(id, uri)──▶ host
//!           ◀─Incoming──             ◀─opened / feed_text / closed── host
//!   reactor ──send─────▶ commands ──wake()──▶ host ──take()──▶ the socket
//! ```
//!
//! - The client asks for a socket ([`HostSocketDriver::open`]); the host
//!   says when it is open ([`HostSockets::opened`]) or gone
//!   ([`HostSockets::closed`]).
//! - Each text frame the host receives goes in with
//!   [`HostSockets::feed_text`], read where it lies, on the caller's thread.
//!   A host whose frame lies in memory that will not move gives it away
//!   instead ([`HostSockets::feed_owned`]), and nothing of it is copied.
//! - What the client wants sent waits in a queue. The host is woken once
//!   when the queue stops being empty ([`HostSocketDriver::wake`]) and takes
//!   all of it ([`HostSockets::take`]): text frames, pings and a close.
//!
//! One connection is live at a time, and each has its own number, so a
//! frame from a socket the client has left is dropped, not mistaken for the
//! new one's.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{mpsc, oneshot};

use crate::connection::{CloseReason, Incoming};
use crate::frames::Utf8Bytes;
use crate::error::{ClientError, Result};
use crate::failing::Cause;
use crate::traffic::TrafficMeter;

/// What the host does for the client. Each call comes from one of the
/// client's threads and must return at once: start the work, do not wait
/// for it.
pub trait HostSocketDriver: Send + Sync {
    /// Open a WebSocket to `uri` for connection `connection`, accepting
    /// messages of up to `max_message_size` bytes. Answer with
    /// [`HostSockets::opened`], or [`HostSockets::closed`] if it fails.
    fn open(&self, connection: u64, uri: &str, max_message_size: u64);
    /// There is something to send: take it with [`HostSockets::take`].
    fn wake(&self);
}

/// One thing the host is to do with a connection's socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostCommand {
    /// Send this text frame.
    Text { connection: u64, text: String },
    /// Send a ping; report its pong with [`HostSockets::alive`].
    Ping { connection: u64 },
    /// Close the socket. Nothing more is asked of this connection.
    Close { connection: u64 },
}

impl HostCommand {
    /// The connection the command is for.
    pub fn connection(&self) -> u64 {
        match self {
            HostCommand::Text { connection, .. }
            | HostCommand::Ping { connection }
            | HostCommand::Close { connection } => *connection,
        }
    }
}

/// The meeting point of the client and a host that owns the socket. Give
/// it to the client with `ClientOptions::with_host_sockets`. Cheap to
/// clone: every clone is the same meeting point.
#[derive(Clone)]
pub struct HostSockets(Arc<Shared>);

struct Shared {
    driver: Arc<dyn HostSocketDriver>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    last_connection: u64,
    live: Option<Live>,
    commands: VecDeque<HostCommand>,
    /// The host was woken and has not taken the commands yet.
    woken: bool,
}

struct Live {
    connection: u64,
    incoming: mpsc::UnboundedSender<Incoming>,
    /// Where what comes in is counted.
    traffic: Arc<TrafficMeter>,
    /// Held until the host says the socket is open.
    opened: Option<oneshot::Sender<Result<()>>>,
    open: Arc<AtomicBool>,
}

impl fmt::Debug for HostSockets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostSockets")
    }
}

/// Equal when they are the same meeting point.
impl PartialEq for HostSockets {
    fn eq(&self, other: &HostSockets) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for HostSockets {}

impl HostSockets {
    pub fn new(driver: Arc<dyn HostSocketDriver>) -> HostSockets {
        HostSockets(Arc::new(Shared {
            driver,
            state: Mutex::new(State::default()),
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing here panics while it holds the lock; a poisoned lock
        // still guards a state that is whole.
        self.0
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The host's socket for `connection` is open.
    pub fn opened(&self, connection: u64) {
        let mut state = self.state();
        if let Some(live) = state
            .live
            .as_mut()
            .filter(|live| live.connection == connection)
        {
            live.open.store(true, Ordering::SeqCst);
            if let Some(opened) = live.opened.take() {
                let _ = opened.send(Ok(()));
            }
        }
    }

    /// The host's socket for `connection` is gone: it could not be opened or
    /// it failed, for what `cause` and in what words `error` says, or the
    /// server closed it (no error).
    pub fn closed(&self, connection: u64, error: Option<(Cause, &str)>) {
        let live = {
            let mut state = self.state();
            if !state
                .live
                .as_ref()
                .is_some_and(|live| live.connection == connection)
            {
                return;
            }
            state.live.take()
        };
        let Some(live) = live else {
            return;
        };
        live.open.store(false, Ordering::SeqCst);
        match live.opened {
            Some(opened) => {
                let (cause, detail) = error.unwrap_or((Cause::Link, "the socket closed before it opened"));
                let _ = opened.send(Err(ClientError::Interrupted { cause, detail: detail.to_owned() }));
            }
            None => {
                let reason = match error {
                    Some((cause, detail)) => CloseReason::Error { cause, detail: detail.to_owned() },
                    None => CloseReason::CloseFrame,
                };
                let _ = live.incoming.send(Incoming::Closed(reason));
            }
        }
    }

    /// A text frame the host's socket received for `connection`. It is read
    /// here, on the caller's thread, where it lies; only a frame of query
    /// results keeps a copy of its text. Returns `false` when the client
    /// has left that connection, and the frame was dropped.
    pub fn feed_text(&self, connection: u64, text: &str) -> bool {
        let Some((incoming, traffic)) = self.incoming(connection) else {
            return false;
        };
        crate::frames::take_borrowed_text_frame(text, &traffic)
            .into_iter()
            .all(|frame| incoming.send(frame).is_ok())
    }

    /// A text frame the host's socket received for `connection`, given
    /// away: the client keeps the text itself, so a frame of query results
    /// in it holds those very bytes and copies nothing. For a host whose
    /// frame lies in memory it can hand over or hold for the client
    /// ([`crate::frames::text_held_by`]). Returns `false` when the client
    /// has left that connection, and the frame was dropped.
    pub fn feed_owned(&self, connection: u64, text: Utf8Bytes) -> bool {
        let Some((incoming, traffic)) = self.incoming(connection) else {
            return false;
        };
        crate::frames::take_shared_text_frame(Arc::new(text), &traffic)
            .into_iter()
            .all(|frame| incoming.send(frame).is_ok())
    }

    /// The peer of `connection` showed it is alive without a text frame: a
    /// pong, or a binary frame.
    pub fn alive(&self, connection: u64) {
        if let Some((incoming, _)) = self.incoming(connection) {
            let _ = incoming.send(Incoming::Alive);
        }
    }

    /// Everything the client wants done since the last call, in order.
    /// After this the host is woken again for the next thing.
    pub fn take(&self) -> Vec<HostCommand> {
        let mut state = self.state();
        state.woken = false;
        state.commands.drain(..).collect()
    }

    fn incoming(&self, connection: u64) -> Option<(mpsc::UnboundedSender<Incoming>, Arc<TrafficMeter>)> {
        let state = self.state();
        state
            .live
            .as_ref()
            .filter(|live| live.connection == connection && live.opened.is_none())
            .map(|live| (live.incoming.clone(), live.traffic.clone()))
    }

    /// Queue a command and wake the host if it is not awake already.
    fn ask(&self, command: HostCommand, only_if_live: bool) -> bool {
        let wake = {
            let mut state = self.state();
            let connection = command.connection();
            if only_if_live
                && !state
                    .live
                    .as_ref()
                    .is_some_and(|live| live.connection == connection)
            {
                return false;
            }
            state.commands.push_back(command);
            !std::mem::replace(&mut state.woken, true)
        };
        if wake {
            self.0.driver.wake();
        }
        true
    }

    /// Ask the host for a socket to `uri` and wait until it is open. What it
    /// brings is counted in `traffic`.
    pub(crate) async fn connect(
        &self,
        uri: &str,
        max_message_size: usize,
        traffic: Arc<TrafficMeter>,
    ) -> Result<(HostLink, mpsc::UnboundedReceiver<Incoming>)> {
        let (incoming, rx) = mpsc::unbounded_channel();
        let (opened, is_open) = oneshot::channel();
        let open = Arc::new(AtomicBool::new(false));
        let (connection, left_behind) = {
            let mut state = self.state();
            state.last_connection += 1;
            let connection = state.last_connection;
            let left_behind = state.live.replace(Live {
                connection,
                incoming,
                traffic,
                opened: Some(opened),
                open: open.clone(),
            });
            (connection, left_behind)
        };
        if let Some(old) = left_behind {
            old.open.store(false, Ordering::SeqCst);
            self.ask(
                HostCommand::Close {
                    connection: old.connection,
                },
                false,
            );
        }
        // If the caller stops waiting (its connect timeout), the host is
        // told to close what it was opening.
        let link = HostLink {
            sockets: self.clone(),
            connection,
            open,
        };
        self.0.driver.open(connection, uri, max_message_size as u64);
        is_open.await.unwrap_or(Err(ClientError::ConnectionClosed))?;
        Ok((link, rx))
    }
}

/// The client's end of one connection over the host's socket. Dropping it
/// asks the host to close the socket.
pub(crate) struct HostLink {
    sockets: HostSockets,
    connection: u64,
    open: Arc<AtomicBool>,
}

impl HostLink {
    pub(crate) fn open_flag(&self) -> Arc<AtomicBool> {
        self.open.clone()
    }

    pub(crate) fn send_text(&self, text: String) -> Result<()> {
        let command = HostCommand::Text {
            connection: self.connection,
            text,
        };
        if self.open.load(Ordering::SeqCst) && self.sockets.ask(command, true) {
            Ok(())
        } else {
            Err(ClientError::NotConnected)
        }
    }

    pub(crate) fn ping(&self) -> Result<()> {
        let command = HostCommand::Ping {
            connection: self.connection,
        };
        if self.open.load(Ordering::SeqCst) && self.sockets.ask(command, true) {
            Ok(())
        } else {
            Err(ClientError::NotConnected)
        }
    }

    /// Leave the connection and ask the host to close its socket. Does
    /// nothing the second time, or once the host said the socket is gone.
    pub(crate) fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
        let was_live = {
            let mut state = self.sockets.state();
            if state
                .live
                .as_ref()
                .is_some_and(|live| live.connection == self.connection)
            {
                state.live = None;
                true
            } else {
                false
            }
        };
        if was_live {
            self.sockets.ask(
                HostCommand::Close {
                    connection: self.connection,
                },
                false,
            );
        }
    }
}

impl Drop for HostLink {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::{ClientOptions, NativeTransport, Transport};
    use crate::protocol::ClientMessage;
    use crate::traffic::Carried;
    use std::sync::Mutex as StdMutex;

    /// A host that writes down what it is asked.
    #[derive(Default)]
    struct Recorder {
        opens: StdMutex<Vec<(u64, String, u64)>>,
        wakes: StdMutex<u32>,
    }

    impl HostSocketDriver for Recorder {
        fn open(&self, connection: u64, uri: &str, max_message_size: u64) {
            self.opens
                .lock()
                .unwrap()
                .push((connection, uri.to_owned(), max_message_size));
        }

        fn wake(&self) {
            *self.wakes.lock().unwrap() += 1;
        }
    }

    fn host() -> (Arc<Recorder>, HostSockets, ClientOptions) {
        let recorder = Arc::new(Recorder::default());
        let sockets = HostSockets::new(recorder.clone());
        let options = ClientOptions::default().with_host_sockets(sockets.clone());
        (recorder, sockets, options)
    }

    /// Connect over the host's socket: the host says "open" as soon as it
    /// is asked.
    async fn connected(
        recorder: &Arc<Recorder>,
        sockets: &HostSockets,
        options: &ClientOptions,
    ) -> (NativeTransport, mpsc::UnboundedReceiver<Incoming>, u64) {
        connected_and_counted(recorder, sockets, options, &Arc::default()).await
    }

    async fn connected_and_counted(
        recorder: &Arc<Recorder>,
        sockets: &HostSockets,
        options: &ClientOptions,
        traffic: &Arc<TrafficMeter>,
    ) -> (NativeTransport, mpsc::UnboundedReceiver<Incoming>, u64) {
        let connecting = NativeTransport::connect_for(options, "ws://127.0.0.1:9/runtime/session", traffic);
        tokio::pin!(connecting);
        // Not open until the host says so.
        assert!(futures_util::poll!(&mut connecting).is_pending());
        let connection = recorder.opens.lock().unwrap().last().unwrap().0;
        sockets.opened(connection);
        let (transport, rx) = connecting.await.expect("the host opened the socket");
        (transport, rx, connection)
    }

    #[tokio::test]
    async fn the_client_asks_the_host_for_a_socket_and_waits_until_it_is_open() {
        let (recorder, sockets, options) = host();
        let (transport, _rx, connection) = connected(&recorder, &sockets, &options).await;
        assert!(transport.is_open());
        assert_eq!(
            recorder.opens.lock().unwrap().as_slice(),
            &[(
                connection,
                "ws://127.0.0.1:9/runtime/session".to_owned(),
                options.max_message_size as u64
            )]
        );
    }

    #[tokio::test]
    async fn what_the_client_sends_waits_for_the_host_which_is_woken_once() {
        let (recorder, sockets, options) = host();
        let (transport, _rx, connection) = connected(&recorder, &sockets, &options).await;
        transport
            .send_with_id(
                "e1",
                ClientMessage::RemoveQuery {
                    q: serde_json::json!({"todos": {}}),
                },
            )
            .await
            .unwrap();
        transport.ping().await.unwrap();
        assert_eq!(
            *recorder.wakes.lock().unwrap(),
            1,
            "one wake for a queue that was empty"
        );
        let commands = sockets.take();
        assert_eq!(commands.len(), 2);
        let HostCommand::Text {
            connection: to,
            text,
        } = &commands[0]
        else {
            panic!("expected a text frame, got {:?}", commands[0]);
        };
        assert_eq!(*to, connection);
        let frame: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(frame["op"], "remove-query");
        assert_eq!(frame["client-event-id"], "e1");
        assert_eq!(commands[1], HostCommand::Ping { connection });
        assert!(sockets.take().is_empty());

        transport.ping().await.unwrap();
        assert_eq!(
            *recorder.wakes.lock().unwrap(),
            2,
            "woken again once it had taken everything"
        );
    }

    #[tokio::test]
    async fn a_frame_the_host_feeds_reaches_the_reactor_as_the_socket_would_hand_it() {
        let (recorder, sockets, options) = host();
        let (_transport, mut rx, connection) = connected(&recorder, &sockets, &options).await;
        assert!(sockets.feed_text(
            connection,
            r#"{"op":"transact-ok","tx-id":7,"client-event-id":"e9"}"#
        ));
        let Some(Incoming::Message(frame)) = rx.recv().await else {
            panic!("expected a parsed message");
        };
        assert_eq!(frame.client_event_id.as_deref(), Some("e9"));
        sockets.alive(connection);
        assert!(matches!(rx.recv().await, Some(Incoming::Alive)));
        assert!(
            !sockets.feed_text(connection + 1, "{}"),
            "a frame of another connection is dropped"
        );
    }

    /// A frame the host gives away is kept where it lies: its frame of
    /// results holds the very bytes it was given, and makes no copy of them.
    #[tokio::test]
    async fn a_frame_the_host_gives_away_is_held_by_its_results_and_not_copied() {
        let (recorder, sockets, options) = host();
        let (_transport, mut rx, connection) = connected(&recorder, &sockets, &options).await;
        let given = crate::frames::Utf8Bytes::from(concat!(
            r#"{"op":"refresh-ok","computations":[{"instaql-query":{"todos":{}},"instaql-result":"#,
            r#"[{"data":{"datalog-result":{"join-rows":[[["e1","a-1","v",1]]]}},"child-nodes":[]}]}]}"#
        ));
        let lies_at = given.as_str().as_ptr();
        assert!(sockets.feed_owned(connection, given));
        let Some(Incoming::Results(frame)) = rx.recv().await else {
            panic!("expected a frame of results");
        };
        assert_eq!(
            frame.text.as_str().as_ptr(),
            lies_at,
            "the frame's text was copied"
        );
        assert!(
            !sockets.feed_owned(connection + 1, crate::frames::Utf8Bytes::from("{}")),
            "a frame of another connection is dropped"
        );
    }

    /// Lent or given away, what the host feeds is counted, and so is what it
    /// is told to send: over all connections in one count, and nothing that
    /// comes for one that is over.
    #[tokio::test]
    async fn what_crosses_the_hosts_sockets_is_counted() {
        let (recorder, sockets, options) = host();
        let traffic = Arc::default();
        let (ok, answer) =
            (r#"{"op":"transact-ok","tx-id":7}"#, r#"{"op":"add-query-ok","q":{"todos":{}},"result":[]}"#);
        let mut sent = 0;
        for _ in 0..2 {
            let (transport, _rx, connection) =
                connected_and_counted(&recorder, &sockets, &options, &traffic).await;
            let question = ClientMessage::AddQuery { q: serde_json::json!({"todos": {}}), return_type: None };
            transport.send_with_id("e1", question).await.unwrap();
            sockets.feed_text(connection, ok);
            sockets.feed_owned(connection, crate::frames::Utf8Bytes::from(answer));
            sockets.alive(connection);
            sent += sockets
                .take()
                .iter()
                .map(|command| match command {
                    HostCommand::Text { text, .. } => text.len() as u64,
                    _ => 0,
                })
                .sum::<u64>();
            sockets.closed(connection, None);
            sockets.feed_text(connection, ok);
            let _ = transport.send_with_id("e2", ClientMessage::RemoveQuery { q: serde_json::json!({}) }).await;
        }
        let counts = traffic.counts().clone();
        let twice = |bytes: u64| Carried { messages: 2, bytes };
        assert_eq!(counts.sent.into_iter().collect::<Vec<_>>(), [("add-query".to_owned(), twice(sent))]);
        let (ok, answer) = (twice(2 * ok.len() as u64), twice(2 * answer.len() as u64));
        assert_eq!(
            counts.received.into_iter().collect::<Vec<_>>(),
            [("add-query-ok".to_owned(), answer), ("transact-ok".to_owned(), ok)]
        );
        assert_eq!(counts.answers.into_iter().collect::<Vec<_>>(), [("todos".to_owned(), answer)]);
    }

    #[tokio::test]
    async fn a_socket_the_host_lost_ends_the_connection_with_its_reason() {
        let (recorder, sockets, options) = host();
        let (transport, mut rx, connection) = connected(&recorder, &sockets, &options).await;
        sockets.closed(connection, Some((Cause::Link, "the network connection was lost")));
        assert!(!transport.is_open());
        let Some(Incoming::Closed(reason)) = rx.recv().await else {
            panic!("expected the end of the socket");
        };
        assert_eq!(
            reason,
            CloseReason::Error { cause: Cause::Link, detail: "the network connection was lost".to_owned() }
        );
        let refused = transport
            .send_with_id(
                "e1",
                ClientMessage::RemoveQuery {
                    q: serde_json::json!({}),
                },
            )
            .await;
        assert!(matches!(refused, Err(ClientError::NotConnected)));
    }

    #[tokio::test]
    async fn a_socket_the_host_could_not_open_fails_the_connect() {
        let (recorder, sockets, options) = host();
        let traffic = Arc::default();
        let connecting = NativeTransport::connect_for(&options, "ws://127.0.0.1:9/runtime/session", &traffic);
        tokio::pin!(connecting);
        assert!(futures_util::poll!(&mut connecting).is_pending());
        let connection = recorder.opens.lock().unwrap()[0].0;
        sockets.closed(connection, Some((Cause::Server, "could not connect to the server")));
        let error = connecting.await.err().expect("the connect fails");
        assert_eq!(error.to_string(), "could not connect to the server");
        assert_eq!(Cause::of(&error), Cause::Server);
    }

    #[tokio::test]
    async fn closing_the_transport_asks_the_host_to_close_its_socket_once() {
        let (recorder, sockets, options) = host();
        let (transport, _rx, connection) = connected(&recorder, &sockets, &options).await;
        transport.close().await.unwrap();
        drop(transport);
        assert_eq!(sockets.take(), vec![HostCommand::Close { connection }]);
        // The host's own report of that close changes nothing.
        sockets.closed(connection, None);
        assert!(sockets.take().is_empty());
    }

    #[tokio::test]
    async fn a_connect_the_client_gave_up_on_closes_what_the_host_was_opening() {
        let (recorder, sockets, options) = host();
        {
            let traffic = Arc::default();
            let connecting = NativeTransport::connect_for(&options, "ws://127.0.0.1:9/runtime/session", &traffic);
            tokio::pin!(connecting);
            assert!(futures_util::poll!(&mut connecting).is_pending());
        }
        let connection = recorder.opens.lock().unwrap()[0].0;
        assert_eq!(sockets.take(), vec![HostCommand::Close { connection }]);
    }
}
