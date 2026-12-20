//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  A RELAY THAT SPEAKS COMPRESSED MESSAGES (RFC 7692, permessage-deflate)     │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  The fake server speaks plain frames. This relay stands in front of it:     │
//! │  it speaks permessage-deflate to the client and plain frames to the fake    │
//! │  server, and counts every byte either way.                                  │
//! │                                                                             │
//! │  It compresses and inflates with another DEFLATE implementation than the    │
//! │  client's (miniz_oxide), and frames by hand, so the two sides agree only    │
//! │  if both follow the RFCs.                                                   │
//! │                                                                             │
//! │  Included by path where it is used (instant-client's socket_deflate,        │
//! │  instant-ffi's round_trip), not through `support/mod.rs`: only those two    │
//! │  need its DEFLATE dependency.                                               │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/support/deflate_relay.rs                     │
//! └─────────────────────────────────────────────────────────────────────────────┘

#![allow(dead_code)]

use futures_util::{SinkExt, StreamExt};
use miniz_oxide::deflate::core::{create_comp_flags_from_zip_params, CompressorOxide};
use miniz_oxide::inflate::stream::InflateState;
use miniz_oxide::{DataFormat, MZFlush};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::Message;

/// What ends every compressed message before it is sent, and is put back
/// before it is inflated (RFC 7692, 7.2.1 and 7.2.2).
const TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

/// How the relay answers a client and writes to it.
#[derive(Clone)]
pub(crate) struct Wire {
    /// What it answers an offer of permessage-deflate with, as the value of
    /// `Sec-WebSocket-Extensions`. `None`: it declines, and answers without
    /// that header.
    pub(crate) answer: Option<&'static str>,
    /// How many frames it cuts each compressed message into. The first
    /// carries the compressed bit, the rest are continuations without it.
    pub(crate) pieces: usize,
    /// It sends a Ping between two pieces of a message.
    pub(crate) ping_between: bool,
    /// It forgets its window after every message, each way, as a peer that
    /// agreed to both `no_context_takeover` parameters may.
    pub(crate) forgets: bool,
}

impl Wire {
    /// A server that agrees and keeps its window, as Instant's does.
    pub(crate) fn agreeing() -> Self {
        Wire { answer: Some("permessage-deflate"), pieces: 1, ping_between: false, forgets: false }
    }

    pub(crate) fn declining() -> Self {
        Wire { answer: None, ..Self::agreeing() }
    }
}

/// What the relay saw, counted by itself.
#[derive(Default)]
pub(crate) struct Seen {
    /// `Sec-WebSocket-Extensions` of each client's opening request.
    pub(crate) offers: Mutex<Vec<Option<String>>>,
    /// Every byte of every frame after the handshake, header and payload.
    pub(crate) wire_to_client: AtomicU64,
    pub(crate) wire_from_client: AtomicU64,
    /// The bytes of the text messages themselves, not compressed.
    pub(crate) text_to_client: AtomicU64,
    pub(crate) text_from_client: AtomicU64,
    /// Messages that crossed compressed, and the client's that did not.
    pub(crate) compressed_to_client: AtomicU64,
    pub(crate) compressed_from_client: AtomicU64,
    pub(crate) plain_from_client: AtomicU64,
    /// The largest message sent to the client: its text's bytes, and the
    /// bytes its frames took.
    pub(crate) largest_to_client: Mutex<(u64, u64)>,
    /// Pongs the client sent, by payload.
    pub(crate) pongs: Mutex<Vec<Vec<u8>>>,
    /// What the client did that the RFCs do not allow.
    pub(crate) faults: Mutex<Vec<String>>,
}

impl Seen {
    fn fault(&self, what: impl Into<String>) {
        self.faults.lock().unwrap().push(what.into());
    }

    pub(crate) fn faults(&self) -> Vec<String> {
        self.faults.lock().unwrap().clone()
    }
}

pub(crate) struct Relay {
    pub(crate) addr: SocketAddr,
    pub(crate) seen: Arc<Seen>,
}

impl Relay {
    /// A relay on a loopback port of its own, in front of the server at
    /// `upstream` (the fake server's `url()`).
    pub(crate) async fn start(upstream: &str, wire: Wire) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Seen::default());
        let (upstream, counted) = (upstream.to_owned(), seen.clone());
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                tokio::spawn(serve(tcp, upstream.clone(), wire.clone(), counted.clone()));
            }
        });
        Relay { addr, seen }
    }

    pub(crate) fn url(&self) -> String {
        format!("ws://{}/runtime/session", self.addr)
    }
}

/// One frame from the server's side: not masked.
fn frame(fin: bool, compressed: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 10);
    out.push(if fin { 0x80 } else { 0 } | if compressed { 0x40 } else { 0 } | opcode);
    match payload.len() {
        n if n < 126 => out.push(n as u8),
        n if n < 65536 => {
            out.push(126);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            out.push(127);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(payload);
    out
}

/// `text` as one DEFLATE block sequence ending at a byte boundary, without
/// the four bytes every such sequence ends with.
fn deflated(compressor: &mut CompressorOxide, text: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; text.len() / 2 + 1024];
    let (mut read, mut written) = (0, 0);
    loop {
        if out.len() - written < 64 {
            out.resize(out.len() * 2, 0);
        }
        let step = miniz_oxide::deflate::stream::deflate(compressor, &text[read..], &mut out[written..], MZFlush::Sync);
        step.status.expect("deflate");
        read += step.bytes_consumed;
        written += step.bytes_written;
        if read == text.len() && written < out.len() {
            break;
        }
    }
    out.truncate(written);
    assert!(out.ends_with(&TAIL), "a flushed message ends with an empty stored block");
    out.truncate(written - TAIL.len());
    out
}

/// A compressed message's text. `Err` when the bytes are not DEFLATE, or
/// point back past what this inflater has seen.
fn inflated(inflater: &mut InflateState, compressed: &[u8]) -> Result<Vec<u8>, String> {
    let mut input = compressed.to_vec();
    input.extend_from_slice(&TAIL);
    let mut out = vec![0u8; input.len() * 4 + 1024];
    let (mut read, mut written) = (0, 0);
    loop {
        if written == out.len() {
            out.resize(out.len() * 2, 0);
        }
        let step = miniz_oxide::inflate::stream::inflate(inflater, &input[read..], &mut out[written..], MZFlush::Sync);
        read += step.bytes_consumed;
        written += step.bytes_written;
        match step.status {
            Ok(_) => {}
            // No progress with nothing left to read is the end, not a fault.
            Err(miniz_oxide::MZError::Buf) if read == input.len() => break,
            Err(e) => return Err(format!("{e:?}")),
        }
        if read == input.len() && written < out.len() {
            break;
        }
    }
    out.truncate(written);
    Ok(out)
}

fn raw_compressor() -> Box<CompressorOxide> {
    // Level 6 and no zlib wrapper, as the server's `Deflater(6, true)`.
    Box::new(CompressorOxide::new(create_comp_flags_from_zip_params(6, -15, 0)))
}

/// What the client sent, as the relay's reader hands it on.
enum FromClient {
    Text(String),
    Ping(Vec<u8>),
    Close,
}

/// Read the client's frames until it closes or breaks a rule.
async fn read_client(
    mut tcp: OwnedReadHalf,
    mut pending: Vec<u8>,
    agreed: bool,
    forgets: bool,
    seen: Arc<Seen>,
    to_relay: tokio::sync::mpsc::UnboundedSender<FromClient>,
) {
    let mut inflater = InflateState::new_boxed(DataFormat::Raw);
    // The message being put together: its payload so far, and whether its
    // first frame carried the compressed bit.
    let mut message: Option<(Vec<u8>, bool)> = None;
    loop {
        // Bytes are read as they come and frames are cut from them.
        let need = |pending: &[u8]| -> Option<(usize, usize)> {
            if pending.len() < 2 {
                return None;
            }
            let (header, length) = match pending[1] & 0x7f {
                126 if pending.len() >= 4 => (4, u16::from_be_bytes([pending[2], pending[3]]) as usize),
                127 if pending.len() >= 10 => (10, u64::from_be_bytes(pending[2..10].try_into().unwrap()) as usize),
                n if n < 126 => (2, n as usize),
                _ => return None,
            };
            (pending.len() >= header + 4 + length).then_some((header, length))
        };
        let (header, length) = loop {
            if let Some(found) = need(&pending) {
                break found;
            }
            let mut chunk = [0u8; 64 * 1024];
            match tcp.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => pending.extend_from_slice(&chunk[..n]),
            }
        };
        let (first, second) = (pending[0], pending[1]);
        if second & 0x80 == 0 {
            return seen.fault("a client's frame was not masked");
        }
        let mask: [u8; 4] = pending[header..header + 4].try_into().unwrap();
        let mut payload = pending[header + 4..header + 4 + length].to_vec();
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[i % 4];
        }
        pending.drain(..header + 4 + length);
        seen.wire_from_client.fetch_add((header + 4 + length) as u64, Ordering::SeqCst);

        let (fin, compressed, opcode) = (first & 0x80 != 0, first & 0x40 != 0, first & 0x0f);
        if first & 0x30 != 0 {
            return seen.fault("a client's frame set a reserved bit nobody agreed on");
        }
        if compressed && !agreed {
            return seen.fault("a client's frame was compressed though nothing was agreed");
        }
        match opcode {
            0x1 | 0x0 => {
                if opcode == 0x1 {
                    if message.is_some() {
                        return seen.fault("a new message began inside another");
                    }
                    message = Some((Vec::new(), compressed));
                } else if compressed {
                    return seen.fault("a continuation frame carried the compressed bit");
                }
                let Some((so_far, _)) = message.as_mut() else {
                    return seen.fault("a continuation frame continued nothing");
                };
                so_far.extend_from_slice(&payload);
                if !fin {
                    continue;
                }
                let (whole, was_compressed) = message.take().unwrap();
                let bytes = if was_compressed {
                    seen.compressed_from_client.fetch_add(1, Ordering::SeqCst);
                    let bytes = match inflated(&mut inflater, &whole) {
                        Ok(bytes) => bytes,
                        Err(e) => return seen.fault(format!("a client's message did not inflate: {e}")),
                    };
                    if forgets {
                        inflater.reset(DataFormat::Raw);
                    }
                    bytes
                } else {
                    seen.plain_from_client.fetch_add(1, Ordering::SeqCst);
                    whole
                };
                seen.text_from_client.fetch_add(bytes.len() as u64, Ordering::SeqCst);
                let Ok(text) = String::from_utf8(bytes) else {
                    return seen.fault("a client's text message was not UTF-8");
                };
                if to_relay.send(FromClient::Text(text)).is_err() {
                    return;
                }
            }
            0x8 => {
                let _ = to_relay.send(FromClient::Close);
                return;
            }
            0x9 | 0xA => {
                if compressed || !fin || length > 125 {
                    return seen.fault("a control frame was compressed, cut, or over 125 bytes");
                }
                if opcode == 0xA {
                    seen.pongs.lock().unwrap().push(payload);
                } else if to_relay.send(FromClient::Ping(payload)).is_err() {
                    return;
                }
            }
            other => return seen.fault(format!("a client's frame had opcode {other}")),
        }
    }
}

/// Write `bytes` to the client and count them.
async fn to_client(tcp: &mut OwnedWriteHalf, seen: &Seen, bytes: &[u8]) -> bool {
    seen.wire_to_client.fetch_add(bytes.len() as u64, Ordering::SeqCst);
    tcp.write_all(bytes).await.is_ok()
}

/// One client: the opening handshake, then every message carried between
/// it and the fake server until either side ends.
async fn serve(mut tcp: TcpStream, upstream: String, wire: Wire, seen: Arc<Seen>) {
    let mut head = Vec::new();
    let end = loop {
        if let Some(at) = head.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        let mut chunk = [0u8; 4096];
        match tcp.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&chunk[..n]),
        }
    };
    let pending = head.split_off(end);
    let request = String::from_utf8_lossy(&head).to_string();
    let header = |name: &str| {
        request.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim().eq_ignore_ascii_case(name).then(|| value.trim().to_string())
        })
    };
    let Some(key) = header("sec-websocket-key") else { return };
    let offer = header("sec-websocket-extensions");
    seen.offers.lock().unwrap().push(offer.clone());
    let offered = offer.as_deref().is_some_and(|o| o.contains("permessage-deflate"));
    let answer = wire.answer.filter(|_| offered);
    let mut response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n",
        derive_accept_key(key.as_bytes())
    );
    if let Some(answer) = answer {
        response.push_str(&format!("Sec-WebSocket-Extensions: {answer}\r\n"));
    }
    response.push_str("\r\n");
    if tcp.write_all(response.as_bytes()).await.is_err() {
        return;
    }
    let agreed = answer.is_some();

    let Ok((server, _)) = tokio_tungstenite::connect_async(upstream.as_str()).await else { return };
    let (mut to_server, mut from_server) = server.split();
    let (reader, mut writer) = tcp.into_split();
    let (heard, mut from_client) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(read_client(reader, pending, agreed, wire.forgets, seen.clone(), heard));

    let mut compressor = raw_compressor();
    let mut pings = 0u32;
    loop {
        tokio::select! {
            message = from_server.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    let before = seen.wire_to_client.load(Ordering::SeqCst);
                    seen.text_to_client.fetch_add(text.len() as u64, Ordering::SeqCst);
                    if agreed {
                        seen.compressed_to_client.fetch_add(1, Ordering::SeqCst);
                        let payload = deflated(&mut compressor, text.as_bytes());
                        if wire.forgets {
                            compressor.reset();
                        }
                        let pieces = wire.pieces.clamp(1, payload.len().max(1));
                        let each = payload.len().div_ceil(pieces).max(1);
                        let cuts: Vec<&[u8]> = if payload.is_empty() { vec![&[][..]] } else { payload.chunks(each).collect() };
                        for (n, piece) in cuts.iter().enumerate() {
                            let (first, last) = (n == 0, n + 1 == cuts.len());
                            let bytes = frame(last, first, if first { 0x1 } else { 0x0 }, piece);
                            if !to_client(&mut writer, &seen, &bytes).await {
                                return;
                            }
                            if wire.ping_between && !last {
                                pings += 1;
                                let ping = frame(true, false, 0x9, format!("between-{pings}").as_bytes());
                                if !to_client(&mut writer, &seen, &ping).await {
                                    return;
                                }
                            }
                        }
                    } else if !to_client(&mut writer, &seen, &frame(true, false, 0x1, text.as_bytes())).await {
                        return;
                    }
                    let took = seen.wire_to_client.load(Ordering::SeqCst) - before;
                    let mut largest = seen.largest_to_client.lock().unwrap();
                    if text.len() as u64 > largest.0 {
                        *largest = (text.len() as u64, took);
                    }
                }
                Some(Ok(Message::Pong(payload))) => {
                    if !to_client(&mut writer, &seen, &frame(true, false, 0xA, &payload)).await {
                        return;
                    }
                }
                // The library answers the fake server's own Pings.
                Some(Ok(Message::Ping(_) | Message::Binary(_) | Message::Frame(_))) => {}
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    let _ = to_client(&mut writer, &seen, &frame(true, false, 0x8, &1000u16.to_be_bytes())).await;
                    return;
                }
            },
            heard = from_client.recv() => match heard {
                Some(FromClient::Text(text)) => {
                    if to_server.send(Message::Text(text.into())).await.is_err() {
                        return;
                    }
                }
                Some(FromClient::Ping(payload)) => {
                    if to_server.send(Message::Ping(payload.into())).await.is_err() {
                        return;
                    }
                }
                Some(FromClient::Close) | None => {
                    let _ = to_server.close().await;
                    return;
                }
            },
        }
    }
}
