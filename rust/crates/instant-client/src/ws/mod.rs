//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  THE CLIENT'S OWN WEBSOCKET (RFC 6455, with RFC 7692)                       │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  The client's end of one WebSocket connection: frames read from the         │
//! │  network into messages, and messages written as frames.                     │
//! │                                                                             │
//! │    network ──▶ Reader ──▶ Event::Text(lent)    a message that fits the      │
//! │                 │                              read buffer, read in place   │
//! │                 └──────▶ Event::Text(owned)   a larger one, in one block    │
//! │                                               of its own                    │
//! │    Writer  ◀── text / ping / close            one frame each, masked        │
//! │                                                                             │
//! │  WHY NOT THE LIBRARY: tungstenite, which read and wrote the frames before,  │
//! │  has no extension and ends the socket on a frame with the compressed bit.   │
//! │  Instant's server compresses each message for a client that asks, and a     │
//! │  query's first result is megabytes of JSON that compress about sixteen to   │
//! │  one. The library still makes the opening request and reads its answer      │
//! │  (`handshake`), and its text type carries a message onward.                 │
//! │                                                                             │
//! │  MEMORY: a compressed frame is inflated as it arrives, 64 KiB of the wire   │
//! │  at a time, into one block sized from the part already inflated. The        │
//! │  compressed frame is never held whole, and megabytes of text are in         │
//! │  memory once. A large frame is never part of the read buffer, so the        │
//! │  connection keeps 64 KiB after it and not the frame's megabytes.            │
//! │                                                                             │
//! │  CLIENT ONLY: frames to the server are masked, a masked frame from it is    │
//! │  refused, and a message the client sends is one frame.                      │
//! │                                                                             │
//! │  TESTED BY: this file's tests, `deflate`'s, tests/socket_deflate.rs, and    │
//! │  every test that connects to the fake server.                               │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow -- crates/instant-client/src/ws/mod.rs │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod deflate;
mod handshake;

pub(crate) use handshake::{open, Opened, SocketWriter};

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tungstenite::{Bytes, Utf8Bytes};

use crate::connection::{SocketMeter, READ_BUFFER_SIZE, WRITE_BUFFER_SIZE};
use crate::failing::Cause;
use deflate::{Deflater, InflateError, Inflater};

/// The longest frame header a client writes: two bytes, eight of length,
/// four of mask.
const HEADER_ROOM: usize = 14;

/// The most a control frame (a Ping, a Pong, a Close) may carry.
const CONTROL_MOST: u64 = 125;

/// Why reading ended.
#[derive(Debug)]
pub(crate) enum ReadError {
    /// The connection ended and no Close frame came first.
    Reset,
    Io(std::io::Error),
    /// The server did what RFC 6455 or RFC 7692 does not allow.
    Protocol(String),
    /// A message of at least `size` bytes, over the client's `limit`.
    TooLarge {
        size: usize,
        limit: usize,
    },
}

impl ReadError {
    /// What it says of the way to the server.
    pub(crate) fn cause(&self) -> Cause {
        match self {
            ReadError::Reset => Cause::Link,
            ReadError::Io(error) => Cause::of_io(error.kind()),
            ReadError::Protocol(_) => Cause::Server,
            ReadError::TooLarge { .. } => Cause::Other,
        }
    }
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::Reset => write!(f, "Connection reset without closing handshake"),
            ReadError::Io(e) => write!(f, "IO error: {e}"),
            ReadError::Protocol(what) => write!(f, "WebSocket protocol error: {what}"),
            ReadError::TooLarge { size, limit } => write!(f, "a message of {size} bytes is over the limit of {limit}"),
        }
    }
}

impl From<InflateError> for ReadError {
    fn from(error: InflateError) -> Self {
        match error {
            InflateError::Corrupt(what) => ReadError::Protocol(format!("a compressed message did not inflate: {what}")),
            InflateError::TooLarge { size, limit } => ReadError::TooLarge { size, limit },
        }
    }
}

fn broke(rule: &str) -> ReadError {
    ReadError::Protocol(rule.to_string())
}

/// What the server sent.
pub(crate) enum Event<'a> {
    Text(Text<'a>),
    /// A binary message. Instant sends none; its bytes are not kept.
    Binary,
    /// A Ping and its payload, which the Pong carries back.
    Ping(&'a [u8]),
    Pong,
    Close,
}

/// A text message.
pub(crate) enum Text<'a> {
    /// One that fits the read buffer, where it lies. It is the reader's
    /// again at the next read.
    Lent(&'a str),
    /// A larger one, in a block of its own that the reader has let go of.
    Owned(Utf8Bytes),
}

/// The message a frame without the final bit began.
#[derive(Clone, Copy)]
struct Partial {
    text: bool,
    compressed: bool,
}

/// What [`Reader::advance`] found, before anything of the reader is lent.
enum Ready {
    /// A whole message that lies in the read buffer.
    InBuffer {
        at: usize,
        len: usize,
        text: bool,
    },
    /// A message put together, or inflated, in `Reader::message`.
    InMessage {
        text: bool,
    },
    /// A frame too large for the read buffer, read into a block of its own.
    Own {
        bytes: Vec<u8>,
        text: bool,
    },
    Ping {
        at: usize,
        len: usize,
    },
    Pong,
    Close,
}

struct Head {
    fin: bool,
    compressed: bool,
    opcode: u8,
    len: u64,
}

/// The reading half.
pub(crate) struct Reader<R> {
    io: R,
    /// What was read from the network and is not yet taken as frames:
    /// `buf[start..end]`.
    buf: Box<[u8]>,
    start: usize,
    end: usize,
    /// The server's messages are compressed (`Some` once that is agreed).
    inflater: Option<Inflater>,
    /// The message being put together from several frames, or inflated.
    message: Vec<u8>,
    /// The compressed payload of a message that came in several frames,
    /// until its last frame says how long it is.
    pieces: Vec<u8>,
    partial: Option<Partial>,
    limit: usize,
    meter: Arc<SocketMeter>,
}

impl<R: AsyncRead + Unpin> Reader<R> {
    pub(crate) fn new(io: R, limit: usize, meter: Arc<SocketMeter>) -> Self {
        Reader {
            io,
            buf: vec![0u8; READ_BUFFER_SIZE].into_boxed_slice(),
            start: 0,
            end: 0,
            inflater: None,
            message: Vec::new(),
            pieces: Vec::new(),
            partial: None,
            limit,
            meter,
        }
    }

    /// The server's next message, or what ended the reading.
    ///
    /// A lent text lies in this reader until the next call. This is not
    /// to be dropped half-way and called again: what it had read of a frame
    /// by then is gone.
    pub(crate) async fn next(&mut self) -> Result<Event<'_>, ReadError> {
        let ready = self.advance().await?;
        self.view(ready)
    }

    /// Read frames until one message is whole.
    async fn advance(&mut self) -> Result<Ready, ReadError> {
        loop {
            let head = self.head().await?;
            match head.opcode {
                0x8..=0xA => {
                    if !head.fin || head.compressed || head.len > CONTROL_MOST {
                        return Err(broke("a control frame was cut in two, compressed or over 125 bytes"));
                    }
                    let len = head.len as usize;
                    self.need(len).await?;
                    let at = self.start;
                    self.took(len);
                    return Ok(match head.opcode {
                        0x8 => Ready::Close,
                        0x9 => Ready::Ping { at, len },
                        _ => Ready::Pong,
                    });
                }
                0x1 | 0x2 => {
                    if self.partial.is_some() {
                        return Err(broke("a message began inside another"));
                    }
                    if head.compressed && self.inflater.is_none() {
                        return Err(broke("a frame is compressed, and no compression was agreed"));
                    }
                    let kind = Partial { text: head.opcode == 0x1, compressed: head.compressed };
                    self.pieces.clear();
                    if self.message.capacity() > 2 * READ_BUFFER_SIZE {
                        self.message = Vec::new();
                    }
                    self.message.clear();
                    if !head.fin {
                        self.partial = Some(kind);
                        self.piece(kind, head.len).await?;
                        continue;
                    }
                    if !kind.compressed {
                        return self.plain(head.len, kind.text).await;
                    }
                    self.inflate_frame(head.len).await?;
                    return Ok(Ready::InMessage { text: kind.text });
                }
                0x0 => {
                    let Some(kind) = self.partial else {
                        return Err(broke("a continuation frame continued nothing"));
                    };
                    if head.compressed {
                        return Err(broke("a continuation frame carried the compressed bit"));
                    }
                    self.piece(kind, head.len).await?;
                    if !head.fin {
                        continue;
                    }
                    self.partial = None;
                    if kind.compressed {
                        self.inflate_pieces()?;
                    }
                    return Ok(Ready::InMessage { text: kind.text });
                }
                other => return Err(ReadError::Protocol(format!("a frame of a kind nobody agreed on ({other:#x})"))),
            }
        }
    }

    /// Lend what `ready` names.
    fn view(&mut self, ready: Ready) -> Result<Event<'_>, ReadError> {
        fn lent(bytes: &[u8]) -> Result<Text<'_>, ReadError> {
            std::str::from_utf8(bytes).map(Text::Lent).map_err(|_| broke("a text message is not UTF-8"))
        }
        fn owned<'a>(bytes: Vec<u8>) -> Result<Text<'a>, ReadError> {
            Utf8Bytes::try_from(Bytes::from(bytes)).map(Text::Owned).map_err(|_| broke("a text message is not UTF-8"))
        }
        let text = match ready {
            Ready::Close => return Ok(Event::Close),
            Ready::Pong => return Ok(Event::Pong),
            Ready::Ping { at, len } => return Ok(Event::Ping(&self.buf[at..at + len])),
            Ready::InBuffer { text: false, .. } | Ready::InMessage { text: false } | Ready::Own { text: false, .. } => {
                return Ok(Event::Binary)
            }
            Ready::InBuffer { at, len, .. } => lent(&self.buf[at..at + len])?,
            Ready::Own { bytes, .. } => owned(bytes)?,
            // A message over what the read buffer holds is given away whole,
            // as a frame of that size is: megabytes are not kept here.
            Ready::InMessage { .. } if self.message.len() > READ_BUFFER_SIZE => {
                owned(std::mem::take(&mut self.message))?
            }
            Ready::InMessage { .. } => lent(&self.message)?,
        };
        let bytes = match &text {
            Text::Lent(text) => text.len(),
            Text::Owned(text) => text.len(),
        };
        self.meter.text_in.fetch_add(bytes as u64, Relaxed);
        Ok(Event::Text(text))
    }

    /// The next frame's header.
    async fn head(&mut self) -> Result<Head, ReadError> {
        loop {
            let have = &self.buf[self.start..self.end];
            if have.len() >= 2 {
                let (first, second) = (have[0], have[1]);
                let size = match second & 0x7f {
                    126 => 4,
                    127 => 10,
                    _ => 2,
                };
                if have.len() >= size {
                    if first & 0x30 != 0 {
                        return Err(broke("a frame sets a reserved bit nobody agreed on"));
                    }
                    if second & 0x80 != 0 {
                        return Err(broke("the server masked a frame"));
                    }
                    let len = match size {
                        4 => u16::from_be_bytes([have[2], have[3]]) as u64,
                        10 => {
                            u64::from_be_bytes([have[2], have[3], have[4], have[5], have[6], have[7], have[8], have[9]])
                        }
                        _ => (second & 0x7f) as u64,
                    };
                    self.took(size);
                    return Ok(Head {
                        fin: first & 0x80 != 0,
                        compressed: first & 0x40 != 0,
                        opcode: first & 0x0f,
                        len,
                    });
                }
            }
            self.fill().await?;
        }
    }

    /// `len` bytes of the buffer are taken as a frame's.
    fn took(&mut self, len: usize) {
        self.start += len;
        self.meter.wire_in.fetch_add(len as u64, Relaxed);
    }

    /// Read more from the network.
    async fn fill(&mut self) -> Result<(), ReadError> {
        if self.start == self.end {
            (self.start, self.end) = (0, 0);
        } else if self.end == self.buf.len() {
            self.buf.copy_within(self.start..self.end, 0);
            (self.start, self.end) = (0, self.end - self.start);
        }
        match self.io.read(&mut self.buf[self.end..]).await.map_err(ReadError::Io)? {
            0 => Err(ReadError::Reset),
            read => {
                self.end += read;
                Ok(())
            }
        }
    }

    /// Have `len` bytes, at most what the buffer holds, ready in it.
    async fn need(&mut self, len: usize) -> Result<(), ReadError> {
        while self.end - self.start < len {
            self.fill().await?;
        }
        Ok(())
    }

    /// `len` more bytes of a message that holds `held`: within the limit?
    fn within_limit(&self, held: usize, len: u64) -> Result<usize, ReadError> {
        match usize::try_from(len).ok().filter(|&len| len <= self.limit.saturating_sub(held)) {
            Some(len) => Ok(len),
            None => Err(ReadError::TooLarge {
                size: usize::try_from(len).unwrap_or(usize::MAX).saturating_add(held),
                limit: self.limit,
            }),
        }
    }

    /// A whole message in one frame, not compressed.
    async fn plain(&mut self, len: u64, text: bool) -> Result<Ready, ReadError> {
        let len = self.within_limit(0, len)?;
        if len <= self.buf.len() {
            self.need(len).await?;
            let at = self.start;
            self.took(len);
            return Ok(Ready::InBuffer { at, len, text });
        }
        // Too large for the buffer: one block of exactly its size, filled
        // from the network. What the buffer already holds of it goes first.
        let mut own = Vec::with_capacity(len);
        let buffered = self.end - self.start;
        own.extend_from_slice(&self.buf[self.start..self.end]);
        self.took(buffered);
        let mut rest = (&mut self.io).take((len - buffered) as u64);
        while own.len() < len {
            if rest.read_buf(&mut own).await.map_err(ReadError::Io)? == 0 {
                return Err(ReadError::Reset);
            }
        }
        self.meter.wire_in.fetch_add((len - buffered) as u64, Relaxed);
        Ok(Ready::Own { bytes: own, text })
    }

    /// One frame's payload of a message that comes in several.
    async fn piece(&mut self, kind: Partial, len: u64) -> Result<(), ReadError> {
        let held = if kind.compressed { self.pieces.len() } else { self.message.len() };
        let mut left = self.within_limit(held, len)?;
        while left > 0 {
            if self.start == self.end {
                self.fill().await?;
            }
            let take = left.min(self.end - self.start);
            let bytes = &self.buf[self.start..self.start + take];
            if kind.compressed {
                self.pieces.extend_from_slice(bytes);
            } else {
                self.message.extend_from_slice(bytes);
            }
            self.took(take);
            left -= take;
        }
        Ok(())
    }

    /// A whole compressed message in one frame of `len` bytes: inflated as
    /// it arrives, and never held compressed.
    async fn inflate_frame(&mut self, len: u64) -> Result<(), ReadError> {
        let Some(inflater) = self.inflater.as_mut() else {
            return Err(broke("a frame is compressed, and no compression was agreed"));
        };
        inflater.begin(Some(len));
        let mut left = len;
        while left > 0 {
            if self.start == self.end {
                self.fill().await?;
            }
            let take = left.min((self.end - self.start) as u64) as usize;
            if let Some(inflater) = self.inflater.as_mut() {
                inflater.feed(&self.buf[self.start..self.start + take], &mut self.message, self.limit)?;
            }
            self.took(take);
            left -= take as u64;
        }
        if let Some(inflater) = self.inflater.as_mut() {
            inflater.finish(&mut self.message, self.limit)?;
        }
        Ok(())
    }

    /// A compressed message that came in several frames, all read.
    fn inflate_pieces(&mut self) -> Result<(), ReadError> {
        let Some(inflater) = self.inflater.as_mut() else {
            return Err(broke("a frame is compressed, and no compression was agreed"));
        };
        inflater.begin(Some(self.pieces.len() as u64));
        inflater.feed(&self.pieces, &mut self.message, self.limit)?;
        inflater.finish(&mut self.message, self.limit)?;
        if self.pieces.capacity() > READ_BUFFER_SIZE {
            self.pieces = Vec::new();
        }
        Ok(())
    }
}

/// A Pong the client owes: the payload of the last Ping not yet answered.
///
/// The reading half hears the Ping and the writing half answers it. The
/// reader never waits for the writer (a reader that waits stops reading):
/// it leaves the payload here, and the next thing written carries the Pong
/// before it.
#[derive(Clone, Default)]
pub(crate) struct Pongs(Arc<std::sync::Mutex<Option<Vec<u8>>>>);

impl Pongs {
    pub(crate) fn owe(&self, payload: &[u8]) {
        if let Ok(mut owed) = self.0.lock() {
            *owed = Some(payload.to_vec());
        }
    }

    fn take(&self) -> Option<Vec<u8>> {
        self.0.lock().ok().and_then(|mut owed| owed.take())
    }
}

/// The writing half.
pub(crate) struct Writer<W> {
    io: W,
    /// The client's messages are compressed (`Some` once that is agreed).
    deflater: Option<Deflater>,
    /// Frames made and not yet written to the end: `out[written..]` is
    /// still to go. A write that was dropped half-way is finished by the
    /// next, so a frame is never cut short on the wire.
    out: Vec<u8>,
    written: usize,
    pongs: Pongs,
    meter: Arc<SocketMeter>,
}

impl<W: AsyncWrite + Unpin> Writer<W> {
    pub(crate) fn new(io: W, pongs: Pongs, meter: Arc<SocketMeter>) -> Self {
        Writer { io, deflater: None, out: Vec::new(), written: 0, pongs, meter }
    }

    /// Send one text message.
    pub(crate) async fn text(&mut self, text: &str) -> std::io::Result<()> {
        self.ready()?;
        let at = self.room();
        let compressed = match (&mut self.deflater, text.is_empty()) {
            (Some(deflater), false) => {
                deflater.message(text.as_bytes(), &mut self.out)?;
                true
            }
            _ => {
                self.out.extend_from_slice(text.as_bytes());
                false
            }
        };
        self.seal(at, 0x1, compressed)?;
        self.meter.text_out.fetch_add(text.len() as u64, Relaxed);
        self.write().await
    }

    /// Send a Ping.
    pub(crate) async fn ping(&mut self) -> std::io::Result<()> {
        self.ready()?;
        let at = self.room();
        self.seal(at, 0x9, false)?;
        self.write().await
    }

    /// Send the Pong that is owed, if one is.
    pub(crate) async fn answer_ping(&mut self) -> std::io::Result<()> {
        self.ready()?;
        self.write().await
    }

    /// Send a Close frame and end the writing.
    pub(crate) async fn close(&mut self) -> std::io::Result<()> {
        self.ready()?;
        let at = self.room();
        self.out.extend_from_slice(&1000u16.to_be_bytes());
        self.seal(at, 0x8, false)?;
        self.write().await?;
        self.io.shutdown().await
    }

    /// Before a frame is made: start `out` over when all of it is written,
    /// and put the Pong that is owed, if one is, first.
    fn ready(&mut self) -> std::io::Result<()> {
        if self.written == self.out.len() {
            self.out.clear();
            self.written = 0;
        }
        if let Some(payload) = self.pongs.take() {
            let at = self.room();
            self.out.extend_from_slice(&payload);
            self.seal(at, 0xA, false)?;
        }
        Ok(())
    }

    /// Begin a frame at the end of `out`: where its payload goes, with room
    /// for the longest header before it.
    fn room(&mut self) -> usize {
        let at = self.out.len() + HEADER_ROOM;
        self.out.resize(at, 0);
        at
    }

    /// The payload lies in `out[at..]`: mask it, and put the header right
    /// before it.
    fn seal(&mut self, at: usize, opcode: u8, compressed: bool) -> std::io::Result<()> {
        let len = self.out.len() - at;
        let mut mask = [0u8; 4];
        getrandom::getrandom(&mut mask).map_err(|e| std::io::Error::other(e.to_string()))?;
        for (n, byte) in self.out[at..].iter_mut().enumerate() {
            *byte ^= mask[n & 3];
        }
        let mut header = [0u8; HEADER_ROOM];
        header[0] = 0x80 | if compressed { 0x40 } else { 0 } | opcode;
        let size = match len {
            0..=125 => {
                header[1] = 0x80 | len as u8;
                2
            }
            126..=65535 => {
                header[1] = 0x80 | 126;
                header[2..4].copy_from_slice(&(len as u16).to_be_bytes());
                4
            }
            _ => {
                header[1] = 0x80 | 127;
                header[2..10].copy_from_slice(&(len as u64).to_be_bytes());
                10
            }
        };
        header[size..size + 4].copy_from_slice(&mask);
        let size = size + 4;
        // The header was given the most room it could need: close the gap.
        let frame = at - HEADER_ROOM;
        self.out[at - size..at].copy_from_slice(&header[..size]);
        self.out.copy_within(at - size.., frame);
        self.out.truncate(frame + size + len);
        Ok(())
    }

    /// Write what is in `out` to the end.
    async fn write(&mut self) -> std::io::Result<()> {
        while self.written < self.out.len() {
            let wrote = self.io.write(&self.out[self.written..]).await?;
            if wrote == 0 {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            self.written += wrote;
            self.meter.wire_out.fetch_add(wrote as u64, Relaxed);
        }
        self.io.flush().await?;
        if self.out.capacity() > WRITE_BUFFER_SIZE {
            self.out = Vec::new();
        } else {
            self.out.clear();
        }
        self.written = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::deflate::Agreed;
    use super::*;
    use tokio::io::{duplex, DuplexStream};

    const LIMIT: usize = 1 << 20;

    /// A frame as a server writes it: not masked.
    fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![first];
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

    const TEXT: u8 = 0x81;
    const COMPRESSED: u8 = 0x40;

    /// A reader over `bytes`, then the end of the connection.
    fn reader_of(bytes: Vec<u8>, compression: bool) -> Reader<DuplexStream> {
        let (mut server, client) = duplex(64);
        tokio::spawn(async move {
            let _ = server.write_all(&bytes).await;
        });
        let mut reader = Reader::new(client, LIMIT, Arc::default());
        reader.inflater = compression.then(Inflater::new);
        reader
    }

    /// What a reader makes of `bytes`: each message, then how reading ended.
    async fn heard(bytes: Vec<u8>, compression: bool) -> (Vec<String>, String) {
        let mut reader = reader_of(bytes, compression);
        let mut events = vec![];
        loop {
            match reader.next().await {
                Ok(Event::Text(Text::Lent(text))) => events.push(format!("lent:{text}")),
                Ok(Event::Text(Text::Owned(text))) => events.push(format!("owned:{} bytes", text.len())),
                Ok(Event::Binary) => events.push("binary".to_string()),
                Ok(Event::Ping(payload)) => events.push(format!("ping:{}", String::from_utf8_lossy(payload))),
                Ok(Event::Pong) => events.push("pong".to_string()),
                Ok(Event::Close) => events.push("close".to_string()),
                Err(e) => return (events, e.to_string()),
            }
        }
    }

    fn compressed(deflater: &mut Deflater, text: &str) -> Vec<u8> {
        let mut out = Vec::new();
        deflater.message(text.as_bytes(), &mut out).unwrap();
        out
    }

    fn a_deflater() -> Deflater {
        Deflater::new(Agreed { client_forgets: false, client_window_bits: 15 }).unwrap()
    }

    #[tokio::test]
    async fn plain_frames_are_read_as_messages_until_the_connection_ends() {
        let mut bytes = frame(TEXT, "caf\u{e9} \u{1f600}".as_bytes());
        bytes.extend(frame(0x89, b"are you there"));
        bytes.extend(frame(0x8A, b""));
        bytes.extend(frame(0x82, &[0xff, 0xfe]));
        // A message in three frames, with a Ping in the middle of it.
        bytes.extend(frame(0x01, b"one, "));
        bytes.extend(frame(0x89, b"inside"));
        bytes.extend(frame(0x00, b"two, "));
        bytes.extend(frame(0x80, b"three"));
        bytes.extend(frame(TEXT, b""));
        bytes.extend(frame(0x88, &1000u16.to_be_bytes()));
        let (events, end) = heard(bytes, false).await;
        assert_eq!(
            events,
            [
                "lent:caf\u{e9} \u{1f600}",
                "ping:are you there",
                "pong",
                "binary",
                "ping:inside",
                "lent:one, two, three",
                "lent:",
                "close"
            ]
        );
        assert_eq!(end, "Connection reset without closing handshake");
    }

    #[tokio::test]
    async fn a_frame_larger_than_the_read_buffer_is_handed_over_in_its_own_block() {
        let large = "y".repeat(3 * READ_BUFFER_SIZE + 17);
        let mut bytes = frame(TEXT, b"before");
        bytes.extend(frame(TEXT, large.as_bytes()));
        bytes.extend(frame(TEXT, b"after"));
        let mut reader = reader_of(bytes, false);
        assert!(matches!(reader.next().await, Ok(Event::Text(Text::Lent("before")))));
        let Ok(Event::Text(Text::Owned(text))) = reader.next().await else { panic!("the large frame") };
        assert_eq!(text.as_str(), large);
        assert!(AsRef::<Bytes>::as_ref(&text).is_unique(), "the reader keeps nothing of the block");
        assert!(matches!(reader.next().await, Ok(Event::Text(Text::Lent("after")))));
        assert_eq!(reader.buf.len(), READ_BUFFER_SIZE, "the read buffer is what it was");
    }

    #[tokio::test]
    async fn compressed_messages_are_inflated_in_one_frame_or_several() {
        let mut deflater = a_deflater();
        let small = "{\"op\":\"refresh-ok\",\"text\":\"\u{201c}quoted\u{201d}\"}";
        let large = "[\"row\",\"a-1\",\"a line of a transcript\",1],".repeat(20_000);
        let mut bytes = frame(TEXT | COMPRESSED, &compressed(&mut deflater, small));
        bytes.extend(frame(TEXT | COMPRESSED, &compressed(&mut deflater, &large)));
        // The same small message again, in three frames: the bit on the first only.
        let again = compressed(&mut deflater, small);
        let (one, rest) = again.split_at(2);
        let (two, three) = rest.split_at(rest.len() / 2);
        bytes.extend(frame(0x01 | COMPRESSED, one));
        bytes.extend(frame(0x00, two));
        bytes.extend(frame(0x80, three));
        // A message nobody compressed, on the same connection.
        bytes.extend(frame(TEXT, b"plain"));
        let (events, _) = heard(bytes, true).await;
        assert_eq!(
            events,
            [
                format!("lent:{small}"),
                format!("owned:{} bytes", large.len()),
                format!("lent:{small}"),
                "lent:plain".into()
            ]
        );
    }

    #[tokio::test]
    async fn what_the_rfcs_do_not_allow_ends_the_reading() {
        let masked = vec![0x81, 0x80 | 2, 1, 2, 3, 4, b'h' ^ 1, b'i' ^ 2];
        let cases: Vec<(Vec<u8>, bool, &str)> = vec![
            (frame(TEXT | COMPRESSED, b"x"), false, "no compression was agreed"),
            (frame(TEXT | 0x20, b"x"), true, "reserved bit"),
            (masked, false, "masked"),
            (frame(0x00, b"x"), false, "continued nothing"),
            ([frame(0x01, b"a"), frame(TEXT, b"b")].concat(), false, "inside another"),
            (
                [frame(0x01 | COMPRESSED, b"a"), frame(0x80 | COMPRESSED, b"b")].concat(),
                true,
                "continuation frame carried",
            ),
            (frame(0x09, b"cut"), false, "control frame"),
            (frame(0x89 | COMPRESSED, b"x"), true, "control frame"),
            (frame(0x89, &[b'p'; 126]), false, "control frame"),
            (frame(0x83, b"x"), false, "nobody agreed on"),
            (frame(TEXT, &[0xff, 0xfe]), false, "not UTF-8"),
            (frame(TEXT | COMPRESSED, &[0xff; 32]), true, "did not inflate"),
            (frame(TEXT, &vec![b'x'; LIMIT + 1]), false, "over the limit"),
            ([frame(0x01, &vec![b'x'; LIMIT]), frame(0x80, b"y")].concat(), false, "over the limit"),
            (frame(TEXT, b"cut sho")[..5].to_vec(), false, "reset"),
        ];
        for (bytes, compression, said) in cases {
            let (events, end) = heard(bytes, compression).await;
            assert!(events.is_empty(), "{said}: {events:?}");
            assert!(end.contains(said), "{said}: {end}");
        }
    }

    #[tokio::test]
    async fn a_message_that_inflates_past_the_limit_is_refused_with_its_size() {
        let bomb = compressed(&mut a_deflater(), &"x".repeat(4 * LIMIT));
        let mut reader = reader_of(frame(TEXT | COMPRESSED, &bomb), true);
        let Err(ReadError::TooLarge { size, limit }) = reader.next().await else { panic!("refused") };
        assert_eq!(limit, LIMIT);
        assert!(size > LIMIT && size <= LIMIT + 256, "refused as soon as it was over: {size}");
    }

    /// Read one client frame: its first byte, and its payload unmasked.
    async fn client_frame(server: &mut DuplexStream) -> (u8, Vec<u8>) {
        let mut head = [0u8; 2];
        server.read_exact(&mut head).await.unwrap();
        assert!(head[1] & 0x80 != 0, "a client's frame is masked");
        let len = match head[1] & 0x7f {
            126 => server.read_u16().await.unwrap() as usize,
            127 => server.read_u64().await.unwrap() as usize,
            n => n as usize,
        };
        let mut mask = [0u8; 4];
        server.read_exact(&mut mask).await.unwrap();
        let mut payload = vec![0u8; len];
        server.read_exact(&mut payload).await.unwrap();
        for (n, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[n & 3];
        }
        (head[0], payload)
    }

    #[tokio::test]
    async fn the_writer_masks_every_frame_and_sizes_its_header_by_the_payload() {
        let (mut server, client) = duplex(1 << 20);
        let meter = Arc::<SocketMeter>::default();
        let mut writer = Writer::new(client, Pongs::default(), meter.clone());
        let mut wire = 0;
        for len in [0usize, 1, 125, 126, 65535, 65536] {
            let text = "z".repeat(len);
            writer.text(&text).await.unwrap();
            let (first, payload) = client_frame(&mut server).await;
            assert_eq!(first, TEXT, "one final text frame, not compressed");
            assert_eq!(payload, text.as_bytes(), "{len}");
            wire += len
                + 4
                + if len < 126 {
                    2
                } else if len < 65536 {
                    4
                } else {
                    10
                };
        }
        writer.ping().await.unwrap();
        assert_eq!(client_frame(&mut server).await, (0x89, vec![]));
        writer.close().await.unwrap();
        assert_eq!(client_frame(&mut server).await, (0x88, 1000u16.to_be_bytes().to_vec()));
        let totals = meter.totals();
        assert_eq!(totals.wire_bytes_out as usize, wire + 6 + 8);
        assert_eq!(totals.text_bytes_out as usize, 1 + 125 + 126 + 65535 + 65536);
        assert!(writer.out.capacity() <= WRITE_BUFFER_SIZE, "what a large message took is not kept");
    }

    #[tokio::test]
    async fn the_writer_compresses_what_was_agreed_and_a_reader_inflates_it() {
        let (mut server, client) = duplex(1 << 20);
        let mut writer = Writer::new(client, Pongs::default(), Arc::default());
        writer.deflater = Some(a_deflater());
        let texts =
            ["{\"op\":\"transact\",\"title\":\"caf\u{e9}\"}", "{\"op\":\"transact\",\"title\":\"caf\u{e9}\"}", ""];
        let mut inflater = Inflater::new();
        for text in texts {
            writer.text(text).await.unwrap();
            let (first, payload) = client_frame(&mut server).await;
            if text.is_empty() {
                assert_eq!((first, payload), (TEXT, vec![]), "an empty message goes plain");
                continue;
            }
            assert_eq!(first, TEXT | COMPRESSED);
            let mut out = Vec::new();
            inflater.begin(Some(payload.len() as u64));
            inflater.feed(&payload, &mut out, LIMIT).unwrap();
            inflater.finish(&mut out, LIMIT).unwrap();
            assert_eq!(out, text.as_bytes());
        }
    }

    #[tokio::test]
    async fn an_owed_pong_goes_out_before_the_next_frame_with_the_pings_payload() {
        let (mut server, client) = duplex(1 << 20);
        let pongs = Pongs::default();
        let mut writer = Writer::new(client, pongs.clone(), Arc::default());
        pongs.owe(b"first");
        pongs.owe(b"newest");
        writer.text("after the pong").await.unwrap();
        assert_eq!(client_frame(&mut server).await, (0x8A, b"newest".to_vec()));
        assert_eq!(client_frame(&mut server).await, (TEXT, b"after the pong".to_vec()));
        // Nothing owed: nothing written.
        writer.answer_ping().await.unwrap();
        pongs.owe(b"alone");
        writer.answer_ping().await.unwrap();
        assert_eq!(client_frame(&mut server).await, (0x8A, b"alone".to_vec()));
    }

    #[tokio::test]
    async fn a_write_dropped_half_way_is_finished_by_the_next() {
        // A pipe that takes 100 bytes at a time: the first write cannot finish.
        let (mut server, client) = duplex(100);
        let mut writer = Writer::new(client, Pongs::default(), Arc::default());
        let first = "a".repeat(1000);
        let dropped = tokio::time::timeout(std::time::Duration::from_millis(50), writer.text(&first)).await;
        assert!(dropped.is_err(), "the write was still waiting when it was dropped");
        let reading = tokio::spawn(async move {
            let one = client_frame(&mut server).await;
            let two = client_frame(&mut server).await;
            (one, two)
        });
        writer.text("second").await.unwrap();
        let (one, two) = reading.await.unwrap();
        assert_eq!(one, (TEXT, first.into_bytes()));
        assert_eq!(two, (TEXT, b"second".to_vec()));
    }
}
