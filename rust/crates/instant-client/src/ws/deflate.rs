//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  COMPRESSED MESSAGES (RFC 7692, permessage-deflate)                         │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  What the two ends agree on in the opening handshake, and the two DEFLATE   │
//! │  streams of one connection: one that inflates the server's messages, one    │
//! │  that compresses the client's.                                              │
//! │                                                                             │
//! │    a message's text ──deflate, flushed──▶ …data… 00 00 ff ff                │
//! │                        sent without the last four bytes ──▶ the wire        │
//! │    the wire ──▶ payload + 00 00 ff ff ──inflate──▶ the message's text       │
//! │                                                                             │
//! │  Each stream lasts as long as the connection: a message may point back      │
//! │  into the 32 KiB before it, which is most of why small messages that        │
//! │  repeat each other shrink at all.                                           │
//! │                                                                             │
//! │  WHY THE OFFER HAS NO PARAMETER: Instant's server builds its side with      │
//! │  the "client" flag set, which swaps which of its two streams a              │
//! │  `*_no_context_takeover` parameter turns off. Offering none leaves both     │
//! │  streams as a browser's are, the path the server runs all day.              │
//! │                                                                             │
//! │  WHY THE INFLATER NEVER FORGETS: a peer that agreed to forget its window    │
//! │  never points back into it, so keeping ours is right for that peer and for  │
//! │  one that said it would forget and did not.                                 │
//! │                                                                             │
//! │  TESTED BY: this file's tests, `ws::tests`, tests/socket_deflate.rs         │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/src/ws/deflate.rs                                  │
//! └─────────────────────────────────────────────────────────────────────────────┘

use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};

/// The extension's name in `Sec-WebSocket-Extensions`, and the client's
/// whole offer.
pub(crate) const OFFER: &str = "permessage-deflate";

/// What a flushed DEFLATE stream ends with: an empty stored block. The
/// sender leaves it off and the receiver puts it back (RFC 7692, 7.2.1 and
/// 7.2.2).
const TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

/// What the server agreed to (RFC 7692, 7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Agreed {
    /// The client forgets its window after every message.
    pub(crate) client_forgets: bool,
    /// The largest window the client may compress with, as a power of two.
    /// 15 unless the server asked for less.
    pub(crate) client_window_bits: u8,
}

/// Read the server's `Sec-WebSocket-Extensions` values against the offer.
/// `Ok(None)`: the server declined, and every message is plain. `Err`: the
/// answer is one the client must end the connection on (RFC 6455, 4.1;
/// RFC 7692, 7.1).
pub(crate) fn agreed<'a>(offered: bool, values: impl Iterator<Item = &'a str>) -> Result<Option<Agreed>, String> {
    let mut found = None;
    for extension in values.flat_map(|value| value.split(',')) {
        let mut parts = extension.split(';').map(str::trim);
        let name = parts.next().unwrap_or("");
        if name.is_empty() {
            continue;
        }
        if !offered || !name.eq_ignore_ascii_case(OFFER) {
            return Err(format!("the server agreed to an extension the client did not offer: {name}"));
        }
        if found.is_some() {
            return Err("the server agreed to permessage-deflate twice".to_string());
        }
        let mut agreed = Agreed { client_forgets: false, client_window_bits: 15 };
        let mut seen: Vec<String> = Vec::new();
        for parameter in parts {
            let (key, value) = match parameter.split_once('=') {
                Some((key, value)) => (key.trim(), Some(value.trim().trim_matches('"'))),
                None => (parameter, None),
            };
            let key = key.to_ascii_lowercase();
            if seen.contains(&key) {
                return Err(format!("permessage-deflate: the server named {key} twice"));
            }
            let bits = |value: Option<&str>| {
                value
                    .and_then(|v| v.parse::<u8>().ok())
                    .filter(|bits| (8..=15).contains(bits))
                    .ok_or_else(|| format!("permessage-deflate: {key} needs a window of 8 to 15 bits"))
            };
            match (key.as_str(), value) {
                ("client_no_context_takeover", None) => agreed.client_forgets = true,
                // The server may forget its own window; the inflater's is kept.
                ("server_no_context_takeover", None) => {}
                // A smaller window on the server's side: the inflater's 32 KiB reads any.
                ("server_max_window_bits", value) => {
                    bits(value)?;
                }
                ("client_max_window_bits", value) => agreed.client_window_bits = bits(value)?,
                _ => {
                    return Err(format!(
                        "permessage-deflate: the server sent a parameter the client cannot read: {parameter}"
                    ))
                }
            }
            seen.push(key);
        }
        found = Some(agreed);
    }
    Ok(found)
}

/// Why a compressed message could not be read.
#[derive(Debug)]
pub(crate) enum InflateError {
    /// The payload is not DEFLATE, or points back past the window.
    Corrupt(String),
    /// The message is at least `size` bytes inflated, over `limit`.
    TooLarge { size: usize, limit: usize },
}

/// How much of a message must be inflated before its size is guessed from
/// it: the compressed bytes read so far.
const GUESS_AFTER: u64 = 32 * 1024;

/// The room a message's text starts with, at least.
const FIRST_ROOM: usize = 1024;

/// The server's messages, inflated: one stream for the whole connection.
pub(crate) struct Inflater {
    stream: Decompress,
    /// Compressed bytes of the message being read: how many so far, and how
    /// many in all (its payload and the four put back) when that is known.
    read: u64,
    total: Option<u64>,
    /// The last byte read ended a stream (a final block), and the next
    /// starts a new one.
    ended: bool,
}

impl Inflater {
    pub(crate) fn new() -> Self {
        Inflater { stream: Decompress::new(false), read: 0, total: None, ended: false }
    }

    /// A new message begins. `payload` is its compressed length, when the
    /// whole of it is known (one frame, or every frame already read).
    pub(crate) fn begin(&mut self, payload: Option<u64>) {
        self.read = 0;
        self.total = payload.map(|bytes| bytes + TAIL.len() as u64);
    }

    /// The message's last payload byte has been fed: put back the four
    /// bytes its sender left off.
    ///
    /// A sender that ends its stream with a final block is to write one
    /// byte after it, the start of the block these four complete (7.2.3.4).
    /// One that left the byte off has left nothing to complete: the four
    /// are not put back, or they would be read as the start of its next
    /// message.
    pub(crate) fn finish(&mut self, out: &mut Vec<u8>, limit: usize) -> Result<(), InflateError> {
        if self.ended {
            return Ok(());
        }
        self.feed(&TAIL, out, limit)
    }

    /// Inflate `input`, the next of the message's payload, onto the end of
    /// `out`. Returns with all of `input` read and all it made in `out`.
    ///
    /// `out` is grown here and nowhere else, so that megabytes are reserved
    /// once: see [`Inflater::room`].
    pub(crate) fn feed(&mut self, mut input: &[u8], out: &mut Vec<u8>, limit: usize) -> Result<(), InflateError> {
        loop {
            if out.len() == out.capacity() {
                // No room. Before megabytes are reserved, see whether there
                // is anything to put in them: a little is inflated aside.
                let mut aside = [0u8; 256];
                let (read, made) = self.step(input, Room::Aside(&mut aside))?;
                input = &input[read..];
                if made == 0 {
                    if input.is_empty() {
                        return Ok(());
                    }
                    if read == 0 {
                        return Err(InflateError::Corrupt("the stream makes no progress".to_string()));
                    }
                    continue;
                }
                if out.len() + made > limit {
                    return Err(InflateError::TooLarge { size: out.len() + made, limit });
                }
                let room = self.room(out.len() + made, limit);
                out.reserve_exact(room - out.len());
                out.extend_from_slice(&aside[..made]);
                continue;
            }
            let (read, made) = self.step(input, Room::Text(out))?;
            input = &input[read..];
            if input.is_empty() && out.len() < out.capacity() {
                // All read, and the inflater had room left: it holds nothing back.
                return Ok(());
            }
            if read == 0 && made == 0 {
                return Err(InflateError::Corrupt("the stream makes no progress".to_string()));
            }
        }
    }

    /// One call of the inflater: how many bytes it read and how many it made.
    fn step(&mut self, input: &[u8], room: Room<'_>) -> Result<(usize, usize), InflateError> {
        let (read_before, made_before) = (self.stream.total_in(), self.stream.total_out());
        let status = match room {
            Room::Aside(aside) => self.stream.decompress(input, aside, FlushDecompress::Sync),
            Room::Text(out) => self.stream.decompress_vec(input, out, FlushDecompress::Sync),
        }
        .map_err(|e| InflateError::Corrupt(e.to_string()))?;
        let read = (self.stream.total_in() - read_before) as usize;
        let made = (self.stream.total_out() - made_before) as usize;
        self.read += read as u64;
        if read > 0 {
            self.ended = false;
        }
        if status == Status::StreamEnd {
            // The sender ended its stream with a final block, as the RFC
            // lets it (7.2.3.4). What follows is a new stream.
            self.stream.reset(false);
            self.ended = true;
        }
        Ok((read, made))
    }

    /// How large to make a text that holds `held` bytes and is full.
    ///
    /// A query's result is megabytes of rows that resemble each other, so
    /// once a part of it is inflated the rest can be guessed: the same ratio
    /// over the compressed bytes still to come, and an eighth more. One
    /// reservation then holds the whole text, where doubling reserves up to
    /// twice the text and as much again on the way there. A guess that fell
    /// short is made again from more of the message. Before enough is read
    /// to guess from, or when the message's length is not known, the room
    /// doubles.
    fn room(&self, held: usize, limit: usize) -> usize {
        let room = match self.total {
            Some(total) if self.read >= GUESS_AFTER => {
                let all = (held as u128 * total.max(self.read) as u128 / self.read as u128) as usize;
                all.saturating_add(all / 8).saturating_add(4096)
            }
            _ => held.saturating_mul(2).max(FIRST_ROOM),
        };
        room.min(limit).max(held)
    }
}

/// Where a step's output goes.
enum Room<'a> {
    Aside(&'a mut [u8]),
    Text(&'a mut Vec<u8>),
}

/// The client's messages, compressed: one stream for the whole connection.
pub(crate) struct Deflater {
    stream: Compress,
    forgets: bool,
}

impl Deflater {
    /// A compressor for what was agreed. `None` when the server asked for a
    /// window smaller than this one compresses with: the client's messages
    /// then go out plain, which either end may always do.
    pub(crate) fn new(agreed: Agreed) -> Option<Self> {
        (agreed.client_window_bits == 15)
            .then(|| Deflater { stream: Compress::new(Compression::default(), false), forgets: agreed.client_forgets })
    }

    /// Put `text`, compressed, on the end of `out`: a message's payload.
    pub(crate) fn message(&mut self, text: &[u8], out: &mut Vec<u8>) -> std::io::Result<()> {
        if text.is_empty() {
            // An empty message is the one byte an empty block begins with (7.2.3.6).
            out.push(0x00);
            return Ok(());
        }
        let start = out.len();
        let mut input = text;
        out.reserve(text.len() / 4 + 64);
        loop {
            // Room for a flush's last bytes, so that a flush is never
            // written twice (zlib asks for more than six).
            if out.capacity() - out.len() < 64 {
                out.reserve((out.len() - start).max(256));
            }
            let read_before = self.stream.total_in();
            self.stream
                .compress_vec(input, out, FlushCompress::Sync)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            input = &input[(self.stream.total_in() - read_before) as usize..];
            if input.is_empty() && out.len() < out.capacity() {
                break;
            }
        }
        if !out[start..].ends_with(&TAIL) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "a flushed DEFLATE stream did not end with an empty stored block",
            ));
        }
        out.truncate(out.len() - TAIL.len());
        if self.forgets {
            self.stream.reset();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agreed_of(answer: &str) -> Result<Option<Agreed>, String> {
        agreed(true, [answer].into_iter())
    }

    #[test]
    fn an_answer_is_read_parameter_by_parameter() {
        let plain = Agreed { client_forgets: false, client_window_bits: 15 };
        assert_eq!(agreed(true, [].into_iter()), Ok(None), "no header: declined");
        assert_eq!(agreed_of("permessage-deflate"), Ok(Some(plain)));
        assert_eq!(agreed_of("Permessage-Deflate ; server_no_context_takeover"), Ok(Some(plain)));
        assert_eq!(agreed_of("permessage-deflate; server_max_window_bits=10"), Ok(Some(plain)));
        assert_eq!(
            agreed_of("permessage-deflate; client_no_context_takeover; client_max_window_bits=\"12\""),
            Ok(Some(Agreed { client_forgets: true, client_window_bits: 12 }))
        );
        for refused in [
            "x-webkit-deflate-frame",
            "permessage-deflate, permessage-deflate",
            "permessage-deflate; server_max_window_bits",
            "permessage-deflate; server_max_window_bits=7",
            "permessage-deflate; client_max_window_bits=16",
            "permessage-deflate; client_no_context_takeover=1",
            "permessage-deflate; client_no_context_takeover; client_no_context_takeover",
            "permessage-deflate; something_new",
        ] {
            assert!(agreed_of(refused).is_err(), "{refused}");
        }
        assert!(agreed(false, ["permessage-deflate"].into_iter()).is_err(), "not offered, yet agreed to");
    }

    #[test]
    fn a_window_smaller_than_the_compressors_means_plain_messages() {
        assert!(Deflater::new(Agreed { client_forgets: false, client_window_bits: 15 }).is_some());
        assert!(Deflater::new(Agreed { client_forgets: true, client_window_bits: 10 }).is_none());
    }

    fn sent(deflater: &mut Deflater, text: &str) -> Vec<u8> {
        let mut out = Vec::new();
        deflater.message(text.as_bytes(), &mut out).unwrap();
        out
    }

    fn read(inflater: &mut Inflater, payload: &[u8], limit: usize) -> Result<String, InflateError> {
        let mut out = Vec::new();
        inflater.begin(Some(payload.len() as u64));
        // In pieces of 1,000 bytes, as a socket hands a frame over.
        for piece in payload.chunks(1000) {
            inflater.feed(piece, &mut out, limit)?;
        }
        inflater.finish(&mut out, limit)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn messages_that_point_back_into_each_other_come_back_as_written() {
        let agreed = Agreed { client_forgets: false, client_window_bits: 15 };
        let (mut deflater, mut inflater) = (Deflater::new(agreed).unwrap(), Inflater::new());
        let texts = [
            "{\"op\":\"init\",\"app-id\":\"an-app\"}".to_string(),
            "{\"op\":\"init\",\"app-id\":\"an-app\"}".to_string(),
            String::new(),
            "\u{201c}curly\u{201d} \u{1f600} \u{65e5}\u{672c}".repeat(5000),
            "x".to_string(),
        ];
        let payloads: Vec<Vec<u8>> = texts.iter().map(|text| sent(&mut deflater, text)).collect();
        assert!(payloads[1].len() < payloads[0].len() / 2, "the second points back into the first");
        assert_eq!(payloads[2], [0x00], "an empty message is one byte");
        for (text, payload) in texts.iter().zip(&payloads) {
            assert_eq!(&read(&mut inflater, payload, 1 << 20).unwrap(), text);
        }
    }

    #[test]
    fn a_compressor_that_forgets_can_be_read_by_an_inflater_that_never_saw_the_message_before() {
        let agreed = Agreed { client_forgets: true, client_window_bits: 15 };
        let mut deflater = Deflater::new(agreed).unwrap();
        let first = sent(&mut deflater, "the same words, twice over");
        let second = sent(&mut deflater, "the same words, twice over");
        assert_eq!(first, second, "nothing of the first is left to point back into");
        assert_eq!(read(&mut Inflater::new(), &second, 1 << 20).unwrap(), "the same words, twice over");
    }

    #[test]
    fn megabytes_of_rows_are_reserved_once_and_not_by_doubling() {
        // Rows that resemble each other, each with sixteen digits that do not.
        let rows: String = (0..150_000u64)
            .map(|n| {
                format!(
                    "[\"row-{n:06}\",\"a-1\",\"line {:016x} of a transcript\",1],",
                    n.wrapping_mul(0x9e37_79b9_7f4a_7c15)
                )
            })
            .collect();
        let agreed = Agreed { client_forgets: false, client_window_bits: 15 };
        let payload = sent(&mut Deflater::new(agreed).unwrap(), &rows);
        assert!(payload.len() as u64 > 8 * GUESS_AFTER, "enough to guess from: {}", payload.len());

        let mut inflater = Inflater::new();
        let mut out = Vec::new();
        let mut reservations = Vec::new();
        inflater.begin(Some(payload.len() as u64));
        for piece in payload.chunks(64 * 1024).chain([&TAIL[..]]) {
            inflater.feed(piece, &mut out, 256 << 20).unwrap();
            if reservations.last() != Some(&out.capacity()) {
                reservations.push(out.capacity());
            }
        }
        assert_eq!(out, rows.as_bytes());
        let last = *reservations.last().unwrap();
        println!(
            "MEASURED {} bytes of rows from {} compressed: reservations {reservations:?}",
            rows.len(),
            payload.len()
        );
        assert!(last < rows.len() + rows.len() / 4, "the last reservation is within a quarter of the text: {last}");
        let on_the_way: usize = reservations.iter().filter(|&&room| room < rows.len()).sum();
        assert!(on_the_way < rows.len() / 4, "what was reserved on the way there is small: {reservations:?}");
    }

    #[test]
    fn a_message_is_refused_at_the_limit_and_not_after_it_is_all_inflated() {
        let agreed = Agreed { client_forgets: false, client_window_bits: 15 };
        let payload = sent(&mut Deflater::new(agreed).unwrap(), &"x".repeat(8 << 20));
        assert!(payload.len() < 64 * 1024);
        let mut out = Vec::new();
        let mut inflater = Inflater::new();
        inflater.begin(Some(payload.len() as u64));
        let refused = inflater.feed(&payload, &mut out, 100_000).unwrap_err();
        assert!(matches!(refused, InflateError::TooLarge { size, limit: 100_000 } if size > 100_000), "{refused:?}");
        assert!(out.capacity() <= 100_000, "nothing past the limit was reserved: {}", out.capacity());
    }

    #[test]
    fn bytes_that_are_not_deflate_are_refused() {
        let refused = read(&mut Inflater::new(), &[0xff; 64], 1 << 20).unwrap_err();
        assert!(matches!(refused, InflateError::Corrupt(_)), "{refused:?}");
    }

    #[test]
    fn a_stream_its_sender_ended_is_followed_by_a_new_one() {
        let agreed = Agreed { client_forgets: false, client_window_bits: 15 };
        // "Hello" in a final block and the byte after it, as the RFC gives
        // the message (7.2.3.4).
        let hello = [0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00];
        let mut inflater = Inflater::new();
        assert_eq!(read(&mut inflater, &hello, 1 << 20).unwrap(), "Hello");
        let next = sent(&mut Deflater::new(agreed).unwrap(), "and the next message");
        assert_eq!(read(&mut inflater, &next, 1 << 20).unwrap(), "and the next message");

        // A sender that leaves the byte off is read as well, and so is its
        // next message.
        let mut ender = Compress::new(Compression::default(), false);
        let mut ended = Vec::with_capacity(256);
        ender.compress_vec(b"ended with a final block", &mut ended, FlushCompress::Finish).unwrap();
        let mut inflater = Inflater::new();
        assert_eq!(read(&mut inflater, &ended, 1 << 20).unwrap(), "ended with a final block");
        let next = sent(&mut Deflater::new(agreed).unwrap(), "and the next message");
        assert_eq!(read(&mut inflater, &next, 1 << 20).unwrap(), "and the next message");
        // The same two again, on the one inflater: no state is left over.
        assert_eq!(read(&mut inflater, &hello, 1 << 20).unwrap(), "Hello");
        assert_eq!(read(&mut inflater, &ended, 1 << 20).unwrap(), "ended with a final block");
    }
}
