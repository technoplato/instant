//! Reading a compressed body: raw DEFLATE (RFC 1951), and SHA-256 for the
//! proof that every body read was kept.
//!
//! The Swift client stores a write's body compressed. Reading one is the
//! only use this crate has for either, so both are written out here, small
//! and slow, in place of a dependency every client would link: a body is a
//! few kilobytes and is read once, when a store is brought across.

/// What is wrong with a compressed body.
pub(crate) type Corrupt = &'static str;

/// The most a body may inflate to: 256 MiB. A length above it is taken for
/// damage, not for a body.
const MOST: usize = 256 << 20;

struct Bits<'a> {
    data: &'a [u8],
    at: usize,
    held: u32,
    count: u32,
}

impl Bits<'_> {
    /// The next `need` bits (at most 16), lowest first.
    fn take(&mut self, need: u32) -> Result<u32, Corrupt> {
        while self.count < need {
            let byte = *self
                .data
                .get(self.at)
                .ok_or("the compressed body ends early")?;
            self.at += 1;
            self.held |= u32::from(byte) << self.count;
            self.count += 8;
        }
        let value = self.held & ((1u32 << need) - 1);
        self.held >>= need;
        self.count -= need;
        Ok(value)
    }

    /// Drop what is left of the current byte.
    fn to_byte_boundary(&mut self) {
        self.held = 0;
        self.count = 0;
    }
}

/// A canonical Huffman code: how many codes there are of each length, and
/// the symbols in the order of their codes.
struct Code {
    count: [u16; 16],
    symbol: Vec<u16>,
}

impl Code {
    /// The code these lengths describe. `Err` when they describe more codes
    /// than the lengths have room for.
    fn of(lengths: &[u8]) -> Result<Code, Corrupt> {
        let mut count = [0u16; 16];
        for &len in lengths {
            count[usize::from(len)] += 1;
        }
        let mut left: i32 = 1;
        for len in 1..16 {
            left <<= 1;
            left -= i32::from(count[len]);
            if left < 0 {
                return Err("a code table in the compressed body is over-subscribed");
            }
        }
        let mut offset = [0u16; 16];
        for len in 1..15 {
            offset[len + 1] = offset[len] + count[len];
        }
        let mut symbol = vec![0u16; lengths.len()];
        for (sym, &len) in lengths.iter().enumerate() {
            if len != 0 {
                symbol[usize::from(offset[usize::from(len)])] = sym as u16;
                offset[usize::from(len)] += 1;
            }
        }
        Ok(Code { count, symbol })
    }

    /// Read one symbol, a bit at a time.
    fn read(&self, bits: &mut Bits<'_>) -> Result<u16, Corrupt> {
        let (mut code, mut first, mut index) = (0i32, 0i32, 0i32);
        for len in 1..16 {
            code |= bits.take(1)? as i32;
            let count = i32::from(self.count[len]);
            if code - count < first {
                return Ok(self.symbol[(index + (code - first)) as usize]);
            }
            index += count;
            first += count;
            first <<= 1;
            code <<= 1;
        }
        Err("a code in the compressed body matches no symbol")
    }
}

const LENGTH_BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LENGTH_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
const DISTANCE_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DISTANCE_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];
/// The order a dynamic block lists its code-length code in.
const ORDER: [usize; 19] = [
    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
];

/// One block's literals and copies, into `out`, which may reach `limit`.
fn block(
    bits: &mut Bits<'_>,
    out: &mut Vec<u8>,
    limit: usize,
    lengths: &Code,
    distances: &Code,
) -> Result<(), Corrupt> {
    loop {
        let symbol = lengths.read(bits)?;
        match symbol {
            0..=255 => {
                if out.len() >= limit {
                    return Err("the compressed body is longer than it says");
                }
                out.push(symbol as u8);
            }
            256 => return Ok(()),
            257..=285 => {
                let at = usize::from(symbol - 257);
                let len =
                    usize::from(LENGTH_BASE[at]) + bits.take(u32::from(LENGTH_EXTRA[at]))? as usize;
                let at = usize::from(distances.read(bits)?);
                if at >= 30 {
                    return Err("a copy in the compressed body reaches too far back");
                }
                let distance = usize::from(DISTANCE_BASE[at])
                    + bits.take(u32::from(DISTANCE_EXTRA[at]))? as usize;
                if distance > out.len() {
                    return Err("a copy in the compressed body starts before the body");
                }
                if out.len() + len > limit {
                    return Err("the compressed body is longer than it says");
                }
                // A copy may overlap what it writes: byte by byte.
                let from = out.len() - distance;
                for i in 0..len {
                    out.push(out[from + i]);
                }
            }
            _ => return Err("a symbol in the compressed body is not one DEFLATE has"),
        }
    }
}

fn fixed_codes() -> (Code, Code) {
    let mut lengths = [0u8; 288];
    for (symbol, len) in lengths.iter_mut().enumerate() {
        *len = match symbol {
            0..=143 => 8,
            144..=255 => 9,
            256..=279 => 7,
            _ => 8,
        };
    }
    // Neither table can be over-subscribed: these lengths are the format's.
    let literal = Code::of(&lengths).expect("the fixed literal code");
    let distance = Code::of(&[5u8; 30]).expect("the fixed distance code");
    (literal, distance)
}

fn dynamic_codes(bits: &mut Bits<'_>) -> Result<(Code, Code), Corrupt> {
    let literals = bits.take(5)? as usize + 257;
    let distances = bits.take(5)? as usize + 1;
    let listed = bits.take(4)? as usize + 4;
    if literals > 286 || distances > 30 {
        return Err("a block of the compressed body names more codes than DEFLATE has");
    }
    let mut lengths = [0u8; 19];
    for &place in ORDER.iter().take(listed) {
        lengths[place] = bits.take(3)? as u8;
    }
    let length_code = Code::of(&lengths)?;

    let mut all = [0u8; 286 + 30];
    let mut index = 0;
    while index < literals + distances {
        let symbol = length_code.read(bits)?;
        let (value, repeat) = match symbol {
            0..=15 => {
                all[index] = symbol as u8;
                index += 1;
                continue;
            }
            16 => {
                if index == 0 {
                    return Err(
                        "a code table in the compressed body repeats a length it has not given",
                    );
                }
                (all[index - 1], 3 + bits.take(2)? as usize)
            }
            17 => (0, 3 + bits.take(3)? as usize),
            _ => (0, 11 + bits.take(7)? as usize),
        };
        if index + repeat > literals + distances {
            return Err("a code table in the compressed body runs past its end");
        }
        for slot in &mut all[index..index + repeat] {
            *slot = value;
        }
        index += repeat;
    }
    if all[256] == 0 {
        return Err("a block of the compressed body has no end code");
    }
    Ok((
        Code::of(&all[..literals])?,
        Code::of(&all[literals..literals + distances])?,
    ))
}

/// Inflate raw DEFLATE to exactly `expected` bytes. Anything else, more
/// bytes or fewer or a stream that does not parse, is an error: a body is
/// never returned in part.
pub(crate) fn inflate(input: &[u8], expected: usize) -> Result<Vec<u8>, Corrupt> {
    if expected > MOST {
        return Err("the compressed body says it is larger than a body can be");
    }
    let mut bits = Bits {
        data: input,
        at: 0,
        held: 0,
        count: 0,
    };
    let mut out = Vec::with_capacity(expected);
    loop {
        let last = bits.take(1)? == 1;
        match bits.take(2)? {
            0 => {
                bits.to_byte_boundary();
                let header = input
                    .get(bits.at..bits.at + 4)
                    .ok_or("the compressed body ends early")?;
                let len = usize::from(u16::from_le_bytes([header[0], header[1]]));
                let check = u16::from_le_bytes([header[2], header[3]]);
                if len as u16 != !check {
                    return Err("a stored block of the compressed body has a damaged length");
                }
                bits.at += 4;
                let bytes = input
                    .get(bits.at..bits.at + len)
                    .ok_or("the compressed body ends early")?;
                if out.len() + len > expected {
                    return Err("the compressed body is longer than it says");
                }
                out.extend_from_slice(bytes);
                bits.at += len;
            }
            1 => {
                let (literal, distance) = fixed_codes();
                block(&mut bits, &mut out, expected, &literal, &distance)?;
            }
            2 => {
                let (literal, distance) = dynamic_codes(&mut bits)?;
                block(&mut bits, &mut out, expected, &literal, &distance)?;
            }
            _ => return Err("a block of the compressed body is of no kind DEFLATE has"),
        }
        if last {
            break;
        }
    }
    if out.len() != expected {
        return Err("the compressed body is shorter than it says");
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// SHA-256 (FIPS 180-4)
// ---------------------------------------------------------------------------

const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// SHA-256 of bytes given in pieces.
pub(crate) struct Sha256 {
    state: [u32; 8],
    block: [u8; 64],
    filled: usize,
    length: u64,
}

impl Sha256 {
    pub(crate) fn new() -> Sha256 {
        Sha256 {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            block: [0; 64],
            filled: 0,
            length: 0,
        }
    }

    pub(crate) fn update(&mut self, mut bytes: &[u8]) {
        self.length += bytes.len() as u64;
        while !bytes.is_empty() {
            let take = (64 - self.filled).min(bytes.len());
            self.block[self.filled..self.filled + take].copy_from_slice(&bytes[..take]);
            self.filled += take;
            bytes = &bytes[take..];
            if self.filled == 64 {
                self.compress();
                self.filled = 0;
            }
        }
    }

    fn compress(&mut self) {
        let mut w = [0u32; 64];
        for (i, word) in self.block.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let choose = (e & f) ^ (!e & g);
            let t1 = h
                .wrapping_add(s1)
                .wrapping_add(choose)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let majority = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(majority);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (state, value) in self.state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *state = state.wrapping_add(value);
        }
    }

    /// The digest, as 64 hexadecimal digits.
    pub(crate) fn hex(mut self) -> String {
        let bit_length = self.length.wrapping_mul(8);
        self.update(&[0x80]);
        while self.filled != 56 {
            self.update(&[0]);
        }
        self.update(&bit_length.to_be_bytes());
        self.state
            .iter()
            .map(|word| format!("{word:08x}"))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    /// `bytes` as one stored block per 65,535 of them.
    fn stored(bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut chunks = bytes.chunks(65_535).peekable();
        if chunks.peek().is_none() {
            return vec![1, 0, 0, 0xff, 0xff];
        }
        while let Some(chunk) = chunks.next() {
            out.push(u8::from(chunks.peek().is_none()));
            out.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
            out.extend_from_slice(&(!(chunk.len() as u16)).to_le_bytes());
            out.extend_from_slice(chunk);
        }
        out
    }

    #[test]
    fn a_block_of_fixed_codes_inflates_to_its_text() {
        // `{"createdAt":{"milliseconds":7}}`, as zlib writes it raw.
        let packed = unhex("ab564a2e4a4d2c494d712c51b2aa56cacdccc9c92c4e4dcecf4b2956b232afad0500");
        let text = br#"{"createdAt":{"milliseconds":7}}"#;
        assert_eq!(inflate(&packed, text.len()).unwrap(), text);
    }

    #[test]
    fn a_copy_that_overlaps_what_it_writes_repeats_it() {
        // 300 of "ab" then 500 of "c": each run is one short copy of itself.
        let packed = unhex("4b4c4a1c85a390ea3079148c380000");
        let mut text = b"ab".repeat(300);
        text.extend(vec![b'c'; 500]);
        assert_eq!(inflate(&packed, text.len()).unwrap(), text);
    }

    #[test]
    fn stored_blocks_come_back_as_they_were_across_more_than_one_block() {
        let text: Vec<u8> = (0..150_000u32).map(|n| (n % 251) as u8).collect();
        assert_eq!(inflate(&stored(&text), text.len()).unwrap(), text);
        assert_eq!(inflate(&stored(b""), 0).unwrap(), b"");
    }

    #[test]
    fn a_body_of_another_length_than_it_says_is_refused_whole() {
        let packed = unhex("ab564a2e4a4d2c494d712c51b2aa56cacdccc9c92c4e4dcecf4b2956b232afad0500");
        assert!(inflate(&packed, 31).is_err(), "longer than it says");
        assert!(inflate(&packed, 33).is_err(), "shorter than it says");
        assert!(inflate(&packed[..20], 32).is_err(), "cut short");
        assert!(inflate(&[0x07], 1).is_err(), "a block of no kind");
        assert!(inflate(&[], 0).is_err(), "nothing at all");
        assert!(
            inflate(&stored(b"abc"), MOST + 1).is_err(),
            "a length no body has"
        );
        // A stored block whose two lengths disagree.
        assert!(inflate(&[1, 3, 0, 0, 0, b'a', b'b', b'c'], 3).is_err());
        // A fixed block whose first symbol is a copy of three bytes from one
        // byte back, before the body holds any.
        assert!(inflate(&[0x03, 0x02, 0x00], 3).is_err());
    }

    #[test]
    fn sha_256_gives_the_standards_digests() {
        let digest = |bytes: &[u8]| {
            let mut sha = Sha256::new();
            sha.update(bytes);
            sha.hex()
        };
        assert_eq!(
            digest(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            digest(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            digest(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
        // In pieces, across a block's edge: a million of "a".
        let mut sha = Sha256::new();
        for _ in 0..10_000 {
            sha.update(&[b'a'; 100]);
        }
        assert_eq!(
            sha.hex(),
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
        );
    }
}
