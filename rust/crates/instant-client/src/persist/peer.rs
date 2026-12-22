//! Rows from a peer that is trusted, kept as the one piece they came in.
//!
//! ```text
//!   a result on disk, large         query_entities: one row an entity
//!        ▲
//!        │ read through, newest piece first
//!   peer_segments: one row a delta ◀── apply_peer_delta ── a frame of rows,
//!        │                                                 sorted by the sender
//!        └─ fold_peer_segments (later, off the launch) ──▶ query_entities
//! ```
//!
//! A device that starts with no server asks a peer it trusts (the user's own
//! other device) for what changed since the result it holds. Writing those
//! rows the way a server's change is written costs one statement a row, each
//! finding its place in the table: thousands of rows are milliseconds before
//! the first of them can be read.
//!
//! Here the frame is kept whole. The sender sorts the rows by id and puts an
//! index in front, so the receiver checks the frame once (its sum, that the
//! ids rise), keeps it as one value in one transaction, and reads from it
//! where it lies: a row is found by halving the index, with nothing decoded
//! and nothing copied. A read asks the pieces, newest first, and then the
//! result's own rows. The count of the result is kept, and the frame says how
//! many rows it adds and removes, so the count is known without reading.
//!
//! Where a frame is kept depends on its size. A small one is a value in its
//! row. One of [`PEER_FILE_MIN`] bytes or more is a file in a folder beside
//! the store, and its row holds its length and its sum: SQLite writes a
//! large value to its log a page at a time, two writes a page, and a launch
//! that takes a megabyte from a peer would wait for hundreds of them, where
//! a file takes it in one.
//!
//! ```text
//!   store.sqlite            peer_segments: seg 7, 1,635,008 bytes, sum …, no frame
//!   store.sqlite-peer/      7.ipd: the frame
//! ```
//!
//! The file is written before the commit that names it, and removed after
//! the commit that forgets it, so a row never names a file that was not
//! written. It is not synced with the store unless the store syncs every
//! commit ([`super::Durability::Full`]); a power cut can then keep the row
//! and lose the bytes. A file that is not the bytes its row says (by length
//! and by sum) is a frame lost: the result is read as it was before that
//! frame, at the version it had then, and whoever sends frames sends from
//! there. Nothing of the user's own is ever kept this way, only rows a peer
//! can give again.
//!
//! What "trusted" means here: the frame is checked for damage (a 64-bit sum
//! of its bytes, XXH64) and for its form, never for who made it and never
//! against permission rules. Its sender says how many of its rows are new to
//! the result, and is believed. Only a peer the transport has already
//! authenticated may be given to this; a frame from anyone else goes the
//! server's way.
//!
//! The frame, every number little-endian:
//!
//! ```text
//!    0  "IPD1"
//!    4  rows            u32
//!    8  added           u32   rows the result did not hold
//!   12  removed         u32   rows with no data: the result loses them
//!   16  base version    i64   the result's version the delta was made on
//!   24  version         i64   the result's version with the delta applied
//!   32  bytes of ids    u32
//!   36  bytes of data   u32
//!   40  index           rows x (end of id u32, end of data u32)
//!       ids             end to end, rising, no two alike
//!       data            end to end, in the order of the ids
//!       sum             u64   XXH64, seed 0, of everything before it
//! ```

use super::{Error, Result, Tx};
use rusqlite::params;
use std::collections::HashSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A frame of this many bytes or more is kept in a file beside the store,
/// not in the store's own file: 64 KiB, sixteen of the store's pages.
pub const PEER_FILE_MIN: usize = 64 * 1024;

/// How a frame's file name ends.
const FILE_END: &str = "ipd";

const MAGIC: &[u8; 4] = b"IPD1";
const HEADER: usize = 40;
const SUM: usize = 8;
const INDEX_ROW: usize = 8;

fn invalid<T>(what: impl Into<String>) -> Result<T> {
    Err(Error::Invariant(format!("a peer's delta: {}", what.into())))
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn i64_at(bytes: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

// ---------------------------------------------------------------------------
// XXH64
// ---------------------------------------------------------------------------

const P1: u64 = 0x9E37_79B1_85EB_CA87;
const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const P3: u64 = 0x1656_67B1_9E37_79F9;
const P4: u64 = 0x85EB_CA77_C2B2_AE63;
const P5: u64 = 0x27D4_EB2F_1656_67C5;

#[inline(always)]
fn round(acc: u64, input: u64) -> u64 {
    acc.wrapping_add(input.wrapping_mul(P2))
        .rotate_left(31)
        .wrapping_mul(P1)
}

#[inline(always)]
fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

/// XXH64 with seed 0: the sum a frame carries. Any XXH64 a sender has gives
/// the same number.
pub fn xxh64(bytes: &[u8]) -> u64 {
    let mut rest = bytes;
    let mut h = if bytes.len() >= 32 {
        let (mut v1, mut v2, mut v3, mut v4) = (
            P1.wrapping_add(P2),
            P2,
            0u64,
            0u64.wrapping_sub(P1),
        );
        let mut stripes = bytes.chunks_exact(32);
        for stripe in &mut stripes {
            v1 = round(v1, word(&stripe[0..]));
            v2 = round(v2, word(&stripe[8..]));
            v3 = round(v3, word(&stripe[16..]));
            v4 = round(v4, word(&stripe[24..]));
        }
        rest = stripes.remainder();
        let mut h = v1
            .rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18));
        for v in [v1, v2, v3, v4] {
            h = (h ^ round(0, v)).wrapping_mul(P1).wrapping_add(P4);
        }
        h
    } else {
        P5
    };
    h = h.wrapping_add(bytes.len() as u64);
    while rest.len() >= 8 {
        h = (h ^ round(0, word(rest)))
            .rotate_left(27)
            .wrapping_mul(P1)
            .wrapping_add(P4);
        rest = &rest[8..];
    }
    if rest.len() >= 4 {
        h = (h ^ u64::from(u32_at(rest, 0)).wrapping_mul(P1))
            .rotate_left(23)
            .wrapping_mul(P2)
            .wrapping_add(P3);
        rest = &rest[4..];
    }
    for byte in rest {
        h = (h ^ u64::from(*byte).wrapping_mul(P5))
            .rotate_left(11)
            .wrapping_mul(P1);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^ (h >> 32)
}

// ---------------------------------------------------------------------------
// Making a frame
// ---------------------------------------------------------------------------

/// What a sender makes a frame from: the rows that changed since the version
/// the receiver holds.
#[derive(Debug, Clone)]
pub struct PeerDeltaBuilder {
    base_version: i64,
    version: i64,
    added: u32,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
}

impl PeerDeltaBuilder {
    /// A delta that takes a result from `base_version` to `version`.
    pub fn new(base_version: i64, version: i64) -> PeerDeltaBuilder {
        PeerDeltaBuilder {
            base_version,
            version,
            added: 0,
            rows: Vec::new(),
        }
    }

    /// An entity as it now is: its id and all its triples, as the codec
    /// writes them. `new_to_result` says the result did not hold it.
    pub fn upsert(&mut self, e: &[u8], data: &[u8], new_to_result: bool) -> &mut Self {
        self.added += u32::from(new_to_result);
        self.rows.push((e.to_vec(), data.to_vec()));
        self
    }

    /// An entity the result no longer holds.
    pub fn remove(&mut self, e: &[u8]) -> &mut Self {
        self.rows.push((e.to_vec(), Vec::new()));
        self
    }

    /// The frame. Fails when an id is there twice, an id is empty, an entity
    /// has no data, or the frame would not fit its own 32-bit offsets.
    pub fn build(mut self) -> Result<Vec<u8>> {
        self.rows.sort_by(|a, b| a.0.cmp(&b.0));
        if self.rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return invalid("an entity is in it twice");
        }
        if self.rows.iter().any(|(e, _)| e.is_empty()) {
            return invalid("an entity has no id");
        }
        let removed = self.rows.iter().filter(|(_, data)| data.is_empty()).count();
        let ids: usize = self.rows.iter().map(|(e, _)| e.len()).sum();
        let data: usize = self.rows.iter().map(|(_, data)| data.len()).sum();
        let (Ok(rows), Ok(ids_len), Ok(data_len)) = (
            u32::try_from(self.rows.len()),
            u32::try_from(ids),
            u32::try_from(data),
        ) else {
            return invalid("it is too large for one frame");
        };
        if self.added as usize + removed > self.rows.len() {
            return invalid("it adds and removes more rows than it has");
        }
        let mut frame =
            Vec::with_capacity(HEADER + self.rows.len() * INDEX_ROW + ids + data + SUM);
        frame.extend_from_slice(MAGIC);
        frame.extend_from_slice(&rows.to_le_bytes());
        frame.extend_from_slice(&self.added.to_le_bytes());
        frame.extend_from_slice(&(removed as u32).to_le_bytes());
        frame.extend_from_slice(&self.base_version.to_le_bytes());
        frame.extend_from_slice(&self.version.to_le_bytes());
        frame.extend_from_slice(&ids_len.to_le_bytes());
        frame.extend_from_slice(&data_len.to_le_bytes());
        let (mut id_end, mut data_end) = (0u32, 0u32);
        for (e, data) in &self.rows {
            id_end += e.len() as u32;
            data_end += data.len() as u32;
            frame.extend_from_slice(&id_end.to_le_bytes());
            frame.extend_from_slice(&data_end.to_le_bytes());
        }
        for (e, _) in &self.rows {
            frame.extend_from_slice(e);
        }
        for (_, data) in &self.rows {
            frame.extend_from_slice(data);
        }
        let sum = xxh64(&frame);
        frame.extend_from_slice(&sum.to_le_bytes());
        Ok(frame)
    }
}

// ---------------------------------------------------------------------------
// Reading a frame where it lies
// ---------------------------------------------------------------------------

/// A frame that has been checked, read where it lies. Cloning it shares the
/// bytes.
#[derive(Debug, Clone)]
pub struct PeerSegment {
    frame: Arc<Vec<u8>>,
    rows: u32,
    added: u32,
    removed: u32,
    base_version: i64,
    version: i64,
    ids_at: usize,
    data_at: usize,
}

impl PeerSegment {
    /// Check a frame: its form, its sum, and that its ids rise. After this
    /// every read of it is in bounds and every search of it is right.
    ///
    /// A frame handed over as a `Vec` is kept where it is: no byte of it is
    /// copied.
    pub fn parse(frame: impl Into<Vec<u8>>) -> Result<PeerSegment> {
        let frame: Arc<Vec<u8>> = Arc::new(frame.into());
        if frame.len() < HEADER + SUM || &frame[..4] != MAGIC {
            return invalid("it does not start as one");
        }
        let rows = u32_at(&frame, 4);
        let (ids_len, data_len) = (u32_at(&frame, 32) as usize, u32_at(&frame, 36) as usize);
        let ids_at = HEADER + rows as usize * INDEX_ROW;
        let data_at = ids_at + ids_len;
        if frame.len() != data_at + data_len + SUM {
            return invalid("its length is not the one it says");
        }
        let (summed, sum) = frame.split_at(frame.len() - SUM);
        if xxh64(summed) != u64::from_le_bytes(sum.try_into().unwrap()) {
            return invalid("its bytes are not the ones that were sent");
        }
        let segment = PeerSegment {
            rows,
            added: u32_at(&frame, 8),
            removed: u32_at(&frame, 12),
            base_version: i64_at(&frame, 16),
            version: i64_at(&frame, 24),
            ids_at,
            data_at,
            frame,
        };
        // The index: each end no less than the one before, the last ends
        // the ends of the two areas, every id longer than nothing and
        // greater than the id before it.
        let (mut id_end, mut data_end, mut removed) = (0usize, 0usize, 0u32);
        let mut before: &[u8] = &[];
        for i in 0..rows as usize {
            let (next_id, next_data) = segment.ends(i);
            if next_id <= id_end || next_id > ids_len || next_data < data_end || next_data > data_len {
                return invalid("its index does not fit its rows");
            }
            let id = &segment.frame[ids_at + id_end..ids_at + next_id];
            if i > 0 && id <= before {
                return invalid("its ids do not rise");
            }
            removed += u32::from(next_data == data_end);
            (before, id_end, data_end) = (id, next_id, next_data);
        }
        if id_end != ids_len || data_end != data_len {
            return invalid("its index does not fit its rows");
        }
        if removed != segment.removed || segment.added > rows - removed {
            return invalid("it does not add and remove what it says");
        }
        Ok(segment)
    }

    fn ends(&self, i: usize) -> (usize, usize) {
        let at = HEADER + i * INDEX_ROW;
        (u32_at(&self.frame, at) as usize, u32_at(&self.frame, at + 4) as usize)
    }

    fn starts(&self, i: usize) -> (usize, usize) {
        match i {
            0 => (0, 0),
            _ => self.ends(i - 1),
        }
    }

    /// The sum the frame ends with: of every byte before it.
    pub fn sum(&self) -> u64 {
        let at = self.frame.len() - SUM;
        u64::from_le_bytes(self.frame[at..].try_into().unwrap())
    }

    /// How many rows the frame holds.
    pub fn len(&self) -> usize {
        self.rows as usize
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Rows the result did not hold, as the sender says.
    pub fn added(&self) -> u32 {
        self.added
    }

    /// Rows the result loses.
    pub fn removed(&self) -> u32 {
        self.removed
    }

    pub fn base_version(&self) -> i64 {
        self.base_version
    }

    pub fn version(&self) -> i64 {
        self.version
    }

    /// The whole frame, as it was sent.
    pub fn bytes(&self) -> &[u8] {
        &self.frame
    }

    /// The id of row `i`.
    pub fn id(&self, i: usize) -> &[u8] {
        let (start, end) = (self.starts(i).0, self.ends(i).0);
        &self.frame[self.ids_at + start..self.ids_at + end]
    }

    /// The data of row `i`: empty for an entity the result loses.
    pub fn data(&self, i: usize) -> &[u8] {
        let (start, end) = (self.starts(i).1, self.ends(i).1);
        &self.frame[self.data_at + start..self.data_at + end]
    }

    /// Where the entity `e` is, by halving the index.
    pub fn find(&self, e: &[u8]) -> Option<usize> {
        let (mut low, mut high) = (0usize, self.rows as usize);
        while low < high {
            let middle = low + (high - low) / 2;
            match self.id(middle).cmp(e) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Some(middle),
            }
        }
        None
    }
}

// ---------------------------------------------------------------------------
// A result with its pieces
// ---------------------------------------------------------------------------

/// A stored result and the peer's pieces over it, oldest first: what a read
/// goes through. Made once at launch ([`Tx::peer_view`]); a piece applied
/// through it is in it at once, with no read of the disk.
#[derive(Debug, Clone)]
pub struct PeerView {
    q_id: i64,
    version: Option<i64>,
    /// How many entities the result holds with every piece applied. `None`
    /// until someone counted.
    rows: Option<u64>,
    segments: Vec<PeerSegment>,
    /// A piece whose file was lost, with every piece after it: not in
    /// `segments`, and forgotten by the next write through this view.
    lost: Option<Lost>,
    /// How many of `segments`, from the oldest, the store holds. The rest
    /// were laid over the result here and are read through, and are kept by
    /// [`Tx::keep_peer_deltas`].
    kept: usize,
}

/// A result's pieces as a launch finds them.
pub(crate) struct Pieces {
    /// The pieces that are whole, oldest first, up to the first that is not.
    pub(crate) segments: Vec<PeerSegment>,
    pub(crate) lost: Option<Lost>,
}

/// The first piece of a result whose file is not the bytes that were kept.
/// It and every piece after it (each was made on the one before) are no
/// part of the result any more.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Lost {
    seg_id: i64,
    /// The result's version before that piece: the version the result is
    /// at without it.
    pub(crate) base_version: i64,
    /// What that piece and those after it added to the result's count, less
    /// what they removed.
    rows: i64,
}

// ---------------------------------------------------------------------------
// Large frames, in files beside the store
// ---------------------------------------------------------------------------

/// The folder the store at `store` keeps large frames in: beside it, under
/// its own name with `-peer` after it.
pub(crate) fn frames_dir(store: &Path) -> Option<PathBuf> {
    let mut name = store.file_name()?.to_os_string();
    name.push("-peer");
    Some(store.with_file_name(name))
}

/// Ask the system to write a file's bytes out, the way SQLite asks for its
/// own files under `synchronous = FULL`: `fsync`. (On Apple's systems the
/// standard library's `sync_all` asks the drive itself to finish,
/// `F_FULLFSYNC`, which a store opened this way does not ask of its
/// commits either.)
#[cfg(unix)]
fn sync(file: &std::fs::File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    extern "C" {
        fn fsync(fd: std::ffi::c_int) -> std::ffi::c_int;
    }
    // SAFETY: `fsync` takes a descriptor and nothing else, and `file` keeps
    // this one open for the length of the call.
    match unsafe { fsync(file.as_raw_fd()) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

#[cfg(not(unix))]
fn sync(file: &std::fs::File) -> std::io::Result<()> {
    file.sync_all()
}

/// What one transaction does to the files of large frames. A file is
/// written before the commit and removed only after it, so at every moment
/// each row that names a file has had that file written.
pub(crate) struct PeerFiles<'a> {
    /// The store's folder for them. `None` for a store in memory, which
    /// keeps every frame in its row.
    dir: Option<&'a Path>,
    /// Sync each file before the commit that names it.
    sync: bool,
    /// Written in this transaction: removed again if it is undone.
    made: Vec<PathBuf>,
    /// Forgotten in this transaction: removed once it is committed.
    gone: Vec<PathBuf>,
}

impl<'a> PeerFiles<'a> {
    pub(crate) fn new(dir: Option<&'a Path>, sync: bool) -> PeerFiles<'a> {
        PeerFiles {
            dir,
            sync,
            made: Vec::new(),
            gone: Vec::new(),
        }
    }

    fn path(&self, seg_id: i64) -> Option<PathBuf> {
        Some(self.dir?.join(format!("{seg_id}.{FILE_END}")))
    }

    /// Whether a frame of `bytes` bytes goes to a file.
    fn takes(&self, bytes: usize) -> bool {
        self.dir.is_some() && bytes >= PEER_FILE_MIN
    }

    /// Write the frame of piece `seg_id` to its file, over whatever a
    /// transaction that was undone left under that name.
    fn write(&mut self, seg_id: i64, frame: &[u8]) -> std::io::Result<()> {
        let (Some(dir), Some(path)) = (self.dir, self.path(seg_id)) else {
            return Err(std::io::Error::other("this store has no folder for frames"));
        };
        let mut made_folder = false;
        let mut file = match std::fs::File::create(&path) {
            Ok(file) => file,
            // The first large frame this store keeps: the folder is made
            // now, and not before any store needs one.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(dir)?;
                made_folder = true;
                std::fs::File::create(&path)?
            }
            Err(error) => return Err(error),
        };
        self.made.push(path);
        file.write_all(frame)?;
        if self.sync {
            sync(&file)?;
            // The file's name is kept by its folder, and a new folder's by
            // the one it is in.
            #[cfg(unix)]
            {
                sync(&std::fs::File::open(dir)?)?;
                if let Some(above) = dir.parent().filter(|_| made_folder) {
                    sync(&std::fs::File::open(above)?)?;
                }
            }
        }
        let _ = made_folder;
        Ok(())
    }

    /// The bytes in the file of piece `seg_id`, or `None` when there is no
    /// reading it.
    fn read(&self, seg_id: i64) -> Option<Vec<u8>> {
        std::fs::read(self.path(seg_id)?).ok()
    }

    /// Piece `seg_id` is being forgotten: its file goes once that is
    /// committed.
    fn forget(&mut self, seg_id: i64) {
        if let Some(path) = self.path(seg_id) {
            self.gone.push(path);
        }
    }

    /// The transaction was undone: what it wrote goes.
    pub(crate) fn undone(self) {
        for path in self.made {
            let _ = std::fs::remove_file(path);
        }
    }

    /// The transaction was committed: what it forgot goes.
    pub(crate) fn committed(self) {
        for path in self.gone {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl PeerView {
    /// The result's version with every piece applied.
    pub fn version(&self) -> Option<i64> {
        self.version
    }

    /// The pieces held, oldest first.
    pub fn segments(&self) -> &[PeerSegment] {
        &self.segments
    }

    /// Lay a checked frame over the result, in memory: every read through
    /// this view sees it from here on. Nothing is written. The frame is
    /// kept by the next [`Tx::keep_peer_deltas`]; a process that stops
    /// before that starts again from the result without it, and whoever
    /// sent the frame sends it again.
    ///
    /// This is what lets a launch read a peer's rows before it has paid for
    /// a commit.
    ///
    /// Fails, changing nothing, when the frame was made on another version
    /// of the result than the one this view is at.
    pub fn lay_over(&mut self, segment: &PeerSegment) -> Result<()> {
        if self.version != Some(segment.base_version) {
            return invalid(format!(
                "it was made on version {} of the result, and version {:?} is held",
                segment.base_version, self.version
            ));
        }
        self.version = Some(segment.version);
        self.rows = self
            .rows
            .map(|rows| (rows + u64::from(segment.added)).saturating_sub(u64::from(segment.removed)));
        self.segments.push(segment.clone());
        Ok(())
    }

    /// Take back the frame laid last, which the store did not keep.
    fn take_back(&mut self) {
        if self.segments.len() > self.kept {
            let segment = self.segments.pop().expect("more laid than kept");
            self.version = Some(segment.base_version);
            self.rows = self.rows.map(|rows| {
                (rows + u64::from(segment.removed)).saturating_sub(u64::from(segment.added))
            });
        }
    }

    /// How many frames are laid over the result and not yet kept.
    pub fn unkept(&self) -> usize {
        self.segments.len() - self.kept
    }

    /// What the pieces say of `e`: its data, or that it is gone (`Some(None)`).
    /// `None` when no piece names it, and the result's own row stands.
    pub fn in_segments(&self, e: &[u8]) -> Option<Option<&[u8]>> {
        self.segments.iter().rev().find_map(|segment| {
            segment.find(e).map(|i| {
                let data = segment.data(i);
                (!data.is_empty()).then_some(data)
            })
        })
    }
}

/// What applying a frame did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerApplied {
    pub rows: u32,
    pub added: u32,
    pub removed: u32,
    /// The result's version now.
    pub version: i64,
    /// What was written: the frame's bytes.
    pub frame_bytes: u64,
}

impl Tx<'_> {
    /// The stored result for `hash` with the pieces over it, or `None` when
    /// no result is stored. Reads one row, and each piece held (none, on a
    /// launch before the first frame).
    pub fn peer_view(&self, hash: &str) -> Result<Option<PeerView>> {
        let held: Option<(i64, Option<i64>, Option<i64>)> = self.row(
            "SELECT q_id, version, entity_count FROM queries WHERE hash = ?1",
            [hash],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let Some((q_id, version, rows)) = held else {
            return Ok(None);
        };
        let pieces = self.peer_segments_of(q_id)?;
        // Without a piece that was lost, the result is what it was before
        // that piece: at that version, with that many rows.
        let (version, rows) = match &pieces.lost {
            Some(lost) => (Some(lost.base_version), rows.map(|rows| rows - lost.rows)),
            None => (version, rows),
        };
        Ok(Some(PeerView {
            q_id,
            version,
            rows: rows.map(|rows| rows.max(0) as u64),
            kept: pieces.segments.len(),
            segments: pieces.segments,
            lost: pieces.lost,
        }))
    }

    /// Whether `view` is still a view of the result the store holds: the
    /// stored result is at the version the view's kept pieces end at. It is
    /// not once the server has restated the result, or it was removed; a
    /// caller that holds a view across other writes asks before it reads
    /// through it, and makes a new one ([`Tx::peer_view`]) when it is not.
    /// One row is read.
    pub fn peer_view_stands(&self, view: &PeerView) -> Result<bool> {
        let stored: Option<Option<i64>> = self.row(
            "SELECT version FROM queries WHERE q_id = ?1",
            [view.q_id],
            |r| r.get(0),
        )?;
        // The version the store was at when the view was made or last kept:
        // what its first unkept piece was made on, or where the view is.
        let kept_at = match view.segments.get(view.kept) {
            Some(unkept) => Some(unkept.base_version),
            None => view.version,
        };
        Ok(match (stored, &view.lost) {
            (None, _) => false,
            // A view that found a piece lost reads from the version before
            // it, and the store still says the version after.
            (Some(_), Some(_)) => true,
            (Some(stored), None) => stored == kept_at,
        })
    }

    /// The pieces held over result `q_id`, oldest first, each checked. A
    /// piece in a file is checked against what its row says of it (its
    /// length, its sum, the version it was made on); the first that is not
    /// those bytes ends the list, and is reported with what it and the
    /// pieces after it had added.
    pub(crate) fn peer_segments_of(&self, q_id: i64) -> Result<Pieces> {
        let mut pieces = Pieces {
            segments: Vec::new(),
            lost: None,
        };
        if self.known.peer_segments == 0 {
            return Ok(pieces);
        }
        let mut select = self.tx.prepare_cached(
            "SELECT seg_id, base_version, added, removed, bytes, sum, frame
               FROM peer_segments WHERE q_id = ?1 ORDER BY seg_id",
        )?;
        let mut found = select.query([q_id])?;
        while let Some(row) = found.next()? {
            let (seg_id, base_version): (i64, i64) = (row.get(0)?, row.get(1)?);
            let (added, removed): (i64, i64) = (row.get(2)?, row.get(3)?);
            if let Some(lost) = &mut pieces.lost {
                lost.rows += added - removed;
                continue;
            }
            let (bytes, sum): (i64, i64) = (row.get(4)?, row.get(5)?);
            let in_row: Option<Vec<u8>> = row.get(6)?;
            let segment = match in_row {
                // In the store's own file, under the store's own checks.
                Some(frame) => Some(PeerSegment::parse(frame)?),
                None => self
                    .files
                    .read(seg_id)
                    .filter(|frame| frame.len() as i64 == bytes)
                    .and_then(|frame| PeerSegment::parse(frame).ok())
                    .filter(|segment| {
                        segment.sum() as i64 == sum && segment.base_version == base_version
                    }),
            };
            match segment {
                Some(segment) => pieces.segments.push(segment),
                None => {
                    pieces.lost = Some(Lost {
                        seg_id,
                        base_version,
                        rows: added - removed,
                    })
                }
            }
        }
        Ok(pieces)
    }

    /// Forget the pieces of result `q_id` from piece `from` on: their rows
    /// now, their files once this is committed.
    fn drop_segments_from(&mut self, q_id: i64, from: i64) -> Result<()> {
        let in_files: Vec<i64> = {
            let mut select = self.tx.prepare_cached(
                "SELECT seg_id FROM peer_segments
                  WHERE q_id = ?1 AND seg_id >= ?2 AND frame IS NULL",
            )?;
            let ids = select
                .query_map(params![q_id, from], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            ids
        };
        for seg_id in in_files {
            self.files.forget(seg_id);
        }
        let gone = self.exec(
            "DELETE FROM peer_segments WHERE q_id = ?1 AND seg_id >= ?2",
            params![q_id, from],
        )?;
        self.known.peer_segments = self.known.peer_segments.saturating_sub(gone as u64);
        Ok(())
    }

    /// Put result `q_id` back where it was before a piece that was lost:
    /// at that version, with the count it had then.
    fn put_back(&mut self, q_id: i64, lost: Lost) -> Result<()> {
        self.exec(
            "UPDATE queries
                SET version = ?2, entity_count = entity_count - ?3, updated_at_ms = ?4
              WHERE q_id = ?1",
            params![q_id, lost.base_version, lost.rows, self.now],
        )?;
        Ok(())
    }

    /// Keep a checked frame over the result `view` is of: one small row
    /// written, whatever the number of rows in the frame, and `view` reads
    /// through it from here on. [`PeerView::lay_over`] and
    /// [`Tx::keep_peer_deltas`] in one call.
    ///
    /// Fails, writing nothing and leaving `view` as it was, when the frame
    /// was made on another version of the result than the one held: its
    /// rows would be laid over rows its sender never saw.
    pub fn apply_peer_delta(
        &mut self,
        view: &mut PeerView,
        segment: &PeerSegment,
    ) -> Result<PeerApplied> {
        view.lay_over(segment)?;
        match self.keep_peer_deltas(view) {
            Ok(mut kept) => Ok(kept.pop().expect("the frame just laid was kept")),
            Err(error) => {
                view.take_back();
                Err(error)
            }
        }
    }

    /// Keep every frame laid over the result `view` is of and not yet kept,
    /// oldest first, in this transaction: for each, the result's version
    /// and count moved and one row written, with the frame in it or in a
    /// file beside the store ([`PEER_FILE_MIN`]). Returns what was kept.
    ///
    /// Fails when the store is no longer at the version the view started
    /// from; the transaction is then the caller's to undo, and the frames
    /// stay laid.
    pub fn keep_peer_deltas(&mut self, view: &mut PeerView) -> Result<Vec<PeerApplied>> {
        if view.unkept() == 0 {
            return Ok(Vec::new());
        }
        // What a launch found lost is forgotten here, in the write that
        // goes on from the version before it.
        if let Some(lost) = view.lost {
            self.drop_segments_from(view.q_id, lost.seg_id)?;
            self.put_back(view.q_id, lost)?;
        }
        let mut kept = Vec::with_capacity(view.unkept());
        for segment in &view.segments[view.kept..] {
            let moved = self.exec(
                "UPDATE queries
                    SET version = ?2, entity_count = entity_count + ?3 - ?4,
                        updated_at_ms = ?5, used_at_ms = ?5
                  WHERE q_id = ?1 AND version IS ?6",
                params![
                    view.q_id,
                    segment.version,
                    i64::from(segment.added),
                    i64::from(segment.removed),
                    self.now,
                    segment.base_version
                ],
            )?;
            if moved != 1 {
                return invalid("the result it was made on is no longer the one stored");
            }
            let frame = segment.bytes();
            let in_file = self.files.takes(frame.len());
            self.exec(
                "INSERT INTO peer_segments
                   (q_id, base_version, version, rows, added, removed, applied_at_ms, bytes, sum, frame)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    view.q_id,
                    segment.base_version,
                    segment.version,
                    segment.rows,
                    segment.added,
                    segment.removed,
                    self.now,
                    frame.len() as i64,
                    segment.sum() as i64,
                    (!in_file).then_some(frame)
                ],
            )?;
            if in_file {
                // Named by the row's own number, which no later piece is given.
                let seg_id = self.tx.last_insert_rowid();
                self.files.write(seg_id, frame).map_err(|error| {
                    Error::Invariant(format!(
                        "a peer's delta: its file could not be written: {error}"
                    ))
                })?;
            }
            self.known.peer_segments += 1;
            self.counts.blob_bytes_written += frame.len() as u64;
            kept.push(PeerApplied {
                rows: segment.rows,
                added: segment.added,
                removed: segment.removed,
                version: segment.version,
                frame_bytes: frame.len() as u64,
            });
        }
        view.kept = view.segments.len();
        view.lost = None;
        Ok(kept)
    }

    /// How many entities the result holds, with every piece applied. A
    /// stored number when the result was saved whole and only pieces came
    /// since; counted from the rows otherwise, once, and remembered in
    /// `view`.
    pub fn peer_count(&self, view: &mut PeerView) -> Result<u64> {
        if let Some(rows) = view.rows {
            return Ok(rows);
        }
        let base: i64 = self
            .tx
            .prepare_cached("SELECT COUNT(*) FROM query_entities WHERE q_id = ?1")?
            .query_row([view.q_id], |r| r.get(0))?;
        let mut rows = base;
        // The stored number was not kept, so what each piece adds is found
        // by asking: a row of a piece counts when nothing under it holds it.
        let mut held = self
            .tx
            .prepare_cached("SELECT 1 FROM query_entities WHERE q_id = ?1 AND e = ?2")?;
        for (at, segment) in view.segments.iter().enumerate() {
            for i in 0..segment.len() {
                let e = segment.id(i);
                let under = view.segments[..at]
                    .iter()
                    .rev()
                    .find_map(|older| older.find(e).map(|j| !older.data(j).is_empty()));
                let was_there = match under {
                    Some(there) => there,
                    None => held.exists(params![view.q_id, e])?,
                };
                let is_there = !segment.data(i).is_empty();
                rows += i64::from(is_there) - i64::from(was_there);
            }
        }
        let rows = rows.max(0) as u64;
        view.rows = Some(rows);
        Ok(rows)
    }

    /// One entity's data, from the newest piece that names it, or else from
    /// the result's own rows. `None` when the result does not hold it.
    pub fn peer_get(&self, view: &PeerView, e: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(found) = view.in_segments(e) {
            return Ok(found.map(<[u8]>::to_vec));
        }
        self.row(
            "SELECT data FROM query_entities WHERE q_id = ?1 AND e = ?2",
            params![view.q_id, e],
            |r| r.get(0),
        )
    }

    /// The `limit` entities with the greatest ids, greatest first, each
    /// `(e, data)`: the newest rows of a result whose ids rise with time.
    /// The pieces and the result's own rows are read side by side from
    /// their ends; no more of either is read than is returned.
    pub fn peer_newest(&self, view: &PeerView, limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut select = self.tx.prepare_cached(
            "SELECT e, data FROM query_entities WHERE q_id = ?1 ORDER BY e DESC",
        )?;
        let mut base = select.query([view.q_id])?;
        let mut base_row: Option<(Vec<u8>, Vec<u8>)> = match base.next()? {
            Some(row) => Some((row.get(0)?, row.get(1)?)),
            None => None,
        };
        // Where each piece is read from: one past the row it is at.
        let mut at: Vec<usize> = view.segments.iter().map(PeerSegment::len).collect();
        let mut out = Vec::with_capacity(limit.min(1024));
        while out.len() < limit {
            // The greatest id any source is at.
            let mut greatest: Option<&[u8]> = base_row.as_ref().map(|(e, _)| e.as_slice());
            for (segment, &next) in view.segments.iter().zip(&at) {
                if next > 0 {
                    let id = segment.id(next - 1);
                    if greatest.is_none_or(|g| id > g) {
                        greatest = Some(id);
                    }
                }
            }
            let Some(greatest) = greatest.map(<[u8]>::to_vec) else {
                break;
            };
            // The newest piece at that id decides; every source at it moves on.
            let mut decided: Option<Option<Vec<u8>>> = None;
            for (segment, next) in view.segments.iter().zip(at.iter_mut()).rev() {
                if *next > 0 && segment.id(*next - 1) == greatest.as_slice() {
                    if decided.is_none() {
                        let data = segment.data(*next - 1);
                        decided = Some((!data.is_empty()).then(|| data.to_vec()));
                    }
                    *next -= 1;
                }
            }
            if base_row.as_ref().is_some_and(|(e, _)| *e == greatest) {
                let (_, data) = base_row.take().unwrap();
                if decided.is_none() {
                    decided = Some(Some(data));
                }
                base_row = match base.next()? {
                    Some(row) => Some((row.get(0)?, row.get(1)?)),
                    None => None,
                };
            }
            if let Some(Some(data)) = decided {
                out.push((greatest, data));
            }
        }
        Ok(out)
    }

    /// Write every piece held for `hash` into the result's own rows, oldest
    /// first, and drop the pieces. For a quiet moment after the launch: it
    /// costs what the rows cost. Returns how many rows were written or
    /// removed.
    ///
    /// A piece that was lost is dropped with the pieces after it, and the
    /// result is left at the version before it. Files in the store's folder
    /// that no piece names are cleared too, whichever result is asked for.
    pub fn fold_peer_segments(&mut self, hash: &str) -> Result<u64> {
        self.clear_stray_files()?;
        if self.known.peer_segments == 0 {
            return Ok(0);
        }
        let q_id: Option<i64> =
            self.row("SELECT q_id FROM queries WHERE hash = ?1", [hash], |r| r.get(0))?;
        let Some(q_id) = q_id else { return Ok(0) };
        let (changed, lost) = self.fold_peer_segments_of(q_id)?;
        if let Some(lost) = lost {
            self.put_back(q_id, lost)?;
        }
        Ok(changed)
    }

    /// Write the whole pieces of result `q_id` into its rows and drop every
    /// piece it has. Returns how many rows were written or removed, and the
    /// piece that was lost, if one was: whether the result goes back to the
    /// version before it is the caller's to say (a change from the server
    /// brings its own version).
    pub(crate) fn fold_peer_segments_of(&mut self, q_id: i64) -> Result<(u64, Option<Lost>)> {
        let Pieces { segments, lost } = self.peer_segments_of(q_id)?;
        let mut changed = 0u64;
        {
            let mut put = self.tx.prepare_cached(
                "INSERT INTO query_entities (q_id, e, data) VALUES (?1, ?2, ?3)
                 ON CONFLICT (q_id, e) DO UPDATE SET data = excluded.data",
            )?;
            let mut delete = self
                .tx
                .prepare_cached("DELETE FROM query_entities WHERE q_id = ?1 AND e = ?2")?;
            for segment in &segments {
                for i in 0..segment.len() {
                    let (e, data) = (segment.id(i), segment.data(i));
                    if data.is_empty() {
                        self.counts.entity_deletes += delete.execute(params![q_id, e])? as u64;
                    } else {
                        put.execute(params![q_id, e, data])?;
                        self.counts.entity_upserts += 1;
                        self.counts.blob_bytes_written += (e.len() + data.len()) as u64;
                    }
                    changed += 1;
                }
            }
        }
        self.drop_peer_segments_of(q_id)?;
        Ok((changed, lost))
    }

    /// Forget the pieces of a result that is being replaced whole or
    /// removed.
    pub(crate) fn drop_peer_segments_of(&mut self, q_id: i64) -> Result<()> {
        if self.known.peer_segments == 0 {
            return Ok(());
        }
        self.drop_segments_from(q_id, i64::MIN)
    }

    /// Queue for removal the files in the store's folder that are named as
    /// a piece's and that no piece names: what a process that stopped
    /// between writing a file and its commit left behind. Any other file
    /// there is not this store's to touch.
    fn clear_stray_files(&mut self) -> Result<()> {
        let Some(dir) = self.files.dir else { return Ok(()) };
        // No folder: no large frame was ever kept.
        let Ok(found) = std::fs::read_dir(dir) else { return Ok(()) };
        let on_disk: Vec<(i64, PathBuf)> = found
            .filter_map(|entry| Some(entry.ok()?.path()))
            .filter(|path| path.extension().is_some_and(|end| end == FILE_END))
            .filter_map(|path| Some((path.file_stem()?.to_str()?.parse().ok()?, path)))
            .collect();
        if on_disk.is_empty() {
            return Ok(());
        }
        let named: HashSet<i64> = {
            let mut select = self
                .tx
                .prepare_cached("SELECT seg_id FROM peer_segments WHERE frame IS NULL")?;
            let ids = select
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            ids
        };
        for (seg_id, path) in on_disk {
            if !named.contains(&seg_id) {
                self.files.gone.push(path);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sum_is_xxh64() {
        // The reference implementation's numbers for these inputs, seed 0.
        assert_eq!(xxh64(b""), 0xEF46_DB37_51D8_E999);
        assert_eq!(xxh64(b"a"), 0xD24E_C4F1_A98C_6E5B);
        assert_eq!(xxh64(b"abc"), 0x44BC_2CF5_AD77_0999);
        assert_eq!(
            xxh64(b"Nobody inspects the spammish repetition"),
            0xFBCE_A83C_8A37_8BF1
        );
    }

    fn frame() -> Vec<u8> {
        let mut delta = PeerDeltaBuilder::new(7, 8);
        delta.upsert(b"e3", b"three", true);
        delta.remove(b"e2");
        delta.upsert(b"e1", b"one", false);
        delta.build().unwrap()
    }

    #[test]
    fn a_frame_is_read_where_it_lies_in_the_order_of_its_ids() {
        let segment = PeerSegment::parse(frame()).unwrap();
        assert_eq!((segment.len(), segment.added(), segment.removed()), (3, 1, 1));
        assert_eq!((segment.base_version(), segment.version()), (7, 8));
        let rows: Vec<(&[u8], &[u8])> = (0..3).map(|i| (segment.id(i), segment.data(i))).collect();
        assert_eq!(
            rows,
            vec![
                (&b"e1"[..], &b"one"[..]),
                (&b"e2"[..], &b""[..]),
                (&b"e3"[..], &b"three"[..])
            ]
        );
        assert_eq!(segment.find(b"e2"), Some(1));
        assert_eq!(segment.find(b"e0"), None);
        assert_eq!(segment.find(b"e4"), None);
        assert!(PeerSegment::parse(PeerDeltaBuilder::new(0, 1).build().unwrap())
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_frame_that_is_not_what_was_sent_is_refused_whole() {
        let good = frame();
        // Any one byte changed, anywhere.
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 0x40;
            assert!(PeerSegment::parse(bad).is_err(), "byte {at} changed and was taken");
        }
        // Cut short, or with more after it.
        for keep in 0..good.len() {
            assert!(PeerSegment::parse(good[..keep].to_vec()).is_err());
        }
        let mut longer = good.clone();
        longer.push(0);
        assert!(PeerSegment::parse(longer).is_err());
    }

    #[test]
    fn a_frame_whose_sum_is_right_and_whose_form_is_wrong_is_refused() {
        // A sender that sums a frame it built wrongly: ids out of order.
        fn summed(mut frame: Vec<u8>) -> Vec<u8> {
            let end = frame.len() - SUM;
            let sum = xxh64(&frame[..end]);
            frame[end..].copy_from_slice(&sum.to_le_bytes());
            frame
        }
        assert!(PeerSegment::parse(summed(frame())).is_ok());
        let mut bad = frame();
        let ids_at = HEADER + 3 * INDEX_ROW;
        bad.swap(ids_at + 1, ids_at + 3);
        assert!(PeerSegment::parse(summed(bad)).is_err());
        // One that says it removes more than it does, or adds more than it has.
        let mut bad = frame();
        bad[12] = 2;
        assert!(PeerSegment::parse(summed(bad)).is_err());
        let mut bad = frame();
        bad[8] = 3;
        assert!(PeerSegment::parse(summed(bad)).is_err());
    }

    #[test]
    fn a_sender_cannot_build_a_frame_with_an_entity_twice() {
        let mut delta = PeerDeltaBuilder::new(1, 2);
        delta.upsert(b"e1", b"one", true);
        delta.remove(b"e1");
        assert!(delta.build().is_err());
    }
}
