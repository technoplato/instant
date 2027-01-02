//! The tables, and the rules the database keeps by itself.
//!
//! Every table is `STRICT` (a column holds only its declared type) and the
//! states a row may be in are `CHECK`ed, so a bug in a caller fails its
//! transaction instead of storing a row no reader expects.

use super::codec::triples_in;
use super::{Error, Result};
use rusqlite::types::Value;
use rusqlite::{Connection, TransactionBehavior};
use std::collections::BTreeMap;

/// The newest schema this build writes.
const VERSION: i64 = 15;

const V1: &str = r#"
CREATE TABLE meta (
  key   TEXT PRIMARY KEY NOT NULL,
  value TEXT NOT NULL
) STRICT, WITHOUT ROWID;

-- Writes the server has not passed yet, in the order they were made.
-- AUTOINCREMENT: a seq is never used twice, so "made later" stays true after
-- rows leave.
CREATE TABLE outbox (
  seq             INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id        TEXT NOT NULL UNIQUE,
  steps           TEXT NOT NULL,
  state           TEXT NOT NULL CHECK (state IN ('pending', 'confirmed')),
  tx_id           INTEGER,
  created_at_ms   INTEGER NOT NULL,
  confirmed_at_ms INTEGER,
  attempts        INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  last_error      TEXT,
  CHECK ((state = 'confirmed') = (confirmed_at_ms IS NOT NULL)),
  CHECK (state = 'confirmed' OR tx_id IS NULL)
) STRICT;

-- What each write sets: an entity and a facet of it (an attribute, an
-- attribute with one value of many, or '*' for the whole entity).
CREATE TABLE outbox_slots (
  seq    INTEGER NOT NULL REFERENCES outbox (seq) ON DELETE CASCADE,
  entity TEXT NOT NULL,
  facet  TEXT NOT NULL,
  PRIMARY KEY (seq, entity, facet)
) STRICT, WITHOUT ROWID;

-- Writes the server refused. A summary only: the body is in refused_bodies.
CREATE TABLE refused (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  seq           INTEGER NOT NULL UNIQUE,
  event_id      TEXT NOT NULL UNIQUE,
  kind          TEXT NOT NULL CHECK (kind IN ('permission-denied', 'invalid', 'refused')),
  status        INTEGER,
  server_type   TEXT,
  message       TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  refused_at_ms INTEGER NOT NULL,
  byte_count    INTEGER NOT NULL CHECK (byte_count >= 0),
  slot_count    INTEGER NOT NULL CHECK (slot_count >= 0),
  -- Slots no later accepted write covers. Kept by a trigger below.
  open_slots    INTEGER NOT NULL CHECK (open_slots >= 0 AND open_slots <= slot_count)
) STRICT;

-- The oldest superseded refusals, for retirement, without a scan.
CREATE INDEX refused_superseded_idx ON refused (id)
  WHERE slot_count > 0 AND open_slots = 0;

CREATE TABLE refused_bodies (
  id    INTEGER PRIMARY KEY REFERENCES refused (id) ON DELETE CASCADE,
  steps TEXT NOT NULL
) STRICT;

-- Keyed by slot first: marking what an accepted write covers is one index
-- probe per slot of that write.
CREATE TABLE refused_slots (
  entity     TEXT NOT NULL,
  facet      TEXT NOT NULL,
  id         INTEGER NOT NULL REFERENCES refused (id) ON DELETE CASCADE,
  seq        INTEGER NOT NULL,
  covered_by TEXT,
  PRIMARY KEY (entity, facet, id)
) STRICT, WITHOUT ROWID;

CREATE INDEX refused_slots_by_refusal ON refused_slots (id);

CREATE TABLE counters (
  name  TEXT PRIMARY KEY NOT NULL,
  value INTEGER NOT NULL CHECK (value >= 0)
) STRICT, WITHOUT ROWID;

INSERT INTO counters (name, value) VALUES ('refused', 0), ('refused_superseded', 0);

-- The counts are kept here, by the database, so that no code path that adds,
-- covers or removes a refusal can leave them wrong.
CREATE TRIGGER refused_added AFTER INSERT ON refused
BEGIN
  UPDATE counters SET value = value + 1 WHERE name = 'refused';
  UPDATE counters SET value = value + 1
   WHERE name = 'refused_superseded' AND NEW.slot_count > 0 AND NEW.open_slots = 0;
END;

CREATE TRIGGER refused_removed AFTER DELETE ON refused
BEGIN
  UPDATE counters SET value = value - 1 WHERE name = 'refused';
  UPDATE counters SET value = value - 1
   WHERE name = 'refused_superseded' AND OLD.slot_count > 0 AND OLD.open_slots = 0;
END;

CREATE TRIGGER refused_slot_covered AFTER UPDATE OF covered_by ON refused_slots
WHEN OLD.covered_by IS NULL AND NEW.covered_by IS NOT NULL
BEGIN
  UPDATE refused SET open_slots = open_slots - 1 WHERE id = NEW.id;
END;

CREATE TRIGGER refused_became_superseded AFTER UPDATE OF open_slots ON refused
WHEN NEW.open_slots = 0 AND OLD.open_slots > 0
BEGIN
  UPDATE counters SET value = value + 1 WHERE name = 'refused_superseded';
END;

CREATE TABLE attrs (
  id   TEXT PRIMARY KEY NOT NULL,
  json TEXT NOT NULL
) STRICT, WITHOUT ROWID;

-- One row per query the client has a result for.
CREATE TABLE queries (
  hash            TEXT PRIMARY KEY NOT NULL,
  query           TEXT NOT NULL,
  version         INTEGER,
  processed_tx_id INTEGER,
  page_info       TEXT,
  aggregate       TEXT,
  updated_at_ms   INTEGER NOT NULL,
  used_at_ms      INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

-- A result's triples as rows, so that a refresh delta rewrites only the rows
-- it names. The value is not part of a key: one can be kilobytes long.
CREATE TABLE query_triples (
  hash TEXT NOT NULL REFERENCES queries (hash) ON DELETE CASCADE,
  e    TEXT NOT NULL,
  a    TEXT NOT NULL,
  v    TEXT NOT NULL,
  t    INTEGER
) STRICT;

CREATE INDEX query_triples_by_entity ON query_triples (hash, e, a);

CREATE TABLE local_ids (
  name TEXT PRIMARY KEY NOT NULL,
  id   TEXT NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE stream_writers (
  client_id       TEXT PRIMARY KEY NOT NULL,
  reconnect_token TEXT NOT NULL,
  stream_id       TEXT,
  done            INTEGER NOT NULL CHECK (done IN (0, 1)),
  abort_reason    TEXT
) STRICT, WITHOUT ROWID;

-- What a write stream has been given and the server has not said is flushed.
CREATE TABLE stream_chunks (
  client_id   TEXT NOT NULL REFERENCES stream_writers (client_id) ON DELETE CASCADE,
  byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0),
  byte_len    INTEGER NOT NULL CHECK (byte_len >= 0),
  chunk       TEXT NOT NULL,
  PRIMARY KEY (client_id, byte_offset)
) STRICT, WITHOUT ROWID;
"#;

/// Version 2: a query's result is kept one row per entity.
///
/// Version 1 kept it one row per triple, with a second index to find an
/// entity's rows. A result of 3,000 entities was some 30,000 rows of text,
/// each written to the table and again to the index, and rewritten whole
/// whenever the server restated the result.
///
/// Here an entity is one row: its id and all its triples as bytes
/// ([`super::codec`]), in a table that is its own index (`WITHOUT ROWID`,
/// keyed by query and entity). A result that changed in one entity writes
/// one row. A query is named by a small integer in those rows, not by its
/// hash.
///
/// The stored results are a cache of what the server holds, so the old rows
/// are dropped, not converted: the next answer from the server writes them
/// again. The outbox, the refusals and everything else are left as they are.
const V2: &str = r#"
DROP INDEX query_triples_by_entity;
DROP TABLE query_triples;
DROP TABLE queries;

-- One row per query the client has a result for. AUTOINCREMENT: a q_id is
-- never used twice, so a row of query_entities can never be taken for
-- another query's.
CREATE TABLE queries (
  q_id            INTEGER PRIMARY KEY AUTOINCREMENT,
  hash            TEXT NOT NULL UNIQUE,
  query           TEXT NOT NULL,
  version         INTEGER,
  processed_tx_id INTEGER,
  page_info       TEXT,
  aggregate       TEXT,
  updated_at_ms   INTEGER NOT NULL,
  used_at_ms      INTEGER NOT NULL
) STRICT;

-- A result's entities. `e` is the entity's id and `data` all its triples,
-- both as the codec writes them.
CREATE TABLE query_entities (
  q_id INTEGER NOT NULL REFERENCES queries (q_id) ON DELETE CASCADE,
  e    BLOB NOT NULL,
  data BLOB NOT NULL,
  PRIMARY KEY (q_id, e)
) STRICT, WITHOUT ROWID;
"#;

/// Version 3: a result's entities are rows of an ordinary table.
///
/// Version 2 kept them in a table that is its own index (`WITHOUT ROWID`).
/// SQLite keeps such a table as an index tree, and a row of an index tree
/// may hold about a quarter of a page: with pages of 4,096 bytes, a row of
/// more than 1,002 bytes keeps 489 of them in the tree and puts the rest on
/// a page of its own. A line of a transcript with its word timings is such a
/// row. Ten thousand rows of 500 to 1,270 bytes made a file of 24 MB, where
/// their bytes are 9 MB.
///
/// An ordinary table holds a row of up to 4,061 bytes whole, and the key
/// (query, entity) is a small index beside it: the same rows make a file of
/// 10.7 MB. The columns, the key and every statement that reads or writes
/// the table are as they were. Rows are written in the order of their keys
/// ([`super::codec::EncodedDiff`]), so they lie in the table in that order
/// too and are read back one page after another.
///
/// The rows are kept: a client that is offline at its first launch after
/// this change still shows what it held. They are copied in key order, the
/// old table is dropped, and [`migrate`] then gives the pages the old table
/// took back to the file system.
const V3: &str = r#"
ALTER TABLE query_entities RENAME TO query_entities_v2;

CREATE TABLE query_entities (
  q_id INTEGER NOT NULL REFERENCES queries (q_id) ON DELETE CASCADE,
  e    BLOB NOT NULL,
  data BLOB NOT NULL,
  PRIMARY KEY (q_id, e)
) STRICT;

INSERT INTO query_entities (q_id, e, data)
  SELECT q_id, e, data FROM query_entities_v2 ORDER BY q_id, e;

DROP TABLE query_entities_v2;
"#;

/// Version 4: somewhere for what another client's store held
/// ([`super::migrate_swift`]).
///
/// `quarantined` is for a write that can be neither sent nor counted as
/// refused: one the other client had itself set aside, or one whose body
/// this build cannot read. It is kept whole and never sent. Until now this
/// client had no such write: one it cannot read stays in its outbox row.
///
/// `migrated_writes` is every write a migration read, as it was stored
/// there (a body compressed stays compressed: the column takes any type),
/// with where it went. It is the proof that nothing was lost, and what a
/// repair would start from. Rows are added to both; none is changed.
const V4: &str = r#"
CREATE TABLE quarantined (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id          TEXT NOT NULL,
  source            TEXT NOT NULL,
  reason            TEXT NOT NULL,
  -- The state it was in where it came from.
  state             TEXT NOT NULL,
  message           TEXT,
  created_at_ms     INTEGER NOT NULL,
  quarantined_at_ms INTEGER NOT NULL,
  body              ANY
) STRICT;

CREATE TABLE migrated_writes (
  id                   INTEGER PRIMARY KEY AUTOINCREMENT,
  source               TEXT NOT NULL,
  source_table         TEXT NOT NULL,
  event_id             TEXT NOT NULL,
  status               TEXT NOT NULL,
  created_at_ms        INTEGER NOT NULL,
  -- Every other column of the row it was, as a JSON object.
  row                  TEXT NOT NULL,
  body                 ANY,
  lifecycle            ANY,
  quarantine_body      ANY,
  quarantine_lifecycle ANY,
  landed               TEXT NOT NULL
    CHECK (landed IN ('outbox', 'confirmed', 'refused', 'quarantined', 'archive'))
) STRICT;
"#;

/// Version 5: rows from a peer that is trusted, kept as the frame they came
/// in ([`super::peer`]).
///
/// `peer_segments` holds one frame a row, over the result it was made on.
/// A read goes through a result's frames, newest first, before its own
/// rows; a quiet moment folds them into those rows and drops them. A small
/// frame is in `frame`. A large one is in a file beside the store, named by
/// its `seg_id`, and `frame` is empty; `bytes` and `sum` say what that file
/// must hold to be the frame that was kept.
///
/// `queries.entity_count` is how many entities a result holds with its
/// frames applied: set when the result is saved whole, moved by what each
/// frame says it adds and removes and by each row the server changes, and
/// empty (to be counted when asked) for a result from an older file.
const V5: &str = r#"
ALTER TABLE queries ADD COLUMN entity_count INTEGER;

CREATE TABLE peer_segments (
  seg_id        INTEGER PRIMARY KEY AUTOINCREMENT,
  q_id          INTEGER NOT NULL REFERENCES queries (q_id) ON DELETE CASCADE,
  base_version  INTEGER NOT NULL,
  version       INTEGER NOT NULL,
  rows          INTEGER NOT NULL,
  added         INTEGER NOT NULL,
  removed       INTEGER NOT NULL,
  applied_at_ms INTEGER NOT NULL,
  bytes         INTEGER NOT NULL,
  sum           INTEGER NOT NULL,
  frame         BLOB
) STRICT;

CREATE INDEX peer_segments_by_query ON peer_segments (q_id, seg_id);
"#;

/// Version 6: a write as its host made it, beside the steps it is sent as.
///
/// A host that reads its own writes back (a refused one, to show what was
/// written and to offer it again) wants the write in the host's own coding,
/// which the steps cannot give back: a guard of the host's sends nothing, and
/// a date is sent as text. `host_bodies` holds that text for a write whose
/// host gave it. The two triggers remove it when the write is in neither the
/// line nor the refusals, whichever way it left.
const V6: &str = r#"
CREATE TABLE host_bodies (
  event_id TEXT PRIMARY KEY NOT NULL,
  body     TEXT NOT NULL
) STRICT;

CREATE TRIGGER host_body_leaves_with_the_write AFTER DELETE ON outbox
WHEN NOT EXISTS (SELECT 1 FROM refused WHERE event_id = OLD.event_id)
BEGIN
  DELETE FROM host_bodies WHERE event_id = OLD.event_id;
END;

CREATE TRIGGER host_body_leaves_with_the_refusal AFTER DELETE ON refused
WHEN NOT EXISTS (SELECT 1 FROM outbox WHERE event_id = OLD.event_id)
BEGIN
  DELETE FROM host_bodies WHERE event_id = OLD.event_id;
END;
"#;

/// Version 7: the device's one copy of every entity (`device`).
///
/// A query's rows lie under that query (`query_entities`), so what one query
/// brought is not found by another, nor with no query open. These tables
/// keep each entity once. An attribute is a small number here, and
/// `device_names` says what it is called (`todos/title`, or a namespace):
/// the rows do not depend on any catalog's ids.
///
/// - `device_entities`: an entity's facts, and whether this device changed
///   it since a query last stated it.
/// - `device_scopes`: the entities of a namespace.
/// - `device_values`: the entities that hold an id as a value of an
///   attribute (a link, or an id kept in a plain attribute), which is how a
///   link is read from its far end and a list is read by its owner.
/// - `device_gone`: entities that went while an older store's rows were
///   still being brought over, so that those rows do not bring them back.
/// - `device_notes`: what the device keeps beside the rows, by key.
/// - `swift_attributes`: the catalog of a Swift client's store this one was
///   brought from, each row as that client stored it: what its rows call
///   their attributes (`older_rows`).
const V7: &str = r#"
CREATE TABLE device_names (
  id   INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
) STRICT;

CREATE TABLE device_entities (
  e     BLOB PRIMARY KEY NOT NULL,
  local INTEGER NOT NULL,
  data  BLOB NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE device_scopes (
  ns INTEGER NOT NULL,
  e  BLOB NOT NULL,
  PRIMARY KEY (ns, e)
) STRICT, WITHOUT ROWID;

CREATE TABLE device_values (
  attr INTEGER NOT NULL,
  v    BLOB NOT NULL,
  e    BLOB NOT NULL,
  PRIMARY KEY (attr, v, e)
) STRICT, WITHOUT ROWID;

CREATE TABLE device_gone (
  e BLOB PRIMARY KEY NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE device_notes (
  key   TEXT PRIMARY KEY NOT NULL,
  value TEXT NOT NULL
) STRICT;

CREATE TABLE swift_attributes (
  id   TEXT PRIMARY KEY NOT NULL,
  json TEXT NOT NULL
) STRICT, WITHOUT ROWID;
"#;

/// Version 8: what a host keeps beside the rows ([`super::files`]), and what
/// became of a write held aside.
///
/// - `files`: the record of each stored file this device uploaded or holds
///   a copy of, by app. `local_path` is where the copy is, and empty when
///   the device holds none.
/// - `files_gone`: records an older store held and the device let go of, so
///   that those still being brought over do not bring them back, and that
///   store is told should it be used again.
/// - `quarantined.resolution`: what was done with a held write (`sent-again`,
///   `completed`, `discarded`), and when. A write with one is kept and no
///   longer listed as held.
const V8: &str = r#"
CREATE TABLE files (
  app_id        TEXT NOT NULL,
  file_id       TEXT NOT NULL,
  name          TEXT NOT NULL,
  content_type  TEXT,
  byte_count    INTEGER NOT NULL,
  local_path    TEXT NOT NULL,
  owner_user_id TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  remote_url    TEXT,
  PRIMARY KEY (app_id, file_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE files_gone (
  app_id  TEXT NOT NULL,
  file_id TEXT NOT NULL,
  PRIMARY KEY (app_id, file_id)
) STRICT, WITHOUT ROWID;

ALTER TABLE quarantined ADD COLUMN resolution TEXT;
ALTER TABLE quarantined ADD COLUMN resolved_at_ms INTEGER;
"#;

/// Version 9: what a slot's write said.
///
/// - `outbox_slots.said`, `refused_slots.said`: the value a write set on a
///   slot, as JSON text, when the write set it by a plain insert on an
///   entity named by its id; NULL for any other step. A refused write's
///   slot is covered when the server itself states that value after the
///   write was made (`covered_by = '$server'`): the refusal lost nothing.
const V9: &str = r#"
ALTER TABLE outbox_slots ADD COLUMN said TEXT;
ALTER TABLE refused_slots ADD COLUMN said TEXT;
"#;

/// Version 10: an index of the device's rows by value ([`super::page`]).
///
/// - `device_index`: for each attribute that has an index, the entities of
///   its namespace by their value of it, in an order values have; an entity
///   with no value is under a key of its own.
/// - `device_indexed`: which attributes have one. An index is made the
///   first time a read needs it, so a file that is never read by a page
///   holds none.
const V10: &str = r#"
CREATE TABLE device_index (
  attr INTEGER NOT NULL,
  k    BLOB NOT NULL,
  e    BLOB NOT NULL,
  PRIMARY KEY (attr, k, e)
) STRICT, WITHOUT ROWID;

CREATE TABLE device_indexed (
  attr INTEGER PRIMARY KEY NOT NULL
) STRICT;
"#;

/// Version 11: whether a server was ever given a write that waits.
///
/// - `outbox.offered`: the write was made with a session open, and so is on
///   the wire as soon as it is held. It is a column of the write's own row,
///   so saying it costs no page more.
/// - `counters.offered`: every write up to this place in the line may have
///   been given to a server. Written before the first frame that carries a
///   write made with no session. One number for however many wait: their rows
///   hold their bodies, and are not written again to say it.
///
/// A write neither names was never on any wire, and its host may take it
/// back. One in a file from before this version may have been.
const V11: &str = r#"
ALTER TABLE outbox ADD COLUMN offered INTEGER NOT NULL DEFAULT 1 CHECK (offered IN (0, 1));
INSERT INTO counters (name, value) VALUES ('offered', 0);
"#;

/// Version 12: the device's rows lie in the order they came.
///
/// Until here `device_entities` was a tree of its rows by the entity's id,
/// and an id says nothing of when an entity was made: whatever a change
/// brought landed all over the table, a page of 8,192 bytes rewritten for
/// each row. A row of more than a quarter of a page kept the rest on a page
/// of its own besides, as version 3 found of `query_entities`.
///
/// Now a row has a number, the next one, so what a change brings is written
/// at the end of an ordinary table. What finds a row names its number:
///
/// - `device_ids`: the number of an entity.
/// - `device_scopes`, `device_values`, `device_index`: as they were, with a
///   number where the id was. A number is a quarter of an id.
/// - `counters.device_settled`: every row that finds an entity numbered up
///   to here is in its table. What finds a later one may have been in the
///   memory of a process that ended ([`super::found`]).
///
/// And a row says since when it is so: `device_entities.tx` is the server's
/// transaction that last changed the entity, as far as this device was told.
/// It is what tells an entity that a question's last answer leaves out from
/// one that is newer than the answer ([`super::answered`]). It lies before
/// the facts, so that it is read without them. 0 for the rows an older
/// version held.
///
/// The rows an older version held are numbered in the order of their ids,
/// which is the order they lay in.
///
/// Two things are kept for the way back to an older store
/// ([`super::hand_back`]):
///
/// - `device_entities.local`: a second bit, set once the row is not as that
///   store held it.
/// - `device_gone`: what that store held and the device let go of stays
///   written down after its rows are all in.
const V12: &str = r#"
ALTER TABLE device_entities RENAME TO device_entities_v11;
ALTER TABLE device_scopes RENAME TO device_scopes_v11;
ALTER TABLE device_values RENAME TO device_values_v11;
ALTER TABLE device_index RENAME TO device_index_v11;

CREATE TABLE device_entities (
  n     INTEGER PRIMARY KEY,
  e     BLOB NOT NULL,
  local INTEGER NOT NULL,
  tx    INTEGER NOT NULL DEFAULT 0,
  data  BLOB NOT NULL
) STRICT;

CREATE TABLE device_ids (
  e BLOB PRIMARY KEY NOT NULL,
  n INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE device_scopes (
  ns INTEGER NOT NULL,
  n  INTEGER NOT NULL,
  PRIMARY KEY (ns, n)
) STRICT, WITHOUT ROWID;

CREATE TABLE device_values (
  attr INTEGER NOT NULL,
  v    BLOB NOT NULL,
  n    INTEGER NOT NULL,
  PRIMARY KEY (attr, v, n)
) STRICT, WITHOUT ROWID;

CREATE TABLE device_index (
  attr INTEGER NOT NULL,
  k    BLOB NOT NULL,
  n    INTEGER NOT NULL,
  PRIMARY KEY (attr, k, n)
) STRICT, WITHOUT ROWID;

-- Each table read in the order it lies in, which is the order the new one
-- is written in.
-- A row here does not say whether it is as an older store held it, so it is
-- marked as one that is not: whoever asks compares it.
INSERT INTO device_entities (e, local, data)
  SELECT e, local | 2, data FROM device_entities_v11 ORDER BY e;
INSERT INTO device_ids (e, n)
  SELECT e, n FROM device_entities ORDER BY n;
INSERT INTO device_scopes (ns, n)
  SELECT o.ns, i.n FROM device_scopes_v11 o JOIN device_ids i ON i.e = o.e ORDER BY o.ns, o.e;
INSERT INTO device_values (attr, v, n)
  SELECT o.attr, o.v, i.n FROM device_values_v11 o JOIN device_ids i ON i.e = o.e ORDER BY o.attr, o.v, o.e;
INSERT INTO device_index (attr, k, n)
  SELECT o.attr, o.k, i.n FROM device_index_v11 o JOIN device_ids i ON i.e = o.e ORDER BY o.attr, o.k, o.e;

DROP TABLE device_entities_v11;
DROP TABLE device_scopes_v11;
DROP TABLE device_values_v11;
DROP TABLE device_index_v11;

INSERT INTO counters (name, value) VALUES ('device_settled', 0);
"#;

/// Version 13: a waiting write is one row.
///
/// Until here it was in seven trees: its row, an index of the ids, its slots,
/// the text its host made it from and an index of those, and the number the
/// next row gets. A transcript line, made, accepted and removed, changed 17
/// pages of 8,192 bytes for its 9,100 bytes. And its rows, taken out, freed
/// pages that the next write took again.
///
/// Now its steps, its slots and its host's text are one value of its row
/// ([`super::body`]). What finds a row by the write's id is in the memory of
/// the one process that has the store open ([`super::outbox`]). A row whose
/// write is done with has no `state`, and the next write is put in it.
///
/// - `outbox.seq`: when the write came into the line. A later one has a
///   higher number, and none is used twice.
/// - `outbox.created_at_ms`, `seq`: the write's place in the line. A write
///   whose host says when it was made goes where that puts it, and behind
///   those that say the same.
///
/// The writes an older version held keep their order: each says it was made
/// after the one before it.
///
/// `older_back` is for an older store whose rows are being brought: what an
/// unanswered write of it did to them, to be taken back out as they come
/// ([`super::older_rows`]). It is empty once they are in.
///
/// Two more things for the way back to an older store ([`super::hand_back`]),
/// so that it is told what changed and does not look for it:
///
/// - `device_changed`: the rows that store held and that are not as it held
///   them. The ones that came since are numbered past every older one, and
///   are in no index.
/// - `files.since`: 1 for a record that store does not hold as it is here. A
///   file from before this version does not say, so there each has it.
///
/// And `queries.triples` is how many triples a result holds: a store that keeps
/// many results lets go of some when they hold too much together, and has to
/// know that without reading them.
///
/// A result whose `processed_tx_id` is below 0 is here by the names of its
/// entities alone ([`super::older_answers`]): their `data` is empty.
const V13: &str = r#"
ALTER TABLE queries ADD COLUMN triples INTEGER NOT NULL DEFAULT 0;

ALTER TABLE outbox RENAME TO outbox_v12;

CREATE INDEX device_changed ON device_entities (n) WHERE local >= 2 AND n < 1073741824;
ALTER TABLE files ADD COLUMN since INTEGER NOT NULL DEFAULT 1 CHECK (since IN (0, 1));

CREATE TABLE older_back (
  e    BLOB NOT NULL,
  at   INTEGER NOT NULL,
  back BLOB NOT NULL,
  PRIMARY KEY (e, at)
) STRICT, WITHOUT ROWID;

CREATE TABLE outbox (
  place           INTEGER PRIMARY KEY,
  seq             INTEGER,
  event_id        TEXT,
  state           TEXT CHECK (state IN ('pending', 'confirmed')),
  tx_id           INTEGER,
  created_at_ms   INTEGER,
  confirmed_at_ms INTEGER,
  offered         INTEGER NOT NULL DEFAULT 1 CHECK (offered IN (0, 1)),
  body            BLOB,
  CHECK (state IS NULL OR (seq IS NOT NULL AND event_id IS NOT NULL
                           AND created_at_ms IS NOT NULL AND body IS NOT NULL)),
  CHECK ((state = 'confirmed') = (confirmed_at_ms IS NOT NULL)),
  CHECK (state = 'confirmed' OR tx_id IS NULL)
) STRICT;
"#;

/// The rest of version 13, once each write of the old tables is in its row.
const V13_AFTER: &str = r#"
DROP TRIGGER host_body_leaves_with_the_refusal;
DROP TABLE outbox_slots;
DROP TABLE outbox_v12;

-- What is left here is a refused write's.
DELETE FROM host_bodies WHERE event_id NOT IN (SELECT event_id FROM refused);

CREATE TRIGGER host_body_leaves_with_the_refusal AFTER DELETE ON refused
BEGIN
  DELETE FROM host_bodies WHERE event_id = OLD.event_id;
END;
"#;

/// Version 14: since when something is known.
///
/// - `device_entities.data`: a row of which not everything came with one
///   transaction says so behind its facts, and since when it has each
///   ([`super::device`]). A build of 13 would take that for a row it cannot
///   read, which holds nothing, so it must not open the file.
/// - `queries.whole_tx_id`: the server last said all of the result as of this.
///   `NULL` when that is `processed_tx_id` too. Of a list that its host counted
///   since, that one is the count ([`super::answered`]).
const V14: &str = "ALTER TABLE queries ADD COLUMN whole_tx_id INTEGER;";

/// Version 15: what is kept of push notes ([`super::push`]). Nothing that
/// was there is changed.
const V15: &str = r#"
CREATE TABLE push_deltas (
  n    INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
) STRICT;

CREATE TABLE push_origins (
  origin TEXT PRIMARY KEY NOT NULL,
  seq    INTEGER NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE push_marks (
  id            TEXT NOT NULL,
  entity        TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  tx_id         TEXT,
  hydrated      INTEGER NOT NULL CHECK (hydrated IN (0, 1)),
  needs_full    INTEGER NOT NULL CHECK (needs_full IN (0, 1)),
  deleted       INTEGER NOT NULL CHECK (deleted IN (0, 1)),
  applied_at_ms INTEGER NOT NULL,
  PRIMARY KEY (id, entity)
) STRICT, WITHOUT ROWID;

CREATE TABLE push_notes (
  n          INTEGER PRIMARY KEY,
  event_id   TEXT NOT NULL UNIQUE,
  tx_id      INTEGER NOT NULL,
  made_at_ms INTEGER NOT NULL,
  steps      TEXT NOT NULL
) STRICT;
"#;

/// Put each write of the tables version 12 had in a row of its own.
fn one_row_a_write(tx: &Connection) -> Result<()> {
    tx.execute_batch(V13)?;
    {
        let mut writes = tx.prepare(
            "SELECT o.seq, o.event_id, o.state, o.tx_id, o.created_at_ms, o.confirmed_at_ms, o.offered, o.steps,
                    (SELECT body FROM host_bodies h WHERE h.event_id = o.event_id)
               FROM outbox_v12 o ORDER BY o.seq",
        )?;
        let mut slots = tx.prepare("SELECT entity, facet, said FROM outbox_slots WHERE seq = ?1")?;
        let mut put = tx.prepare(
            "INSERT INTO outbox (seq, event_id, state, tx_id, created_at_ms, confirmed_at_ms, offered, body)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )?;
        let mut rows = writes.query(())?;
        let mut last = 0;
        while let Some(row) = rows.next()? {
            let seq: i64 = row.get(0)?;
            let slots = slots
                .query_map([seq], |r| {
                    Ok(super::Slot { entity: r.get(0)?, facet: r.get(1)?, said: r.get(2)? })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let steps: String = row.get(7)?;
            let host: Option<String> = row.get(8)?;
            let made: i64 = row.get(4)?;
            last = made.max(last + 1);
            put.execute(rusqlite::params![
                seq,
                row.get::<_, Value>(1)?,
                row.get::<_, Value>(2)?,
                row.get::<_, Value>(3)?,
                last,
                row.get::<_, Value>(5)?,
                row.get::<_, Value>(6)?,
                super::body::pack(&steps, &slots, host.as_deref()),
            ])?;
        }
    }
    tx.execute_batch(V13_AFTER)?;
    Ok(())
}

/// Say of each result a file of an older version holds how many triples are
/// in it.
fn count_triples(tx: &Connection) -> Result<()> {
    let mut held: BTreeMap<i64, i64> = BTreeMap::new();
    let mut rows = tx.prepare("SELECT q_id, data FROM query_entities")?;
    let mut rows = rows.query(())?;
    while let Some(row) = rows.next()? {
        let data = row.get_ref(1)?.as_blob().unwrap_or_default();
        *held.entry(row.get(0)?).or_default() += triples_in(data) as i64;
    }
    let mut say = tx.prepare("UPDATE queries SET triples = ?2 WHERE q_id = ?1")?;
    for (q_id, triples) in held {
        say.execute([q_id, triples])?;
    }
    Ok(())
}

/// The version of the file's schema. One of a newer build is refused: this
/// one does not know what its rows mean.
pub(super) fn version(conn: &Connection) -> Result<i64> {
    let found: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if found > VERSION {
        return Err(Error::NewerSchema {
            found,
            supported: VERSION,
        });
    }
    Ok(found)
}

/// Bring the file to this build's schema, in one transaction.
pub(crate) fn migrate(conn: &mut Connection) -> Result<()> {
    if version(conn)? == VERSION {
        return Ok(());
    }
    // Asked again when nobody else can write: another client that opened the
    // file at the same time may have brought it here.
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let found = version(&tx)?;
    if found == VERSION {
        return Ok(());
    }
    if found < 1 {
        tx.execute_batch(V1)?;
    }
    if found < 2 {
        tx.execute_batch(V2)?;
    }
    if found < 3 {
        tx.execute_batch(V3)?;
    }
    if found < 4 {
        tx.execute_batch(V4)?;
    }
    if found < 5 {
        tx.execute_batch(V5)?;
    }
    if found < 6 {
        tx.execute_batch(V6)?;
    }
    if found < 7 {
        tx.execute_batch(V7)?;
    }
    if found < 8 {
        tx.execute_batch(V8)?;
    }
    if found < 9 {
        tx.execute_batch(V9)?;
    }
    if found < 10 {
        tx.execute_batch(V10)?;
    }
    if found < 11 {
        tx.execute_batch(V11)?;
    }
    if found < 12 {
        tx.execute_batch(V12)?;
    }
    if found < 13 {
        one_row_a_write(&tx)?;
        count_triples(&tx)?;
    }
    if found < 14 {
        tx.execute_batch(V14)?;
    }
    if found < 15 {
        tx.execute_batch(V15)?;
    }
    tx.pragma_update(None, "user_version", VERSION)?;
    tx.commit()?;
    // A file that held version 2's table still holds its pages, now free.
    // Once, here, they are given back: the file is written again without
    // them. A store that cannot do it now (another connection has the file
    // open) keeps the pages, and later writes use them.
    if found == 2 {
        give_back_free_pages(conn);
    }
    Ok(())
}

/// Write the file again without its free pages. The copy is made in a file
/// beside it, not in memory, whatever the connection keeps its temporary
/// tables in: a store may be larger than a phone has memory to spare.
fn give_back_free_pages(conn: &Connection) {
    let kept: i64 = conn.query_row("PRAGMA temp_store", [], |r| r.get(0)).unwrap_or(0);
    let _ = conn.pragma_update(None, "temp_store", 1);
    let _ = conn.execute_batch("VACUUM");
    let _ = conn.pragma_update(None, "temp_store", kept);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(conn: &Connection) -> i64 {
        conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap()
    }

    fn tables(conn: &Connection) -> Vec<String> {
        let mut select = conn
            .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
            .unwrap();
        let names = select.query_map([], |r| r.get(0)).unwrap();
        names.map(|n| n.unwrap()).collect()
    }

    /// A file as version 1 left it: a write waiting, a refusal, the catalog,
    /// and a result kept as rows of triples.
    fn a_version_1_file() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute_batch(V1).unwrap();
        conn.pragma_update(None, "user_version", 1).unwrap();
        conn.execute_batch(
            r#"
            INSERT INTO meta (key, value) VALUES ('owner', 'app a on https://example.test');
            INSERT INTO outbox (event_id, steps, state, created_at_ms)
              VALUES ('waiting', '[["add-triple","e1","a-title","hello"]]', 'pending', 10);
            INSERT INTO outbox_slots (seq, entity, facet) VALUES (1, 'e1', 'a-title');
            INSERT INTO refused (seq, event_id, kind, message, created_at_ms, refused_at_ms,
                                 byte_count, slot_count, open_slots)
              VALUES (7, 'refused-1', 'permission-denied', 'no', 5, 6, 2, 1, 1);
            INSERT INTO refused_bodies (id, steps) VALUES (1, '[]');
            INSERT INTO refused_slots (entity, facet, id, seq) VALUES ('e9', 'a-title', 1, 7);
            INSERT INTO attrs (id, json) VALUES ('a-title', '{"id":"a-title"}');
            INSERT INTO local_ids (name, id) VALUES ('device', 'the-device');
            INSERT INTO queries (hash, query, version, updated_at_ms, used_at_ms)
              VALUES ('h1', '{"todos":{}}', 3, 10, 10);
            INSERT INTO query_triples (hash, e, a, v, t) VALUES ('h1', 'e1', 'a-title', '"one"', 10);
            "#,
        )
        .unwrap();
        conn
    }

    /// A file as version `version` left it, with nothing in it.
    fn a_file_of(version: usize) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        for step in [V1, V2, V3, V4, V5, V6, V7, V8, V9, V10, V11, V12].iter().take(version) {
            conn.execute_batch(step).unwrap();
        }
        conn.pragma_update(None, "user_version", version as i64).unwrap();
        conn
    }

    #[test]
    fn a_file_made_before_pages_gains_an_empty_index_and_keeps_its_rows() {
        // The device's rows, and no index of them.
        let mut conn = a_file_of(9);
        conn.execute("INSERT INTO device_entities (e, local, data) VALUES (x'01', 0, x'cc')", []).unwrap();

        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);
        let tables = tables(&conn);
        assert!(tables.contains(&"device_index".to_string()), "{tables:?}");
        assert!(tables.contains(&"device_indexed".to_string()), "{tables:?}");
        let count = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap() };
        assert_eq!(count("SELECT COUNT(*) FROM device_entities"), 1);
        // No index is made until a read asks for one.
        assert_eq!(count("SELECT COUNT(*) FROM device_indexed"), 0);
        assert_eq!(count("SELECT COUNT(*) FROM device_index"), 0);
    }

    #[test]
    fn the_devices_rows_of_a_version_11_file_are_numbered_and_found_by_all_that_found_them() {
        let mut conn = a_file_of(11);
        conn.execute_batch(
            r#"
            INSERT INTO device_names (id, name) VALUES (1, 'notes'), (2, 'notes/list'), (3, 'notes/at');
            INSERT INTO device_indexed (attr) VALUES (3);
            INSERT INTO device_entities (e, local, data) VALUES (x'0a', 1, x'aa'), (x'01', 0, x'11'), (x'07', 0, x'77');
            INSERT INTO device_scopes (ns, e) VALUES (1, x'0a'), (1, x'01'), (1, x'07');
            INSERT INTO device_values (attr, v, e) VALUES (2, x'ff', x'01'), (2, x'ff', x'0a'), (2, x'ee', x'07');
            INSERT INTO device_index (attr, k, e) VALUES (3, x'0201', x'0a'), (3, x'0202', x'07'), (3, x'0202', x'01');
            "#,
        )
        .unwrap();
        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);

        let all = |sql: &str| -> String { one(&conn, &format!("SELECT group_concat(said, ' ') FROM ({sql})")) };
        assert_eq!(
            all("SELECT n || ':' || hex(e) || ':' || local || ':' || hex(data) AS said FROM device_entities ORDER BY n"),
            "1:01:2:11 2:07:2:77 3:0A:3:AA",
            "in the order of their ids, and each as changed since the copy: nothing says which were"
        );
        assert_eq!(all("SELECT hex(e) || ':' || n AS said FROM device_ids ORDER BY e"), "01:1 07:2 0A:3");
        assert_eq!(all("SELECT ns || ':' || n AS said FROM device_scopes ORDER BY ns, n"), "1:1 1:2 1:3");
        assert_eq!(
            all("SELECT attr || ':' || hex(v) || ':' || n AS said FROM device_values ORDER BY attr, v, n"),
            "2:EE:2 2:FF:1 2:FF:3"
        );
        assert_eq!(
            all("SELECT attr || ':' || hex(k) || ':' || n AS said FROM device_index ORDER BY attr, k, n"),
            "3:0201:3 3:0202:1 3:0202:2"
        );
        assert_eq!(one::<i64>(&conn, "SELECT value FROM counters WHERE name = 'device_settled'"), 0);
        assert!(!tables(&conn).iter().any(|table| table.ends_with("_v11")), "{:?}", tables(&conn));
        assert_eq!(one::<String>(&conn, "PRAGMA integrity_check"), "ok");
    }

    #[test]
    fn a_write_that_waits_in_a_version_10_file_reads_as_one_a_server_may_have_been_given() {
        let mut conn = a_file_of(10);
        conn.execute(
            "INSERT INTO outbox (event_id, steps, state, created_at_ms) VALUES ('waits', '[]', 'pending', 1)",
            [],
        )
        .unwrap();
        migrate(&mut conn).unwrap();
        assert_eq!(one::<i64>(&conn, "SELECT offered FROM outbox WHERE event_id = 'waits'"), 1);
        assert_eq!(one::<i64>(&conn, "SELECT value FROM counters WHERE name = 'offered'"), 0);
    }

    /// What the write made under `event_id` holds.
    fn held(conn: &Connection, event_id: &str) -> super::super::body::Body {
        let packed: Vec<u8> = conn
            .query_row("SELECT body FROM outbox WHERE event_id = ?1", [event_id], |r| r.get(0))
            .unwrap();
        super::super::body::Body::read(&packed).unwrap()
    }

    #[test]
    fn the_writes_of_a_version_12_file_are_a_row_each_in_the_order_they_came() {
        let mut conn = a_file_of(12);
        conn.execute_batch(
            r#"
            INSERT INTO outbox (event_id, steps, state, tx_id, created_at_ms, confirmed_at_ms, attempts, last_error, offered) VALUES
              ('w1', '[1]', 'confirmed', 41, 10, 12, 0, NULL, 1),
              ('w2', '[2]', 'pending', NULL, 10, NULL, 3, 'timed out', 0),
              ('w3', '[3]', 'pending', NULL, 5, NULL, 0, NULL, 1);
            INSERT INTO outbox_slots (seq, entity, facet, said) VALUES (2, 'e2', 'todos/title', '"two"'), (2, 'e2', 'todos/done', NULL);
            INSERT INTO refused (seq, event_id, kind, message, created_at_ms, refused_at_ms, byte_count, slot_count, open_slots)
              VALUES (9, 'r1', 'refused', 'no', 1, 2, 2, 0, 0);
            INSERT INTO refused_bodies (id, steps) VALUES (1, '[9]');
            INSERT INTO host_bodies (event_id, body) VALUES ('w2', 'as its host made it'), ('r1', 'and this one'), ('nobody''s', '');
            UPDATE counters SET value = 1 WHERE name = 'offered';
            "#,
        )
        .unwrap();
        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);

        let all = |sql: &str| -> String { one(&conn, &format!("SELECT group_concat(said, ' ') FROM ({sql})")) };
        assert_eq!(
            all("SELECT event_id || ':' || seq || ':' || state || ':' || created_at_ms || ':' || offered AS said
                   FROM outbox ORDER BY created_at_ms, seq"),
            "w1:1:confirmed:10:1 w2:2:pending:11:0 w3:3:pending:12:1",
            "each was made after the one before it"
        );
        assert_eq!(all("SELECT tx_id || ':' || confirmed_at_ms AS said FROM outbox WHERE event_id = 'w1'"), "41:12");
        let w2 = held(&conn, "w2");
        assert_eq!((w2.steps(), w2.host()), ("[2]", Some("as its host made it")));
        assert_eq!(
            w2.slots().unwrap(),
            [
                super::super::Slot::new("e2", "todos/done"),
                super::super::Slot::new("e2", "todos/title").saying(Some("\"two\"".into())),
            ]
        );
        assert_eq!((held(&conn, "w3").steps(), held(&conn, "w3").host()), ("[3]", None));

        // The refused write's text stays with it, and goes with it.
        assert_eq!(all("SELECT event_id AS said FROM host_bodies"), "r1");
        conn.execute("DELETE FROM refused WHERE event_id = 'r1'", []).unwrap();
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM host_bodies"), 0);
        let tables = tables(&conn);
        assert!(!tables.iter().any(|table| table == "outbox_slots" || table == "outbox_v12"), "{tables:?}");
        assert_eq!(one::<String>(&conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM pragma_foreign_key_check"), 0);
    }

    #[test]
    fn a_new_file_is_made_at_the_newest_version() {
        let mut conn = Connection::open_in_memory().unwrap();
        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);
        let tables = tables(&conn);
        assert!(tables.contains(&"query_entities".to_string()), "{tables:?}");
        assert!(!tables.contains(&"query_triples".to_string()), "{tables:?}");
        // Opening it again changes nothing.
        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);
    }

    #[test]
    fn a_version_1_file_keeps_its_writes_and_refusals_and_drops_only_cached_results() {
        let mut conn = a_version_1_file();
        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);

        let count = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap() };
        assert_eq!(count("SELECT COUNT(*) FROM outbox WHERE event_id = 'waiting'"), 1);
        let waiting = held(&conn, "waiting");
        assert_eq!(waiting.steps(), r#"[["add-triple","e1","a-title","hello"]]"#);
        assert_eq!(waiting.slots().unwrap(), [super::super::Slot::new("e1", "a-title")]);
        assert_eq!(count("SELECT COUNT(*) FROM refused WHERE event_id = 'refused-1'"), 1);
        assert_eq!(count("SELECT COUNT(*) FROM refused_bodies"), 1);
        assert_eq!(count("SELECT COUNT(*) FROM refused_slots"), 1);
        assert_eq!(count("SELECT value FROM counters WHERE name = 'refused'"), 1);
        assert_eq!(count("SELECT COUNT(*) FROM attrs"), 1);
        assert_eq!(count("SELECT COUNT(*) FROM local_ids"), 1);
        assert_eq!(count("SELECT COUNT(*) FROM meta WHERE key = 'owner'"), 1);

        // The cached result is gone: the server's next answer writes it again.
        assert_eq!(count("SELECT COUNT(*) FROM queries"), 0);
        assert_eq!(count("SELECT COUNT(*) FROM query_entities"), 0);
        assert!(!tables(&conn).contains(&"query_triples".to_string()));
    }

    /// A file as version 2 left it, on disk: two queries' results, `rows`
    /// entities of `row_bytes` each in the first, with a write waiting and
    /// the catalog beside them.
    fn a_version_2_file(path: &std::path::Path, rows: u32, row_bytes: usize) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute_batch(V1).unwrap();
        conn.execute_batch(V2).unwrap();
        conn.pragma_update(None, "user_version", 2).unwrap();
        conn.execute_batch(
            r#"
            INSERT INTO meta (key, value) VALUES ('owner', 'app a on https://example.test');
            INSERT INTO outbox (event_id, steps, state, created_at_ms)
              VALUES ('waiting', '[["add-triple","e1","a-title","hello"]]', 'pending', 10);
            INSERT INTO attrs (id, json) VALUES ('a-title', '{"id":"a-title"}');
            INSERT INTO queries (hash, query, version, processed_tx_id, page_info, updated_at_ms, used_at_ms)
              VALUES ('h1', '{"lines":{}}', 3, 41, '{"lines":{}}', 10, 11), ('h2', '{"notes":{}}', NULL, NULL, NULL, 12, 13);
            INSERT INTO query_entities (q_id, e, data) VALUES (2, x'0102', x'aa'), (2, x'0101', x'bb');
            "#,
        )
        .unwrap();
        conn.execute_batch("BEGIN").unwrap();
        {
            let mut insert = conn
                .prepare("INSERT INTO query_entities (q_id, e, data) VALUES (1, ?1, ?2)")
                .unwrap();
            // In no order, as version 2 wrote them.
            for n in 0..rows {
                let key = n.wrapping_mul(2_654_435_761).to_be_bytes();
                let data = vec![(n % 251) as u8; row_bytes];
                insert.execute(rusqlite::params![&key[..], data]).unwrap();
            }
        }
        conn.execute_batch("COMMIT").unwrap();
        conn
    }

    fn one<T: rusqlite::types::FromSql>(conn: &Connection, sql: &str) -> T {
        conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    #[test]
    fn a_new_files_entities_are_rows_of_an_ordinary_table_keyed_by_query_and_entity() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        migrate(&mut conn).unwrap();
        let sql: String = one(&conn, "SELECT sql FROM sqlite_schema WHERE name = 'query_entities'");
        assert!(!sql.to_uppercase().contains("WITHOUT ROWID"), "{sql}");
        assert!(sql.contains("PRIMARY KEY (q_id, e)"), "{sql}");
        assert!(!tables(&conn).contains(&"query_entities_v2".to_string()));

        // The key still holds: one row for an entity of a query, and a
        // query's rows go with the query.
        conn.execute_batch(
            r#"
            INSERT INTO queries (hash, query, updated_at_ms, used_at_ms) VALUES ('h', '{}', 1, 1);
            INSERT INTO query_entities (q_id, e, data) VALUES (1, x'01', x'aa');
            INSERT OR REPLACE INTO query_entities (q_id, e, data) VALUES (1, x'01', x'bb');
            "#,
        )
        .unwrap();
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM query_entities"), 1);
        assert_eq!(one::<Vec<u8>>(&conn, "SELECT data FROM query_entities"), vec![0xbb]);
        assert!(conn
            .execute("INSERT INTO query_entities (q_id, e, data) VALUES (1, x'01', x'cc')", [])
            .is_err());
        conn.execute("DELETE FROM queries WHERE hash = 'h'", []).unwrap();
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM query_entities"), 0);
    }

    /// A file version 2 wrote keeps every row through the change, in a file
    /// less than half the size when its rows are wide.
    #[test]
    fn a_version_2_file_keeps_every_row_and_gives_back_the_pages_its_wide_rows_took() {
        const ROWS: u32 = 3_000;
        const ROW_BYTES: usize = 1_300;
        let dir = std::env::temp_dir().join(format!("instant-client-schema-v3-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let mut conn = a_version_2_file(&path, ROWS, ROW_BYTES);
        let rows_before: Vec<(i64, Vec<u8>, Vec<u8>)> = {
            let mut select = conn.prepare("SELECT q_id, e, data FROM query_entities ORDER BY q_id, e").unwrap();
            let rows = select.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
            rows.map(|row| row.unwrap()).collect()
        };
        assert_eq!(rows_before.len(), ROWS as usize + 2);
        let pages_before: i64 = one(&conn, "PRAGMA page_count");
        // Each wide row had a page of its own beside the tree.
        assert!(pages_before > i64::from(ROWS), "{pages_before} pages for {ROWS} wide rows under version 2");

        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);

        // Every row, as it was, under the same key.
        let rows_after: Vec<(i64, Vec<u8>, Vec<u8>)> = {
            let mut select = conn.prepare("SELECT q_id, e, data FROM query_entities ORDER BY q_id, e").unwrap();
            let rows = select.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
            rows.map(|row| row.unwrap()).collect()
        };
        assert!(rows_after == rows_before, "the rows are not the rows the file held");
        // They lie in the table in the order of their keys.
        let in_order: i64 = one(
            &conn,
            "SELECT COUNT(*) FROM (SELECT q_id, e, LAG(q_id) OVER (ORDER BY rowid) AS q0, LAG(e) OVER (ORDER BY rowid) AS e0
                                     FROM query_entities)
              WHERE q0 IS NOT NULL AND (q0 > q_id OR (q0 = q_id AND e0 >= e))",
        );
        assert_eq!(in_order, 0, "rows out of key order");
        // What was beside them is as it was.
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM queries"), 2);
        assert_eq!(one::<i64>(&conn, "SELECT processed_tx_id FROM queries WHERE hash = 'h1'"), 41);
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM outbox WHERE event_id = 'waiting'"), 1);
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM attrs"), 1);
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM meta WHERE key = 'owner'"), 1);
        assert!(!tables(&conn).contains(&"query_entities_v2".to_string()));
        assert_eq!(one::<String>(&conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM pragma_foreign_key_check"), 0);

        // The file is the size of its rows again: the pages the old table
        // took are given back, not kept as free pages.
        let pages_after: i64 = one(&conn, "PRAGMA page_count");
        assert_eq!(one::<i64>(&conn, "PRAGMA freelist_count"), 0);
        assert!(
            pages_after * 2 < pages_before,
            "{pages_before} pages under version 2, {pages_after} after: wide rows should take less than half"
        );
        let row_bytes = i64::from(ROWS) * (ROW_BYTES as i64 + 4);
        assert!(
            pages_after * 4096 < row_bytes * 5 / 4,
            "{pages_after} pages for {row_bytes} bytes of rows"
        );

        // Opening it again changes nothing, and a query's rows still go with it.
        migrate(&mut conn).unwrap();
        assert_eq!(one::<i64>(&conn, "PRAGMA page_count"), pages_after);
        conn.execute("DELETE FROM queries WHERE hash = 'h1'", []).unwrap();
        assert_eq!(one::<i64>(&conn, "SELECT COUNT(*) FROM query_entities"), 2);
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What version 15 adds stands beside what was there.
    #[test]
    fn a_version_14_file_gains_the_tables_of_push_notes_and_keeps_its_rows() {
        let mut conn = a_version_1_file();
        migrate(&mut conn).unwrap();
        let push = ["push_deltas", "push_marks", "push_notes", "push_origins"];
        for table in push {
            conn.execute_batch(&format!("DROP TABLE {table}")).unwrap();
        }
        conn.pragma_update(None, "user_version", 14).unwrap();
        let as_it_was = tables(&conn);
        let rows = |conn: &Connection| -> Vec<i64> {
            let count = |table: &String| conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)).unwrap();
            as_it_was.iter().map(count).collect()
        };
        let rows_before = rows(&conn);

        migrate(&mut conn).unwrap();
        assert_eq!(version(&conn), VERSION);
        assert_eq!(rows(&conn), rows_before);
        let mut with_them: Vec<String> = as_it_was.iter().cloned().chain(push.map(String::from)).collect();
        with_them.sort();
        assert_eq!(tables(&conn), with_them);
    }

    #[test]
    fn a_file_from_a_newer_build_is_refused_and_left_alone() {
        let mut conn = Connection::open_in_memory().unwrap();
        migrate(&mut conn).unwrap();
        conn.pragma_update(None, "user_version", VERSION + 1).unwrap();
        let refused = migrate(&mut conn);
        assert!(matches!(refused, Err(Error::NewerSchema { found, supported })
            if found == VERSION + 1 && supported == VERSION));
        assert_eq!(version(&conn), VERSION + 1);
    }
}
