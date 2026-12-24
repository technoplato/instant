//! What an entity is found by, and the order that is written in.
//!
//! An entity's row has a number, the next one when the device came to hold
//! it ([`super::device`]), so what a change brings lies together at the end
//! of that table. Four tables find a row by something else: the entity's id,
//! its namespace, an id it holds, and its place in an index
//! ([`super::page`]). Each is keyed by what is looked for, so the rows that
//! find one entity lie far apart.
//!
//! SQLite writes pages. A row that lands on a page of its own costs that
//! page, 4,096 bytes for its thirty, once in the log and once in the file,
//! and costs it again in the next commit. So these rows are gathered in
//! memory first, the run, and written in the order of their tables, each
//! page then once for all the rows that lie on it:
//!
//! ```text
//!   a change ─┬─ the entity ──────▶ device_entities, at its end, in the change's commit
//!             └─ what finds it ───▶ the run: in memory, read with the tables
//!                                      │ some thousands of rows, and nothing else to do
//!                                      ▼
//!                                   the tables, in order, a part a commit
//! ```
//!
//! A reader asks `found_ids`, `found_scopes`, `found_values` and
//! `found_index`: the run and the tables as one. A row may be in both for a
//! while, so whoever reads one takes an entity once.
//!
//! The run is not kept, and nothing is lost with it: it says only what the
//! entities say themselves. `counters.device_settled` is the number up to
//! which every entity is found by the tables alone. An open works out what
//! finds the ones after it ([`Tx::gather_again`]), and so does a client that
//! finds that another one changed the file: a tail of the table, read in
//! order, and as short as the run is allowed to be long. The entities an
//! older store held are gone over by their own copy instead
//! ([`super::older_rows`]), which may gather far more.
//!
//! What moves in the tables for an entity they already find is written to
//! them at once: only its row says what it is found by now, and an open does
//! not go back to it.

use std::collections::BTreeSet;

use instant_core::compact::{Eid, SVal};
use rusqlite::types::Value;
use rusqlite::{params, params_from_iter};

use super::codec::decode_eid;
use super::device::{key_of, namespace_of, Entity};
use super::page::keys_of;
use super::{Result, Store, Tx};

/// The number of the first entity a query or a write of this device brought.
/// Below it are the ones an older store held, numbered from 1 in the order
/// of their ids: that is the order they come in, so their rows and their ids
/// both lie at the end of their tables as they are written.
pub(super) const OWN: i64 = 1 << 30;

/// Past this many rows the run is put into its tables when the store has
/// nothing else to do. Half a megabyte of memory, some nine hundred
/// entities for an open to go over again; with eight times as many, a store
/// being filled writes a tenth less.
const LONG: u64 = 8_192;

/// Past this many it is put there before the change that made it so long is
/// committed, whatever waits: twice what the copy of an older store gathers.
const FULL: u64 = 2 * super::older_rows::GATHERED;

/// How many rows of the run one commit puts into the tables: they lie next
/// to each other, so it is a few pages, and what waits behind it waits that
/// long.
const A_PART: usize = 4_096;

/// How many entities an open reads at a time.
const READ_AT_ONCE: i64 = 256;

/// The run, and what a reader asks. They are this connection's own, in
/// memory (`temp_store`).
const IN_MEMORY: &str = r#"
CREATE TEMP TABLE IF NOT EXISTS run_ids (e BLOB PRIMARY KEY NOT NULL, n INTEGER NOT NULL) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS run_scopes (ns INTEGER NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (ns, n)) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS run_values (attr INTEGER NOT NULL, v BLOB NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (attr, v, n)) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS run_index (attr INTEGER NOT NULL, k BLOB NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (attr, k, n)) WITHOUT ROWID;
CREATE TEMP VIEW IF NOT EXISTS found_ids AS SELECT e, n FROM temp.run_ids UNION ALL SELECT e, n FROM main.device_ids;
CREATE TEMP VIEW IF NOT EXISTS found_scopes AS SELECT ns, n FROM temp.run_scopes UNION ALL SELECT ns, n FROM main.device_scopes;
CREATE TEMP VIEW IF NOT EXISTS found_values AS SELECT attr, v, n FROM temp.run_values UNION ALL SELECT attr, v, n FROM main.device_values;
CREATE TEMP VIEW IF NOT EXISTS found_index AS SELECT attr, k, n FROM temp.run_index UNION ALL SELECT attr, k, n FROM main.device_index;
"#;

/// One of the tables that find an entity, in the order they are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Table {
    /// The entity's id.
    Id,
    /// Namespace.
    Scope,
    /// Attribute, an id the entity holds as its value.
    Value,
    /// Attribute, key.
    Index,
}

/// What is asked of a table and of its part of the run. A row's three parts
/// are bound as `?1` the number of the namespace or the attribute, `?2` the
/// id or the key, `?3` the entity's number; a table names those it has.
struct Statements {
    put: &'static str,
    drop: &'static str,
    put_in_run: &'static str,
    drop_from_run: &'static str,
    count_run: &'static str,
    /// The key of the row that `?1` rows lie before.
    after_so_many: &'static str,
    /// Move the rows before a key into the table; forget them.
    settle_before: &'static str,
    forget_before: &'static str,
    /// The same for all there are.
    settle_all: &'static str,
    forget_all: &'static str,
}

macro_rules! statements {
    ($table:literal, $run:literal, $columns:literal, $values:literal, $is:literal, $key:literal, $before:literal) => {
        Statements {
            put: concat!("INSERT OR IGNORE INTO main.", $table, " (", $columns, ") VALUES (", $values, ")"),
            drop: concat!("DELETE FROM main.", $table, " WHERE ", $is),
            put_in_run: concat!("INSERT OR IGNORE INTO temp.", $run, " (", $columns, ") VALUES (", $values, ")"),
            drop_from_run: concat!("DELETE FROM temp.", $run, " WHERE ", $is),
            count_run: concat!("SELECT COUNT(*) FROM temp.", $run),
            after_so_many: concat!("SELECT ", $key, " FROM temp.", $run, " ORDER BY ", $key, " LIMIT 1 OFFSET ?1"),
            settle_before: concat!(
                "INSERT OR IGNORE INTO main.", $table, " (", $columns, ") SELECT ", $columns, " FROM temp.", $run,
                " WHERE ", $before, " ORDER BY ", $key
            ),
            forget_before: concat!("DELETE FROM temp.", $run, " WHERE ", $before),
            settle_all: concat!(
                "INSERT OR IGNORE INTO main.", $table, " (", $columns, ") SELECT ", $columns, " FROM temp.", $run,
                " ORDER BY ", $key
            ),
            forget_all: concat!("DELETE FROM temp.", $run),
        }
    };
}

static IDS: Statements = statements!("device_ids", "run_ids", "e, n", "?2, ?3", "e = ?2 AND n = ?3", "e", "e < ?1");
static SCOPES: Statements = statements!(
    "device_scopes", "run_scopes", "ns, n", "?1, ?3", "ns = ?1 AND n = ?3", "ns, n", "(ns, n) < (?1, ?2)"
);
static VALUES: Statements = statements!(
    "device_values", "run_values", "attr, v, n", "?1, ?2, ?3", "attr = ?1 AND v = ?2 AND n = ?3", "attr, v, n",
    "(attr, v, n) < (?1, ?2, ?3)"
);
static INDEX: Statements = statements!(
    "device_index", "run_index", "attr, k, n", "?1, ?2, ?3", "attr = ?1 AND k = ?2 AND n = ?3", "attr, k, n",
    "(attr, k, n) < (?1, ?2, ?3)"
);

impl Table {
    const ALL: [Table; 4] = [Table::Id, Table::Scope, Table::Value, Table::Index];

    fn sql(self) -> &'static Statements {
        match self {
            Table::Id => &IDS,
            Table::Scope => &SCOPES,
            Table::Value => &VALUES,
            Table::Index => &INDEX,
        }
    }
}

/// Where a row that finds an entity lies: the table, the number of the
/// namespace or the attribute (0 for an id), and the id or the key (empty
/// for a namespace).
pub(super) type Place = (Table, i64, Vec<u8>);

/// Rows that find entities, to put and to take away, gathered over one
/// change and written in the order of the tables ([`Tx::write_rows`]).
#[derive(Default)]
pub(super) struct Rows {
    put: Vec<(Place, i64)>,
    drop: Vec<(Place, i64)>,
}

/// How many rows one change gathers before they are written: some 8 MB. A
/// change of more is written in as many sorted parts.
const GATHERED: usize = 65_536;

impl Rows {
    /// Whether to write these before more are gathered.
    pub(super) fn are_many(&self) -> bool {
        self.put.len() + self.drop.len() >= GATHERED
    }

    /// The entity numbered `n` was found by `old` and is found by `new`.
    pub(super) fn moved(&mut self, n: i64, old: BTreeSet<Place>, new: BTreeSet<Place>) {
        self.drop.extend(old.difference(&new).map(|place| (place.clone(), n)));
        self.put.extend(new.into_iter().filter(|place| !old.contains(place)).map(|place| (place, n)));
    }

    pub(super) fn put(&mut self, place: Place, n: i64) {
        self.put.push((place, n));
    }

    pub(super) fn put_all(&mut self, n: i64, places: BTreeSet<Place>) {
        self.put.extend(places.into_iter().map(|place| (place, n)));
    }
}

/// What a connection knows of the run and of the entities' numbers, so as
/// not to ask. All of it can be read again, and is once a transaction that
/// changed it is undone.
#[derive(Default)]
pub(super) struct Gathering {
    /// How many rows are in the run.
    rows: Option<u64>,
    /// `counters.device_settled`.
    settled: Option<i64>,
    /// The number the next entity of a query's or a write's gets, and the
    /// next one of an older store's.
    next_own: Option<i64>,
    next_older: Option<i64>,
}

impl Tx<'_> {
    // -----------------------------------------------------------------------
    // Numbers
    // -----------------------------------------------------------------------

    /// The number for an entity a query or a write of this device brought.
    /// One that was given is not given again while the store is open, nor,
    /// after, one the tables were said to be whole up to.
    pub(super) fn next_own(&mut self) -> Result<i64> {
        let next = match self.names.gathering.next_own {
            Some(next) => next,
            None => self.last_number()?.max(self.settled()?).max(OWN - 1) + 1,
        };
        self.names.gathering.next_own = Some(next + 1);
        Ok(next)
    }

    /// The number for an entity an older store held.
    pub(super) fn next_older(&mut self) -> Result<i64> {
        let next = match self.names.gathering.next_older {
            Some(next) => next,
            None => {
                let last: Option<i64> =
                    self.row("SELECT MAX(n) FROM device_entities WHERE n < ?1", params![OWN], |r| r.get(0))?.flatten();
                last.unwrap_or(0) + 1
            }
        };
        self.names.gathering.next_older = Some(next + 1);
        Ok(next)
    }

    /// The greatest number an entity has.
    fn last_number(&self) -> Result<i64> {
        let last: Option<i64> = self.row("SELECT MAX(n) FROM device_entities", (), |r| r.get(0))?.flatten();
        Ok(last.unwrap_or(0))
    }

    /// The number up to which every entity of this device's own is found by
    /// the tables alone.
    fn settled(&mut self) -> Result<i64> {
        if let Some(settled) = self.names.gathering.settled {
            return Ok(settled);
        }
        let settled =
            self.row("SELECT value FROM counters WHERE name = 'device_settled'", (), |r| r.get(0))?.unwrap_or(0);
        self.names.gathering.settled = Some(settled);
        Ok(settled)
    }

    // -----------------------------------------------------------------------
    // What finds an entity
    // -----------------------------------------------------------------------

    /// Every row that finds `entity`, whose id is `id`.
    pub(super) fn finds(&mut self, id: &Eid, entity: &Entity) -> Result<BTreeSet<Place>> {
        let own = match id {
            Eid::Uuid(uuid) => Some(uuid.0),
            _ => None,
        };
        let mut places = BTreeSet::from([(Table::Id, 0, key_of(id))]);
        let mut spaces: Vec<&str> = Vec::new();
        for fact in &entity.facts {
            let ns = namespace_of(&fact.attr);
            if !spaces.contains(&ns) {
                spaces.push(ns);
                places.insert((Table::Scope, self.name_id(ns)?, Vec::new()));
            }
            if let SVal::Uuid(uuid) = &fact.value {
                // Whoever looks for an `id` asks for the entity itself. Any
                // other value may be the entity's own id too, as that of a
                // link whose two ends are one entity.
                if own != Some(uuid.0) || !fact.attr.ends_with("/id") {
                    places.insert((Table::Value, self.name_id(&fact.attr)?, uuid.0.to_vec()));
                }
            }
        }
        let indexed = self.indexed()?;
        for (attr, name) in indexed.iter() {
            if spaces.contains(&namespace_of(name)) {
                places.extend(keys_of(&entity.facts, name).into_iter().map(|k| (Table::Index, *attr, k)));
            }
        }
        Ok(places)
    }

    /// Write what a change gathered and leave `rows` empty: what finds an
    /// entity past [`Tx::settled`] into the run, and the rest into the
    /// tables, each table's rows in the order they lie in it.
    pub(super) fn write_rows(&mut self, rows: &mut Rows) -> Result<()> {
        rows.drop.sort_unstable();
        rows.put.sort_unstable();
        let settled = self.settled()?.max(OWN - 1);
        let mut run = self.run_rows()?;
        // A row that goes may be in the run, in its table, or in both.
        for ((table, of, at), n) in rows.drop.drain(..) {
            self.exec(table.sql().drop, params![of, at, n])?;
            if run > 0 {
                run -= self.exec(table.sql().drop_from_run, params![of, at, n])? as u64;
            }
        }
        for ((table, of, at), n) in rows.put.drain(..) {
            if n > settled {
                run += self.exec(table.sql().put_in_run, params![of, at, n])? as u64;
            } else {
                self.exec(table.sql().put, params![of, at, n])?;
            }
        }
        self.names.gathering.rows = Some(run);
        if run >= FULL {
            self.settle_whole_run()?;
        }
        Ok(())
    }

    /// The ids of the entities numbered `numbers`.
    pub(super) fn ids_of(&self, numbers: &[i64]) -> Result<Vec<Eid>> {
        let mut ids = Vec::with_capacity(numbers.len());
        for n in numbers {
            let id = self.row("SELECT e FROM device_entities WHERE n = ?1", params![n], |r| {
                Ok(decode_eid(r.get_ref(0)?.as_blob().unwrap_or_default()))
            })?;
            ids.extend(id.flatten());
        }
        Ok(ids)
    }

    // -----------------------------------------------------------------------
    // The run
    // -----------------------------------------------------------------------

    /// How many rows are in the run.
    pub(super) fn run_rows(&mut self) -> Result<u64> {
        if let Some(rows) = self.names.gathering.rows {
            return Ok(rows);
        }
        let mut rows = 0;
        for table in Table::ALL {
            rows += self.row(table.sql().count_run, (), |r| r.get::<_, i64>(0))?.unwrap_or(0) as u64;
        }
        self.names.gathering.rows = Some(rows);
        Ok(rows)
    }

    /// Put rows that find the entity numbered `n` into the run.
    pub(super) fn put_in_run(&mut self, n: i64, places: &BTreeSet<Place>) -> Result<()> {
        let mut rows = self.run_rows()?;
        for (table, of, at) in places {
            rows += self.exec(table.sql().put_in_run, params![of, at, n])? as u64;
        }
        self.names.gathering.rows = Some(rows);
        Ok(())
    }

    /// Put one row that finds the entity numbered `n` into its table.
    pub(super) fn put_in_table(&mut self, n: i64, (table, of, at): &Place) -> Result<()> {
        self.exec(table.sql().put, params![of, at, n])?;
        Ok(())
    }

    /// Put the next `most` rows of the run into their tables. Returns
    /// whether any are left. When none are, that is written down.
    ///
    /// They go in the order of their keys and lie next to each other: what
    /// one call writes is a few pages, and whatever waits behind it waits
    /// only that long.
    pub(crate) fn settle_run(&mut self, most: usize) -> Result<bool> {
        let mut left = self.run_rows()?;
        let mut most = most.max(1) as u64;
        for table in Table::ALL {
            if left == 0 || most == 0 {
                break;
            }
            let sql = table.sql();
            // The first row that is not of this part, when there is one.
            let end: Option<Vec<Value>> =
                self.row(sql.after_so_many, params![i64::try_from(most).unwrap_or(i64::MAX)], |r| {
                    (0..r.as_ref().column_count()).map(|at| r.get(at)).collect()
                })?;
            let settled = match end {
                Some(end) => {
                    self.exec(sql.settle_before, params_from_iter(&end))?;
                    self.exec(sql.forget_before, params_from_iter(&end))?
                }
                None => {
                    self.exec(sql.settle_all, ())?;
                    self.exec(sql.forget_all, ())?
                }
            } as u64;
            left = left.saturating_sub(settled);
            most = most.saturating_sub(settled);
        }
        self.names.gathering.rows = Some(left);
        if left == 0 {
            self.all_settled()?;
        }
        Ok(left > 0)
    }

    /// Put all of the run into its tables, in this transaction.
    pub(super) fn settle_whole_run(&mut self) -> Result<()> {
        while self.settle_run(usize::MAX)? {}
        Ok(())
    }

    /// The run is empty, so the tables find every entity there is.
    fn all_settled(&mut self) -> Result<()> {
        let last = self.last_number()?;
        if last >= OWN && last > self.settled()? {
            self.exec("UPDATE counters SET value = ?1 WHERE name = 'device_settled'", params![last])?;
            self.names.gathering.settled = Some(last);
        }
        Ok(())
    }

    /// Work out what finds each entity the tables may not find, and put that
    /// and nothing else into the run. It is in memory: the file is read and
    /// not written.
    pub(super) fn gather_again(&mut self) -> Result<()> {
        self.tx.execute_batch(IN_MEMORY)?;
        for table in Table::ALL {
            self.exec(table.sql().forget_all, ())?;
        }
        self.names.gathering.rows = Some(0);
        let mut after = self.settled()?.max(OWN - 1);
        loop {
            let numbers: Vec<i64> = {
                let mut read =
                    self.tx.prepare_cached("SELECT n FROM device_entities WHERE n > ?1 ORDER BY n LIMIT ?2")?;
                let rows = read.query_map(params![after, READ_AT_ONCE], |r| r.get(0))?;
                rows.collect::<rusqlite::Result<_>>()?
            };
            let Some(last) = numbers.last() else { return Ok(()) };
            after = *last;
            for n in numbers {
                if let Some((id, Some(entity))) = self.device_row(n, None, |_| true)? {
                    let places = self.finds(&id, &entity)?;
                    self.put_in_run(n, &places)?;
                }
            }
        }
    }
}

impl Store {
    /// Whether the run is long enough to be put into its tables, once there
    /// is nothing else to do. Not while an older store's rows are brought:
    /// their copy gathers more, and puts them there itself.
    pub(crate) fn run_is_long(&self) -> bool {
        self.names.gathering.rows.is_some_and(|rows| rows >= self.run_is_long_at) && !self.names.copying()
    }

    /// Put a part of a long run into its tables. Returns whether more of it
    /// is to follow.
    pub(crate) fn settle_a_part(&mut self) -> bool {
        match self.write(|tx| tx.settle_run(A_PART)) {
            Ok(left) => {
                self.run_is_long_at = LONG;
                left
            }
            Err(why) => {
                // Nothing is lost: the run is whole, and is asked again when
                // it is as much longer.
                tracing::warn!("instant-client: what finds the device's entities was not written: {why}");
                self.run_is_long_at = self.names.gathering.rows.unwrap_or(0) + LONG;
                false
            }
        }
    }

    /// Give back the memory a run of hundreds of thousands of rows took.
    /// SQLite keeps the pages of a table in memory after its rows are gone,
    /// for as long as the connection is open; told to keep temporary tables
    /// elsewhere, and then in memory again, it lets go of all of them, every
    /// table there is. The next transaction makes them and works out again
    /// what was in them.
    ///
    /// The few rows a change put there meanwhile are written first. A run
    /// that is long again is left as it is.
    pub(crate) fn let_go_of_the_run(&mut self) -> Result<()> {
        let rows = self.read(|tx| tx.run_rows())?;
        if rows > A_PART as u64 {
            return Ok(());
        }
        if rows > 0 {
            self.write(|tx| tx.settle_whole_run())?;
        }
        // The statements over the run are of tables that are about to go.
        self.conn.flush_prepared_statement_cache();
        self.seen = None;
        self.conn.pragma_update(None, "temp_store", "FILE")?;
        self.conn.pragma_update(None, "temp_store", "MEMORY")?;
        Ok(())
    }
}

/// When a store's run is long, at first ([`Store::run_is_long`]).
pub(super) const LONG_AT_FIRST: u64 = LONG;

#[cfg(test)]
#[path = "found_tests.rs"]
pub(super) mod tests;
