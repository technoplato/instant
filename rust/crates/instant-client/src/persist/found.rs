//! What an entity is found by, and the order that is written in.
//!
//! Three tables find an entity: by its namespace, by an id it holds, and by
//! its place in an index ([`super::page`]). Each is keyed by what is looked
//! for, so the rows of one entity lie far apart, and entities that come in
//! the order of their ids bring these tables rows in no order at all.
//!
//! SQLite writes pages. A row that lands on a page of its own costs that
//! page, 8,192 bytes for its forty, once in the log and once in the file,
//! and costs it again in the next commit. So the rows are put in the order
//! of their tables before they are written, each page then being written
//! once for all the rows that lie on it:
//!
//! ```text
//!   one change (a query's answer, an index made)
//!       its rows, sorted ────────────────────────────▶ the tables
//!
//!   an older store's entities, hundreds of commits long
//!       each entity ─▶ device_entities, in its turn's commit
//!       its rows ────▶ the run: in memory, read with the tables
//!                         │ half a million rows, or the last of them
//!                         ▼
//!                      the tables, in order, a few pages a commit
//! ```
//!
//! A reader asks `found_scopes`, `found_values` and `found_index`: the
//! tables and the run as one. A row may be in both for a while, so whoever
//! reads one takes an entity once.
//!
//! The run is not kept. A process that ends loses it, and what is lost is
//! worked out again from the entities: a copy says how far the tables are
//! whole only when the run has gone into them ([`super::older_rows`]).

use std::collections::BTreeSet;

use instant_core::compact::{Eid, SVal};
use rusqlite::{params, Connection};

use super::device::{namespace_of, Entity};
use super::page::keys_of;
use super::{Result, Store, Tx};

/// The run, and what a reader asks. They are this connection's own, in
/// memory (`temp_store`), and empty but while an older store's rows are
/// being brought.
const IN_MEMORY: &str = r#"
CREATE TEMP TABLE run_scopes (ns INTEGER NOT NULL, e BLOB NOT NULL, PRIMARY KEY (ns, e)) WITHOUT ROWID;
CREATE TEMP TABLE run_values (attr INTEGER NOT NULL, v BLOB NOT NULL, e BLOB NOT NULL, PRIMARY KEY (attr, v, e)) WITHOUT ROWID;
CREATE TEMP TABLE run_index (attr INTEGER NOT NULL, k BLOB NOT NULL, e BLOB NOT NULL, PRIMARY KEY (attr, k, e)) WITHOUT ROWID;
CREATE TEMP VIEW found_scopes AS SELECT ns, e FROM main.device_scopes UNION ALL SELECT ns, e FROM temp.run_scopes;
CREATE TEMP VIEW found_values AS SELECT attr, v, e FROM main.device_values UNION ALL SELECT attr, v, e FROM temp.run_values;
CREATE TEMP VIEW found_index AS SELECT attr, k, e FROM main.device_index UNION ALL SELECT attr, k, e FROM temp.run_index;
"#;

/// Make the run and the views over `conn`, whose tables are already there.
pub(super) fn prepare(conn: &Connection) -> Result<()> {
    conn.execute_batch(IN_MEMORY)?;
    Ok(())
}

/// One of the tables that find an entity, in the order they are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Table {
    /// Namespace, entity.
    Scope,
    /// Attribute, an id the entity holds as its value, entity.
    Value,
    /// Attribute, key, entity.
    Index,
}

/// Each statement takes a row's three parts; a namespace's row has no second.
impl Table {
    const ALL: [Table; 3] = [Table::Scope, Table::Value, Table::Index];

    fn put(self) -> &'static str {
        match self {
            Table::Scope => "INSERT OR IGNORE INTO device_scopes (ns, e) VALUES (?1, ?3)",
            Table::Value => "INSERT OR IGNORE INTO device_values (attr, v, e) VALUES (?1, ?2, ?3)",
            Table::Index => "INSERT OR IGNORE INTO device_index (attr, k, e) VALUES (?1, ?2, ?3)",
        }
    }

    fn drop(self) -> &'static str {
        match self {
            Table::Scope => "DELETE FROM device_scopes WHERE ns = ?1 AND e = ?3",
            Table::Value => "DELETE FROM device_values WHERE attr = ?1 AND v = ?2 AND e = ?3",
            Table::Index => "DELETE FROM device_index WHERE attr = ?1 AND k = ?2 AND e = ?3",
        }
    }

    fn put_in_run(self) -> &'static str {
        match self {
            Table::Scope => "INSERT OR IGNORE INTO temp.run_scopes (ns, e) VALUES (?1, ?3)",
            Table::Value => "INSERT OR IGNORE INTO temp.run_values (attr, v, e) VALUES (?1, ?2, ?3)",
            Table::Index => "INSERT OR IGNORE INTO temp.run_index (attr, k, e) VALUES (?1, ?2, ?3)",
        }
    }

    fn drop_from_run(self) -> &'static str {
        match self {
            Table::Scope => "DELETE FROM temp.run_scopes WHERE ns = ?1 AND e = ?3",
            Table::Value => "DELETE FROM temp.run_values WHERE attr = ?1 AND v = ?2 AND e = ?3",
            Table::Index => "DELETE FROM temp.run_index WHERE attr = ?1 AND k = ?2 AND e = ?3",
        }
    }

    /// The table, its part of the run, and the columns of the key of both.
    fn names(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Table::Scope => ("main.device_scopes", "temp.run_scopes", "ns, e"),
            Table::Value => ("main.device_values", "temp.run_values", "attr, v, e"),
            Table::Index => ("main.device_index", "temp.run_index", "attr, k, e"),
        }
    }
}

/// A row that finds an entity: the table, the number of the namespace or the
/// attribute, and the id or the key (empty for a namespace).
pub(super) type Place = (Table, i64, Vec<u8>);

/// Rows to put into the tables and to take out of them, gathered over one
/// change and written in the order of the tables ([`Tx::write_rows`]).
#[derive(Default)]
pub(super) struct Rows {
    put: Vec<(Place, Vec<u8>)>,
    drop: Vec<(Place, Vec<u8>)>,
}

/// How many rows are gathered before they are written: some 8 MB. A change
/// of more is written in as many sorted parts.
const GATHERED: usize = 65_536;

impl Rows {
    /// Whether to write these before more are gathered.
    pub(super) fn are_many(&self) -> bool {
        self.put.len() + self.drop.len() >= GATHERED
    }

    /// The entity under `e` was found by `old` and is found by `new`.
    pub(super) fn moved(&mut self, e: &[u8], old: BTreeSet<Place>, new: BTreeSet<Place>) {
        for place in &old {
            if !new.contains(place) {
                self.drop.push((place.clone(), e.to_vec()));
            }
        }
        for place in new {
            if !old.contains(&place) {
                self.put.push((place, e.to_vec()));
            }
        }
    }

    pub(super) fn put(&mut self, place: Place, e: &[u8]) {
        self.put.push((place, e.to_vec()));
    }

    pub(super) fn put_all(&mut self, e: &[u8], places: BTreeSet<Place>) {
        self.put.extend(places.into_iter().map(|place| (place, e.to_vec())));
    }
}

impl Tx<'_> {
    /// Every row that finds `entity`, whose id is `id`.
    pub(super) fn finds(&mut self, id: &Eid, entity: &Entity) -> Result<BTreeSet<Place>> {
        let own = match id {
            Eid::Uuid(uuid) => Some(uuid.0),
            _ => None,
        };
        let mut places = BTreeSet::new();
        let mut spaces: Vec<&str> = Vec::new();
        for fact in &entity.facts {
            let ns = namespace_of(&fact.attr);
            if !spaces.contains(&ns) {
                spaces.push(ns);
                places.insert((Table::Scope, self.name_id(ns)?, Vec::new()));
            }
            if let SVal::Uuid(uuid) = &fact.value {
                if own != Some(uuid.0) {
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

    /// Write what a change gathered, each table's rows in the order they lie
    /// in it, and leave `rows` empty.
    pub(super) fn write_rows(&mut self, rows: &mut Rows) -> Result<()> {
        rows.drop.sort_unstable();
        rows.put.sort_unstable();
        // A row that goes may be in the run, and only there.
        let mut run = if rows.drop.is_empty() { 0 } else { self.run_rows()? };
        for ((table, of, at), e) in rows.drop.drain(..) {
            self.exec(table.drop(), params![of, at, e])?;
            if run > 0 {
                run -= self.exec(table.drop_from_run(), params![of, at, e])? as u64;
                self.names.run = Some(run);
            }
        }
        for ((table, of, at), e) in rows.put.drain(..) {
            self.exec(table.put(), params![of, at, e])?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // The run
    // -----------------------------------------------------------------------

    /// How many rows are in the run.
    pub(super) fn run_rows(&mut self) -> Result<u64> {
        if let Some(rows) = self.names.run {
            return Ok(rows);
        }
        let rows = self
            .row(
                "SELECT (SELECT COUNT(*) FROM temp.run_scopes) + (SELECT COUNT(*) FROM temp.run_values)
                      + (SELECT COUNT(*) FROM temp.run_index)",
                (),
                |r| r.get::<_, i64>(0),
            )?
            .unwrap_or(0) as u64;
        self.names.run = Some(rows);
        Ok(rows)
    }

    /// Put the rows that find an entity into the run.
    pub(super) fn put_in_run(&mut self, e: &[u8], places: BTreeSet<Place>) -> Result<()> {
        let mut rows = self.run_rows()?;
        for (table, of, at) in &places {
            rows += self.exec(table.put_in_run(), params![of, at, e])? as u64;
        }
        self.names.run = Some(rows);
        Ok(())
    }

    /// Put the next rows of the run into their table, about `most` of them.
    /// Returns how many it held of the run's; 0 when the run is empty.
    ///
    /// They go in the order of their keys and lie next to each other: what
    /// one call writes is a few pages, and whatever waits behind it waits
    /// only that long.
    pub(crate) fn settle_run(&mut self, most: usize) -> Result<u64> {
        let held = self.run_rows()?;
        if held == 0 {
            return Ok(0);
        }
        for table in Table::ALL {
            let (kept, run, key) = table.names();
            let at = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(i64, Vec<u8>, Vec<u8>)> {
                Ok(match table {
                    Table::Scope => (r.get(0)?, Vec::new(), r.get(1)?),
                    _ => (r.get(0)?, r.get(1)?, r.get(2)?),
                })
            };
            // The first row that is left for the next call, if any is.
            let end = self.row(
                &format!("SELECT {key} FROM {run} ORDER BY {key} LIMIT 1 OFFSET ?1"),
                params![i64::try_from(most.max(1)).unwrap_or(i64::MAX)],
                at,
            )?;
            let settled = match &end {
                Some((of, at, e)) => {
                    let before = match table {
                        Table::Scope => "(?1, ?3)",
                        _ => "(?1, ?2, ?3)",
                    };
                    self.exec(
                        &format!(
                            "INSERT OR IGNORE INTO {kept} ({key})
                             SELECT {key} FROM {run} WHERE ({key}) < {before} ORDER BY {key}"
                        ),
                        params![of, at, e],
                    )?;
                    self.exec(&format!("DELETE FROM {run} WHERE ({key}) < {before}"), params![of, at, e])?
                }
                None => {
                    self.exec(
                        &format!("INSERT OR IGNORE INTO {kept} ({key}) SELECT {key} FROM {run} ORDER BY {key}"),
                        (),
                    )?;
                    self.exec(&format!("DELETE FROM {run}"), ())?
                }
            } as u64;
            if settled > 0 {
                self.names.run = Some(held.saturating_sub(settled));
                return Ok(settled);
            }
        }
        self.names.run = Some(0);
        Ok(0)
    }

    /// Put all of the run into its tables, in this transaction.
    pub(super) fn settle_whole_run(&mut self) -> Result<()> {
        while self.settle_run(usize::MAX)? > 0 {}
        Ok(())
    }
}

impl Store {
    /// Give back the memory an emptied run still holds. SQLite keeps the
    /// pages of a table in memory after its rows are gone, for as long as the
    /// connection is open; told to keep temporary tables elsewhere, and then
    /// in memory again, it lets go of all of them.
    ///
    /// A run that still holds rows is left as it is.
    pub(crate) fn let_go_of_the_run(&mut self) -> Result<()> {
        if self.read(|tx| tx.run_rows())? > 0 {
            return Ok(());
        }
        // The statements over the run are of tables that are about to go.
        self.conn.flush_prepared_statement_cache();
        self.conn.pragma_update(None, "temp_store", "FILE")?;
        self.conn.pragma_update(None, "temp_store", "MEMORY")?;
        prepare(&self.conn)
    }
}

#[cfg(test)]
#[path = "found_tests.rs"]
pub(super) mod tests;
