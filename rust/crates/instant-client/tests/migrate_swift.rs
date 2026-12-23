//! Bringing a store the Swift client wrote into this one: what must come
//! across (the sign-in, the device's id, every write the server has not
//! taken, in order), what must never happen (a write lost, a write sent
//! twice, the Swift file changed), and what is done with a write this build
//! cannot read.
//!
//! The Swift file here is made by the test, with the tables and the body
//! coding that client uses. A last test runs on a real store named by the
//! environment, and is passed over when none is named.

use instant_client::persist::{
    migrate_from_swift_sqlite, migrate_from_swift_sqlite_for, Error, NewWrite, OpenOptions,
    PageLimit, RefusalKind, Store, SwiftMigration, WriteState,
};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};

#[path = "support/swift_store.rs"]
mod swift_store;
use swift_store::{body, failure, insert, text, triple, BY_TITLE, INTO_ONE_ROW_EACH, SWIFT_SCHEMA};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "instant-client-migrate-swift-{name}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn page() -> PageLimit {
    PageLimit::new(100).unwrap()
}

// ---------------------------------------------------------------------------
// A store as the Swift client leaves one
// ---------------------------------------------------------------------------

/// `text` as the Swift client stores a body it compressed: a format byte,
/// the length, then DEFLATE. Here the DEFLATE is stored blocks, which any
/// inflater reads; `A_BODY_ZLIB_PACKED` is one a real compressor made.
fn packed(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = vec![1u8];
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    let mut chunks = bytes.chunks(65_535).peekable();
    while let Some(chunk) = chunks.next() {
        out.push(u8::from(chunks.peek().is_none()));
        out.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
        out.extend_from_slice(&(!(chunk.len() as u16)).to_le_bytes());
        out.extend_from_slice(chunk);
    }
    out
}

/// The write `m-03-big` (40 inserts of a todo's title) as zlib packs it,
/// with the Swift client's five bytes in front: dynamic Huffman codes.
const A_BODY_ZLIB_PACKED: &str = concat!(
    "0100001d11bdd84d8bdb301080e1bf6274ce52cf4cbe6f85eea1a7425b7a29a538f6242b70246329cb8690ff5ed96da1b487",
    "e9ec617208c68a35af7379b06fae1db9c9dcbdcd6e7f7367dff73e711b4397dc7e59d7f57de17ce7f6eefc70f027b77071c8",
    "feec53f6ede3f1c86dfec82dfb217fe131f918dc1efefcc987671efbe6fa299709658f66187acf5dd92595339732c10d1c3a",
    "1fa68df3d884d4b479dee5f6f7501e9b69a55cf2b5ac85c4e3dcfbbd9ebe9b9c477fb8647effae5c946317d39bec73cfe552",
    "0ee5e83a2f703d8d79998f7fef9c5f3efb33ff7bebf0f3d69f9bfe32afa632a164fe1ae97a1fb8aaab78acf2135787d85d17",
    "551fc3a9e2102fa7a72ac76ae4a1fcb1ee3e7d16af6f06553348cd60d18caa66949ad1a29954cd24359345f352d5bc949a97",
    "16cd2b55f34a6a5e5934af55cd6ba9796dd1bc51356fa4e68d45f356d5bc959ab716cd3b55f34e6ade9998a282104408c146",
    "4215852053686221a83004114330d110541c82c8219878082a104104114c440415892092082626820a45105104131541c522",
    "882c82898ba082114418c1444650d108228d606223aa6c44d14634b1115536a26823da3c27aa6c44f941d1c44654d988a28d",
    "686223aa6c44d14634b1115536a268239ad8882a1b51b4114d6c44958d28da882636a2ca46146d44131b5165238a36a2898d",
    "a4b291441bc9c44652d948a28d646223a96c24d146b2798baab291e4d7a8263692ca46126d24131b496523893692898da4b2",
    "91441bc9c44652d948a28d646223a96c24d14632b1915436926823fdbf8ddfeef71f",
);

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

/// What the write `m-06-everything` holds, and the steps it is sent as: one
/// of every kind of operation the Swift client stores.
fn everything() -> (Vec<String>, &'static str) {
    let operations = vec![
        // An entity required to exist is updated.
        r#"{"requireEntityExists":{"entityID":"e5","namespace":"notes"}}"#.to_string(),
        format!(
            r#"{{"merge":{{"_0":{}}}}}"#,
            triple(
                "e5",
                "notes/title",
                r#"{"json":{"_0":{"object":{"_0":{"b":{"array":{"_0":[{"number":{"_0":1}},{"string":{"_0":"x"}},{"null":{}},{"bool":{"_0":false}}]}},"a":{"number":{"_0":2.5}}}}}}}"#
            )
        ),
        format!(r#"{{"retract":{{"_0":{}}}}}"#, triple("e5", "notes/status", &text("old"))),
        insert("e5", "notes/n", r#"{"null":{}}"#),
        insert("e5", "notes/status", r#"{"bool":{"_0":true}}"#),
        insert("e5", "notes/owner", r#"{"ref":{"_0":"e9"}}"#),
        insert("e5", "notes/at", r#"{"date":{"_0":788000000.5}}"#),
        // A delete names the namespace the entity was required in.
        r#"{"deleteEntity":{"_0":"e5"}}"#.to_string(),
        r#"{"deleteEntity":{"_0":"e6"}}"#.to_string(),
        r#"{"deleteEntityInNamespace":{"entityID":"e3","namespace":"todos"}}"#.to_string(),
        r#"{"ruleParams":{"entityID":"e7","namespace":"todos","params":{"object":{"_0":{"k":{"string":{"_0":"v"}}}}}}}"#
            .to_string(),
        // Sends nothing.
        format!(
            r#"{{"requireTripleExists":{{"entityID":"e7","attributeID":"todos/title","value":{}}}}}"#,
            text("t")
        ),
        // The same by lookup: an entity required to be missing is created.
        format!(r#"{{"requireEntityMissingByLookup":{{"_0":{BY_TITLE},"namespace":"todos"}}}}"#),
        format!(
            r#"{{"insertByLookup":{{"entity":{BY_TITLE},"attributeID":"todos/status","value":{},"txID":"t","txTime":{{"milliseconds":1}}}}}}"#,
            text("new")
        ),
        format!(
            r#"{{"mergeByLookup":{{"entity":{BY_TITLE},"attributeID":"todos/n","value":{{"json":{{"_0":{{"object":{{"_0":{{"z":{{"number":{{"_0":1}}}}}}}}}}}}}},"txID":"t","txTime":{{"milliseconds":1}}}}}}"#
        ),
        format!(
            r#"{{"retractByLookup":{{"entity":{BY_TITLE},"attributeID":"todos/status","value":{},"txID":"t","txTime":{{"milliseconds":1}}}}}}"#,
            text("old")
        ),
        insert("e8", "todos/owner", &format!(r#"{{"lookupRef":{{"_0":{BY_TITLE}}}}}"#)),
        format!(r#"{{"deleteEntityByLookup":{{"_0":{BY_TITLE}}}}}"#),
        // With no namespace required of it, the lookup's attribute names one.
        r#"{"deleteEntityByLookup":{"_0":{"attributeID":"notes/title","value":{"number":{"_0":3}}}}}"#
            .to_string(),
        format!(
            r#"{{"ruleParamsByLookup":{{"entity":{BY_TITLE},"namespace":"todos","params":{{"array":{{"_0":[{{"number":{{"_0":1}}}}]}}}}}}}}"#
        ),
        // Required missing, then to exist in the same namespace: still made.
        r#"{"requireEntityMissing":{"entityID":"e10","namespace":"notes"}}"#.to_string(),
        r#"{"requireEntityExists":{"entityID":"e10","namespace":"notes"}}"#.to_string(),
        insert("e10", "notes/title", &text("ten")),
        // Required missing, then to exist in another namespace: updated there.
        r#"{"requireEntityMissing":{"entityID":"e11","namespace":"notes"}}"#.to_string(),
        r#"{"requireEntityExists":{"entityID":"e11","namespace":"todos"}}"#.to_string(),
        insert("e11", "todos/title", &text("eleven")),
        r#"{"deleteEntity":{"_0":"e11"}}"#.to_string(),
        // Required to exist in no namespace: updated, and deleted with none.
        r#"{"requireEntityExists":{"entityID":"e12"}}"#.to_string(),
        r#"{"deleteEntity":{"_0":"e12"}}"#.to_string(),
    ];
    let steps = concat!(
        r#"[["deep-merge-triple","e5","notes/title",{"a":2.5,"b":[1,"x",null,false]},{"mode":"update"}],"#,
        r#"["retract-triple","e5","notes/status","old"],"#,
        r#"["add-triple","e5","notes/n",null,{"mode":"update"}],"#,
        r#"["add-triple","e5","notes/status",true,{"mode":"update"}],"#,
        r#"["add-triple","e5","notes/owner","e9",{"mode":"update"}],"#,
        r#"["add-triple","e5","notes/at","2025-12-21T08:53:20.500Z",{"mode":"update"}],"#,
        r#"["delete-entity","e5","notes"],"#,
        r#"["delete-entity","e6"],"#,
        r#"["delete-entity","e3","todos"],"#,
        r#"["rule-params","e7","todos",{"k":"v"}],"#,
        r#"["add-triple",["todos/title","t"],"todos/status","new",{"mode":"create"}],"#,
        r#"["deep-merge-triple",["todos/title","t"],"todos/n",{"z":1},{"mode":"create"}],"#,
        r#"["retract-triple",["todos/title","t"],"todos/status","old"],"#,
        r#"["add-triple","e8","todos/owner",["todos/title","t"]],"#,
        r#"["delete-entity",["todos/title","t"],"todos"],"#,
        r#"["delete-entity",["notes/title",3],"notes"],"#,
        r#"["rule-params",["todos/title","t"],"todos",[1]],"#,
        r#"["add-triple","e10","notes/title","ten",{"mode":"create"}],"#,
        r#"["add-triple","e11","todos/title","eleven",{"mode":"update"}],"#,
        r#"["delete-entity","e11","todos"],"#,
        r#"["delete-entity","e12"]]"#,
    );
    (operations, steps)
}

const STEPS_01: &str = r#"[["add-triple","e1","notes/title","hello",{"mode":"create"}],["add-triple","e1","notes/n",0.008567385895756813,{"mode":"create"}],["add-triple","e1","notes/id","e1",{"mode":"create"}]]"#;
const STEPS_02: &str = r#"[["add-triple","e2","todos/status","done",{"mode":"update"}]]"#;
const STEPS_04: &str = r#"[["add-triple","e2","todos/status","x"]]"#;
const STEPS_05: &str = r#"[["add-triple","e3","todos/tags","a"],["add-triple","e3","todos/tags","b"],["add-triple","e3","todos/title","x"],["add-triple","e3","todos/title","y"]]"#;

/// The bodies the store is made with, by write: what `migrated_writes` must
/// hold again, byte for byte.
struct Fixture {
    path: PathBuf,
    /// Kept open so the rows stay in the log, as on a phone mid-session.
    writer: Connection,
    bodies: Vec<(&'static str, Option<Vec<u8>>, bool)>,
}

/// A Swift store with thirteen writes in its outbox, in every state, two in
/// its quarantine, a sign-in, a device id and its sync position. Everything
/// is still in the log: nothing has been copied into the database file.
fn swift_store(dir: &Path) -> Fixture {
    let path = dir.join("swift.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    writer.execute_batch(SWIFT_SCHEMA).unwrap();
    writer
        .execute_batch(
            r#"
            INSERT INTO instant_schema_migrations VALUES ('0001', 1), ('0002', 2), ('0003', 3);
            INSERT INTO instant_auth_sessions VALUES
              ('auth:app', '{"appID":"app","createdAt":788000000.5,"email":"someone@example.test","isGuest":false,"refreshToken":"refresh-tok-1","type":"user","updatedAt":788000001,"userID":"user-1"}', 5);
            INSERT INTO instant_local_ids VALUES ('instant.client', 'device-1'), ('other.name', 'other-1');
            INSERT INTO instant_sync_metadata VALUES
              ('sync.processed_transaction_id:app', '991', 1),
              ('store_revision', '17', 1),
              ('connection.state:app', '{"state":"open"}', 1);
            INSERT INTO instant_attributes VALUES
              ('todos/tags', '{"cardinality":"many","id":"todos/tags","name":"tags","namespace":"todos","valueType":"string"}'),
              ('todos/title', '{"cardinality":"one","id":"todos/title","name":"title","namespace":"todos","valueType":"string"}'),
              ('0b0b0b0b-0000-4000-8000-000000000001', '{"cardinality":"many","forwardIdentity":"notes/links","id":"0b0b0b0b-0000-4000-8000-000000000001","name":"links","namespace":"notes","valueType":"ref"}'),
              ('broken', 'not json');
            INSERT INTO instant_triples VALUES ('e1', 'notes/title', '{"string":{"_0":"cached"}}', '12', 1);
            "#,
        )
        .unwrap();

    let (everything, _) = everything();
    let rows: Vec<(
        &str,
        &str,
        i64,
        Option<&str>,
        Option<&str>,
        Option<&str>,
        Option<rusqlite::types::Value>,
    )> = vec![
        (
            "m-01-create",
            "pending",
            1000,
            None,
            None,
            None,
            Some(
                body(
                    "m-01-create",
                    1000,
                    &[
                        r#"{"requireEntityMissing":{"entityID":"e1","namespace":"notes"}}"#
                            .to_string(),
                        insert("e1", "notes/title", &text("hello")),
                        insert("e1", "notes/n", r#"{"number":{"_0":0.008567385895756813}}"#),
                        insert("e1", "notes/id", &text("e1")),
                    ],
                    "",
                )
                .into(),
            ),
        ),
        (
            "m-02-refused",
            "failed",
            2000,
            Some("terminal"),
            Some("Permission denied: not perms-pass?"),
            None,
            Some(
                packed(&body(
                    "m-02-refused",
                    2000,
                    &[
                        r#"{"requireEntityExists":{"entityID":"e2","namespace":"todos"}}"#
                            .to_string(),
                        insert("e2", "todos/status", &text("done")),
                    ],
                    &failure("permission-denied", "Permission denied: not perms-pass?"),
                ))
                .into(),
            ),
        ),
        (
            "m-03-big",
            "pending",
            4000,
            None,
            None,
            None,
            Some(unhex(A_BODY_ZLIB_PACKED).into()),
        ),
        (
            "m-04-accepted",
            "confirmed",
            5000,
            Some("server_accepted"),
            None,
            Some("4242"),
            Some(
                packed(&body(
                    "m-04-accepted",
                    5000,
                    &[insert("e2", "todos/status", &text("x"))],
                    "",
                ))
                .into(),
            ),
        ),
        (
            "m-05-invalid",
            "failed",
            6000,
            Some("terminal"),
            None,
            None,
            Some(
                packed(&body(
                    "m-05-invalid",
                    6000,
                    &[
                        insert("e3", "todos/tags", &text("a")),
                        insert("e3", "todos/tags", &text("b")),
                        insert("e3", "todos/title", &text("x")),
                        insert("e3", "todos/title", &text("y")),
                    ],
                    &failure("validation-failed", "Validation failed for tx-steps"),
                ))
                .into(),
            ),
        ),
        (
            "m-06-everything",
            "pending",
            7000,
            None,
            None,
            None,
            Some(packed(&body("m-06-everything", 7000, &everything, "")).into()),
        ),
        (
            "m-07-unknown",
            "pending",
            8000,
            None,
            None,
            None,
            Some(
                body(
                    "m-07-unknown",
                    8000,
                    &[
                        insert("e1", "notes/title", &text("kept")),
                        r#"{"teleport":{"entityID":"e1"}}"#.to_string(),
                    ],
                    "",
                )
                .into(),
            ),
        ),
        (
            "m-08-held",
            "failed",
            9000,
            Some("invalid"),
            Some("The row is now a visible failed synchronization blocker."),
            None,
            Some(body("m-08-held", 9000, &[], "").into()),
        ),
        (
            "m-09-corrupt",
            "pending",
            10000,
            None,
            None,
            None,
            Some(vec![1u8, 0, 0, 0, 50, 0xff, 0xff, 0xff, 0xff, 0xff].into()),
        ),
        ("m-10-nobody", "pending", 11000, None, None, None, None),
        (
            "m-11-done",
            "confirmed",
            12000,
            Some("server_accepted"),
            None,
            None,
            Some(
                body(
                    "m-11-done",
                    12000,
                    &[insert("e1", "notes/title", &text("done"))],
                    "",
                )
                .into(),
            ),
        ),
        (
            "m-12-tie-b",
            "pending",
            13000,
            None,
            None,
            None,
            Some(
                body(
                    "m-12-tie-b",
                    13000,
                    &[insert("e1", "notes/title", &text("second"))],
                    "",
                )
                .into(),
            ),
        ),
        (
            "m-12-tie-a",
            "pending",
            13000,
            None,
            None,
            None,
            Some(
                body(
                    "m-12-tie-a",
                    13000,
                    &[insert("e1", "notes/title", &text("first"))],
                    "",
                )
                .into(),
            ),
        ),
    ];
    // In no order: the Swift client reads them by the time they were made.
    let mut shuffled: Vec<usize> = (0..rows.len()).collect();
    shuffled.reverse();
    shuffled.swap(2, 7);
    for at in shuffled {
        let (id, status, created, delivery, message, server_tx, stored) = &rows[at];
        writer
            .execute(
                "INSERT INTO instant_outbox (mutation_id, status, created_at_ms, delivery_state, failure_message, server_transaction_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id, status, created, delivery, message, server_tx],
            )
            .unwrap();
        if let Some(stored) = stored {
            let original = (*id == "m-08-held").then_some("not json at all {");
            writer
                .execute(
                    "INSERT INTO instant_outbox_bodies (mutation_id, json, quarantine_json) VALUES (?1, ?2, ?3)",
                    params![id, stored, original],
                )
                .unwrap();
        }
    }
    writer
        .execute_batch(
            r#"
            INSERT INTO instant_outbox_quarantined
              (quarantine_id, mutation_id, reason, quarantined_at_ms, created_at_ms, status, json, outbox_row_json, resolution)
            VALUES
              (2, 'q-done', 'no-preparation-receipt', 700, 600, 'pending', '{"id":"q-done"}', '{}', 'discarded'),
              (1, 'q-held', 'no-preparation-receipt', 700, 500, 'pending', '{"id":"q-held"}', '{"mutation_id":"q-held"}', NULL);
            "#,
        )
        .unwrap();

    let mut bodies: Vec<(&'static str, Option<Vec<u8>>, bool)> = rows
        .iter()
        .map(|(id, .., stored)| match stored {
            Some(rusqlite::types::Value::Text(text)) => {
                (*id, Some(text.clone().into_bytes()), false)
            }
            Some(rusqlite::types::Value::Blob(bytes)) => (*id, Some(bytes.clone()), true),
            _ => (*id, None, false),
        })
        .collect();
    // The order they are read in: by the time made, then by id.
    bodies.swap(11, 12);
    bodies.push(("q-held", Some(br#"{"id":"q-held"}"#.to_vec()), false));
    bodies.push(("q-done", Some(br#"{"id":"q-done"}"#.to_vec()), false));
    Fixture {
        path,
        writer,
        bodies,
    }
}

fn read_file(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap_or_default()
}

fn log_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", path.display()))
}

fn open(path: &Path) -> Store {
    Store::open(path, OpenOptions::default()).unwrap()
}

fn count(path: &Path, table: &str) -> i64 {
    let conn = Connection::open(path).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

// ---------------------------------------------------------------------------
// What comes across
// ---------------------------------------------------------------------------

#[test]
fn every_write_lands_where_its_state_says_in_the_order_it_was_made() {
    let dir = temp_dir("lands");
    let swift = swift_store(&dir);
    let rust = dir.join("rust.sqlite");

    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert!(!receipt.already_migrated);
    assert_eq!(receipt.writes_found, 15);
    assert_eq!(
        (
            receipt.found_pending,
            receipt.found_failed,
            receipt.found_confirmed
        ),
        (8, 3, 2)
    );
    assert_eq!(
        (
            receipt.found_quarantined,
            receipt.found_resolved_quarantined,
            receipt.found_other
        ),
        (1, 1, 0)
    );
    assert_eq!(
        (
            receipt.to_outbox,
            receipt.to_confirmed,
            receipt.to_refused,
            receipt.to_quarantined
        ),
        (5, 1, 2, 5)
    );
    assert_eq!((receipt.archived_only, receipt.already_held), (2, 0));
    assert_eq!(receipt.source_schema_migrations, 3);
    assert!(receipt.source_bytes > 0 && receipt.duration_micros > 0);

    let mut store = open(&rust);
    // The line: the unsent writes and the accepted one, as they were made.
    let outbox = store.read(|tx| tx.load_outbox()).unwrap();
    let line: Vec<(&str, WriteState, Option<i64>, i64)> = outbox
        .iter()
        .map(|row| {
            (
                row.event_id.as_str(),
                row.state,
                row.tx_id,
                row.created_at_ms,
            )
        })
        .collect();
    assert_eq!(
        line,
        vec![
            ("m-01-create", WriteState::Pending, None, 1000),
            ("m-03-big", WriteState::Pending, None, 4000),
            ("m-04-accepted", WriteState::Confirmed, Some(4242), 5000),
            ("m-06-everything", WriteState::Pending, None, 7000),
            ("m-12-tie-a", WriteState::Pending, None, 13000),
            ("m-12-tie-b", WriteState::Pending, None, 13000),
        ]
    );
    assert!(outbox.windows(2).all(|pair| pair[0].seq < pair[1].seq));
    assert_eq!(outbox[0].steps, STEPS_01);
    assert_eq!(outbox[2].steps, STEPS_04);
    assert_eq!(outbox[3].steps, everything().1);
    // The write a real compressor packed: forty steps, each read whole.
    let big: serde_json::Value = serde_json::from_str(&outbox[1].steps).unwrap();
    assert_eq!(big.as_array().unwrap().len(), 40);
    assert_eq!(
        big[39],
        serde_json::json!([
            "add-triple",
            "e39",
            "todos/title",
            "line 39 of the body, long enough to repeat"
        ])
    );
    assert_eq!(receipt.steps, 3 + 1 + 40 + 1 + 4 + 21 + 1 + 1);

    // The refusals, newest first, each with the server's answer.
    let refused = store.read(|tx| tx.refused_page(None, page())).unwrap();
    assert_eq!(refused.len(), 2);
    let (invalid, denied) = (&refused[0], &refused[1]);
    assert_eq!(
        (
            denied.event_id.as_str(),
            denied.kind,
            denied.status,
            denied.server_type.as_deref()
        ),
        (
            "m-02-refused",
            RefusalKind::PermissionDenied,
            Some(400),
            Some("permission-denied")
        )
    );
    assert_eq!(denied.message, "Permission denied: not perms-pass?");
    assert_eq!(denied.created_at_ms, 2000);
    assert_eq!(
        (
            invalid.event_id.as_str(),
            invalid.kind,
            invalid.status,
            invalid.server_type.as_deref()
        ),
        (
            "m-05-invalid",
            RefusalKind::Invalid,
            Some(400),
            Some("validation-failed")
        )
    );
    assert_eq!(invalid.message, "Validation failed for tx-steps");
    assert_eq!(invalid.created_at_ms, 6000);
    assert_eq!(
        store
            .read(|tx| tx.refused_body(denied.id))
            .unwrap()
            .as_deref(),
        Some(STEPS_02)
    );
    assert_eq!(
        store
            .read(|tx| tx.refused_body(invalid.id))
            .unwrap()
            .as_deref(),
        Some(STEPS_05)
    );
    assert_eq!(invalid.byte_count, STEPS_05.len() as u64);
    // Each value of an attribute that holds many is its own slot; an
    // attribute that holds one is one slot however often it is set.
    assert_eq!(
        (invalid.slot_count, invalid.open_slots, invalid.superseded),
        (3, 3, false)
    );
    // The accepted write was made after the refused one and sets what it
    // set: the refusal is covered, as if the answer had arrived here.
    assert_eq!(
        (denied.slot_count, denied.open_slots, denied.superseded),
        (1, 0, true)
    );
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    assert_eq!((counts.total, counts.superseded), (2, 1));
    assert_eq!(store.read(|tx| tx.audit_refused_counts()).unwrap(), counts);
}

#[test]
fn the_sign_in_the_device_id_and_the_sync_position_come_across() {
    let dir = temp_dir("identity");
    let swift = swift_store(&dir);
    let rust = dir.join("rust.sqlite");
    let receipt =
        migrate_from_swift_sqlite_for(&swift.path, &rust, "app", "https://example.test").unwrap();
    assert!(receipt.signed_in && !receipt.kept_existing_user);
    assert_eq!(
        (
            receipt.local_ids,
            receipt.sync_keys,
            receipt.processed_tx_id
        ),
        (2, 3, Some(991))
    );
    // The catalog and the one row the Swift client held of the server's
    // come across too (`older_rows.rs` holds what is asked of them), so no
    // table with a row is left unread.
    assert_eq!(receipt.left_in_source, Vec::<String>::new());
    assert_eq!((receipt.attributes, receipt.older_entities), (4, 1));
    assert!(!receipt.older_rows_waiting);

    let mut store = open(&rust);
    let user: serde_json::Value =
        serde_json::from_str(&store.read(|tx| tx.load_user()).unwrap().expect("a user")).unwrap();
    assert_eq!(
        user,
        serde_json::json!({
            "id": "user-1", "refresh_token": "refresh-tok-1", "email": "someone@example.test",
            "isGuest": false, "type": "user",
        })
    );
    // The device keeps the id it had: a fresh one offered is not taken.
    let id = store
        .write(|tx| tx.local_id("instant.client", "a-fresh-id"))
        .unwrap();
    assert_eq!(id, "device-1");
    assert_eq!(
        store
            .write(|tx| tx.local_id("other.name", "fresh"))
            .unwrap(),
        "other-1"
    );
    assert_eq!(
        store
            .read(|tx| tx.swift_sync_value("sync.processed_transaction_id:app"))
            .unwrap()
            .as_deref(),
        Some("991")
    );
    assert_eq!(
        store
            .read(|tx| tx.swift_sync_value("store_revision"))
            .unwrap()
            .as_deref(),
        Some("17")
    );
    assert_eq!(
        store.read(|tx| tx.swift_sync_value("absent")).unwrap(),
        None
    );
    // The store is this app's now, and no other's.
    assert!(store.bind("app", "https://example.test").is_ok());
    assert!(matches!(
        store.bind("another", "https://example.test"),
        Err(Error::WrongOwner { .. })
    ));
    // The receipt holds counts: not the token, not the address.
    let stored: String = Connection::open(&rust)
        .unwrap()
        .query_row(
            "SELECT value FROM meta WHERE key = 'migrated/swift-sqlite'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        !stored.contains("refresh-tok-1") && !stored.contains("someone@example.test"),
        "{stored}"
    );
}

#[test]
fn a_sign_in_for_another_app_is_not_taken_and_a_user_this_store_has_is_kept() {
    let dir = temp_dir("other-app");
    let swift = swift_store(&dir);
    // Named for an app the Swift file has no sign-in for.
    let other = dir.join("other.sqlite");
    let receipt =
        migrate_from_swift_sqlite_for(&swift.path, &other, "another-app", "https://example.test")
            .unwrap();
    assert!(!receipt.signed_in);
    assert_eq!(receipt.processed_tx_id, None);
    assert_eq!(open(&other).read(|tx| tx.load_user()).unwrap(), None);
    // The writes still come: they are the file's, whoever is signed in.
    assert_eq!(receipt.to_outbox, 5);

    // A store that already has a user keeps it.
    let kept = dir.join("kept.sqlite");
    open(&kept)
        .write(|tx| tx.save_user(Some(r#"{"id":"already"}"#)))
        .unwrap();
    let receipt = migrate_from_swift_sqlite(&swift.path, &kept).unwrap();
    assert!(!receipt.signed_in && receipt.kept_existing_user);
    assert_eq!(
        open(&kept).read(|tx| tx.load_user()).unwrap().as_deref(),
        Some(r#"{"id":"already"}"#)
    );
}

// ---------------------------------------------------------------------------
// What must never happen
// ---------------------------------------------------------------------------

#[test]
fn a_write_this_build_cannot_read_is_held_whole_and_not_dropped_or_sent() {
    let dir = temp_dir("held");
    let swift = swift_store(&dir);
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite(&swift.path, &rust).unwrap();

    let mut store = open(&rust);
    assert_eq!(store.read(|tx| tx.quarantined_count()).unwrap(), 5);
    let mut held = store.read(|tx| tx.quarantined_page(None, page())).unwrap();
    held.reverse();
    let ids: Vec<&str> = held.iter().map(|w| w.event_id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "m-07-unknown",
            "m-08-held",
            "m-09-corrupt",
            "m-10-nobody",
            "q-held"
        ]
    );
    assert!(held.iter().all(|w| w.source == "swift-sqlite"));
    let states: Vec<&str> = held.iter().map(|w| w.state.as_str()).collect();
    assert_eq!(
        states,
        vec!["pending", "failed", "pending", "pending", "pending"]
    );
    assert_eq!(held[0].created_at_ms, 8000);
    assert!(held[0].reason.contains("teleport"), "{}", held[0].reason);
    assert!(held[1].reason.contains("held"), "{}", held[1].reason);
    assert_eq!(
        held[1].message.as_deref(),
        Some("The row is now a visible failed synchronization blocker.")
    );
    assert!(held[3].reason.contains("no body"), "{}", held[3].reason);
    assert_eq!(held[4].reason, "no-preparation-receipt");

    // Each is kept as it was stored. One the Swift client had set aside is
    // kept as the original it set aside, not the stand-in beside it.
    let mut body = |id: i64| store.read(|tx| tx.quarantined_body(id)).unwrap().unwrap();
    assert!(String::from_utf8(body(held[0].id))
        .unwrap()
        .contains(r#"{"teleport":{"entityID":"e1"}}"#));
    assert_eq!(body(held[1].id), b"not json at all {");
    assert_eq!(
        body(held[2].id),
        vec![1u8, 0, 0, 0, 50, 0xff, 0xff, 0xff, 0xff, 0xff]
    );
    assert_eq!(body(held[3].id), b"");
    assert_eq!(body(held[4].id), br#"{"id":"q-held"}"#);
    assert_eq!(held[2].byte_count, 10);

    // None of them is in the line or among the refusals. A write half of
    // which could be read (m-07) is not there as its readable half.
    let sent: Vec<String> = store
        .read(|tx| tx.load_outbox())
        .unwrap()
        .into_iter()
        .map(|row| row.event_id)
        .collect();
    assert!(
        !sent.iter().any(|id| ids.contains(&id.as_str())),
        "{sent:?}"
    );
    assert!(store
        .read(|tx| tx.refused_id("m-08-held"))
        .unwrap()
        .is_none());
}

#[test]
fn every_write_read_is_kept_byte_for_byte_with_where_it_went() {
    let dir = temp_dir("archive");
    let swift = swift_store(&dir);
    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();

    let kept = open(&rust).read(|tx| tx.migrated_writes()).unwrap();
    let held: Vec<(&str, Option<Vec<u8>>, bool)> = kept
        .iter()
        .map(|w| (w.event_id.as_str(), w.body.clone(), w.body_is_bytes))
        .collect();
    assert_eq!(held, swift.bodies);
    let landed: Vec<(&str, &str)> = kept
        .iter()
        .map(|w| (w.event_id.as_str(), w.landed.as_str()))
        .collect();
    assert_eq!(
        landed,
        vec![
            ("m-01-create", "outbox"),
            ("m-02-refused", "refused"),
            ("m-03-big", "outbox"),
            ("m-04-accepted", "confirmed"),
            ("m-05-invalid", "refused"),
            ("m-06-everything", "outbox"),
            ("m-07-unknown", "quarantined"),
            ("m-08-held", "quarantined"),
            ("m-09-corrupt", "quarantined"),
            ("m-10-nobody", "quarantined"),
            ("m-11-done", "archive"),
            ("m-12-tie-a", "outbox"),
            ("m-12-tie-b", "outbox"),
            ("q-held", "quarantined"),
            ("q-done", "archive"),
        ]
    );
    assert_eq!(kept[13].source_table, "instant_outbox_quarantined");
    assert_eq!(
        (kept[1].status.as_str(), kept[1].created_at_ms),
        ("failed", 2000)
    );

    // The rest of each row is kept too, and the original a row set aside.
    let conn = Connection::open(&rust).unwrap();
    let (row, original): (String, String) = conn
        .query_row(
            "SELECT row, quarantine_body FROM migrated_writes WHERE event_id = 'm-08-held'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let row: serde_json::Value = serde_json::from_str(&row).unwrap();
    assert_eq!(row["delivery_state"], "invalid");
    assert_eq!(row["delivery_claim_state"], "ready");
    assert_eq!(
        row["failure_message"],
        "The row is now a visible failed synchronization blocker."
    );
    assert_eq!(original, "not json at all {");

    // The digest is of what was read: the same store gives the same one,
    // and one byte of one body gives another.
    assert_eq!(receipt.archive_sha256.len(), 64);
    let again = migrate_from_swift_sqlite(&swift.path, dir.join("again.sqlite")).unwrap();
    assert_eq!(again.archive_sha256, receipt.archive_sha256);
    swift
        .writer
        .execute(
            "UPDATE instant_outbox_bodies SET json = replace(json, 'second', 'sEcond') WHERE mutation_id = 'm-12-tie-b'",
            [],
        )
        .unwrap();
    let changed = migrate_from_swift_sqlite(&swift.path, dir.join("changed.sqlite")).unwrap();
    assert_ne!(changed.archive_sha256, receipt.archive_sha256);
}

#[test]
fn the_swift_file_and_its_log_are_the_same_bytes_after() {
    let dir = temp_dir("untouched");
    let swift = swift_store(&dir);
    let log = log_of(&swift.path);
    let (file_before, log_before) = (read_file(&swift.path), read_file(&log));
    // The rows are in the log, not yet in the file: the copy has to read
    // the log, and a reader that tidied it up would change both.
    assert!(
        log_before.len() > 4096,
        "the log holds {} bytes",
        log_before.len()
    );

    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert_eq!(receipt.writes_found, 15);

    assert!(
        read_file(&swift.path) == file_before,
        "the Swift file changed"
    );
    assert!(
        read_file(&log) == log_before,
        "the Swift file's log changed"
    );
    // And the Swift client's own connection still reads and writes it.
    let held: i64 = swift
        .writer
        .query_row("SELECT COUNT(*) FROM instant_outbox", [], |r| r.get(0))
        .unwrap();
    assert_eq!(held, 13);
    swift
        .writer
        .execute(
            "UPDATE instant_outbox SET mutation_revision = 1 WHERE mutation_id = 'm-01-create'",
            [],
        )
        .unwrap();
}

#[test]
fn a_second_run_reads_and_writes_nothing_even_with_the_swift_file_gone() {
    let dir = temp_dir("once");
    let swift = swift_store(&dir);
    let rust = dir.join("rust.sqlite");
    let first = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    let tables = [
        "outbox",
        "refused",
        "refused_slots",
        "quarantined",
        "migrated_writes",
        "local_ids",
        "meta",
    ];
    let before: Vec<i64> = tables.iter().map(|t| count(&rust, t)).collect();
    assert_eq!((before[0], before[1], before[3], before[4]), (6, 2, 5, 15));

    let second = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert!(second.already_migrated);
    let same = |a: &SwiftMigration, b: &SwiftMigration| {
        let (mut a, mut b) = (a.clone(), b.clone());
        (a.already_migrated, b.already_migrated) = (false, false);
        (a.duration_micros, b.duration_micros) = (0, 0);
        a == b
    };
    assert!(same(&first, &second), "{first:?}\n{second:?}");
    assert_eq!(
        tables.iter().map(|t| count(&rust, t)).collect::<Vec<_>>(),
        before
    );

    // A relaunch after the Swift file was removed, or with new rows in it.
    let Fixture { path, writer, .. } = swift;
    writer
        .execute(
            "INSERT INTO instant_outbox (mutation_id, status, created_at_ms) VALUES ('m-late', 'pending', 99000)",
            [],
        )
        .unwrap();
    assert!(
        migrate_from_swift_sqlite(&path, &rust)
            .unwrap()
            .already_migrated
    );
    drop(writer);
    std::fs::remove_file(&path).unwrap();
    let third = migrate_from_swift_sqlite(&path, &rust).unwrap();
    assert!(third.already_migrated && same(&first, &third));
    assert_eq!(
        tables.iter().map(|t| count(&rust, t)).collect::<Vec<_>>(),
        before
    );
    // The receipt is the store's to read.
    assert!(same(
        &first,
        &open(&rust)
            .read(|tx| tx.swift_migration())
            .unwrap()
            .unwrap()
    ));
}

/// The Swift client was ended right after it made its file: that is no store
/// to copy, and no reason not to open.
#[test]
fn a_swift_file_with_nothing_in_it_holds_nothing_to_copy() {
    let dir = temp_dir("nothing");
    let rust = dir.join("rust.sqlite");
    for (name, made) in [("no-bytes.sqlite", ""), ("no-tables.sqlite", "PRAGMA journal_mode = WAL")] {
        let swift = dir.join(name);
        std::fs::write(&swift, []).unwrap();
        Connection::open(&swift).unwrap().execute_batch(made).unwrap();
        assert_eq!(std::fs::metadata(&swift).unwrap().len() > 0, !made.is_empty());
        let receipt = migrate_from_swift_sqlite(&swift, &rust).expect("nothing to copy is no fault");
        assert!(!receipt.already_migrated && receipt.attributes == 0);
        assert!(!rust.exists(), "and no store is made for it");
    }
}

#[test]
fn a_run_that_fails_leaves_no_write_and_no_receipt_and_can_be_run_again() {
    let dir = temp_dir("fails");
    let swift = swift_store(&dir);

    // No Swift file: nothing is made in its place, and nothing is kept.
    let rust = dir.join("rust.sqlite");
    let missing = dir.join("no-such.sqlite");
    assert!(migrate_from_swift_sqlite(&missing, &rust).is_err());
    assert!(!missing.exists());
    assert!(open(&rust)
        .read(|tx| tx.swift_migration())
        .unwrap()
        .is_none());

    // A file that is not the Swift client's.
    let stranger = dir.join("stranger.sqlite");
    Connection::open(&stranger)
        .unwrap()
        .execute_batch("CREATE TABLE t (x)")
        .unwrap();
    assert!(matches!(
        migrate_from_swift_sqlite(&stranger, &rust),
        Err(Error::Invariant(_))
    ));

    // A store that is another app's: refused before anything is read.
    let theirs = dir.join("theirs.sqlite");
    open(&theirs)
        .bind("another", "https://example.test")
        .unwrap();
    let refused =
        migrate_from_swift_sqlite_for(&swift.path, &theirs, "app", "https://example.test");
    assert!(
        matches!(refused, Err(Error::WrongOwner { .. })),
        "{refused:?}"
    );
    for table in [
        "outbox",
        "refused",
        "quarantined",
        "migrated_writes",
        "local_ids",
    ] {
        assert_eq!(count(&theirs, table), 0, "{table}");
    }
    assert_eq!(count(&theirs, "meta"), 1, "only whose it is");

    // After each failure the same store takes the real run whole.
    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert!(!receipt.already_migrated);
    assert_eq!((receipt.to_outbox, receipt.to_refused), (5, 2));
}

#[test]
fn a_write_this_store_already_holds_is_not_held_twice() {
    let dir = temp_dir("twice");
    let swift = swift_store(&dir);
    let rust = dir.join("rust.sqlite");
    // This store has the first write already, in the line, and the second
    // among its refusals.
    {
        let mut store = open(&rust);
        let write = |event_id| NewWrite {
            event_id,
            steps: "[]",
            slots: &[],
        };
        store.write(|tx| tx.enqueue(&write("m-01-create"))).unwrap();
        store
            .write(|tx| tx.enqueue(&write("m-02-refused")))
            .unwrap();
        store
            .write(|tx| {
                tx.refuse(
                    "m-02-refused",
                    &instant_client::persist::Refusal {
                        kind: RefusalKind::Refused,
                        status: None,
                        server_type: None,
                        message: "here first",
                    },
                )
            })
            .unwrap();
    }
    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert_eq!(
        (receipt.already_held, receipt.to_outbox, receipt.to_refused),
        (2, 4, 1)
    );
    assert_eq!(receipt.archived_only, 2);
    let mut store = open(&rust);
    let outbox = store.read(|tx| tx.load_outbox()).unwrap();
    let held: Vec<&str> = outbox
        .iter()
        .filter(|row| row.event_id == "m-01-create")
        .map(|row| row.steps.as_str())
        .collect();
    assert_eq!(held, ["[]"], "the write this store had is as it was, once");
    let refused = store.read(|tx| tx.refused_page(None, page())).unwrap();
    assert_eq!(
        refused
            .iter()
            .filter(|r| r.event_id == "m-02-refused")
            .count(),
        1
    );
    assert_eq!(refused.last().unwrap().message, "here first");
    // What the Swift file held of them is still kept, as bytes.
    assert_eq!(count(&rust, "migrated_writes"), 15);
}

#[test]
fn a_file_from_before_bodies_had_their_own_table_is_read() {
    let dir = temp_dir("old");
    let path = dir.join("swift-old.sqlite");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE instant_outbox (
          mutation_id TEXT PRIMARY KEY NOT NULL, status TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
          json TEXT NOT NULL, failure_message TEXT
        );
        "#,
    )
    .unwrap();
    conn.execute(
        "INSERT INTO instant_outbox VALUES ('old-1', 'pending', 10, ?1, NULL), ('old-2', 'failed', 20, ?2, 'no')",
        params![
            body("old-1", 10, &[insert("e1", "notes/title", &text("hello"))], ""),
            body("old-2", 20, &[insert("e1", "notes/title", &text("no"))], ""),
        ],
    )
    .unwrap();
    drop(conn);

    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite(&path, &rust).unwrap();
    assert_eq!(
        (
            receipt.to_outbox,
            receipt.to_refused,
            receipt.to_quarantined
        ),
        (1, 1, 0)
    );
    assert!(!receipt.signed_in);
    let mut store = open(&rust);
    assert_eq!(
        store.read(|tx| tx.load_outbox()).unwrap()[0].steps,
        r#"[["add-triple","e1","notes/title","hello"]]"#
    );
    // A refusal with nothing of the server's answer but its message.
    let refused = store.read(|tx| tx.refused_page(None, page())).unwrap();
    assert_eq!(
        (
            refused[0].kind,
            refused[0].status,
            refused[0].message.as_str()
        ),
        (RefusalKind::Refused, None, "no")
    );
}

// ---------------------------------------------------------------------------
// A later Swift client's one row a write
// ---------------------------------------------------------------------------

/// What a store made of a Swift file holds of its writes: the line, the
/// refusals, and the archive with where each came to be.
type Held = (Vec<(String, String)>, Vec<(String, i64)>, Vec<(String, String, Option<Vec<u8>>, String)>, Vec<String>);

fn held(rust: &Path) -> Held {
    let mut store = open(rust);
    let line = store.read(|tx| tx.load_outbox()).unwrap();
    let refused = store.read(|tx| tx.refused_page(None, page())).unwrap();
    let kept = store.read(|tx| tx.migrated_writes()).unwrap();
    drop(store);
    let conn = Connection::open(rust).unwrap();
    let mut rows = conn.prepare("SELECT row FROM migrated_writes ORDER BY rowid").unwrap();
    let rows = rows.query_map([], |r| r.get(0)).unwrap().map(|row| row.unwrap()).collect();
    (
        line.into_iter().map(|row| (row.event_id, row.steps)).collect(),
        refused.into_iter().map(|row| (row.event_id, row.created_at_ms)).collect(),
        kept.into_iter().map(|row| (row.event_id, row.status, row.body, row.landed)).collect(),
        rows,
    )
}

/// Its older tables are there, and empty: read alone, nothing would seem to
/// wait, and what the user wrote would be left behind without a word.
#[test]
fn writes_kept_one_row_each_come_across_as_those_in_the_older_tables_do() {
    let (one, other) = (temp_dir("older-tables"), temp_dir("one-row"));
    let (older, later) = (swift_store(&one), swift_store(&other));
    later.writer.execute_batch(INTO_ONE_ROW_EACH).unwrap();
    let before = (read_file(&later.path), read_file(&log_of(&later.path)));

    let (of_older, of_later) = (one.join("rust.sqlite"), other.join("rust.sqlite"));
    let expected = migrate_from_swift_sqlite(&older.path, &of_older).unwrap();
    let mut receipt = migrate_from_swift_sqlite(&later.path, &of_later).unwrap();
    assert_eq!((receipt.writes_found, receipt.found_pending), (15, 8));
    assert_eq!(receipt.left_in_source, ["instant_attribute_codes"]);
    receipt.left_in_source.clear();
    (receipt.migrated_at_ms, receipt.duration_micros) = (expected.migrated_at_ms, expected.duration_micros);
    assert_eq!(receipt, expected);
    assert_eq!(held(&of_later), held(&of_older));
    assert!(before == (read_file(&later.path), read_file(&log_of(&later.path))), "the Swift file changed");
}

/// The Swift client takes a write it finds in its older tables for the newer
/// word of the two: an older version of it was there since.
#[test]
fn a_write_in_the_older_tables_too_is_read_once_and_from_there() {
    let dir = temp_dir("both");
    let swift = swift_store(&dir);
    swift.writer.execute_batch(INTO_ONE_ROW_EACH).unwrap();
    for (id, at, title) in [("m-01-create", 1000, "said again"), ("m-12-tie-aa", 13000, "between")] {
        let body = body(id, at, &[insert("e1", "notes/title", &text(title))], "");
        swift
            .writer
            .execute(
                "INSERT INTO instant_outbox (mutation_id, status, created_at_ms) VALUES (?1, 'pending', ?2)",
                params![id, at],
            )
            .unwrap();
        swift
            .writer
            .execute("INSERT INTO instant_outbox_bodies (mutation_id, json) VALUES (?1, ?2)", params![id, body])
            .unwrap();
    }

    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert_eq!((receipt.writes_found, receipt.found_pending), (16, 9));
    let line = open(&rust).read(|tx| tx.load_outbox()).unwrap();
    let ids: Vec<&str> = line.iter().map(|row| row.event_id.as_str()).collect();
    assert_eq!(ids.first(), Some(&"m-01-create"));
    assert_eq!(ids[ids.len() - 3..], ["m-12-tie-a", "m-12-tie-aa", "m-12-tie-b"]);
    assert_eq!(line[0].steps, r#"[["add-triple","e1","notes/title","said again"]]"#);
}

// ---------------------------------------------------------------------------
// What it kept of its lists
// ---------------------------------------------------------------------------

/// An answer as the store keeps it: the question, how new the answer is
/// beside the others, when it was last asked for, what it said of its page,
/// and how many entities it is known to have held.
type Answer = (String, i64, i64, Option<String>, i64);

fn answers(rust: &Path) -> Vec<Answer> {
    let store = Connection::open(rust).unwrap();
    let mut read = store
        .prepare(
            "SELECT query, processed_tx_id, used_at_ms, page_info,
                    (SELECT COUNT(*) FROM query_entities e WHERE e.q_id = q.q_id)
               FROM queries q ORDER BY processed_tx_id DESC, used_at_ms DESC",
        )
        .unwrap();
    let rows = read.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).unwrap();
    rows.map(|row| row.unwrap()).collect()
}

/// The newest is before all that the server will say, and the ones before it
/// before that. Two of one moment are as new as each other.
#[test]
fn the_answers_it_kept_come_across_by_the_names_of_what_they_held() {
    let dir = temp_dir("answers");
    let swift = swift_store(&dir);
    swift
        .writer
        .execute_batch(
            r#"
            INSERT INTO instant_live_query_results
              (query_id, query_key, triple_count, updated_at_ms, json, page_info_json, unloaded_at_ms)
            VALUES
              (1, '{"todos":{}}', 3, 3000, '{}', NULL, NULL),
              (2, '{"notes":{"$":{"limit":1}}}', 1, 2000, '{}',
               '{"hasNextPage":true,"hasPreviousPage":false,"startCursor":{"entityID":"e1","inclusive":false,"liveTuple":["e1","notes/n",1,5],"sortValue":{"number":{"_0":1}}},"endCursor":{"entityID":"e1","inclusive":false,"sortValue":{"number":{"_0":1}}}}',
               2500),
              (3, '{"notes":{}}', 1, 2000, '{}', NULL, NULL),
              (4, 'released-result:1:{"todos":{}}', 1, 4000, '{}', NULL, NULL),
              (5, '{"todos":{"$":{"where":{"title":"x"}}}}', 0, 1000, '{}', NULL, NULL);
            INSERT INTO instant_live_query_triples VALUES
              (1, 'e1', 'todos/tags', '{"string":{"_0":"a"}}'), (1, 'e1', 'todos/tags', '{"string":{"_0":"b"}}'),
              (1, 'e2', 'todos/title', '{"string":{"_0":"t"}}'),
              (2, 'e1', 'notes/n', '{"number":{"_0":1}}'),
              (3, 'e1', 'notes/n', '{"number":{"_0":1}}'),
              (4, 'e9', 'todos/title', '{"string":{"_0":"nobody asks for it"}}');
            "#,
        )
        .unwrap();
    let rust = dir.join("rust.sqlite");
    let receipt = migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    assert_eq!(receipt.left_in_source, Vec::<String>::new());

    // The page's end has no cursor of the server's, and is left out.
    let page = r#"{"notes":{"has-next-page?":true,"has-previous-page?":false,"start-cursor":["e1","notes/n",1,5]}}"#;
    let expected = [
        (r#"{"todos":{}}"#, -1, 3000, None, 2),
        (r#"{"notes":{"$":{"limit":1}}}"#, -2, 2500, Some(page.to_string()), 1),
        (r#"{"notes":{}}"#, -2, 2000, None, 1),
        (r#"{"todos":{"$":{"where":{"title":"x"}}}}"#, -3, 1000, None, 0),
    ];
    assert_eq!(answers(&rust), expected.map(|(query, new, used, page, held)| (query.to_string(), new, used, page, held)));
    let stored: String = Connection::open(&rust)
        .unwrap()
        .query_row("SELECT value FROM meta WHERE key = 'migrated/swift-sqlite'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&stored).unwrap()["answers"], 4);
}

/// An older version of that client did not say what a page's ends were, nor
/// which answers it had let go of. One older still kept the question's whole
/// text beside each fact: of those nothing comes, and the server is asked.
#[test]
fn a_file_that_says_less_of_its_answers_is_read_for_what_it_says() {
    let shapes = [
        (
            "query_id INTEGER PRIMARY KEY, query_key TEXT NOT NULL, triple_count INTEGER, updated_at_ms INTEGER, json TEXT",
            "query_id INTEGER",
            r#"1, '{"notes":{}}', 1, 2000, '{}'"#,
            "1",
            vec![(r#"{"notes":{}}"#.to_string(), -1, 2000, None, 1)],
        ),
        (
            "query_key TEXT PRIMARY KEY NOT NULL, triple_count INTEGER, updated_at_ms INTEGER, json TEXT",
            "query_key TEXT",
            r#"'{"notes":{}}', 1, 2000, '{}'"#,
            r#"'{"notes":{}}'"#,
            vec![],
        ),
    ];
    for (at, (results, of_a_fact, result, its_name, expected)) in shapes.into_iter().enumerate() {
        let dir = temp_dir(&format!("says-less-{at}"));
        let swift = swift_store(&dir);
        swift
            .writer
            .execute_batch(&format!(
                r#"
                DROP TABLE instant_live_query_triples;
                DROP TABLE instant_live_query_results;
                CREATE TABLE instant_live_query_results ({results});
                CREATE TABLE instant_live_query_triples
                  ({of_a_fact}, entity_id TEXT, attribute_id TEXT, value_json TEXT);
                INSERT INTO instant_live_query_results VALUES ({result});
                INSERT INTO instant_live_query_triples VALUES ({its_name}, 'e1', 'notes/n', '{{"number":{{"_0":1}}}}');
                "#
            ))
            .unwrap();
        let rust = dir.join("rust.sqlite");
        migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
        assert_eq!(answers(&rust), expected);
    }
}

/// Where the pages at the top of a long list start is noted for the list's
/// next opening. A host finds its notes by their names, and in each the time
/// it was made before the text.
#[test]
fn what_a_paged_list_noted_for_its_next_opening_comes_across() {
    let dir = temp_dir("top-pages");
    let swift = swift_store(&dir);
    let name = "infinite-query-top-pages:0a1b";
    let note = "INSERT INTO instant_sync_metadata VALUES (?1, '{\"starts\":[]}', 77)";
    swift.writer.execute(note, [name]).unwrap();
    let rust = dir.join("rust.sqlite");
    migrate_from_swift_sqlite(&swift.path, &rust).unwrap();
    let kept = open(&rust).read(|tx| tx.host_notes("infinite-query-top-pages:")).unwrap();
    assert_eq!(kept, [(name.to_string(), r#"77 {"starts":[]}"#.to_string())].into());
}

// ---------------------------------------------------------------------------
// A real store
// ---------------------------------------------------------------------------

/// Migrates the Swift store at `INSTANT_SWIFT_STORE` (a copy made for the
/// purpose: this never writes it, but a test should not be pointed at the
/// only copy of anything) into a new file beside the test's others, and
/// holds the result to the store itself: every write it holds is counted,
/// kept and landed, and the file is not changed. Prints counts and times,
/// and nothing a store holds. Passed over when the variable is not set.
#[test]
fn a_real_store_named_by_the_environment_comes_across_whole() {
    let Some(swift) = std::env::var_os("INSTANT_SWIFT_STORE").map(PathBuf::from) else {
        eprintln!("INSTANT_SWIFT_STORE is not set: passed over");
        return;
    };
    let dir = temp_dir("real");
    let rust = dir.join("rust.sqlite");
    let log = log_of(&swift);
    let stat = |path: &Path| {
        std::fs::metadata(path)
            .map(|m| (m.len(), m.modified().ok()))
            .ok()
    };
    let (file_before, log_before) = (stat(&swift), stat(&log));

    // What the Swift file says it holds, asked of it directly.
    let source =
        Connection::open_with_flags(&swift, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let has_log = source.prepare("SELECT 1 FROM instant_outbox_log").is_ok();
    let writes = if has_log {
        "(SELECT mutation_id, status, created_at_ms FROM instant_outbox UNION ALL
          SELECT mutation_id, status, created_at_ms FROM instant_outbox_log WHERE mutation_id IS NOT NULL)"
    } else {
        "instant_outbox"
    };
    let by_status = |status: &str| -> u64 {
        source
            .query_row(&format!("SELECT COUNT(*) FROM {writes} WHERE status = ?1"), [status], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap() as u64
    };
    let (pending, failed, confirmed) = (
        by_status("pending"),
        by_status("failed"),
        by_status("confirmed"),
    );
    let total: i64 = source
        .query_row(&format!("SELECT COUNT(*) FROM {writes}"), [], |r| r.get(0))
        .unwrap();
    let ordered: Vec<String> = source
        .prepare(&format!("SELECT mutation_id FROM {writes} ORDER BY created_at_ms, mutation_id"))
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|id| id.unwrap())
        .collect();
    drop(source);

    let started = std::time::Instant::now();
    let receipt = migrate_from_swift_sqlite(&swift, &rust).unwrap();
    let wall = started.elapsed();
    eprintln!(
        "migrated in {wall:?} (the receipt says {} µs)",
        receipt.duration_micros
    );
    eprintln!(
        "found: {} writes ({} pending, {} failed, {} confirmed, {} quarantined, {} resolved, {} other)",
        receipt.writes_found, receipt.found_pending, receipt.found_failed, receipt.found_confirmed,
        receipt.found_quarantined, receipt.found_resolved_quarantined, receipt.found_other
    );
    eprintln!(
        "landed: {} outbox, {} confirmed, {} refused, {} quarantined, {} archived only, {} already held; {} steps",
        receipt.to_outbox, receipt.to_confirmed, receipt.to_refused, receipt.to_quarantined,
        receipt.archived_only, receipt.already_held, receipt.steps
    );
    eprintln!(
        "signed in: {}; local ids: {}; sync keys: {}; a processed transaction id: {}",
        receipt.signed_in,
        receipt.local_ids,
        receipt.sync_keys,
        receipt.processed_tx_id.is_some()
    );
    eprintln!("archive sha256: {}", receipt.archive_sha256);
    eprintln!("left in the Swift file: {:?}", receipt.left_in_source);
    eprintln!(
        "rust store: {} bytes",
        std::fs::metadata(&rust).unwrap().len()
    );

    // Nothing lost: every write the file holds was found, and went somewhere.
    assert_eq!(
        (
            receipt.found_pending,
            receipt.found_failed,
            receipt.found_confirmed
        ),
        (pending, failed, confirmed)
    );
    assert_eq!(
        receipt.found_pending
            + receipt.found_failed
            + receipt.found_confirmed
            + receipt.found_other,
        total as u64
    );
    assert_eq!(
        receipt.to_outbox
            + receipt.to_confirmed
            + receipt.to_refused
            + receipt.to_quarantined
            + receipt.archived_only
            + receipt.already_held,
        receipt.writes_found
    );
    let mut store = open(&rust);
    let outbox = store.read(|tx| tx.load_outbox()).unwrap();
    let in_line = outbox
        .iter()
        .filter(|row| row.state == WriteState::Pending)
        .count() as u64;
    let counts = store.read(|tx| tx.refused_counts()).unwrap();
    let held = store.read(|tx| tx.quarantined_count()).unwrap();
    assert_eq!(in_line, receipt.to_outbox);
    assert_eq!(counts.total, receipt.to_refused);
    assert_eq!(held, receipt.to_quarantined);
    assert_eq!(store.read(|tx| tx.audit_refused_counts()).unwrap(), counts);
    eprintln!(
        "rust store holds: {in_line} to send, {} refused ({} superseded), {held} held aside",
        counts.total, counts.superseded
    );
    // Pending and failed each match, unless some had to be held aside.
    assert_eq!(
        receipt.to_outbox
            + receipt.to_refused
            + receipt.to_confirmed
            + receipt.to_quarantined
            + receipt.archived_only,
        receipt.writes_found - receipt.already_held
    );
    // In the order they were made: the line, the refusals, and the archive.
    let place = |id: &str| ordered.iter().position(|o| o == id).unwrap();
    assert!(outbox
        .windows(2)
        .all(|pair| place(&pair[0].event_id) < place(&pair[1].event_id)));
    let mut refused_ids: Vec<String> = Vec::new();
    let mut before = None;
    loop {
        let rows = store
            .read(|tx| tx.refused_page(before, PageLimit::new(500).unwrap()))
            .unwrap();
        let Some(last) = rows.last() else { break };
        before = Some(last.id);
        refused_ids.extend(rows.into_iter().map(|r| r.event_id));
    }
    refused_ids.reverse();
    assert!(refused_ids
        .windows(2)
        .all(|pair| place(&pair[0]) < place(&pair[1])));
    let kept = store.read(|tx| tx.migrated_writes()).unwrap();
    let from_outbox: Vec<&str> = kept
        .iter()
        .filter(|w| w.source_table != "instant_outbox_quarantined")
        .map(|w| w.event_id.as_str())
        .collect();
    assert_eq!(
        from_outbox,
        ordered.iter().map(String::as_str).collect::<Vec<_>>()
    );
    // Every step of every write reads as JSON, and is one of the server's.
    let mut steps = 0u64;
    let mut bodies: Vec<String> = outbox.iter().map(|row| row.steps.clone()).collect();
    for id in &refused_ids {
        let refusal = store.read(|tx| tx.refused_id(id)).unwrap().unwrap();
        bodies.push(store.read(|tx| tx.refused_body(refusal)).unwrap().unwrap());
    }
    for text in &bodies {
        let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
        for step in parsed.as_array().unwrap() {
            steps += 1;
            let action = step[0].as_str().unwrap();
            assert!(
                [
                    "add-triple",
                    "deep-merge-triple",
                    "retract-triple",
                    "delete-entity",
                    "rule-params"
                ]
                .contains(&action),
                "{action}"
            );
        }
    }
    assert_eq!(steps, receipt.steps);

    // The store is sound, and the Swift file is as it was.
    drop(store);
    let conn = Connection::open(&rust).unwrap();
    let check: String = conn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    let orphans: i64 = conn
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(orphans, 0);
    assert_eq!(
        stat(&swift),
        file_before,
        "the Swift file's size or time changed"
    );
    assert_eq!(stat(&log), log_before, "the Swift file's log changed");

    // A second run is the receipt, in no time.
    let started = std::time::Instant::now();
    let again = migrate_from_swift_sqlite(&swift, &rust).unwrap();
    eprintln!(
        "a second run: {:?}, already migrated: {}",
        started.elapsed(),
        again.already_migrated
    );
    assert!(again.already_migrated);
    assert_eq!(again.archive_sha256, receipt.archive_sha256);
}
