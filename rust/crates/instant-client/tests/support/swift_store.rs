//! A store as the Swift client leaves one: its tables, and the coding of a
//! write's body. For tests that make such a file and bring it across.

pub(crate) const SWIFT_SCHEMA: &str = r#"
CREATE TABLE instant_schema_migrations (id TEXT PRIMARY KEY NOT NULL, applied_at_ms INTEGER NOT NULL);
CREATE TABLE instant_outbox (
  mutation_id TEXT PRIMARY KEY NOT NULL,
  status TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  delivery_state TEXT,
  delivery_metadata_version INTEGER NOT NULL DEFAULT 0,
  transport_step_count INTEGER,
  encoded_body_bytes INTEGER,
  failure_message TEXT,
  confirmation_proven INTEGER,
  optimistic_overlay_active INTEGER NOT NULL DEFAULT 1,
  delivery_claim_state TEXT NOT NULL DEFAULT 'ready',
  mutation_revision INTEGER NOT NULL DEFAULT 0,
  server_transaction_id TEXT,
  confirmation_source TEXT
) WITHOUT ROWID;
CREATE INDEX instant_outbox_creation_order_idx ON instant_outbox (created_at_ms, mutation_id);
CREATE TABLE instant_outbox_bodies (
  mutation_id TEXT PRIMARY KEY NOT NULL REFERENCES instant_outbox (mutation_id) ON DELETE CASCADE,
  lifecycle_json TEXT,
  json TEXT NOT NULL,
  quarantine_json TEXT,
  quarantine_lifecycle_json TEXT,
  lifecycle_bytes INTEGER
) WITHOUT ROWID;
CREATE TABLE instant_outbox_quarantined (
  quarantine_id INTEGER PRIMARY KEY,
  mutation_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  quarantined_at_ms INTEGER NOT NULL,
  created_at_ms INTEGER NOT NULL,
  status TEXT NOT NULL,
  json TEXT NOT NULL,
  outbox_row_json TEXT NOT NULL,
  resolution TEXT,
  resolved_at_ms INTEGER,
  resolution_json TEXT
);
CREATE TABLE instant_auth_sessions (key TEXT PRIMARY KEY NOT NULL, json TEXT NOT NULL, updated_at_ms INTEGER NOT NULL);
CREATE TABLE instant_local_ids (name TEXT PRIMARY KEY NOT NULL, entity_id TEXT NOT NULL);
CREATE TABLE instant_sync_metadata (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL, updated_at_ms INTEGER NOT NULL);
CREATE TABLE instant_attributes (id TEXT PRIMARY KEY NOT NULL, json TEXT NOT NULL);
CREATE TABLE instant_triples (
  entity_id TEXT NOT NULL, attribute_id TEXT NOT NULL, value_json TEXT NOT NULL,
  tx_id TEXT NOT NULL, tx_time_ms INTEGER NOT NULL,
  PRIMARY KEY (entity_id, attribute_id, value_json)
) WITHOUT ROWID;
CREATE TABLE instant_files (app_id TEXT NOT NULL, file_id TEXT NOT NULL, json TEXT NOT NULL, PRIMARY KEY (app_id, file_id));
CREATE TABLE instant_live_query_results (
  query_id INTEGER PRIMARY KEY,
  query_key TEXT NOT NULL UNIQUE,
  triple_count INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  json TEXT NOT NULL,
  page_info_json TEXT,
  unloaded_at_ms INTEGER
);
CREATE TABLE instant_live_query_triples (
  query_id INTEGER NOT NULL,
  entity_id TEXT NOT NULL,
  attribute_id TEXT NOT NULL,
  value_json TEXT NOT NULL,
  PRIMARY KEY (query_id, entity_id, attribute_id, value_json),
  FOREIGN KEY (query_id) REFERENCES instant_live_query_results (query_id) ON DELETE CASCADE
) WITHOUT ROWID;
"#;

/// Moves the waiting writes where a later Swift client keeps them: each is one
/// row of a log, with its body last, and the older tables are empty. The first
/// row is one whose write is done: it stays, with no id, for the next write.
#[allow(dead_code)]
pub(crate) const INTO_ONE_ROW_EACH: &str = r#"
CREATE TABLE instant_outbox_log (
  slot INTEGER PRIMARY KEY,
  mutation_id TEXT,
  status TEXT,
  created_at_ms INTEGER,
  delivery_state TEXT,
  delivery_metadata_version INTEGER,
  transport_step_count INTEGER,
  encoded_body_bytes INTEGER,
  failure_message TEXT,
  confirmation_proven INTEGER,
  optimistic_overlay_active INTEGER,
  delivery_claim_state TEXT,
  mutation_revision INTEGER,
  server_transaction_id TEXT,
  confirmation_source TEXT,
  effect_entities TEXT,
  write_keys TEXT,
  lifecycle_bytes INTEGER,
  lifecycle_json TEXT,
  quarantine_lifecycle_json TEXT,
  json TEXT,
  quarantine_json TEXT
);
CREATE TABLE instant_attribute_codes (code INTEGER PRIMARY KEY, attribute_id TEXT NOT NULL UNIQUE);
INSERT INTO instant_attribute_codes VALUES (1, 'todos/title');
INSERT INTO instant_outbox_log (status, created_at_ms, server_transaction_id, json)
VALUES ('confirmed', 5, '7', zeroblob(40));
INSERT INTO instant_outbox_log (mutation_id, status, created_at_ms, delivery_state, delivery_metadata_version,
  transport_step_count, encoded_body_bytes, failure_message, confirmation_proven, optimistic_overlay_active,
  delivery_claim_state, mutation_revision, server_transaction_id, confirmation_source, effect_entities, write_keys,
  lifecycle_bytes, lifecycle_json, quarantine_lifecycle_json, json, quarantine_json)
SELECT o.mutation_id, o.status, o.created_at_ms, o.delivery_state, o.delivery_metadata_version,
  o.transport_step_count, o.encoded_body_bytes, o.failure_message, o.confirmation_proven, o.optimistic_overlay_active,
  o.delivery_claim_state, o.mutation_revision, o.server_transaction_id, o.confirmation_source, '["e1"]', '{"e1":[1]}',
  b.lifecycle_bytes, b.lifecycle_json, b.quarantine_lifecycle_json, b.json, b.quarantine_json
FROM instant_outbox AS o LEFT JOIN instant_outbox_bodies AS b ON b.mutation_id = o.mutation_id
ORDER BY o.mutation_id DESC;
DELETE FROM instant_outbox_bodies;
DELETE FROM instant_outbox;
"#;

/// A body as the Swift client codes a write: its id, when it was made, its
/// operations, and whatever else (`extra`, starting with a comma).
pub(crate) fn body(id: &str, created_at_ms: i64, operations: &[String], extra: &str) -> String {
    format!(
        r#"{{"createdAt":{{"milliseconds":{created_at_ms}}},"id":"{id}","optimisticEffectReceiptVersion":1,"optimisticOverlayState":"applied","status":"pending","transaction":{{"id":"{id}","operations":[{}]}}{extra}}}"#,
        operations.join(",")
    )
}

pub(crate) fn triple(entity: &str, attribute: &str, value: &str) -> String {
    format!(
        r#"{{"attributeID":"{attribute}","entityID":"{entity}","txID":"t","txTime":{{"milliseconds":1}},"value":{value}}}"#
    )
}

pub(crate) fn insert(entity: &str, attribute: &str, value: &str) -> String {
    format!(
        r#"{{"insert":{{"_0":{}}}}}"#,
        triple(entity, attribute, value)
    )
}

pub(crate) fn text(value: &str) -> String {
    format!(r#"{{"string":{{"_0":"{value}"}}}}"#)
}

pub(crate) fn retract(entity: &str, attribute: &str, value: &str) -> String {
    format!(r#"{{"retract":{{"_0":{}}}}}"#, triple(entity, attribute, value))
}

/// How to take a write back, as the Swift client keeps it beside the write:
/// what goes after its body's other members ([`body`]).
pub(crate) fn rollback(id: &str, operations: &[String]) -> String {
    format!(r#","rollbackTransaction":{{"id":"rollback-{id}","operations":[{}]}}"#, operations.join(","))
}

/// A lookup of the todo whose title is `t`.
pub(crate) const BY_TITLE: &str = r#"{"attributeID":"todos/title","value":{"string":{"_0":"t"}}}"#;

pub(crate) fn failure(kind: &str, message: &str) -> String {
    format!(
        r#","failure":{{"code":"x","type":"{kind}","status":400,"message":"{message}","hint":"h","traceID":"trace-1"}},"failureMessage":"{message}""#
    )
}
