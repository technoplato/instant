# rust-instantdb Knowledge Graph Schema

**Version:** 0.1.0
**Date:** 2026-03-25
**Cypher script:** `docs/neo4j-ingest.cypher`

---

## Overview

This graph models the rust-instantdb project as a knowledge base with 7 node types and 8 relationship types. It captures the full structure of the codebase: what concepts exist, which modules implement them, how they are tested, what external libraries they depend on, how JS source maps to Rust, and how the teaching curriculum connects everything.

**Counts:**
- 24 Concept nodes
- ~84 Module nodes (70 Rust + 14 JS upstream)
- 30 Type nodes
- 2 Person nodes
- 18 Library nodes
- 7 TestRun nodes
- 8 Lesson nodes
- ~180 relationships

---

## Node Types

### Concept

Key ideas and patterns implemented by the project.

| Property | Type | Description |
|----------|------|-------------|
| `name` | string (unique) | Concept name (e.g., "EAV Triple Store", "Optimistic Updates") |
| `description` | string | One-sentence explanation |
| `domain` | string | Category: data-model, query-engine, mutation, sync, networking, rooms, auth, schema, metaprogramming, admin, storage, offline |

### Module

Every Rust crate and source file module, plus the upstream JS source files they were ported from.

| Property | Type | Description |
|----------|------|-------------|
| `name` | string (unique) | Qualified name (e.g., "instant-core::store", "js::store.ts") |
| `path` | string | File path relative to repo root |
| `crate_type` | string | "lib", "proc-macro", "bin", "module", "js" |
| `layer` | string | "foundation", "client", "admin", "schema", "testing", "tooling", "upstream" |
| `description` | string | What the module does |

### Type

Key structs, enums, and traits.

| Property | Type | Description |
|----------|------|-------------|
| `fqn` | string (unique) | Fully qualified name (e.g., "instant_core::Store") |
| `name` | string | Short name (e.g., "Store") |
| `module` | string | Parent module name |
| `description` | string | What the type represents |

### Person

Authors and contributors.

| Property | Type | Description |
|----------|------|-------------|
| `name` | string (unique) | Display name |
| `role` | string | "upstream" or "port-author" |
| `description` | string | Role description |
| `github` | string | GitHub handle (optional) |

### Library

External crate dependencies.

| Property | Type | Description |
|----------|------|-------------|
| `name` | string (unique) | Crate name (e.g., "tokio", "serde") |
| `version` | string | Version specifier |
| `description` | string | What it does |
| `category` | string | serialization, async, networking, error-handling, utility, metaprogramming, tui, cli, filesystem |

### TestRun

Test execution results per crate.

| Property | Type | Description |
|----------|------|-------------|
| `id` | string (unique) | "v0.1.0-{crate_name}" |
| `crate_name` | string | Which crate was tested |
| `total` | int | Total test count |
| `passed` | int | Passing tests |
| `failed` | int | Failing tests |
| `ignored` | int | Ignored/skipped tests |
| `date` | string | When the test run happened (YYYY-MM-DD) |

### Lesson

Curriculum lessons that teach project concepts.

| Property | Type | Description |
|----------|------|-------------|
| `id` | string (unique) | "lesson-{NN}" |
| `number` | int | Lesson order (1-8) |
| `title` | string | Lesson title |
| `difficulty` | string | Beginner, Intermediate, Advanced |
| `time_minutes` | int | Estimated reading time |
| `rust_concepts` | string | Comma-separated Rust concepts covered |
| `source_file` | string | Path to the markdown file |

---

## Relationship Types

### CONTAINS (Module -> Type)

A module defines or exports a type.

```
(Module)-[:CONTAINS]->(Type)
```

Example: `instant-core::store` CONTAINS `Store`

### IMPLEMENTS (Type -> Concept)

A type is the concrete implementation of an abstract concept.

| Property | Type | Description |
|----------|------|-------------|
| `role` | string (optional) | Clarifies the relationship: "input", "execution-target", "consumer", "transport", "client-messages", "server-messages", "stream", "impersonation" |
| `side` | string (optional) | "client" or "server" for concepts that span both |

```
(Type)-[:IMPLEMENTS {role: 'consumer'}]->(Concept)
```

Example: `Reactor` IMPLEMENTS `Optimistic Updates`

### TESTED (TestRun -> Module)

A test run covers a module's functionality.

| Property | Type | Description |
|----------|------|-------------|
| `tests` | int | Number of tests in this run for this module |

```
(TestRun)-[:TESTED {tests: 437}]->(Module)
```

Example: `v0.1.0-instant-core` TESTED `instant-core` (437 tests)

### PORTED_TO (Module -> Module)

A JavaScript source file was ported to a Rust module.

```
(Module:js)-[:PORTED_TO]->(Module:rust)
```

Example: `js::store.ts` PORTED_TO `instant-core::store`

### DEPENDS_ON (Module -> Library or Module -> Module)

A module depends on an external library or an internal crate.

```
(Module)-[:DEPENDS_ON]->(Library)
(Module)-[:DEPENDS_ON]->(Module)
```

Example: `instant-client` DEPENDS_ON `tokio`, `instant-client` DEPENDS_ON `instant-core`

### DEMONSTRATED_IN (Concept -> Lesson)

A concept is taught or demonstrated in a curriculum lesson.

```
(Concept)-[:DEMONSTRATED_IN]->(Lesson)
```

Example: `Optimistic Updates` DEMONSTRATED_IN `Lesson 5: Reactor and WebSocket Connection`

### PREREQUISITE_FOR (Lesson -> Lesson)

One lesson must be completed before another. Forms the learning path DAG.

```
(Lesson)-[:PREREQUISITE_FOR]->(Lesson)
```

The prerequisite chain is:

```
Lesson 1 -> 2 -> 3 -> 4 -> 5 -> 6
                       |    |
                       |    +-> 7
                       +-> 8
```

Lessons 6 and 7 both require Lesson 5. Lesson 8 branches from Lesson 4.

### AUTHORED (Person -> Module)

A person authored a module.

```
(Person)-[:AUTHORED]->(Module)
```

Example: `technoplato` AUTHORED all Rust modules, `InstantDB Team` AUTHORED all JS upstream modules.

---

## Example Queries

### What concepts does the reactor module implement?

```cypher
MATCH (m:Module {name: 'instant-client::reactor'})-[:CONTAINS]->(t:Type)-[:IMPLEMENTS]->(c:Concept)
RETURN c.name AS concept, c.description AS description, t.name AS via_type
ORDER BY c.name
```

Expected result: Reactor, Reactive Sync, Optimistic Updates, WebSocket Protocol.

### What tests cover the store module?

```cypher
MATCH (tr:TestRun)-[:TESTED]->(m:Module {name: 'instant-core'})
RETURN tr.id AS test_run, tr.total AS total_tests, tr.passed AS passed, tr.date AS date
```

For more granular detail (the store module is inside instant-core):

```cypher
MATCH (m:Module {name: 'instant-core::store'})<-[:CONTAINS]-(parent:Module {name: 'instant-core'})<-[:TESTED]-(tr:TestRun)
RETURN m.name AS module, tr.total AS crate_tests, tr.passed AS passed
```

### What is the learning path from beginner to understanding optimistic updates?

```cypher
MATCH (target:Concept {name: 'Optimistic Updates'})-[:DEMONSTRATED_IN]->(target_lesson:Lesson)
MATCH path = (start:Lesson)-[:PREREQUISITE_FOR*]->(target_lesson)
WHERE NOT EXISTS { (:Lesson)-[:PREREQUISITE_FOR]->(start) }
RETURN [node IN nodes(path) | node.number + '. ' + node.title] AS learning_path,
       target_lesson.number + '. ' + target_lesson.title AS destination
```

Expected result: Lesson 1 (Triple Store) -> 2 (Datalog) -> 3 (InstaQL) -> 4 (InstaML) -> 5 (Reactor & WebSocket).

### What external libraries does instant-client depend on?

```cypher
MATCH (m:Module {name: 'instant-client'})-[:DEPENDS_ON]->(l:Library)
RETURN l.name AS library, l.version AS version, l.description AS description, l.category AS category
ORDER BY l.category, l.name
```

Expected result: tokio, tokio-tungstenite, reqwest, futures-util, serde, serde_json, thiserror.

### Bonus: Which concepts have no test coverage?

```cypher
MATCH (c:Concept)
WHERE NOT EXISTS {
  (c)<-[:IMPLEMENTS]-(t:Type)<-[:CONTAINS]-(m:Module)<-[:TESTED]-(:TestRun)
}
RETURN c.name AS untested_concept, c.domain AS domain
```

### Bonus: Full dependency tree for a crate

```cypher
MATCH path = (m:Module {name: 'instant-client'})-[:DEPENDS_ON*]->(dep)
WHERE dep:Library OR dep:Module
RETURN dep.name AS dependency,
       length(path) AS depth,
       CASE WHEN dep:Library THEN 'external' ELSE 'internal' END AS kind
ORDER BY depth, kind, dep.name
```

### Bonus: Which JS files were ported and to where?

```cypher
MATCH (js:Module)-[:PORTED_TO]->(rust:Module)
WHERE js.crate_type = 'js'
RETURN js.path AS js_source, rust.name AS rust_module, rust.path AS rust_path
ORDER BY rust.name
```

---

## Running the Ingestion

1. Start a Neo4j instance (Docker is easiest):

```bash
docker run -d --name neo4j-instantdb \
  -p 7474:7474 -p 7687:7687 \
  -e NEO4J_AUTH=neo4j/instantdb123 \
  neo4j:5
```

2. Wait for it to be ready, then run the Cypher script:

```bash
cat docs/neo4j-ingest.cypher | cypher-shell -u neo4j -p instantdb123
```

3. Open the browser at http://localhost:7474 and explore the graph.

4. Try the example queries above, or start with a visual overview:

```cypher
MATCH (n) RETURN n LIMIT 200
```
