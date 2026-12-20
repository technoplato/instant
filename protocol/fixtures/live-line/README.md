# Live-line wire fixtures (`live-line-fixture/1`)

Frames an Instant server sends while one caption session grows by one final line at a time, as text files that every
client of this repository reads byte for byte. They serve two jobs:

- **Conformance.** `conformance/` (8 lines, 2 steps, committed) is played to each client by its own test suite. A client
  that decodes or answers a frame differently from the others fails its test.
- **Benchmark.** The same generator writes the larger sizes (500, 3,000 and 10,000 lines) that the cross-SDK `live-line`
  benchmark runs. They are not committed: `pins.json` holds the hash each must have.

Everything here is synthetic. Ids come from a seeded generator and words from a fixed vocabulary; no id, name, text or
schema is copied from a real app.

## Files of one fixture

| File | What it is | Who sends it |
|---|---|---|
| `manifest.json` | seed, sizes, the query, the room, every file's size and SHA-256, the fixture hash, the expected state hashes | |
| `init-ok.json` | the session's `init-ok`, with the attribute catalog | server, in answer to `init` |
| `query.json` | the InstaQL query every client subscribes to (also `manifest.query`) | client, inside `add-query` |
| `add-query-ok.json` | the first answer: the whole result, `lines` rows | server, in answer to `add-query` |
| `refresh-ok-KKK.json` | the whole result again plus one new line (`lines + K` rows), `processed-tx-id` 1000 + K | server, pushed |
| `transact-KKK.json` | line `lines + K` as plain data (`namespace`, `id`, `fields`): each client writes it with its own API | client, as its own `transact` |
| `transact-ok-KKK.json` | the acknowledgement of that write, `tx-id` 1000 + K | server, in answer to `transact` |
| `join-room-ok.json` | the answer to `join-room` | server |
| `presence-KKK.json` | a `refresh-presence` of the room with two members: this session, and a peer whose data is an interim line. There are `manifest.presenceSteps` of them: one per step in the conformance fixture, 25 in every benchmark size | server, pushed |
| `patch-presence.json` (conformance only) | a `patch-presence` that replaces two fields of the peer's data | server, pushed |
| `refresh-delta.json` (conformance only) | a `refresh-ok` whose computation is an `instaql-delta` adding one line | server, pushed |

A row has ten fields: `id`, `sessionId`, `position`, `startMs`, `endMs`, `speaker`, `isFinal`, `text`, `wordTimings` (a
JSON string, about two fifths of the row's bytes) and `createdAtMs`. On the wire a row is one join row of ten triples
`[entity, attribute, value, created-at]`; a row is about 1.7 KB.

## How a player uses them

A player is a scripted server: in process, deterministic, no network beyond the machine. Every client's player follows
the same rules, so the clients see the same bytes:

1. `init` is answered with `init-ok.json`; `add-query` with `add-query-ok.json`, once; the K-th `transact` with
   `transact-ok-KKK.json`; `join-room` with `join-room-ok.json`.
2. A reply carries the request's `client-event-id`, as the server echoes it: spliced in as the frame's first key
   (`{"client-event-id":"…",` then the rest of the file's bytes unchanged).
3. Pushed frames (`refresh-ok-KKK`, `presence-KKK`, `patch-presence`, `refresh-delta`) are sent as the file's bytes.
4. A second `add-query` for the same query is counted and not answered: it means the client could not apply a frame
   and started over.

## The state hash

A client is correct when what it holds hashes to the manifest's `expected` values. The hash is defined over a canonical
text, written by hand in each client (not by a JSON encoder), so the bytes are the same in every language:

- **Canonical JSON:** object keys in byte order; no spaces; integers in decimal (a client that keeps numbers as doubles
  prints an integral double as an integer); `true`, `false`, `null`; in a string only `"` and `\` are escaped (`\"`,
  `\\`). The fixtures hold no control characters and no fractions.
- **A row:** the canonical JSON of the row with the manifest's ten `fields` only (a field the client lacks is left out,
  which changes the hash; a field of the client's own is ignored), followed by a newline.
- `stateSha256`: SHA-256 of every row of the result, sorted by `id` in byte order.
- `windowSha256`: SHA-256 of the newest 16 rows (the largest `position`), in `position` order. A client that drops the
  newest line, or shows a stale text for it, fails here even when its row count is right.
- `orderSha256`: SHA-256 of the ids, one per line, in the order the client returned the rows. The server's order is
  `position` ascending. It is reported and compared, and is not a failure in contract version 1.
- **Presence:** SHA-256 of the canonical JSON of the peer's `data` (`manifest.peerSessionId`).

`expected.state[K]` is the state after step K (0 is `add-query-ok`). After `transact K` is acknowledged a client must
already be at `state[K]`: the write is applied locally before the server restates it.

## The refresh delta is expected to fail

`refresh-delta.json` is the frame this fork's server sends a session that asked for `refresh-delta`: the triples a
result gained since `base-version`. No Swift or Rust client applies one yet, so the manifest marks it
`"status": "expected-to-fail"`: a client must not end at `appliedStateSha256`, must keep the state of the last step,
and may ask for the query again. When a client gains an applier its own test fails and says so; then the status changes
to `must-pass` here and each client asserts `appliedStateSha256`.

## Commands

    node protocol/fixtures/live-line/generate.mjs --check          # committed frames and pins match the seed
    node --test protocol/fixtures/live-line/generate.test.mjs
    node protocol/fixtures/live-line/generate.mjs --out <dir> --lines 3000 --steps 9
    node protocol/fixtures/live-line/generate.mjs --conformance    # after changing the generator
    node protocol/fixtures/live-line/generate.mjs --pin            # after changing the generator

A change to the generator changes the hashes: regenerate `conformance/` and `pins.json` in the same commit, and update
the copy every other client keeps (each pins the conformance fixture's hash in a test).

## The benchmark's result shape (`live-line-bench/1`)

Every client prints one JSON object per run (one workload at one size), with the same keys:

| Key | Meaning |
|---|---|
| `client` | `sdk`, `version`, `commit`, `build`, `persistence` (`none` or `sqlite`), `lane` (`memory` or `sqlite`) |
| `machine` | `model`, `cores`, `os`, `load1m` |
| `fixture` | `schema`, `seed`, `lines`, `steps`, `sha256`, `pinned` |
| `workload` | `refresh-apply` (a pushed `refresh-ok`, until an observer holds the new result), `transact-ack` (one line written, until its `transact-ok` has arrived and an observer holds the line) or `presence-apply` (a pushed presence frame, until an observer of the room holds it) |
| `ok`, `failures` | false with the reasons when a hash differs, a step timed out or the fixture is not the pinned one |
| `correctness` | the client's hashes beside the expected ones, `rows`, `orderMatches`, `addQueries` |
| `time` | nanoseconds per operation: `samples`, `minNanoseconds`, `p50Nanoseconds`, `maxNanoseconds` |
| `transportFloor` | how frames reach the client, and what that path alone costs when it is not free |
| `instructions`, `allocations` | per operation (median), with the `scope` each covers |
| `memory` | `footprintBaselineBytes`, `footprintPeakBytes`, `footprintEndBytes`, `residentPeakBytes` |
| `wire` | the operation's frame size, and frames and bytes each way |
| `notMeasured` | what this client's run cannot say |

A client that keeps nothing on disk is compared only with another client's in-memory lane. A lane on SQLite is a
durable client's own trend line and is never ranked against a client with `persistence: "none"`.
