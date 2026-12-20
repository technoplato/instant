#!/usr/bin/env node
// Seeded generator for the live-line wire fixtures (schema live-line-fixture/1).
//
// It writes the frames an Instant server sends while one caption session grows by
// one final line at a time, as text files every client reads byte for byte:
//
//   node generate.mjs --out <dir> --lines 3000 --steps 9      one benchmark size (25 presence frames)
//   node generate.mjs --conformance                           rewrite ./conformance (8 lines, 2 steps)
//   node generate.mjs --check                                 the committed files and pins still match the seed
//   node generate.mjs --pin                                   rewrite ./pins.json for the benchmark sizes
//
// Everything is synthetic: ids come from a seeded generator, words from the
// vocabulary below. Nothing here is copied from a real app, schema or person.
//
// The same seed, lines and steps always give the same bytes: only integer math,
// fixed key order and JSON.stringify of ASCII strings are used.

import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

export const SCHEMA = 'live-line-fixture/1';
export const DEFAULT_SEED = 1;
export const NAMESPACE = 'captions';
export const ROOM_TYPE = 'session';
/** A row's fields, in the order the server's triples carry them. */
export const FIELDS = [
  'id',
  'sessionId',
  'position',
  'startMs',
  'endMs',
  'speaker',
  'isFinal',
  'text',
  'wordTimings',
  'createdAtMs',
];
/**
 * The sizes the benchmark runs: lines already held, how many final lines are then added, and how many presence
 * frames. A presence frame is small whatever the size, so every size carries the same 25: enough samples for a
 * median that repeats.
 */
export const BENCHMARK_SIZES = [
  { lines: 500, steps: 15, presenceSteps: 25 },
  { lines: 3000, steps: 9, presenceSteps: 25 },
  { lines: 10000, steps: 5, presenceSteps: 25 },
];
const WINDOW = 16;
const BASE_TIME_MS = 1_700_000_000_000;
const BASE_TX_ID = 1000;

const VOCABULARY = (
  'amber anchor apple arrow basin beacon birch bridge canyon cedar chalk cinder cloud copper coral ' +
  'delta drift ember falcon fern field flint forest garnet glade granite harbor hazel heron hollow ' +
  'island ivory jasper juniper kettle lantern larch linen maple marble meadow mist moss needle north ' +
  'oak olive orbit pebble pine plume quartz quill raven reed ridge river saffron slate spruce thistle'
).split(' ');

// ---------------------------------------------------------------------------
// Seeded values
// ---------------------------------------------------------------------------

/** A 32-bit state for (seed, label, index), so a value never depends on how many others were made. */
function mix(seed, label, index) {
  let h = (0x811c9dc5 ^ seed) >>> 0;
  for (let i = 0; i < label.length; i++) h = Math.imul(h ^ label.charCodeAt(i), 0x01000193) >>> 0;
  h = Math.imul(h ^ (index >>> 0), 0x01000193) >>> 0;
  h ^= h >>> 15;
  h = Math.imul(h, 0x2c1b3c6d) >>> 0;
  h ^= h >>> 12;
  h = Math.imul(h, 0x297a2d39) >>> 0;
  h ^= h >>> 15;
  return h >>> 0;
}

/** mulberry32: a function returning the next unsigned 32-bit integer. */
function rng(state) {
  let a = state >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1) >>> 0;
    t = (t ^ (t + Math.imul(t ^ (t >>> 7), t | 61))) >>> 0;
    return (t ^ (t >>> 14)) >>> 0;
  };
}

function hex8(n) {
  return (n >>> 0).toString(16).padStart(8, '0');
}

/** A version-4-shaped UUID that is the same for the same (seed, label, index). */
function uuid(seed, label, index) {
  const next = rng(mix(seed, label, index));
  const h = hex8(next()) + hex8(next()) + hex8(next()) + hex8(next());
  const variant = '89ab'[parseInt(h[16], 16) & 3];
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-${variant}${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

function words(next, count, startMs) {
  const picked = [];
  const timings = [];
  let at = startMs;
  for (let i = 0; i < count; i++) {
    const w = VOCABULARY[next() % VOCABULARY.length];
    const length = 120 + (next() % 281);
    picked.push(w);
    timings.push({ w, s: at, e: at + length });
    at += length + (next() % 60);
  }
  return { text: picked.join(' '), wordTimings: JSON.stringify(timings), endMs: at };
}

function sha256(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

// ---------------------------------------------------------------------------
// The canonical state both clients hash (README.md, "The state hash")
// ---------------------------------------------------------------------------

/** Canonical JSON: keys in byte order, integers only, strings with `"` and `\` escaped. */
export function canonical(value) {
  if (value === null) return 'null';
  if (typeof value === 'boolean') return value ? 'true' : 'false';
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new Error(`not an integer: ${value}`);
    return String(value);
  }
  if (typeof value === 'string') {
    for (let i = 0; i < value.length; i++) {
      if (value.charCodeAt(i) < 0x20) throw new Error('control character in a fixture string');
    }
    return '"' + value.replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"';
  }
  if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']';
  const keys = Object.keys(value).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return '{' + keys.map((k) => canonical(k) + ':' + canonical(value[k])).join(',') + '}';
}

function byId(a, b) {
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** The three hashes of a result: all rows by id, the newest 16 by position, and the ids in server order. */
export function stateHashes(rows) {
  const state = [...rows].sort(byId).map((r) => canonical(r) + '\n').join('');
  const window = [...rows]
    .sort((a, b) => a.position - b.position)
    .slice(-WINDOW)
    .map((r) => canonical(r) + '\n')
    .join('');
  const order = rows.map((r) => r.id + '\n').join('');
  return { stateSha256: sha256(state), windowSha256: sha256(window), orderSha256: sha256(order) };
}

// ---------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------

export function buildFixture({ lines, steps, presenceSteps = steps, seed = DEFAULT_SEED, conformance = false }) {
  const sessionId = uuid(seed, 'session', 0);
  const ownSessionId = uuid(seed, 'own-session', 0);
  const peerSessionId = uuid(seed, 'peer-session', 0);
  const appId = uuid(seed, 'app', 0);
  const attrIds = Object.fromEntries(FIELDS.map((f, i) => [f, uuid(seed, 'attr', i)]));
  const query = { [NAMESPACE]: { $: { where: { sessionId } } } };
  const queryJSON = JSON.stringify(query);

  const row = (index) => {
    const next = rng(mix(seed, 'line', index));
    const startMs = index * 3000;
    const spoken = words(next, 8 + (next() % 11), startMs);
    return {
      id: uuid(seed, 'line-id', index),
      sessionId,
      position: index,
      startMs,
      endMs: spoken.endMs,
      speaker: `speaker-${1 + (next() % 3)}`,
      isFinal: true,
      text: spoken.text,
      wordTimings: spoken.wordTimings,
      createdAtMs: BASE_TIME_MS + index,
    };
  };
  const triples = (r) =>
    FIELDS.map((f) => `[${JSON.stringify(r.id)},${JSON.stringify(attrIds[f])},${JSON.stringify(r[f])},${r.createdAtMs}]`);
  const joinRow = (r) => '[' + triples(r).join(',') + ']';

  const total = lines + steps + (conformance ? 1 : 0);
  const rows = [];
  const joinRows = [];
  for (let i = 0; i < total; i++) {
    rows.push(row(i));
    joinRows.push(joinRow(rows[i]));
  }
  const result = (count) =>
    '[{"data":{"datalog-result":{"join-rows":[' + joinRows.slice(0, count).join(',') + ']}},"child-nodes":[]}]';

  const attrs = FIELDS.map((f, i) =>
    JSON.stringify({
      id: attrIds[f],
      'value-type': 'blob',
      cardinality: 'one',
      'forward-identity': [uuid(seed, 'attr-identity', i), NAMESPACE, f],
      'unique?': f === 'id',
      'index?': f === 'id' || f === 'sessionId',
      'inferred-types': [typeof row(0)[f] === 'string' ? 'string' : typeof row(0)[f] === 'boolean' ? 'boolean' : 'number'],
      catalog: 'user',
    }),
  );

  const files = {};
  const name = (stem, k) => `${stem}-${String(k).padStart(3, '0')}.json`;
  files['init-ok.json'] =
    `{"op":"init-ok","session-id":${JSON.stringify(ownSessionId)},"client-id":"live-line-fixture",` +
    `"auth":{"app":{"id":${JSON.stringify(appId)},"title":"live-line-fixture"},"user":null,"admin?":false},` +
    `"attrs":[${attrs.join(',')}]}`;
  files['query.json'] = queryJSON;
  files['add-query-ok.json'] =
    `{"op":"add-query-ok","q":${queryJSON},"result":${result(lines)},"processed-tx-id":${BASE_TX_ID}}`;
  files['join-room-ok.json'] = `{"op":"join-room-ok","room-id":${JSON.stringify(sessionId)}}`;

  const expectedState = [{ step: 0, lines, ...stateHashes(rows.slice(0, lines)) }];
  const expectedPresence = [];
  const presenceData = (k) => {
    const next = rng(mix(seed, 'interim', lines + k));
    const spoken = words(next, 30, (lines + k) * 3000);
    return { position: lines + k, revision: k, interim: spoken.text, wordTimings: spoken.wordTimings };
  };
  const presenceFrame = (data) =>
    `{"op":"refresh-presence","room-id":${JSON.stringify(sessionId)},"data":{` +
    `${JSON.stringify(ownSessionId)}:{"data":{},"peer-id":${JSON.stringify(ownSessionId)},"user":null},` +
    `${JSON.stringify(peerSessionId)}:{"data":${JSON.stringify(data)},"peer-id":${JSON.stringify(peerSessionId)},"user":null}}}`;

  for (let k = 1; k <= steps; k++) {
    const added = rows[lines + k - 1];
    files[name('refresh-ok', k)] =
      `{"op":"refresh-ok","processed-tx-id":${BASE_TX_ID + k},"computations":[{"instaql-query":${queryJSON},` +
      `"instaql-result":${result(lines + k)}}]}`;
    const { id, ...fields } = added;
    files[name('transact', k)] = JSON.stringify({ namespace: NAMESPACE, id, fields });
    files[name('transact-ok', k)] = `{"op":"transact-ok","tx-id":${BASE_TX_ID + k}}`;
    expectedState.push({ step: k, lines: lines + k, ...stateHashes(rows.slice(0, lines + k)) });
  }
  for (let k = 1; k <= presenceSteps; k++) {
    const data = presenceData(k);
    files[name('presence', k)] = presenceFrame(data);
    expectedPresence.push({ step: k, sha256: sha256(canonical(data)) });
  }

  const expected = { state: expectedState, presence: expectedPresence };
  if (conformance) {
    const last = presenceData(presenceSteps);
    const patched = { ...last, revision: presenceSteps + 1, interim: last.interim + ' ' + VOCABULARY[0] };
    files['patch-presence.json'] =
      `{"op":"patch-presence","room-id":${JSON.stringify(sessionId)},"edits":[` +
      `[[${JSON.stringify(peerSessionId)},"data","interim"],"r",${JSON.stringify(patched.interim)}],` +
      `[[${JSON.stringify(peerSessionId)},"data","revision"],"r",${patched.revision}]]}`;
    expected.patchPresence = { after: `presence step ${presenceSteps}`, sha256: sha256(canonical(patched)) };

    const delta = rows[lines + steps];
    files['refresh-delta.json'] =
      `{"op":"refresh-ok","processed-tx-id":${BASE_TX_ID + steps + 1},"computations":[{"instaql-query":${queryJSON},` +
      `"version":2,"instaql-delta":{"base-version":1,"added":[${triples(delta).join(',')}],"removed":[],"removed-entities":[]}}]}`;
    expected.refreshDelta = {
      status: 'expected-to-fail',
      reason:
        'No client applies an instaql-delta yet. A client that does must end at appliedStateSha256; ' +
        'until then it must keep the state of the last step and may ask for the query again.',
      after: `state step ${steps}`,
      lines: lines + steps + 1,
      appliedStateSha256: stateHashes(rows.slice(0, lines + steps + 1)).stateSha256,
    };
  }

  const fileEntries = Object.fromEntries(
    Object.keys(files)
      .sort()
      .map((f) => [f, { bytes: Buffer.byteLength(files[f], 'utf8'), sha256: sha256(files[f]) }]),
  );
  const fixtureSha256 = sha256(
    Object.keys(fileEntries)
      .map((f) => `${f} ${fileEntries[f].sha256}\n`)
      .join(''),
  );
  const manifest = {
    schema: SCHEMA,
    seed,
    lines,
    steps,
    presenceSteps,
    namespace: NAMESPACE,
    fields: FIELDS,
    window: WINDOW,
    query,
    roomType: ROOM_TYPE,
    roomId: sessionId,
    ownSessionId,
    peerSessionId,
    sha256: fixtureSha256,
    files: fileEntries,
    expected,
  };
  files['manifest.json'] = JSON.stringify(manifest, null, 2) + '\n';
  return { files, manifest };
}

export function writeFixture(dir, fixture) {
  mkdirSync(dir, { recursive: true });
  for (const [file, text] of Object.entries(fixture.files)) writeFileSync(join(dir, file), text);
}

/** The names of the files in `dir` that differ from `fixture`, or are missing or extra. */
export function differences(dir, fixture) {
  const out = [];
  if (!existsSync(dir)) return ['(missing folder)'];
  for (const [file, text] of Object.entries(fixture.files)) {
    const path = join(dir, file);
    if (!existsSync(path) || readFileSync(path, 'utf8') !== text) out.push(file);
  }
  for (const file of readdirSync(dir)) if (!(file in fixture.files)) out.push(`${file} (extra)`);
  return out;
}

export function pinKey({ lines, steps }) {
  return `${lines}x${steps}`;
}

export function buildPins(seed = DEFAULT_SEED) {
  const sizes = {};
  for (const size of BENCHMARK_SIZES) sizes[pinKey(size)] = buildFixture({ ...size, seed }).manifest.sha256;
  return { schema: SCHEMA, seed, sizes };
}

// ---------------------------------------------------------------------------
// Command line
// ---------------------------------------------------------------------------

const here = dirname(fileURLToPath(import.meta.url));
const CONFORMANCE = { lines: 8, steps: 2, conformance: true };

function main(argv) {
  const flag = (n) => argv.includes(n);
  const value = (n, fallback) => {
    const i = argv.indexOf(n);
    return i >= 0 && argv[i + 1] !== undefined ? argv[i + 1] : fallback;
  };
  const seed = Number(value('--seed', DEFAULT_SEED));
  if (flag('--conformance')) {
    const dir = join(here, 'conformance');
    rmSync(dir, { recursive: true, force: true });
    const fixture = buildFixture({ ...CONFORMANCE, seed });
    writeFixture(dir, fixture);
    console.log(`conformance ${fixture.manifest.sha256}`);
    return 0;
  }
  if (flag('--pin')) {
    writeFileSync(join(here, 'pins.json'), JSON.stringify(buildPins(seed), null, 2) + '\n');
    console.log('pins.json written');
    return 0;
  }
  if (flag('--check')) {
    const wrong = differences(join(here, 'conformance'), buildFixture({ ...CONFORMANCE, seed }));
    const pins = JSON.parse(readFileSync(join(here, 'pins.json'), 'utf8'));
    if (JSON.stringify(pins) !== JSON.stringify(buildPins(seed))) wrong.push('pins.json');
    if (wrong.length > 0) {
      console.error(`live-line fixtures differ from seed ${seed}: ${wrong.join(', ')}`);
      return 1;
    }
    console.log('live-line fixtures match the seed');
    return 0;
  }
  const out = value('--out');
  const lines = Number(value('--lines'));
  const steps = Number(value('--steps'));
  if (!out || !Number.isInteger(lines) || !Number.isInteger(steps) || lines < 1 || steps < 1) {
    console.error(
      'usage: generate.mjs --out <dir> --lines <n> --steps <k> [--presence-steps <p>] [--seed <s>] | --conformance | --pin | --check',
    );
    return 64;
  }
  // A pinned benchmark size brings its own number of presence frames.
  const pinned = BENCHMARK_SIZES.find((size) => size.lines === lines && size.steps === steps);
  const presenceSteps = Number(value('--presence-steps', pinned?.presenceSteps ?? steps));
  const fixture = buildFixture({ lines, steps, presenceSteps, seed });
  writeFixture(out, fixture);
  console.log(`${pinKey({ lines, steps })} ${fixture.manifest.sha256} ${out}`);
  return 0;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  process.exitCode = main(process.argv.slice(2));
}
