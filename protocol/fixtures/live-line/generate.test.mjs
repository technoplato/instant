// node --test protocol/fixtures/live-line/generate.test.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { BENCHMARK_SIZES, buildFixture, buildPins, canonical, differences, pinKey, stateHashes } from './generate.mjs';

const here = dirname(fileURLToPath(import.meta.url));

test('the same seed gives the same fixture hash', () => {
  const a = buildFixture({ lines: 40, steps: 3 });
  const b = buildFixture({ lines: 40, steps: 3 });
  assert.equal(a.manifest.sha256, b.manifest.sha256);
  assert.deepEqual(a.files, b.files);
  assert.notEqual(a.manifest.sha256, buildFixture({ lines: 40, steps: 3, seed: 2 }).manifest.sha256);
});

test('a line is the same whatever the size of the fixture it is in', () => {
  const small = JSON.parse(buildFixture({ lines: 8, steps: 2 }).files['transact-001.json']);
  const large = JSON.parse(buildFixture({ lines: 6, steps: 4 }).files['transact-003.json']);
  assert.deepEqual(small, large);
});

test('the committed conformance frames are what the seed generates', () => {
  const wrong = differences(join(here, 'conformance'), buildFixture({ lines: 8, steps: 2, conformance: true }));
  assert.deepEqual(wrong, []);
});

test('the pinned hashes of the benchmark sizes are what the seed generates', () => {
  const pins = JSON.parse(readFileSync(join(here, 'pins.json'), 'utf8'));
  assert.deepEqual(pins, buildPins());
  assert.deepEqual(Object.keys(pins.sizes), BENCHMARK_SIZES.map(pinKey));
});

test('a benchmark size carries 25 presence frames whatever its steps, and the conformance fixture one per step', () => {
  for (const size of BENCHMARK_SIZES.slice(0, 1)) {
    const { files, manifest } = buildFixture(size);
    assert.equal(manifest.presenceSteps, 25);
    assert.equal(manifest.expected.presence.length, 25);
    assert.equal(manifest.expected.state.length, size.steps + 1);
    assert.ok('presence-025.json' in files);
    assert.ok(!('presence-026.json' in files));
  }
  const conformance = buildFixture({ lines: 8, steps: 2, conformance: true }).manifest;
  assert.equal(conformance.presenceSteps, 2);
  assert.equal(conformance.expected.presence.length, 2);
});

test('every frame is one JSON value and each refresh restates the whole result plus one line', () => {
  const { files, manifest } = buildFixture({ lines: 8, steps: 2, conformance: true });
  for (const [name, text] of Object.entries(files)) assert.doesNotThrow(() => JSON.parse(text), name);
  const rowsOf = (result) => result[0].data['datalog-result']['join-rows'].length;
  assert.equal(rowsOf(JSON.parse(files['add-query-ok.json']).result), 8);
  assert.equal(rowsOf(JSON.parse(files['refresh-ok-001.json']).computations[0]['instaql-result']), 9);
  assert.equal(rowsOf(JSON.parse(files['refresh-ok-002.json']).computations[0]['instaql-result']), 10);
  assert.equal(manifest.expected.state.length, 3);
  assert.equal(manifest.expected.refreshDelta.status, 'expected-to-fail');
});

test('the state hash changes when the newest line is dropped or its text differs', () => {
  const { files, manifest } = buildFixture({ lines: 8, steps: 2 });
  const attrs = Object.fromEntries(
    JSON.parse(files['init-ok.json']).attrs.map((a) => [a.id, a['forward-identity'][2]]),
  );
  const rows = JSON.parse(files['refresh-ok-002.json']).computations[0]['instaql-result'][0].data[
    'datalog-result'
  ]['join-rows'].map((row) => Object.fromEntries(row.map(([, a, v]) => [attrs[a], v])));
  const expected = manifest.expected.state[2];
  assert.deepEqual(stateHashes(rows), {
    stateSha256: expected.stateSha256,
    windowSha256: expected.windowSha256,
    orderSha256: expected.orderSha256,
  });
  assert.notEqual(stateHashes(rows.slice(0, -1)).windowSha256, expected.windowSha256);
  const stale = rows.map((r, i) => (i === rows.length - 1 ? { ...r, text: r.text + ' x' } : r));
  assert.notEqual(stateHashes(stale).stateSha256, expected.stateSha256);
  assert.notEqual(stateHashes(stale).windowSha256, expected.windowSha256);
});

test('canonical JSON sorts keys by byte and escapes only quotes and backslashes', () => {
  assert.equal(canonical({ b: 1, a: 'x"y\\z', B: [true, null] }), '{"B":[true,null],"a":"x\\"y\\\\z","b":1}');
  assert.throws(() => canonical(1.5));
});
