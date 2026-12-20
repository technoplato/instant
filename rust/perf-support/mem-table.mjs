#!/usr/bin/env node
// Reads a run of `rust/mem` (raw/<lane>.<lines>.<workload>.json, each one a `live-line-bench/1` result) and
// prints one table: what the client held in memory and what its store wrote and holds on disk.
//
//   node perf-support/mem-table.mjs <run dir>
//
// Exit code: 0, or 1 when a run failed.
import fs from "node:fs";
import path from "node:path";

const runDir = process.argv[2];
if (!runDir) {
  console.error("usage: mem-table.mjs <run dir>");
  process.exit(64);
}

const WORKLOADS = ["refresh-apply", "refresh-delta", "transact-ack", "presence-apply"];
const rows = [];
const rawDir = path.join(runDir, "raw");
for (const name of fs.readdirSync(rawDir).sort()) {
  const m = name.match(/^(none|sqlite-normal|sqlite-full)\.(\d+)\.([a-z-]+)\.json$/);
  if (!m) continue;
  const [, lane, lines, workload] = m;
  let r;
  try {
    r = JSON.parse(fs.readFileSync(path.join(rawDir, name), "utf8"));
  } catch {
    r = { ok: false, failures: ["the run printed no result"] };
  }
  rows.push({
    lane,
    lines: Number(lines),
    workload,
    ok: Boolean(r.ok),
    failures: r.failures ?? [],
    commit: r.client?.commit,
    observer: r.client?.observer,
    load1m: r.machine?.load1m,
    operations: r.operations,
    p50Ns: r.time?.p50Nanoseconds,
    footprintPeakBytes: r.memory?.footprintPeakBytes,
    footprintEndBytes: r.memory?.footprintEndBytes,
    heapPeakBytes: r.memory?.heapPeakOverBaselineBytes,
    heapHeldBytes: r.memory?.heapHeldOverBaselineBytes,
    storeBytes: r.memory?.storeBytes,
    frameBytes: r.wire?.frameBytes,
    rowsHeld: r.correctness?.rows,
    durability: r.sqlite?.durability,
    dbBytes: r.sqlite?.dbBytesEnd,
    walBytes: r.sqlite?.walBytesEnd,
    commitsPerOp: r.sqlite?.perOperation?.commits,
    upsertsPerOp: r.sqlite?.perOperation?.entityUpserts,
    bytesPerOp: r.sqlite?.perOperation?.blobBytesWritten,
    firstAnswerUpserts: r.sqlite?.firstAnswer?.entityUpserts,
    firstAnswerBytes: r.sqlite?.firstAnswer?.blobBytesWritten,
    firstAnswerCommits: r.sqlite?.firstAnswer?.commits,
    diskRows: r.sqlite?.diskRows,
  });
}
rows.sort(
  (x, y) =>
    x.lines - y.lines || WORKLOADS.indexOf(x.workload) - WORKLOADS.indexOf(y.workload) || y.lane.localeCompare(x.lane),
);

const fmtInt = (n) => (n === undefined || n === null ? "" : Math.round(n).toLocaleString("en-US"));
const fmtMB = (n) => (n === undefined || n === null ? "" : (n / 1048576).toFixed(n >= 100 * 1048576 ? 0 : 1));
const fmtKB = (n) => (n === undefined || n === null ? "" : fmtInt(n / 1024));
const fmtKB1 = (n) => (n === undefined || n === null ? "" : (n / 1024).toFixed(1));
const fmtMs = (n) => (n === undefined || n === null ? "" : (n / 1e6).toFixed(n >= 1e8 ? 0 : n >= 1e6 ? 1 : 3));
const disk = (row) => (row.lane === "none" ? "nothing" : `SQLite, ${row.durability ?? row.lane.replace("sqlite-", "")}`);
const operation = { "refresh-apply": "refresh", "refresh-delta": "delta", "transact-ack": "write", "presence-apply": "frame" };

const out = [];
const say = (line = "") => out.push(line);
const first = rows.find((r) => r.commit);
const loads = rows.map((r) => r.load1m).filter((x) => x !== undefined).sort((a, b) => a - b);
say("# Rust client: memory and SQLite footprint");
say();
say(
  `Run ${path.basename(runDir)} · Rust at ${first?.commit ?? "unknown"} · the subscriber takes each result as ` +
    `${first?.observer === "json" ? "its own JSON value" : "the store's own rows"} · 1-minute load about ` +
    `${loads.length ? loads[(loads.length - 1) >> 1] : "?"}. One process per row. Footprint and heap move with the ` +
    `socket library's buffers; the counts of what was written repeat exactly.`,
);
say();
say("## In memory");
say();
say(
  "| Lines | Workload | Keeps on disk | Peak footprint MB | Heap peak MB | Heap held at the end MB | Store bytes per line | Frame KB | ms per operation, median |",
);
say("| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
for (const row of rows) {
  if (!row.ok) {
    say(`| ${fmtInt(row.lines)} | ${row.workload} | ${disk(row)} | **FAILED**: ${row.failures.join("; ")} | | | | | |`);
    continue;
  }
  say(
    `| ${fmtInt(row.lines)} | ${row.workload} | ${disk(row)} | ${fmtMB(row.footprintPeakBytes)} | ${fmtMB(row.heapPeakBytes)} | ` +
      `${fmtMB(row.heapHeldBytes)} | ${row.storeBytes ? fmtInt(row.storeBytes / (row.rowsHeld || row.lines)) : ""} | ` +
      `${fmtKB1(row.frameBytes)} | ${fmtMs(row.p50Ns)} |`,
  );
}

const stored = rows.filter((r) => r.ok && r.lane !== "none");
if (stored.length) {
  say();
  say("## On disk");
  say();
  say(
    "Counted by the client's store. The first answer is the whole result arriving once; after it, an operation " +
      "writes what changed. A commit is a transaction of the store, whatever it wrote; the wait that ends an " +
      "operation is an empty one and is counted (one for a refresh or a delta, two for a write). The database " +
      "and the log are measured when the last operation is on disk, the client still open: a small database " +
      "beside a large log is a file whose log has not been folded in yet.",
  );
  say();
  say(
    "| Lines | Workload | Durability | Database KB | Log KB | Rows on disk | First answer: entities, KB | Per operation: commits | Per operation: entities | Per operation: KB |",
  );
  say("| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
  for (const row of stored) {
    say(
      `| ${fmtInt(row.lines)} | ${row.workload} | ${row.durability ?? ""} | ${fmtKB(row.dbBytes)} | ${fmtKB(row.walBytes)} | ` +
        `${fmtInt(row.diskRows)} | ${fmtInt(row.firstAnswerUpserts)}, ${fmtKB(row.firstAnswerBytes)} | ` +
        `${fmtInt(row.commitsPerOp)} per ${operation[row.workload] ?? "operation"} | ${fmtInt(row.upsertsPerOp)} | ${fmtKB1(row.bytesPerOp)} |`,
    );
  }
}

const failed = rows.filter((r) => !r.ok);
if (!rows.length) say("\nNo runs were found.");
const text = out.join("\n") + "\n";
fs.writeFileSync(path.join(runDir, "table.md"), text);
fs.writeFileSync(path.join(runDir, "summary.json"), JSON.stringify({ schema: "mem-summary/1", rows }, null, 2) + "\n");
process.stdout.write(text);
process.exit(failed.length || !rows.length ? 1 : 0);
