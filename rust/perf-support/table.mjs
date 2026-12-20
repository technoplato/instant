#!/usr/bin/env node
// Reads a run of `rust/perf` (raw/<label>.<lines>.<workload>.r<round>.<pass>.json, each one a
// `live-line-bench/1` result) and prints one table: every client lane at every size, beside the recorded
// references, with the ratios the Rust client is held to.
//
//   node perf-support/table.mjs <run dir> [--reference reference.json] [--budgets budgets.json]
//                               [--save-reference <name>]
//
// Exit code: 0, or 1 when a run failed or a budget was exceeded.
import fs from "node:fs";
import path from "node:path";

const args = process.argv.slice(2);
const runDir = args[0];
const flag = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};
if (!runDir) {
  console.error("usage: table.mjs <run dir> [--reference file] [--budgets file] [--save-reference name]");
  process.exit(64);
}
const referencePath = flag("--reference");
const budgetsPath = flag("--budgets");
const saveReference = flag("--save-reference");

const WORKLOADS = ["refresh-apply", "refresh-delta", "transact-ack", "presence-apply"];
const median = (xs) => {
  const s = xs.filter((x) => x !== undefined && x !== null).sort((a, b) => a - b);
  return s.length ? s[(s.length - 1) >> 1] : undefined;
};
const min = (xs) => {
  const s = xs.filter((x) => x !== undefined && x !== null);
  return s.length ? Math.min(...s) : undefined;
};
const spread = (xs) => {
  const s = xs.filter((x) => x !== undefined && x !== null);
  const m = median(s);
  return s.length > 1 && m ? (Math.max(...s) - Math.min(...s)) / m : undefined;
};

// ---- read the run -------------------------------------------------------------------------------------------
const cells = new Map(); // "label|lines|workload" -> { time: [result], allocations: [result] }
const rawDir = path.join(runDir, "raw");
for (const name of fs.readdirSync(rawDir).sort()) {
  const m = name.match(/^(.+)\.(\d+)\.([a-z-]+)\.r(\d+)\.(time|allocations)\.json$/);
  if (!m) continue;
  const [, label, lines, workload, , pass] = m;
  let result;
  try {
    result = JSON.parse(fs.readFileSync(path.join(rawDir, name), "utf8"));
  } catch {
    result = { ok: false, failures: ["the run printed no result"] };
  }
  const key = `${label}|${lines}|${workload}`;
  if (!cells.has(key)) cells.set(key, { label, lines: Number(lines), workload, time: [], allocations: [] });
  cells.get(key)[pass].push(result);
}

function summarize(cell) {
  const all = [...cell.time, ...cell.allocations];
  const ok = all.length > 0 && all.every((r) => r.ok);
  const failures = [...new Set(all.flatMap((r) => r.failures ?? []))];
  const t = cell.time.filter((r) => r.ok);
  const a = cell.allocations.filter((r) => r.ok);
  return {
    label: cell.label,
    lines: cell.lines,
    workload: cell.workload,
    ok,
    failures,
    rounds: cell.time.length,
    p50Ns: median(t.map((r) => r.time?.p50Nanoseconds)),
    minNs: min(t.map((r) => r.time?.minNanoseconds)),
    instructions: median(t.map((r) => r.instructions?.perOperation)),
    instructionSpread: spread(t.map((r) => r.instructions?.perOperation)),
    footprintPeakBytes: median(t.map((r) => r.memory?.footprintPeakBytes)),
    residentPeakBytes: median(t.map((r) => r.memory?.residentPeakBytes)),
    allocations: median(a.map((r) => r.allocations?.countPerOperation)),
    allocatedBytes: median(a.map((r) => r.allocations?.bytesPerOperation)),
    allocationSpread: spread(a.map((r) => r.allocations?.countPerOperation)),
    heapPeakBytes: median(a.map((r) => r.memory?.heapPeakOverBaselineBytes)),
    heapHeldBytes: median(a.map((r) => r.memory?.heapHeldOverBaselineBytes)),
    heapFloorBytes: median(a.map((r) => r.transportFloor?.heapPeakBytes)),
    storeBytes: median(all.map((r) => r.memory?.storeBytes)),
    frameBytes: median(all.map((r) => r.wire?.frameBytes)),
    // Where the lane keeps its rows: "none", or "sqlite" with how hard a commit is pushed to the disk.
    persistence: all.find((r) => r.client?.persistence)?.client.persistence,
    durability: all.find((r) => r.sqlite?.durability)?.sqlite.durability,
    // What a SQLite lane's store wrote: per operation (the median), for the first answer, and the file at the end.
    dbBytes: median(all.map((r) => r.sqlite?.dbBytesEnd)),
    walBytes: median(all.map((r) => r.sqlite?.walBytesEnd)),
    commitsPerOp: median(all.map((r) => r.sqlite?.perOperation?.commits)),
    upsertsPerOp: median(all.map((r) => r.sqlite?.perOperation?.entityUpserts)),
    deletesPerOp: median(all.map((r) => r.sqlite?.perOperation?.entityDeletes)),
    bytesPerOp: median(all.map((r) => r.sqlite?.perOperation?.blobBytesWritten)),
    firstAnswerUpserts: median(all.map((r) => r.sqlite?.firstAnswer?.entityUpserts)),
    firstAnswerBytes: median(all.map((r) => r.sqlite?.firstAnswer?.blobBytesWritten)),
    diskRows: median(all.map((r) => r.sqlite?.diskRows)),
    stateSha256: all.find((r) => r.correctness?.stateSha256)?.correctness.stateSha256,
    commit: all.find((r) => r.client?.commit)?.client.commit,
    load1m: median(all.map((r) => r.machine?.load1m)),
  };
}

const rows = [...cells.values()].map(summarize);
rows.sort(
  (x, y) =>
    WORKLOADS.indexOf(x.workload) - WORKLOADS.indexOf(y.workload) ||
    x.lines - y.lines ||
    x.label.localeCompare(y.label),
);

// ---- references ---------------------------------------------------------------------------------------------
let reference = { schema: "perf-reference/1", entries: {} };
if (referencePath && fs.existsSync(referencePath)) {
  reference = JSON.parse(fs.readFileSync(referencePath, "utf8"));
}
const refCell = (entry, row) => reference.entries?.[entry]?.cells?.[`${row.lines}.${row.workload}`];
// A lane run in this very run is a better yardstick than a recorded one: same load, same minute.
const liveCell = (label, row) =>
  rows.find((r) => r.label === label && r.lines === row.lines && r.workload === row.workload && r.ok);

// The recorded references are printed once per size, under the last Rust lane of that size.
const isRust = (label) => label === "rust" || label.startsWith("rust-");
// A lane that keeps its rows in a SQLite file, by what its own result says.
const onSqlite = (row) => row.persistence === "sqlite";
const keeps = (row) => (onSqlite(row) ? `SQLite, ${row.durability ?? "?"}` : "nothing");
const lastRust = (these, row) =>
  these.filter((r) => r.lines === row.lines && isRust(r.label)).map((r) => r.label).pop();

// ---- print --------------------------------------------------------------------------------------------------
const fmtInt = (n) => (n === undefined ? "" : Math.round(n).toLocaleString("en-US"));
const fmtM = (n) => (n === undefined ? "" : n >= 1e8 ? fmtInt(n / 1e6) : (n / 1e6).toFixed(n >= 1e7 ? 1 : 2));
const fmtMs = (n) => (n === undefined ? "" : (n / 1e6).toFixed(n >= 1e8 ? 0 : n >= 1e6 ? 1 : 3));
const fmtMB = (n) => (n === undefined ? "" : (n / 1048576).toFixed(n >= 100 * 1048576 ? 0 : 1));
const fmtKB = (n) => (n === undefined ? "" : fmtInt(n / 1024));
const ratio = (num, den) => (num && den ? `${(num / den).toFixed(num / den >= 10 ? 0 : 1)}x` : "");

const out = [];
const say = (line = "") => out.push(line);
const first = rows.find((r) => r.commit);
say(`# Rust client: speed and memory, per operation`);
say();
say(
  `Run ${path.basename(runDir)} · ${rows[0]?.rounds ?? 0} round(s) · Rust at ${first?.commit ?? "unknown"} · ` +
    `1-minute load about ${median(rows.map((r) => r.load1m)) ?? "?"}. ` +
    `Counters (instructions, allocations) repeat; milliseconds move with the Mac's load.`,
);
for (const workload of WORKLOADS) {
  const these = rows.filter((r) => r.workload === workload);
  if (!these.length) continue;
  say();
  say(
    {
      "refresh-apply": "## Apply one refresh-ok (the whole result again, plus one line) into a result of N lines",
      "refresh-delta": "## Apply one refresh delta (the one line the result gained) into a result of N lines",
      "transact-ack": "## Transact one line, until it is acknowledged and a subscriber holds it",
      "presence-apply": "## Apply one presence frame",
    }[workload],
  );
  say();
  if (workload === "refresh-delta") {
    say(
      "The same line as refresh-apply brings, sent as a server that sends deltas sends it. Only this client takes " +
        "deltas, so there is no other client's row here; set it beside refresh-apply above.",
    );
    say();
  }
  say(
    "| Lines | Client | Keeps on disk | Instructions, M | Allocations | ms median (fastest) | Peak footprint MB | Heap peak MB | Heap held MB |",
  );
  say("| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
  for (const row of these) {
    if (!row.ok) {
      say(`| ${fmtInt(row.lines)} | ${row.label} | | **FAILED**: ${row.failures.join("; ")} | | | | | |`);
      continue;
    }
    say(
      `| ${fmtInt(row.lines)} | ${row.label} | ${keeps(row)} | ${fmtM(row.instructions)} | ${fmtInt(row.allocations)} | ` +
        `${fmtMs(row.p50Ns)} (${fmtMs(row.minNs)}) | ${fmtMB(row.footprintPeakBytes)} | ` +
        `${fmtMB(row.heapPeakBytes)} | ${fmtMB(row.heapHeldBytes)} |`,
    );
    if (row.label !== lastRust(these, row)) continue;
    for (const [entry, title, disk] of [
      ["rust-before", "Rust before", "nothing"],
      ["swift-sqlite", "Swift", "SQLite"],
      ["swift-memory", "Swift", "nothing"],
    ]) {
      const live = entry === "rust-before" ? undefined : liveCell(entry, row);
      if (live) continue; // its own row is in the table
      const ref = refCell(entry, row);
      if (!ref) continue;
      say(
        `| | _${title}, recorded_ | ${disk} | ${fmtM(ref.instructions)} | ${fmtInt(ref.allocations)} | ` +
          `${fmtMs(ref.p50Ns)} (${fmtMs(ref.minNs)}) | ${fmtMB(ref.footprintPeakBytes)} | ` +
          `${fmtMB(ref.heapPeakBytes)} | ${fmtMB(ref.heapHeldBytes)} |`,
      );
    }
  }
}

// What keeping the rows costs the disk: counted by the client's own store, per operation.
const stored = rows.filter((r) => isRust(r.label) && r.ok && onSqlite(r));
if (stored.length) {
  say();
  say("## What the SQLite lanes wrote");
  say();
  say(
    "Counted by the client's store. An operation is one refresh, one delta, or one write with the refresh that " +
      "covers it. A commit is a transaction of the store, whatever it wrote; the wait that ends an operation is " +
      "an empty one and is counted (one for a refresh or a delta, two for a write). The first answer is the " +
      "whole result of N lines arriving once. Every lane's file was read back with no socket at the end and " +
      "holds the fixture's state, or the lane is FAILED above.",
  );
  say();
  say(
    "| Workload | Lines | Lane | Durability | Commits per operation | Entities written per operation | KB written per operation | First answer: entities written | Database KB | Log KB |",
  );
  say("| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
  for (const row of stored) {
    say(
      `| ${row.workload} | ${fmtInt(row.lines)} | ${row.label} | ${row.durability ?? ""} | ${fmtInt(row.commitsPerOp)} | ` +
        `${fmtInt(row.upsertsPerOp)} | ${row.bytesPerOp === undefined ? "" : (row.bytesPerOp / 1024).toFixed(1)} | ` +
        `${fmtInt(row.firstAnswerUpserts)} | ${fmtKB(row.dbBytes)} | ${fmtKB(row.walBytes)} |`,
    );
  }
}

// Rust on SQLite beside Swift on SQLite: both keep rows in a file and replay the same frames.
const besideSwift = stored
  .filter((r) => r.workload !== "presence-apply")
  .map((row) => {
    // Swift takes no deltas: the same line reaches it as a whole result.
    const as = row.workload === "refresh-delta" ? { ...row, workload: "refresh-apply" } : row;
    return { row, swift: liveCell("swift-sqlite", as) ?? refCell("swift-sqlite", as), live: Boolean(liveCell("swift-sqlite", as)) };
  })
  .filter((pair) => pair.swift);
if (besideSwift.length) {
  say();
  say("## Rust on SQLite beside Swift on SQLite");
  say();
  say(
    "Each cell divides Swift's figure by Rust's: above 1x, Rust does less. Both clients keep their rows in a SQLite " +
      "file and are played the same frames by a scripted server in their own process. A `refresh-delta` row sets " +
      "Rust taking a delta beside Swift taking the whole result for the same line, since Swift takes no deltas: " +
      "it is what the server's deltas and a client that applies them save together.",
  );
  say();
  say(
    "**What this is not.** Not end to end: no real server and no real network. The two stores are not set " +
      "alike either: how often each checkpoints its log, and how it syncs when it does, are each library's own. " +
      (besideSwift.every((pair) => pair.live)
        ? "Swift ran beside Rust in this run."
        : "Swift's figures are recorded ones (v1.9.91, this Mac, another hour's load): the counters carry over, the milliseconds less so."),
  );
  say();
  say(
    "| Workload | Lines | Lane | Durability | Instructions: fewer | Allocations: fewer | Time, median: faster | Peak footprint: less |",
  );
  say("| --- | ---: | --- | --- | ---: | ---: | ---: | ---: |");
  for (const { row, swift } of besideSwift) {
    say(
      `| ${row.workload} | ${fmtInt(row.lines)} | ${row.label} | ${row.durability ?? ""} | ` +
        `${ratio(swift.instructions, row.instructions)} | ${ratio(swift.allocations, row.allocations)} | ` +
        `${ratio(swift.p50Ns, row.p50Ns)} | ${ratio(swift.footprintPeakBytes, row.footprintPeakBytes)} |`,
    );
  }
}

// The ratios the work is held to: against this client before the compact store. Like for like: in memory, and
// the workloads that client had.
const rust = rows.filter((r) => isRust(r.label) && r.ok && r.workload !== "presence-apply");
const inMemory = rust.filter((r) => !onSqlite(r) && r.workload !== "refresh-delta");
if (inMemory.length) {
  say();
  say("## Rust now against Rust before");
  say();
  say(
    "Each cell divides the figure before the compact store (3e1721ad9) by today's: above 1x is better now. " +
      "Both keep nothing on disk, so this is like for like.",
  );
  say();
  say(
    "| Workload | Lines | Lane | Allocations: fewer | Instructions: fewer | Time, median: faster | Heap peak: less | Heap held: less | Peak footprint: less |",
  );
  say("| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
  for (const row of inMemory) {
    const before = refCell("rust-before", row);
    say(
      `| ${row.workload} | ${fmtInt(row.lines)} | ${row.label} | ${ratio(before?.allocations, row.allocations)} | ` +
        `${ratio(before?.instructions, row.instructions)} | ${ratio(before?.p50Ns, row.p50Ns)} | ` +
        `${ratio(before?.heapPeakBytes, row.heapPeakBytes)} | ` +
        `${ratio(before?.heapHeldBytes, row.heapHeldBytes)} | ` +
        `${ratio(before?.footprintPeakBytes, row.footprintPeakBytes)} |`,
    );
  }
  say();
  say(
    "**Not a comparison with Swift.** These lanes keep nothing on disk. The Swift rows above are yardsticks " +
      "recorded on this Mac. The lanes that keep rows in SQLite are set beside Swift on SQLite above; the " +
      "comparison that counts is end to end (a real server over a real socket), and this run does not measure it.",
  );
}

// Where the heap goes: what a bare socket holds for the same frames, and what is the client's own.
const heaped = rust.filter((r) => r.heapPeakBytes !== undefined && r.heapFloorBytes !== undefined);
if (heaped.length) {
  say();
  say("## Where the heap goes");
  say();
  say(
    "The socket floor is the most heap the process held while a socket that only receives took the same frames: " +
      "the player's copy of the frame, the socket library's buffers and the message. No client using this socket " +
      "library goes under it while a frame arrives whole. Held is what stays when the last operation is done.",
  );
  say();
  say(
    "| Workload | Lines | Lane | Heap peak MB | Socket floor MB | Peak above the floor MB | Held MB | Of that, the store MB | Store bytes per line | Frame MB |",
  );
  say("| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
  for (const row of heaped) {
    say(
      `| ${row.workload} | ${fmtInt(row.lines)} | ${row.label} | ${fmtMB(row.heapPeakBytes)} | ` +
        `${fmtMB(row.heapFloorBytes)} | ${fmtMB(Math.max(0, row.heapPeakBytes - row.heapFloorBytes))} | ` +
        `${fmtMB(row.heapHeldBytes)} | ${fmtMB(row.storeBytes)} | ` +
        `${row.storeBytes ? fmtInt(row.storeBytes / row.lines) : ""} | ${fmtMB(row.frameBytes)} |`,
    );
  }
}

// ---- budgets ------------------------------------------------------------------------------------------------
let overBudget = 0;
if (budgetsPath) {
  if (!fs.existsSync(budgetsPath)) {
    say();
    say(`Budgets: ${budgetsPath} does not exist; nothing was checked.`);
  } else {
    const budgets = JSON.parse(fs.readFileSync(budgetsPath, "utf8"));
    const lines = [];
    for (const row of rows.filter((r) => isRust(r.label))) {
      const budget = budgets.lanes?.[row.label]?.[`${row.lines}.${row.workload}`];
      if (!budget) continue;
      for (const [field, limitName, shown] of [
        ["allocations", "maxAllocations", fmtInt],
        ["instructions", "maxInstructions", (n) => `${fmtM(n)} M`],
        ["heapPeakBytes", "maxHeapPeakBytes", (n) => `${fmtMB(n)} MB`],
      ]) {
        const limit = budget[limitName];
        if (limit === undefined) continue;
        const value = row[field];
        if (!row.ok || value === undefined) {
          overBudget += 1;
          lines.push(`- **no figure** ${row.label}, ${row.workload} at ${fmtInt(row.lines)} lines: ${field} was not measured`);
        } else if (value > limit) {
          overBudget += 1;
          lines.push(
            `- **over** ${row.label}, ${row.workload} at ${fmtInt(row.lines)} lines: ${field} ${shown(value)}, budget ${shown(limit)}`,
          );
        }
      }
    }
    say();
    say(
      overBudget
        ? `## Budgets: ${overBudget} over\n\n${lines.join("\n")}`
        : `Budgets (${path.basename(budgetsPath)}): every checked counter is within its budget.`,
    );
  }
}

const failed = rows.filter((r) => !r.ok);
const text = out.join("\n") + "\n";
fs.writeFileSync(path.join(runDir, "table.md"), text);
fs.writeFileSync(path.join(runDir, "summary.json"), JSON.stringify({ schema: "perf-summary/1", rows }, null, 2) + "\n");
process.stdout.write(text);

if (saveReference) {
  // `--save-reference name` stores the entrant labelled `rust` under <name>; any other label under its own.
  for (const label of new Set(rows.map((r) => r.label))) {
    const name = label === "rust" ? saveReference : label;
    const entry = {
      recorded: new Date().toISOString(),
      commit: rows.find((r) => r.label === label && r.commit)?.commit,
      load1m: median(rows.filter((r) => r.label === label).map((r) => r.load1m)),
      rounds: rows.find((r) => r.label === label)?.rounds,
      cells: {},
    };
    for (const row of rows.filter((r) => r.label === label && r.ok)) {
      entry.cells[`${row.lines}.${row.workload}`] = {
        instructions: row.instructions,
        allocations: row.allocations,
        allocatedBytes: row.allocatedBytes,
        p50Ns: row.p50Ns,
        minNs: row.minNs,
        footprintPeakBytes: row.footprintPeakBytes,
        heapPeakBytes: row.heapPeakBytes,
        heapHeldBytes: row.heapHeldBytes,
        heapFloorBytes: row.heapFloorBytes,
        storeBytes: row.storeBytes,
        stateSha256: row.stateSha256,
      };
    }
    reference.entries[name] = { ...(reference.entries[name] ?? {}), ...entry };
  }
  fs.writeFileSync(referencePath, JSON.stringify(reference, null, 2) + "\n");
  console.error(`reference: saved to ${referencePath}`);
}

process.exit(failed.length || overBudget ? 1 : 0);
