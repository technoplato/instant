import Foundation
import InstantRustEngine
import Synchronization
import Testing

/// A launch with no server that takes a trusted peer's rows, through the binding: the store is opened, the peer's
/// frame is laid over the result the store holds, and rows are read through it, before the frame is kept.
///
/// ```text
///   timed, from nothing open:
///     RustEngine(options:) ─▶ peerLayOver ─▶ peerCount, peerGet ×2, peerNewest(50) ─▶ readable
///                                                                                     └▶ peerKeep ─▶ kept
/// ```
///
/// The store, the frame and what a read must return are made by the client's own benchmark, so this times the
/// launch that one times, from the same bytes:
///
///   cargo run --release -p instant-client --example trusted_peer_startup_bench -- --emit <folder>
///   INSTANT_PEER_BENCH_DIR=<folder> swift test --filter TrustedPeerLaunchTests
///
/// Without `INSTANT_PEER_BENCH_DIR` there is nothing to time and the test is passed over. `INSTANT_PEER_BENCH_RUNS`
/// sets how many launches are timed for each start (41), and `INSTANT_PEER_BENCH_OUT` names a file for the numbers
/// as JSON.
@Suite(.serialized) struct TrustedPeerLaunchTests {
  static let folder = ProcessInfo.processInfo.environment["INSTANT_PEER_BENCH_DIR"]
    .map { URL(fileURLWithPath: $0, isDirectory: true) }

  private struct Expected: Decodable {
    var query: String
    var app: String
    var ws: String
    var base: UInt64
    var delta: UInt32
    var base_version: Int64
    var frame_bytes: UInt64
    var rows: UInt64
    var held: String
    var held_data: String
    var brought: String
    var brought_data: String
    var newest: [String]
  }

  /// One launch: where the time went, and what the process spent.
  private struct Launch {
    /// Nanoseconds: open, lay the frame over, read through it, keep it.
    var stages: [UInt64]
    var spent: Spent
    var readable: UInt64 { stages[0] + stages[1] + stages[2] }
    var kept: UInt64 { stages.reduce(0, +) }
  }

  private static func bytes(_ hex: String) -> Data {
    var out = Data(capacity: hex.count / 2)
    var rest = Substring(hex)
    while rest.count >= 2 {
      out.append(UInt8(rest.prefix(2), radix: 16)!)
      rest = rest.dropFirst(2)
    }
    return out
  }

  /// Waits until the disk holds everything the launch before this one wrote.
  ///
  /// A launch here ends with a commit and a close, and the next one's first reads are of a copy the system has
  /// never read, so they go to the disk. The system's SQLite only starts its last flush, and those reads then wait
  /// behind it: measured on a Mac, a launch took about twice as long without this. A launch is not preceded by
  /// another launch's close.
  private static func settle(in folder: URL) throws {
    let handle = open(folder.appendingPathComponent("instant-peer-launch-settle").path, O_WRONLY | O_CREAT, 0o600)
    try #require(handle >= 0)
    defer { close(handle) }
    try #require(write(handle, "0", 1) == 1)
    // Waits for the drive itself.
    try #require(fcntl(handle, F_FULLFSYNC) == 0)
  }

  @available(macOS 15, iOS 18, tvOS 18, watchOS 11, visionOS 2, *)
  @Test(.enabled(if: folder != nil), arguments: ["log-absent", "log-present"])
  func aPeersFrameIsReadableAtLaunch(_ start: String) throws {
    let folder = try #require(Self.folder)
    let expected = try JSONDecoder().decode(
      Expected.self, from: Data(contentsOf: folder.appendingPathComponent("expect.json")))
    let frame = try Data(contentsOf: folder.appendingPathComponent("frame.ipd"))
    let seeded = folder.appendingPathComponent(start, isDirectory: true)
    let (held, brought) = (Self.bytes(expected.held), Self.bytes(expected.brought))
    let runs = ProcessInfo.processInfo.environment["INSTANT_PEER_BENCH_RUNS"].flatMap { Int($0) } ?? 41
    let files = FileManager.default
    Meter.start()

    var launches: [Launch] = []
    for run in 0..<runs {
      try Self.settle(in: files.temporaryDirectory)
      // Each launch starts from its own copy of the same bytes, the log beside the store when there is one.
      let work = files.temporaryDirectory
        .appendingPathComponent("instant-peer-launch-\(UUID().uuidString)", isDirectory: true)
      try files.createDirectory(at: work, withIntermediateDirectories: true)
      defer { try? files.removeItem(at: work) }
      let file = work.appendingPathComponent("store.sqlite")
      try files.copyItem(at: seeded.appendingPathComponent("store.sqlite"), to: file)
      let log = seeded.appendingPathComponent("store.sqlite-wal")
      if files.fileExists(atPath: log.path) {
        try files.copyItem(at: log, to: work.appendingPathComponent("store.sqlite-wal"))
      }
      let options = RustEngine.Options(
        appID: expected.app, websocketURI: try #require(URL(string: expected.ws)), sqlitePath: file.path,
        transport: .rustSocket)
      let events = RustEngine.Events(
        queryChanged: { _ in }, connectionChanged: {}, outboxChanged: { _ in }, mutationChanged: { _, _ in })

      let before = Meter.read()
      var marks = [clock_gettime_nsec_np(CLOCK_UPTIME_RAW)]
      let engine = try RustEngine(options: options, events: events)
      let store = engine.store
      marks.append(clock_gettime_nsec_np(CLOCK_UPTIME_RAW))
      let applied = try store.peerLayOver(queryJson: expected.query, frame: frame)
      marks.append(clock_gettime_nsec_np(CLOCK_UPTIME_RAW))
      let rows = try store.peerCount(queryJson: expected.query)
      let heldData = try store.peerGet(queryJson: expected.query, entity: held)
      let broughtData = try store.peerGet(queryJson: expected.query, entity: brought)
      let newest = try store.peerNewest(queryJson: expected.query, limit: 50)
      marks.append(clock_gettime_nsec_np(CLOCK_UPTIME_RAW))
      let kept = try store.peerKeep(queryJson: expected.query)
      marks.append(clock_gettime_nsec_np(CLOCK_UPTIME_RAW))
      let spent = Meter.read().since(before)
      engine.close()

      launches.append(Launch(stages: zip(marks.dropFirst(), marks).map { $0 - $1 }, spent: spent))
      guard run == 0 else { continue }
      // What was read is what the benchmark says a read through the frame returns.
      #expect(applied.rows == expected.delta)
      #expect(applied.version == expected.base_version + 1)
      #expect(applied.frameBytes == expected.frame_bytes)
      #expect(rows == expected.rows)
      #expect(heldData == Self.bytes(expected.held_data), "a row the result held")
      #expect(broughtData == Self.bytes(expected.brought_data), "a row the frame brought")
      #expect(newest.map(\.entity) == expected.newest.map(Self.bytes), "the newest rows")
      #expect(kept == 1)
    }

    func median(_ values: [UInt64]) -> UInt64 { values.sorted()[values.count / 2] }
    func ms(_ nanoseconds: UInt64) -> String { String(format: "%.3f", Double(nanoseconds) / 1_000_000) }
    let stages = (0..<4).map { stage in median(launches.map { $0.stages[stage] }) }
    let report: [String: Any] = [
      "start": start,
      "runs": runs,
      "base": expected.base,
      "delta": expected.delta,
      "frame_bytes": expected.frame_bytes,
      "readable_ms": [
        "first": Double(launches[0].readable) / 1e6,
        "median": Double(median(launches.map(\.readable))) / 1e6,
        "least": Double(launches.map(\.readable).min()!) / 1e6,
      ],
      "kept_ms": [
        "first": Double(launches[0].kept) / 1e6,
        "median": Double(median(launches.map(\.kept))) / 1e6,
        "least": Double(launches.map(\.kept).min()!) / 1e6,
      ],
      "stage_median_ms": [
        "open": Double(stages[0]) / 1e6, "lay_over": Double(stages[1]) / 1e6, "read": Double(stages[2]) / 1e6,
        "keep": Double(stages[3]) / 1e6,
      ],
      "cpu_ms": Double(median(launches.map(\.spent.cpuNanoseconds))) / 1e6,
      "instructions": median(launches.map(\.spent.instructions)),
      "allocations": median(launches.map(\.spent.allocations)),
      "allocated_bytes": median(launches.map(\.spent.allocatedBytes)),
      "written_bytes": median(launches.map(\.spent.writtenBytes)),
    ]
    print(
      "MEASURED peer launch through Swift, \(start), \(runs) runs: readable first \(ms(launches[0].readable)) ms,"
        + " median \(ms(median(launches.map(\.readable)))), least \(ms(launches.map(\.readable).min()!));"
        + " kept median \(ms(median(launches.map(\.kept))));"
        + " open/lay/read/keep \(stages.map(ms).joined(separator: " / ")) ms;"
        + " cpu \(ms(median(launches.map(\.spent.cpuNanoseconds)))) ms,"
        + " \(median(launches.map(\.spent.instructions))) instructions,"
        + " \(median(launches.map(\.spent.allocations))) allocations of"
        + " \(median(launches.map(\.spent.allocatedBytes))) bytes,"
        + " \(median(launches.map(\.spent.writtenBytes))) bytes written")
    if let out = ProcessInfo.processInfo.environment["INSTANT_PEER_BENCH_OUT"] {
      let url = URL(fileURLWithPath: out + "." + start + ".json")
      try JSONSerialization.data(withJSONObject: report, options: [.prettyPrinted, .sortedKeys]).write(to: url)
    }
  }
}

/// What a process spent between two readings of its counters.
struct Spent {
  var cpuNanoseconds: UInt64 = 0
  var instructions: UInt64 = 0
  var allocations: UInt64 = 0
  var allocatedBytes: UInt64 = 0
  var writtenBytes: UInt64 = 0

  func since(_ earlier: Spent) -> Spent {
    Spent(
      cpuNanoseconds: cpuNanoseconds - earlier.cpuNanoseconds,
      instructions: instructions - earlier.instructions,
      allocations: allocations - earlier.allocations,
      allocatedBytes: allocatedBytes - earlier.allocatedBytes,
      writtenBytes: writtenBytes - earlier.writtenBytes
    )
  }
}

/// What this process has spent, from the system's own counters: the same ones the client's benchmark reads.
@available(macOS 15, iOS 18, tvOS 18, watchOS 11, visionOS 2, *)
enum Meter {
  private static let allocations = Atomic<UInt64>(0)
  private static let allocated = Atomic<UInt64>(0)

  private typealias Logger = @convention(c) (UInt32, UInt, UInt, UInt, UInt, UInt32) -> Void

  /// Has the system's allocator tell this of every allocation in the process, Rust's and Swift's alike: its
  /// `malloc_logger` is a place for one function, read on each call. Called inside `malloc`: two adds, nothing that
  /// could allocate.
  static func start() {
    guard let slot = dlsym(UnsafeMutableRawPointer(bitPattern: -2), "malloc_logger") else { return }
    let count: Logger = { kind, a1, a2, a3, _, _ in
      guard kind & 2 != 0 else { return }
      // With a zone the first argument is the zone. A plain allocation gives its size next; one that also frees
      // (a `realloc`) gives the old address next and the size after.
      let size: UInt =
        switch (kind & 8 != 0, kind & 4 != 0) {
        case (true, true): a3
        case (true, false), (false, true): a2
        case (false, false): a1
        }
      Meter.allocations.add(1, ordering: .relaxed)
      Meter.allocated.add(UInt64(size), ordering: .relaxed)
    }
    slot.assumingMemoryBound(to: Logger?.self).pointee = count
  }

  static func read() -> Spent {
    var usage = rusage_info_v4()
    let failed = withUnsafeMutablePointer(to: &usage) { usage in
      usage.withMemoryRebound(to: rusage_info_t?.self, capacity: 1) { proc_pid_rusage(getpid(), RUSAGE_INFO_V4, $0) }
    }
    var timebase = mach_timebase_info_data_t()
    mach_timebase_info(&timebase)
    guard failed == 0 else { return Spent() }
    let ticks = usage.ri_user_time + usage.ri_system_time
    return Spent(
      cpuNanoseconds: ticks * UInt64(timebase.numer) / UInt64(max(timebase.denom, 1)),
      instructions: usage.ri_instructions,
      allocations: allocations.load(ordering: .relaxed),
      allocatedBytes: allocated.load(ordering: .relaxed),
      writtenBytes: usage.ri_logical_writes
    )
  }
}
