import Foundation
import InstantRustEngine
import Testing

/// Patches written by hand for rows that are an id and nothing else: these tests hold the mirror against positions,
/// and the patch's layout is the reader's test.
enum IDPatch {
  /// The name and the number of the format, as a patch of the client's own begins.
  private static let format = try! fixture("whole-v1.iqp").prefix(4)

  private static func header(kind: UInt8, base: UInt64, version: UInt64) -> Data {
    var bytes = format + [kind, 1, 1, 0]
    for word in [UInt64(9), base, version] { withUnsafeBytes(of: word.littleEndian) { bytes.append(contentsOf: $0) } }
    bytes.append(contentsOf: [0, 0, 0, 0])
    return bytes
  }

  private static func u16(_ n: Int, _ bytes: inout Data) {
    withUnsafeBytes(of: UInt16(n).littleEndian) { bytes.append(contentsOf: $0) }
  }

  private static func u32(_ n: Int, _ bytes: inout Data) {
    withUnsafeBytes(of: UInt32(n).littleEndian) { bytes.append(contentsOf: $0) }
  }

  private static func text16(_ text: String, _ bytes: inout Data) {
    u16(text.utf8.count, &bytes)
    bytes.append(contentsOf: Array(text.utf8))
  }

  private static func row(_ id: String, _ bytes: inout Data) {
    text16(id, &bytes)
    u16(0, &bytes)
    u16(0, &bytes)
  }

  private static func finish(_ bytes: inout Data) {
    let names = UInt32(bytes.count)
    withUnsafeBytes(of: names.littleEndian) { bytes.replaceSubrange(32..<36, with: $0) }
    u16(0, &bytes)
  }

  /// Every row, at `version`.
  static func whole(_ ids: [String], version: UInt64) -> Data {
    var bytes = header(kind: 1, base: 0, version: version)
    text16("lines", &bytes)
    bytes.append(1)
    u32(ids.count, &bytes)
    bytes.append(1)  // Every row is restated, and the server says nothing of where they start and end.
    for id in ids { row(id, &bytes) }
    finish(&bytes)
    return bytes
  }

  /// What changed from `base` to `version`. `removed` are places in the rows before; `inserted` and `updated` are
  /// places in the rows after.
  static func delta(
    base: UInt64, version: UInt64, rowCount: Int,
    removed: [Int] = [], inserted: [(Int, String)] = [], updated: [(Int, String)] = []
  ) -> Data {
    var bytes = header(kind: 2, base: base, version: version)
    text16("lines", &bytes)
    bytes.append(2)
    u32(rowCount, &bytes)
    bytes.append(0)  // They start and end where they did.
    u32(removed.count, &bytes)
    u32(inserted.count, &bytes)
    u32(updated.count, &bytes)
    for position in removed { u32(position, &bytes) }
    for (position, id) in inserted + updated {
      u32(position, &bytes)
      row(id, &bytes)
    }
    finish(&bytes)
    return bytes
  }
}

/// A list of ids and the patch that takes a mirror from one version of it to the next.
struct IDList {
  var ids: [String]
  var version: UInt64 = 1

  var whole: Data { IDPatch.whole(ids, version: version) }

  /// Changes the list and returns the patch that says so.
  mutating func change(
    removing removed: [Int] = [], inserting inserted: [(Int, String)] = [], updating updated: [(Int, String)] = []
  ) -> Data {
    for position in removed.reversed() { ids.remove(at: position) }
    for (position, id) in inserted { ids.insert(id, at: position) }
    for (position, id) in updated { ids[position] = id }
    version += 1
    return IDPatch.delta(
      base: version - 1, version: version, rowCount: ids.count,
      removed: removed, inserted: inserted, updated: updated
    )
  }

  mutating func append(_ id: String) -> Data { change(inserting: [(ids.count, id)]) }
}

/// The same numbers every run.
struct SplitMix: RandomNumberGenerator {
  var state: UInt64

  mutating func next() -> UInt64 {
    state &+= 0x9E37_79B9_7F4A_7C15
    var z = state
    z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
    z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
    return z ^ (z >> 31)
  }
}

/// What a reader that keeps the rows it was handed costs the mirror, and that what it keeps is never changed under
/// it.
@Suite struct QueryMirrorHeldRowsTests {
  /// A view model keeps the newest rows and lets the ones before go: the shape of every list on screen. The rows
  /// are copied when the mirror learns they are kept and once more to start a second block; after that each change
  /// is written into the block the reader let go.
  @Test func aReaderThatKeepsTheNewestRowsCostsTwoCopiesHoweverManyChangesFollow() throws {
    var list = IDList(ids: (0..<200).map { "row-\($0)" })
    var mirror = QueryMirror<Line>()
    #expect(try mirror.apply(list.whole, with: LineBuilder()) == .applied)
    var held = mirror.rows

    for step in 0..<100 {
      // Seven rows appended for every three edited, as a list that is being written to changes.
      let patch =
        step % 10 < 7
        ? list.append("new-\(step)")
        : list.change(updating: [((step * 37) % list.ids.count, "edited-\(step)")])
      #expect(try mirror.apply(patch, with: LineBuilder()) == .applied)
      held = mirror.rows
      #expect(held.map(\.id) == list.ids, "after change \(step)")
    }

    let counters = mirror.counters
    #expect(counters.deltaPatches == 100)
    #expect(counters.forcedCopies <= 2, "\(counters.forcedCopies) of 100 changes copied every row")
    #expect(counters.rowsCopiedByForce <= 2 * list.ids.count)
  }

  @Test func everyEmissionAReaderKeptIsStillTheRowsItWasHanded() throws {
    var list = IDList(ids: (0..<40).map { "row-\($0)" })
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(list.whole, with: LineBuilder())
    var kept: [(rows: [Line], ids: [String])] = [(mirror.rows, list.ids)]

    for step in 0..<60 {
      let patch: Data
      switch step % 4 {
      case 0: patch = list.append("new-\(step)")
      case 1: patch = list.change(updating: [(step % list.ids.count, "edited-\(step)")])
      case 2: patch = list.change(removing: [step % list.ids.count])
      default: patch = list.change(inserting: [(step % list.ids.count, "placed-\(step)")])
      }
      #expect(try mirror.apply(patch, with: LineBuilder()) == .applied)
      kept.append((mirror.rows, list.ids))
    }

    for (at, emission) in kept.enumerated() {
      #expect(emission.rows.map(\.id) == emission.ids, "the rows handed out after change \(at)")
    }
  }

  /// Changes of every shape, in an order drawn from a fixed seed, read by one reader that keeps the newest rows and
  /// one that falls behind: the mirror's rows are the list after each, and nothing kept is changed.
  @Test(arguments: [UInt64(1), 2, 3, 4, 5, 6, 7, 8])
  func rowsMatchTheListThroughChangesOfEveryShape(seed: UInt64) throws {
    var random = SplitMix(state: seed)
    var list = IDList(ids: (0..<60).map { "row-\($0)" })
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(list.whole, with: LineBuilder())
    var newest = (rows: mirror.rows, ids: list.ids)
    var behind = newest
    var fresh = 0
    func name() -> String {
      fresh += 1
      return "made-\(fresh)"
    }
    /// `count` places in `0..<bound`, rising.
    func places(_ count: Int, below bound: Int) -> [Int] {
      var chosen = Set<Int>()
      while chosen.count < min(count, bound) { chosen.insert(Int.random(in: 0..<bound, using: &random)) }
      return chosen.sorted()
    }

    for step in 0..<300 {
      let count = list.ids.count
      let patch: Data
      switch Int.random(in: 0..<12, using: &random) {
      case 0...3:
        let added = Int.random(in: 1...3, using: &random)
        patch = list.change(inserting: (0..<added).map { (count + $0, name()) })
      case 4...5:
        patch = list.change(updating: places(2, below: count).map { ($0, name()) })
      case 6:
        patch = list.change(removing: places(2, below: count))
      case 7:
        patch = list.change(inserting: places(2, below: count + 2).map { ($0, name()) })
      case 8:
        // A row leaves, another arrives and a third is edited, in one change.
        let removed = places(1, below: count)
        patch = list.change(
          removing: removed,
          inserting: places(1, below: count).map { ($0, name()) },
          updating: places(1, below: count).map { ($0, name()) }
        )
      case 9:
        // More than eight rows leave and arrive in the middle: the rows are built again.
        let removed = places(6, below: count)
        patch = list.change(
          removing: removed, inserting: places(6, below: count - removed.count + 6).map { ($0, name()) }
        )
      case 10:
        // Nothing changed but the version.
        list.version += 1
        patch = IDPatch.delta(base: list.version - 1, version: list.version, rowCount: count)
      default:
        // Every row again, as after a misfit or a query that answered anew.
        list.ids = (0..<Int.random(in: 20...70, using: &random)).map { _ in name() }
        list.version += 1
        patch = list.whole
      }
      #expect(try mirror.apply(patch, with: LineBuilder()) == .applied, "seed \(seed), change \(step)")
      #expect(mirror.rows.map(\.id) == list.ids, "seed \(seed), change \(step)")
      #expect(mirror.version == list.version)
      #expect(newest.rows.map(\.id) == newest.ids, "seed \(seed): the rows kept before change \(step)")
      #expect(behind.rows.map(\.id) == behind.ids, "seed \(seed): the older rows kept before change \(step)")
      if step % 5 == 4 { behind = newest }
      newest = (mirror.rows, list.ids)
    }
    #expect(mirror.counters.misfits == 0)
  }

  @Test func rowsNobodyKeepsStayInOneBlockAndAreNeverCopied() throws {
    var list = IDList(ids: (0..<100).map { "row-\($0)" })
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(list.whole, with: LineBuilder())
    func address() -> UnsafeRawPointer? { mirror.rows.withUnsafeBufferPointer { UnsafeRawPointer($0.baseAddress) } }

    var moves = 0
    var last = address()
    for step in 0..<50 {
      let patch =
        step % 2 == 0
        ? list.append("new-\(step)") : list.change(updating: [(step, "edited-\(step)")])
      #expect(try mirror.apply(patch, with: LineBuilder()) == .applied)
      #expect(mirror.rows.map(\.id) == list.ids)
      let now = address()
      if now != last { moves += 1 }
      last = now
    }
    #expect(mirror.counters.forcedCopies == 0)
    #expect(mirror.counters.rowsCopiedByForce == 0)
    // The block moves only when it is outgrown: a list that grows by 25 rows from 100 outgrows it once or twice.
    #expect(moves <= 2, "the rows moved \(moves) times in 50 changes")
  }

  /// A reader that is slow lets go of rows later than it is handed new ones. That costs copies, and never more of
  /// them than changes: what it costs today.
  @Test func aReaderThatFallsBehindCostsNoMoreCopiesThanChanges() throws {
    var list = IDList(ids: (0..<80).map { "row-\($0)" })
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(list.whole, with: LineBuilder())
    var held: [[Line]] = [mirror.rows]
    var expected: [[String]] = [list.ids]

    for step in 0..<60 {
      #expect(try mirror.apply(list.append("new-\(step)"), with: LineBuilder()) == .applied)
      held.append(mirror.rows)
      expected.append(list.ids)
      // It keeps the last three it was handed.
      if held.count > 3 {
        held.removeFirst()
        expected.removeFirst()
      }
      for (rows, ids) in zip(held, expected) { #expect(rows.map(\.id) == ids) }
    }
    #expect(mirror.counters.forcedCopies <= 60)
  }
}
