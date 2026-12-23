import Foundation
import InstantRustEngine
import Testing

@Suite struct QueryMirrorTests {
  /// Where the mirror's rows lie in memory.
  private func address(_ mirror: QueryMirror<Line>) -> UnsafeRawPointer? {
    mirror.rows.withUnsafeBufferPointer { UnsafeRawPointer($0.baseAddress) }
  }

  @Test func patchesBringTheRowsToEachVersionTheStoreShowed() throws {
    var mirror = QueryMirror<Line>()
    #expect(try mirror.apply(try fixture("whole-v1.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows == (try wholeRows("whole-v1.iqp")))
    #expect((mirror.epoch, mirror.version) == (7, 1))

    // The first row goes, the second is edited, a fourth is appended.
    #expect(try mirror.apply(try fixture("delta-v1-v2.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows == (try wholeRows("whole-v2.iqp")))
    #expect(mirror.version == 2)

    // Two rows appended at the end.
    #expect(try mirror.apply(try fixture("delta-v2-v3.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows == (try wholeRows("whole-v3.iqp")))

    // One row edited where it lies.
    #expect(try mirror.apply(try fixture("delta-v3-v4.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows == (try wholeRows("whole-v4.iqp")))
    #expect(mirror.version == 4)

    let counters = mirror.counters
    #expect(counters.patches == 4)
    #expect(counters.wholePatches == 1)
    #expect(counters.deltaPatches == 3)
    // 3 rows the first time, then 2, 2 and 1: eight rows built where restating every row would build 3+3+5+5.
    #expect(counters.rowsBuilt == 8)
    // Removed 1, edited 1, added 1; added 2; edited 1.
    #expect(counters.rowsSpliced == 6)
    #expect(counters.misfits == 0)
    #expect(counters.forcedCopies == 0, "nothing held the rows between patches")
    #expect(counters.bytesDecoded > 0)
  }

  @Test func aDeltaMadeFromOtherRowsIsAMisfitAndChangesNothing() throws {
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(try fixture("whole-v1.iqp"), with: LineBuilder())
    let before = mirror.rows

    // A delta from version 2, and the mirror is at version 1.
    #expect(try mirror.apply(try fixture("delta-v2-v3.iqp"), with: LineBuilder()) == .misfit)
    #expect(mirror.rows == before)
    #expect(mirror.version == 1)
    #expect(mirror.counters.misfits == 1)

    // An empty mirror was never given the rows a delta starts from.
    var empty = QueryMirror<Line>()
    #expect(try empty.apply(try fixture("delta-v1-v2.iqp"), with: LineBuilder()) == .misfit)
    #expect(empty.rows.isEmpty)

    // The answer to a misfit is every row, and that always applies.
    #expect(try mirror.apply(try fixture("whole-v3.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows == (try wholeRows("whole-v3.iqp")))
  }

  @Test func aFailedQueryKeepsItsRowsAndSaysWhyUntilItIsAnsweredAgain() throws {
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(try fixture("whole-v4.iqp"), with: LineBuilder())
    #expect(mirror.failure == nil)
    let before = mirror.rows

    #expect(try mirror.apply(try fixture("failed-v4-v5.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.failure == QueryFailure(.passing, message: "the database is restarting"))
    #expect(mirror.rows == before)
    #expect(mirror.version == 5)

    _ = try mirror.apply(try fixture("whole-v1.iqp"), with: LineBuilder())
    #expect(mirror.failure == nil)
    #expect(mirror.count == 3)
  }

  /// Whoever reads the next page goes on from where these rows end, as the server said it of them.
  @Test func thePageMovesWithTheRowsItIsOf() throws {
    var mirror = QueryMirror<Line>()
    #expect(try mirror.apply(try fixture("page-v1.iqp"), with: LineBuilder()) == .applied)
    let first = try #require(mirror.pageInfo)
    #expect(first == pageInfo(1...3, hasNextPage: true))

    // A row is edited, and the page ends where it did.
    #expect(try mirror.apply(try fixture("page-v1-v2.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows.map(\.text) == ["one", "TWO", "three"])
    #expect(mirror.pageInfo == first)

    // No row changes, and nothing follows the page any more.
    #expect(try mirror.apply(try fixture("page-v2-v3.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.pageInfo == pageInfo(1...3, hasNextPage: false))

    // A patch that does not fit brings neither.
    #expect(try mirror.apply(try fixture("page-v1-v2.iqp"), with: LineBuilder()) == .misfit)
    #expect(mirror.pageInfo == pageInfo(1...3, hasNextPage: false))

    // Its first row goes and another comes behind the rest.
    #expect(try mirror.apply(try fixture("page-v3-v4.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.rows.map(\.id) == [lineID(2), lineID(3), lineID(4)])
    #expect(mirror.pageInfo == pageInfo(2...4, hasNextPage: true))

    // Another query's rows, of no page, and none at all.
    #expect(try mirror.apply(try fixture("whole-v1.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.pageInfo == nil)
    _ = try mirror.apply(try fixture("page-v1.iqp"), with: LineBuilder())
    #expect(try mirror.apply(try fixture("failed-v1.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.pageInfo == nil)
  }

  @Test func aQueryThatNeverHadRowsSaysWhyItHasNone() throws {
    var mirror = QueryMirror<Line>()
    #expect(try mirror.apply(try fixture("failed-v1.iqp"), with: LineBuilder()) == .applied)
    #expect(mirror.failure?.meaning == .permissionDenied)
    #expect(mirror.rows.isEmpty)
    #expect((mirror.epoch, mirror.version) == (8, 1))

    // Said of other rows than the mirror holds, it is a misfit like any other.
    #expect(try mirror.apply(try fixture("failed-v4-v5.iqp"), with: LineBuilder()) == .misfit)
    #expect(mirror.failure?.meaning == .permissionDenied)
  }

  @Test func handingTheRowsOutCopiesNoRow() throws {
    var mirror = QueryMirror<Line>()
    _ = try mirror.apply(try fixture("whole-v3.iqp"), with: LineBuilder())
    let (first, second) = (mirror.rows, mirror.rows)
    let firstAddress = first.withUnsafeBufferPointer { UnsafeRawPointer($0.baseAddress) }
    let secondAddress = second.withUnsafeBufferPointer { UnsafeRawPointer($0.baseAddress) }
    #expect(firstAddress != nil)
    #expect(firstAddress == secondAddress, "two emissions share one block of rows")
  }

  /// The count of forced copies is held against what the rows' memory does: an edit in place leaves the rows where
  /// they lie when nothing else holds them, and moves them when something does.
  @Test func aRowEditedInPlaceCopiesTheRowsOnlyWhenAnEmissionStillHoldsThem() throws {
    // Nothing holds the rows: the edit is one row written.
    var alone = QueryMirror<Line>()
    _ = try alone.apply(try fixture("whole-v3.iqp"), with: LineBuilder())
    let before = address(alone)
    #expect(try alone.apply(try fixture("delta-v3-v4.iqp"), with: LineBuilder()) == .applied)
    #expect(address(alone) == before, "the rows stayed where they were")
    #expect(alone.counters.forcedCopies == 0)
    #expect(alone.counters.rowsCopiedByForce == 0)

    // A view model kept the last emission: every row is copied before the edit, and the mirror says so.
    var shared = QueryMirror<Line>()
    _ = try shared.apply(try fixture("whole-v3.iqp"), with: LineBuilder())
    let emission = shared.rows
    let sharedBefore = address(shared)
    #expect(try shared.apply(try fixture("delta-v3-v4.iqp"), with: LineBuilder()) == .applied)
    #expect(address(shared) != sharedBefore, "the rows moved: they were copied")
    #expect(shared.counters.forcedCopies == 1)
    #expect(shared.counters.rowsCopiedByForce == 5)
    // What was handed out is untouched: it is a value.
    #expect(emission == (try wholeRows("whole-v3.iqp")))
    #expect(shared.rows == (try wholeRows("whole-v4.iqp")))

    // Once the emission is let go, the next edit is in place again.
    var released = QueryMirror<Line>()
    _ = try released.apply(try fixture("whole-v3.iqp"), with: LineBuilder())
    do {
      let held = released.rows
      #expect(held.count == 5)
    }
    let releasedBefore = address(released)
    #expect(try released.apply(try fixture("delta-v3-v4.iqp"), with: LineBuilder()) == .applied)
    #expect(address(released) == releasedBefore)
    #expect(released.counters.forcedCopies == 0)
  }

  @Test func aLongListThatGrowsAndShrinksInTheMiddleMatchesARebuild() throws {
    // The rebuild path: more than eight rows leave and arrive at once. Built by hand here, since it needs only
    // positions: the patch's layout is the reader's test.
    var bytes = Data()
    func header(kind: UInt8, base: UInt64, version: UInt64) {
      bytes = Data([0x49, 0x51, 0x50, 0x33, kind, 1, 1, 0])
      for word in [UInt64(9), base, version] { withUnsafeBytes(of: word.littleEndian) { bytes.append(contentsOf: $0) } }
      bytes.append(contentsOf: [0, 0, 0, 0])
    }
    func u16(_ n: Int) { withUnsafeBytes(of: UInt16(n).littleEndian) { bytes.append(contentsOf: $0) } }
    func u32(_ n: Int) { withUnsafeBytes(of: UInt32(n).littleEndian) { bytes.append(contentsOf: $0) } }
    func text16(_ text: String) {
      u16(text.utf8.count)
      bytes.append(contentsOf: Array(text.utf8))
    }
    func row(_ id: String) {
      text16(id)
      u16(0)
      u16(0)
    }
    func finish() {
      let names = UInt32(bytes.count)
      withUnsafeBytes(of: names.littleEndian) { bytes.replaceSubrange(32..<36, with: $0) }
      u16(0)
    }

    let old = (0..<40).map { "old-\($0)" }
    header(kind: 1, base: 0, version: 1)
    text16("lines")
    bytes.append(1)
    u32(old.count)
    bytes.append(1)
    old.forEach(row)
    finish()
    var mirror = QueryMirror<Line>()
    #expect(try mirror.apply(bytes, with: LineBuilder()) == .applied)

    // Every fourth row goes; a new row arrives at every third place of what is left.
    let removed = stride(from: 0, to: 40, by: 4).map { $0 }
    var expected = old.enumerated().filter { !removed.contains($0.offset) }.map(\.element)
    var inserted: [(Int, String)] = []
    for position in stride(from: 0, to: 39, by: 3) {
      expected.insert("new-\(position)", at: position)
      inserted.append((position, "new-\(position)"))
    }
    header(kind: 2, base: 1, version: 2)
    text16("lines")
    bytes.append(2)
    u32(expected.count)
    bytes.append(0)
    u32(removed.count)
    u32(inserted.count)
    u32(0)
    removed.forEach(u32)
    for (position, id) in inserted {
      u32(position)
      row(id)
    }
    finish()
    #expect(try mirror.apply(bytes, with: LineBuilder()) == .applied)
    #expect(mirror.rows.map(\.id) == expected)
  }
}
