import Foundation
import InstantRustEngine
import Testing

@Suite struct PatchReaderTests {
  @Test func aWholePatchIsTheRowsTheQueryShowsInItsOrder() throws {
    let patch = try readPatch(try fixture("whole-v1.iqp"))
    #expect(patch.kind == .whole)
    #expect(patch.epoch == 7)
    #expect(patch.baseVersion == 0)
    #expect(patch.version == 1)
    #expect(patch.failure == nil)
    #expect(patch.rowsBuilt == 3)
    #expect(patch.collections.count == 1)
    let collection = try #require(patch.collections.first)
    #expect(collection.key == "lines")
    #expect(collection.rowCount == 3)
    guard case let .whole(rows) = collection.change else {
      Issue.record("not every row")
      return
    }
    #expect(rows.map(\.id) == [lineID(1), lineID(2), lineID(3)])
    #expect(rows.map(\.text) == ["one", "two", "three"])
    // A whole number is an integer, not a number with a fraction.
    #expect(rows.map { $0.fields["seq"] } == [.integer(1), .integer(2), .integer(3)])
    #expect(rows[0].fields["id"] == .string(lineID(1)))
  }

  @Test func aDeltaCarriesOnlyTheRowsThatChanged() throws {
    let patch = try readPatch(try fixture("delta-v1-v2.iqp"))
    #expect(patch.kind == .delta)
    #expect(patch.baseVersion == 1)
    #expect(patch.version == 2)
    #expect(patch.rowsBuilt == 2, "two rows cross, not three")
    let collection = try #require(patch.collections.first)
    #expect(collection.rowCount == 3)
    guard case let .delta(removed, inserted, updated) = collection.change else {
      Issue.record("not a delta")
      return
    }
    #expect(removed == [0])
    #expect(inserted.map(\.position) == [2])
    #expect(inserted.map(\.row.id) == [lineID(4)])
    #expect(updated.map(\.position) == [0])
    #expect(updated.map(\.row.text) == ["TWO"])
  }

  @Test func aValueOfTheWrongKindCrossesAsTheValueItIs() throws {
    let rows = try wholeRows("whole-v3.iqp")
    let odd = try #require(rows.last)
    #expect(odd.id == lineID(101))
    #expect(odd.text == "文字 🙂")
    // The server holds a text where the schema says a number goes. Nothing is coerced.
    #expect(odd.fields["seq"] == .string("not-a-number-101"))
  }

  @Test func aFailureStandsBesideTheRowsThereAre() throws {
    // Over rows: they are as they were.
    let over = try readPatch(try fixture("failed-v4-v5.iqp"))
    #expect((over.epoch, over.baseVersion, over.version) == (7, 4, 5))
    #expect(over.failure == QueryFailure(.passing, message: "the database is restarting"))
    let collection = try #require(over.collections.first)
    #expect(collection.rowCount == 5)
    guard case .unchanged = collection.change else {
      Issue.record("the rows changed")
      return
    }

    // Before there were any: there is nothing to show beside it.
    let first = try readPatch(try fixture("failed-v1.iqp"))
    #expect((first.kind, first.epoch, first.version) == (.whole, 8, 1))
    #expect(
      first.failure
        == QueryFailure(
          .permissionDenied, message: "Permission denied: not perms-pass?", status: 400,
          serverType: "permission-denied", hint: #"{"expected":"perms-pass?"}"#, traceID: "a-trace"))
    #expect(first.collections.isEmpty)
  }

  @Test(
    arguments: [
      "whole-v1.iqp", "delta-v1-v2.iqp", "delta-v2-v3.iqp", "whole-v3.iqp", "failed-v4-v5.iqp", "failed-v1.iqp",
      "page-v1.iqp", "page-v2-v3.iqp", "page-v3-v4.iqp",
    ]
  )
  func everyCutOfAPatchIsRefused(_ name: String) throws {
    let whole = try fixture(name)
    #expect(throws: Never.self) { try readPatch(whole) }
    for cut in 0..<whole.count {
      #expect(throws: EngineFormatError.self, "\(name) cut to \(cut) of \(whole.count) bytes was read") {
        try readPatch(whole.prefix(cut))
      }
    }
  }

  @Test func bytesThatAreNotAPatchAreRefused() throws {
    #expect(throws: EngineFormatError.self) { try readPatch(try fixture("write.itx")) }
    // A names table said to lie past the buffer's end.
    var wild = try fixture("whole-v1.iqp")
    wild.replaceSubrange(32..<36, with: [0xFF, 0xFF, 0xFF, 0xFF])
    #expect(throws: EngineFormatError.self) { try readPatch(wild) }
    // A failure that means nothing this reader knows.
    var unknown = try fixture("failed-v1.iqp")
    unknown[36] = 9
    #expect(throws: EngineFormatError.self) { try readPatch(unknown) }
    // A row count the buffer could never hold reserves nothing and is refused.
    var greedy = try fixture("whole-v1.iqp")
    let key = 36 + 2 + "lines".utf8.count + 1
    greedy.replaceSubrange(key..<(key + 4), with: [0xFF, 0xFF, 0xFF, 0x7F])
    #expect(throws: EngineFormatError.self) { try readPatch(greedy) }
  }
}
