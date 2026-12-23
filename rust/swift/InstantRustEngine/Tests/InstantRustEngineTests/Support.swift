import Foundation
import InstantRustEngine
import Testing

/// A row as these tests hold it: what a host's own row type would be.
struct Line: Equatable, Sendable {
  var id: String
  var fields: [String: EngineValue]
  var nested: [String: [Line]] = [:]

  var text: String? {
    if case let .string(text)? = fields["text"] { text } else { nil }
  }
}

struct LineBuilder: PatchRowBuilder {
  func begin(id: String, fieldCount: Int) -> Line {
    var fields: [String: EngineValue] = [:]
    fields.reserveCapacity(fieldCount)
    return Line(id: id, fields: fields)
  }

  func set(_ draft: inout Line, field name: String, to value: EngineValue) {
    draft.fields[name] = value
  }

  func attach(_ draft: inout Line, label: String, singular: Bool, rows: [Line]) {
    draft.nested[label] = rows
  }

  func finish(_ draft: consuming Line) -> Line { draft }
}

/// A buffer the Rust crate's tests wrote (crates/instant-ffi/src/wire.rs, `swift_fixtures`).
func fixture(_ name: String) throws -> Data {
  let folder = try #require(Bundle.module.url(forResource: "Fixtures", withExtension: nil))
  return try Data(contentsOf: folder.appendingPathComponent(name))
}

/// The id the Rust tests give row `n`.
func lineID(_ n: Int) -> String {
  "9b9f87d9-71cf-4756-9f48-5b86" + String(format: "%08x", n)
}

/// What the Rust tests have the server say of a page that holds these rows, in the order of `seq`.
func pageInfo(_ rows: ClosedRange<Int>, hasNextPage: Bool) -> FfiPageInfo {
  func place(_ n: Int) -> String { #"["\#(lineID(n))","a-seq",\#(n),1700000000000]"# }
  return FfiPageInfo(
    startCursor: place(rows.lowerBound), endCursor: place(rows.upperBound), hasNextPage: hasNextPage,
    hasPreviousPage: false)
}

extension QueryMirror {
  mutating func apply<Builder: PatchRowBuilder>(_ data: Data, with builder: Builder) throws -> Outcome
  where Builder.Row == Row {
    try data.withUnsafeBytes { try apply($0, with: builder) }
  }
}

func readPatch(_ data: Data) throws -> QueryPatch<Line> {
  try data.withUnsafeBytes { try PatchReader.read($0, with: LineBuilder()) }
}

/// Every row of a patch that restates them all.
func wholeRows(_ name: String) throws -> [Line] {
  let patch = try readPatch(try fixture(name))
  guard case let .whole(rows)? = patch.collections.first?.change else {
    throw EngineFormatError("\(name) does not restate every row")
  }
  return rows
}
