import Foundation

/// Builds a host's row from what a patch says of it. The reader calls `begin`, then `set` once a field and `attach`
/// once a nested query, then `finish`: the host's row is built straight from the buffer, with nothing kept between.
public protocol PatchRowBuilder {
  associatedtype Row
  associatedtype Draft

  /// A row with `id`, about to be given `fieldCount` fields.
  func begin(id: String, fieldCount: Int) -> Draft
  /// One field. `name` is the same string for every row of a patch that has the field.
  func set(_ draft: inout Draft, field name: String, to value: EngineValue)
  /// The rows a nested query found under this row. `singular`: the link holds one entity at the most.
  func attach(_ draft: inout Draft, label: String, singular: Bool, rows: [Row])
  func finish(_ draft: consuming Draft) -> Row
}

/// Why the server has not answered a query. The rows the query had stand beside it until the server does.
public struct QueryFailure: Sendable, Hashable {
  public enum Meaning: UInt8, Sendable {
    /// A permission rule refused the query.
    case permissionDenied = 1
    /// The query is not one the app's schema can answer.
    case invalid = 2
    /// The server refused it for another reason.
    case refused = 3
    /// The server could not answer it now. The client asks again by itself.
    case passing = 4
  }

  public var meaning: Meaning
  /// The server's words.
  public var message: String
  public var status: Int64?
  /// Its `type`: `permission-denied`, `validation-failed`…
  public var serverType: String?
  /// What it says of the cause, as JSON.
  public var hint: String?
  /// What the server's own records name its answer by.
  public var traceID: String?

  public init(
    _ meaning: Meaning, message: String, status: Int64? = nil, serverType: String? = nil, hint: String? = nil,
    traceID: String? = nil
  ) {
    self.meaning = meaning
    self.message = message
    self.status = status
    self.serverType = serverType
    self.hint = hint
    self.traceID = traceID
  }
}

/// How a query's rows changed since the version the host named (`IQP4`, rust/crates/instant-ffi/src/wire.rs).
public struct QueryPatch<Row> {
  public enum Kind: UInt8, Sendable {
    /// Every row.
    case whole = 1
    /// Only what changed.
    case delta = 2
  }

  public enum Change {
    case unchanged
    case whole([Row])
    /// `removed` are positions in the rows the host holds, rising. `inserted` and `updated` are positions in the rows
    /// as they are after the patch, rising.
    case delta(removed: [Int], inserted: [(position: Int, row: Row)], updated: [(position: Int, row: Row)])
  }

  /// What the patch says of where a key's rows start and end.
  public enum Page: Sendable, Hashable {
    /// It is as it was at the base version.
    case unchanged
    /// What the server said of it. Nil for a query that is neither ordered nor paged, and until it was answered.
    case info(FfiPageInfo?)
  }

  public struct Collection {
    /// The query's top-level key.
    public var key: String
    /// How many rows the key holds at `version`.
    public var rowCount: Int
    public var page: Page
    public var change: Change
  }

  public var kind: Kind
  /// The server sent these rows in this session; false for rows read back from the store on disk.
  public var isFromServer: Bool
  /// No server ever answered the query, in this session or an earlier one: the rows are this device's unanswered
  /// writes over nothing. A host that reads the device's own copy of every entity has more to show.
  public var isDeviceOnly: Bool
  public var epoch: UInt64
  /// The version the delta starts from. 0 for every row.
  public var baseVersion: UInt64
  public var version: UInt64
  /// Why the server has not answered the query since these rows. Nil once it has.
  public var failure: QueryFailure?
  public var collections: [Collection]
  /// How many rows were built from the buffer, nested rows included.
  public var rowsBuilt: Int
}

public enum PatchReader {
  static let magic: UInt32 = 0x3450_5149  // "IQP4", little-endian

  /// Reads one patch from the bytes `pull_patch` wrote.
  public static func read<Builder: PatchRowBuilder>(
    _ bytes: UnsafeRawBufferPointer,
    with builder: Builder
  ) throws -> QueryPatch<Builder.Row> {
    var reader = ByteReader(bytes)
    guard try reader.u32() == magic else {
      throw EngineFormatError("not a patch: it does not start with IQP4")
    }
    let rawKind = try reader.u8()
    guard let kind = QueryPatch<Builder.Row>.Kind(rawValue: rawKind) else {
      throw EngineFormatError("unknown patch kind \(rawKind)")
    }
    let flags = try reader.u8()
    let collectionCount = Int(try reader.u16())
    let epoch = try reader.u64()
    let baseVersion = try reader.u64()
    let version = try reader.u64()
    let namesOffset = Int(try reader.u32())
    var patch = QueryPatch<Builder.Row>(
      kind: kind, isFromServer: flags & 1 == 1, isDeviceOnly: flags & 2 == 2, epoch: epoch,
      baseVersion: baseVersion, version: version,
      failure: nil, collections: [], rowsBuilt: 0
    )
    if flags & 4 == 4 { patch.failure = try reader.failure() }

    // The names table sits after the rows; each row names its fields by index.
    let bodyOffset = reader.offset
    try reader.seek(namesOffset)
    let nameCount = Int(try reader.u16())
    var names: [String] = []
    names.reserveCapacity(nameCount)
    for _ in 0..<nameCount { names.append(try reader.text16()) }
    try reader.seek(bodyOffset)

    var rows = RowReader(reader: reader, names: names, builder: builder)
    patch.collections.reserveCapacity(collectionCount)
    for _ in 0..<collectionCount {
      let key = try rows.reader.text16()
      let rawChange = try rows.reader.u8()
      let rowCount = Int(try rows.reader.u32())
      let page = try rows.page()
      let change: QueryPatch<Builder.Row>.Change
      switch rawChange {
      case 0:
        change = .unchanged
      case 1:
        change = .whole(try rows.rows(rowCount))
      case 2:
        let removedCount = Int(try rows.reader.u32())
        let insertedCount = Int(try rows.reader.u32())
        let updatedCount = Int(try rows.reader.u32())
        var removed: [Int] = []
        removed.reserveCapacity(min(removedCount, bytes.count))
        for _ in 0..<removedCount { removed.append(Int(try rows.reader.u32())) }
        let inserted = try rows.placed(insertedCount)
        let updated = try rows.placed(updatedCount)
        change = .delta(removed: removed, inserted: inserted, updated: updated)
      default:
        throw EngineFormatError("unknown change kind \(rawChange) for \(key)")
      }
      patch.collections.append(.init(key: key, rowCount: rowCount, page: page, change: change))
    }
    patch.rowsBuilt = rows.built
    return patch
  }
}

extension ByteReader {
  fileprivate mutating func failure() throws -> QueryFailure {
    let rawMeaning = try u8()
    guard let meaning = QueryFailure.Meaning(rawValue: rawMeaning) else {
      throw EngineFormatError("unknown failure \(rawMeaning)")
    }
    var failure = QueryFailure(meaning, message: try text16())
    switch try value() {
    case .null: break
    case let .integer(status): failure.status = status
    case let other: throw EngineFormatError("a status is a whole number, not \(other)")
    }
    failure.serverType = try textOrNull()
    failure.hint = try textOrNull()
    failure.traceID = try textOrNull()
    return failure
  }

  private mutating func textOrNull() throws -> String? {
    switch try value() {
    case .null: nil
    case let .string(text): text
    case let other: throw EngineFormatError("a text was due, not \(other)")
    }
  }
}

private struct RowReader<Builder: PatchRowBuilder> {
  var reader: ByteReader
  let names: [String]
  let builder: Builder
  var built = 0

  @inline(__always)
  func name(_ index: UInt16) throws -> String {
    guard Int(index) < names.count else {
      throw EngineFormatError("a row names field \(index), and the patch has \(names.count) names")
    }
    return names[Int(index)]
  }

  /// Where the rows of a key start and end.
  mutating func page() throws -> QueryPatch<Builder.Row>.Page {
    let bits = try reader.u8()
    guard bits & 1 != 0 else { return .unchanged }
    guard bits & 2 != 0 else { return .info(nil) }
    let start = bits & 16 == 0 ? nil : try reader.text(Int(try reader.u32()))
    let end = bits & 32 == 0 ? nil : try reader.text(Int(try reader.u32()))
    return .info(
      FfiPageInfo(startCursor: start, endCursor: end, hasNextPage: bits & 4 != 0, hasPreviousPage: bits & 8 != 0))
  }

  mutating func rows(_ count: Int) throws -> [Builder.Row] {
    var rows: [Builder.Row] = []
    // A row is 6 bytes at the least, so a count the buffer cannot hold reserves nothing absurd.
    rows.reserveCapacity(min(count, reader.bytes.count / 6))
    for _ in 0..<count { rows.append(try row(depth: 0)) }
    return rows
  }

  mutating func placed(_ count: Int) throws -> [(position: Int, row: Builder.Row)] {
    var placed: [(position: Int, row: Builder.Row)] = []
    placed.reserveCapacity(min(count, reader.bytes.count / 10))
    for _ in 0..<count {
      let position = Int(try reader.u32())
      placed.append((position, try row(depth: 0)))
    }
    return placed
  }

  mutating func row(depth: Int) throws -> Builder.Row {
    guard depth <= 32 else { throw EngineFormatError("rows nest deeper than 32 levels") }
    let id = try reader.text16()
    let fieldCount = Int(try reader.u16())
    var draft = builder.begin(id: id, fieldCount: fieldCount)
    for _ in 0..<fieldCount {
      let field = try name(try reader.u16())
      builder.set(&draft, field: field, to: try reader.value())
    }
    let childCount = Int(try reader.u16())
    for _ in 0..<childCount {
      let label = try name(try reader.u16())
      let singular = try reader.u8() != 0
      let count = Int(try reader.u32())
      var nested: [Builder.Row] = []
      nested.reserveCapacity(min(count, reader.bytes.count / 6))
      for _ in 0..<count { nested.append(try row(depth: depth + 1)) }
      builder.attach(&draft, label: label, singular: singular, rows: nested)
    }
    built += 1
    return builder.finish(draft)
  }
}
