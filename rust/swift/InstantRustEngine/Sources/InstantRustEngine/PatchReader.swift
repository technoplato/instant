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

/// How a query's rows changed since the version the host named (`IQP1`, rust/crates/instant-ffi/src/wire.rs).
public struct QueryPatch<Row> {
  public enum Kind: UInt8, Sendable {
    /// Every row.
    case whole = 1
    /// Only what changed.
    case delta = 2
    /// The query failed; `failure` says why.
    case failed = 3
  }

  public enum Change {
    case unchanged
    case whole([Row])
    /// `removed` are positions in the rows the host holds, rising. `inserted` and `updated` are positions in the rows
    /// as they are after the patch, rising.
    case delta(removed: [Int], inserted: [(position: Int, row: Row)], updated: [(position: Int, row: Row)])
  }

  public struct Collection {
    /// The query's top-level key.
    public var key: String
    /// How many rows the key holds at `version`.
    public var rowCount: Int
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
  /// Why the query failed, in the server's words, for `.failed`.
  public var failure: String?
  public var collections: [Collection]
  /// How many rows were built from the buffer, nested rows included.
  public var rowsBuilt: Int
}

public enum PatchReader {
  static let magic: UInt32 = 0x3150_5149  // "IQP1", little-endian

  /// Reads one patch from the bytes `pull_patch` wrote.
  public static func read<Builder: PatchRowBuilder>(
    _ bytes: UnsafeRawBufferPointer,
    with builder: Builder
  ) throws -> QueryPatch<Builder.Row> {
    var reader = ByteReader(bytes)
    guard try reader.u32() == magic else {
      throw EngineFormatError("not a patch: it does not start with IQP1")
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
    if kind == .failed {
      patch.failure = try reader.text16()
      return patch
    }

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
      patch.collections.append(.init(key: key, rowCount: rowCount, change: change))
    }
    patch.rowsBuilt = rows.built
    return patch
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
