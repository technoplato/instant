import Foundation

/// What a mirror has done, for a host that reports on the boundary.
public struct MirrorCounters: Sendable, Hashable {
  public var patches = 0
  public var wholePatches = 0
  public var deltaPatches = 0
  /// Rows built in Swift from a patch's bytes, nested rows included.
  public var rowsBuilt = 0
  /// Rows a delta put into, replaced in, or took out of the mirror.
  public var rowsSpliced = 0
  /// Splices that copied every row first, because something still held the block of rows being written: an emission
  /// a reader kept, or, once, the mirror itself as it starts its second block.
  public var forcedCopies = 0
  /// The rows those copies copied.
  public var rowsCopiedByForce = 0
  /// Deltas that did not fit the rows held, answered by pulling every row.
  public var misfits = 0
  public var bytesDecoded = 0
  public var decodeNanoseconds: UInt64 = 0

  public init() {}

  public static func + (lhs: MirrorCounters, rhs: MirrorCounters) -> MirrorCounters {
    var sum = lhs
    sum.patches += rhs.patches
    sum.wholePatches += rhs.wholePatches
    sum.deltaPatches += rhs.deltaPatches
    sum.rowsBuilt += rhs.rowsBuilt
    sum.rowsSpliced += rhs.rowsSpliced
    sum.forcedCopies += rhs.forcedCopies
    sum.rowsCopiedByForce += rhs.rowsCopiedByForce
    sum.misfits += rhs.misfits
    sum.bytesDecoded += rhs.bytesDecoded
    sum.decodeNanoseconds += rhs.decodeNanoseconds
    return sum
  }
}

/// The rows of one single-key query as a Swift host holds them, kept in step with the Rust store by patches.
///
/// The host hands `rows` out by value. While nothing else holds that array, a patch changes it in place: an appended
/// row is one element written. While something does (a view model that kept the last emission), Swift copies every
/// row before the first change; the mirror counts those copies, so a report can say what sharing cost.
///
/// A reader that keeps the rows it was handed would cost one such copy for every change. So once a change has
/// found the rows kept, the mirror holds two blocks of them and writes each change into the one handed out before
/// the last, which a reader that keeps only the newest rows has let go by then:
///
/// ```text
///   change 1   rows in A, kept by the reader   ─▶  copied to B, written there     reader now keeps B
///   change 2   A is free: 1 and 2 written in A                                    reader now keeps A
///   change 3   B is free: 2 and 3 written in B                                    reader now keeps B
/// ```
///
/// Each change is written twice, once into each block, and no row it does not name is touched. A reader that keeps
/// older rows too still costs a copy for each change, as it would with one block, and what it keeps is never
/// written to.
public struct QueryMirror<Row> {
  public private(set) var epoch: UInt64 = 0
  public private(set) var version: UInt64 = 0
  /// Why the server has not answered the query since ``rows``, which stand meanwhile. Nil while it answers.
  public private(set) var failure: QueryFailure?
  /// The newest rows came from the server in this session, not from the store on disk.
  public private(set) var isFromServer = false
  /// No server ever answered the query: the newest rows are this device's unanswered writes over nothing.
  public private(set) var isDeviceOnly = false
  /// Where the server says ``rows`` start and end: what it said with them, never what it said of a later answer. Nil
  /// for a query that is neither ordered nor paged, and until it was answered.
  public private(set) var pageInfo: FfiPageInfo?
  public private(set) var counters = MirrorCounters()
  private var storage = ContiguousArray<Row>()
  /// The block handed out before `storage` was: the same rows, less `owed`. Empty while the mirror holds one block.
  private var spare = ContiguousArray<Row>()
  /// What `storage` holds and `spare` lacks. Nil while the mirror holds one block.
  private var owed: Splice?
  /// A change once found the rows kept by a reader. Rows nobody keeps stay in one block.
  private var readersKeepRows = false

  /// One change to the rows. `removed` are places in the rows before it; the others are places in the rows after.
  fileprivate struct Splice {
    var removed: [Int]
    var inserted: [(position: Int, row: Row)]
    var updated: [(position: Int, row: Row)]
    var rowCount: Int

    /// More than a few rows leave or arrive in the middle of `count` rows: every row after each would move once
    /// for each, so the rows are built again in a block of their own.
    func rebuilds(_ count: Int) -> Bool {
      let grows = removed.isEmpty && (inserted.first.map { $0.position == count } ?? true)
      return !grows && removed.count + inserted.count > 8
    }
  }

  public init() {}

  /// The query's rows, in its order. Shares the mirror's storage: no row is copied until one of the two changes.
  public var rows: [Row] { Array(storage) }
  public var count: Int { storage.count }

  /// What applying a patch did.
  public enum Outcome: Sendable, Hashable {
    /// The rows are at the patch's version.
    case applied
    /// The patch does not start from the rows held. They are unchanged; pull again from version 0.
    case misfit
  }

  /// Reads the patch in `bytes` and brings the rows to its version.
  public mutating func apply<Builder: PatchRowBuilder>(
    _ bytes: UnsafeRawBufferPointer,
    with builder: Builder
  ) throws -> Outcome where Builder.Row == Row {
    let started = DispatchTime.now().uptimeNanoseconds
    let patch = try PatchReader.read(bytes, with: builder)
    counters.decodeNanoseconds += DispatchTime.now().uptimeNanoseconds - started
    counters.bytesDecoded += bytes.count
    counters.rowsBuilt += patch.rowsBuilt
    counters.patches += 1

    guard let collection = patch.collections.first else {
      // A query with no top-level key shows no rows, nor does one that failed before it had any.
      storage = []
      keepOneBlock()
      return brought(to: patch)
    }
    switch collection.change {
    case .unchanged:
      guard patch.epoch == epoch, patch.baseVersion == version, storage.count == collection.rowCount else {
        return misfit()
      }
      counters.deltaPatches += 1
    case let .whole(rows):
      storage = ContiguousArray(rows)
      keepOneBlock()
      counters.wholePatches += 1
    case let .delta(removed, inserted, updated):
      guard patch.epoch == epoch, patch.baseVersion == version,
        fits(removed: removed, inserted: inserted, updated: updated, rowCount: collection.rowCount)
      else { return misfit() }
      counters.deltaPatches += 1
      guard !(removed.isEmpty && inserted.isEmpty && updated.isEmpty) else { break }
      write(Splice(removed: removed, inserted: inserted, updated: updated, rowCount: collection.rowCount))
      counters.rowsSpliced += removed.count + inserted.count + updated.count
    }
    return brought(to: patch)
  }

  /// The rows are `patch`'s now, and so is what it says of them.
  private mutating func brought(to patch: QueryPatch<Row>) -> Outcome {
    (epoch, version, failure) = (patch.epoch, patch.version, patch.failure)
    (isFromServer, isDeviceOnly) = (patch.isFromServer, patch.isDeviceOnly)
    switch patch.collections.first?.page {
    case .unchanged: break
    case let .info(info): pageInfo = info
    case nil: pageInfo = nil
    }
    return .applied
  }

  private mutating func misfit() -> Outcome {
    counters.misfits += 1
    return .misfit
  }

  private func fits(
    removed: [Int], inserted: [(position: Int, row: Row)], updated: [(position: Int, row: Row)], rowCount: Int
  ) -> Bool {
    guard removed.count <= storage.count, storage.count - removed.count + inserted.count == rowCount else {
      return false
    }
    var last = -1
    for position in removed {
      guard position > last, position < storage.count else { return false }
      last = position
    }
    last = -1
    for (position, _) in inserted {
      guard position > last, position < rowCount else { return false }
      last = position
    }
    for (position, _) in updated where position < 0 || position >= rowCount { return false }
    return true
  }

  /// Before a change made where `rows` lie: if something else still holds that block, the rows are copied now.
  /// Returns whether they were.
  private static func take(_ rows: inout ContiguousArray<Row>) -> Bool {
    guard !rows.isEmpty else { return false }
    let before = rows.withUnsafeBufferPointer { UnsafeRawPointer($0.baseAddress) }
    // Asking for the room the rows already have does nothing while one holder has them, and copies them to a block
    // of the same size while there is another. So whether the rows moved says whether they were shared, and the
    // copy is the one the change would have made anyway, with its spare room kept.
    // (`isKnownUniquelyReferenced` cannot say: on Apple platforms it answers false for an array's storage always.)
    rows.reserveCapacity(rows.capacity)
    let after = rows.withUnsafeBufferPointer { UnsafeRawPointer($0.baseAddress) }
    return before != after
  }

  private mutating func countACopy(of rows: Int) {
    counters.forcedCopies += 1
    counters.rowsCopiedByForce += rows
  }

  /// Back to one block: the rows were replaced whole, and the second block is of rows that are gone.
  private mutating func keepOneBlock() {
    spare = []
    owed = nil
  }

  /// Brings the rows to what `splice` says, in a block no reader holds when there is one.
  private mutating func write(_ splice: Splice) {
    if splice.rebuilds(storage.count) {
      // Many rows at once: the rows are built again in a block of their own, whoever holds the old one.
      storage = Self.rebuilt(storage, by: splice)
      keepOneBlock()
    } else if let owed {
      // Two blocks. `spare` was handed out before `storage` was, so a reader that keeps the newest rows has let it
      // go: it is brought up to `storage` and then changed, where it lies.
      if Self.take(&spare) { countACopy(of: spare.count) }
      Self.write(owed, in: &spare)
      Self.write(splice, in: &spare)
      swap(&storage, &spare)
      self.owed = splice
    } else if readersKeepRows {
      // The second block starts here. Both names hold the one block, so taking it copies it: the copy a reader
      // keeping these rows would force in any case. The block it was stays, as `spare`, for the change after this.
      spare = storage
      if Self.take(&storage) { countACopy(of: storage.count) }
      Self.write(splice, in: &storage)
      owed = splice
    } else {
      // One block, changed where it lies; copied first if a reader kept it, which is how the mirror learns of one.
      if Self.take(&storage) {
        countACopy(of: storage.count)
        readersKeepRows = true
      }
      Self.write(splice, in: &storage)
    }
  }

  /// Writes a change that does not rebuild into `rows`, which hold exactly the rows it was made from.
  private static func write(_ splice: Splice, in rows: inout ContiguousArray<Row>) {
    if splice.removed.isEmpty, splice.inserted.first.map({ $0.position == rows.count }) ?? true {
      // Rows added at the end, the shape of a list that grows: each is one element written. No capacity is
      // reserved: an exact reservation would move every row on every patch, where `append` doubles.
      rows.append(contentsOf: splice.inserted.lazy.map(\.row))
    } else {
      // A few rows in the middle: each is one move of the rows after it.
      for position in splice.removed.reversed() { rows.remove(at: position) }
      for (position, row) in splice.inserted { rows.insert(row, at: position) }
    }
    for (position, row) in splice.updated { rows[position] = row }
  }

  private static func rebuilt(_ rows: ContiguousArray<Row>, by splice: Splice) -> ContiguousArray<Row> {
    var next = ContiguousArray<Row>()
    next.reserveCapacity(splice.rowCount)
    var (gone, old, fresh) = (0, 0, 0)
    for position in 0..<splice.rowCount {
      if fresh < splice.inserted.count, splice.inserted[fresh].position == position {
        next.append(splice.inserted[fresh].row)
        fresh += 1
      } else {
        while gone < splice.removed.count, splice.removed[gone] == old {
          gone += 1
          old += 1
        }
        next.append(rows[old])
        old += 1
      }
    }
    for (position, row) in splice.updated { next[position] = row }
    return next
  }
}

extension QueryMirror.Splice: Sendable where Row: Sendable {}
extension QueryMirror: Sendable where Row: Sendable {}
