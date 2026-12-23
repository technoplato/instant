import Foundation
import InstantRustEngine
import Testing

/// The Rust client itself, linked into this test binary from the framework: a store opens on a file, answers, and
/// lets the file go. No socket is opened: the address is one nothing listens on, and `connect` is never called.
@Suite struct LinkedStoreTests {
  private final class Heard: @unchecked Sendable {
    // SAFETY: `lock` guards `queries`.
    private let lock = NSLock()
    private var queries: [UInt64] = []
    func note(_ subscription: UInt64) { lock.withLock { queries.append(subscription) } }
    var all: [UInt64] { lock.withLock { queries } }
  }

  private func temporaryStore() throws -> URL {
    let folder = FileManager.default.temporaryDirectory
      .appendingPathComponent("instant-rust-engine-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: folder, withIntermediateDirectories: true)
    return folder.appendingPathComponent("store.sqlite")
  }

  private func engine(at file: URL, transport: RustEngine.Transport, heard: Heard) throws -> RustEngine {
    try RustEngine(
      options: .init(
        appID: "00000000-0000-4000-8000-000000000001",
        websocketURI: URL(string: "ws://127.0.0.1:9/runtime/session")!,
        sqlitePath: file.path,
        transport: transport
      ),
      events: .init(
        queryChanged: { heard.note($0) },
        connectionChanged: {},
        outboxChanged: { _ in },
        mutationChanged: { _, _ in }
      )
    )
  }

  @Test(arguments: [RustEngine.Transport.rustSocket, .hostURLSession])
  func aStoreOpensAnswersAndCloses(_ transport: RustEngine.Transport) throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    let heard = Heard()
    let engine = try engine(at: file, transport: transport, heard: heard)
    let store = engine.store

    #expect(FileManager.default.fileExists(atPath: file.path))
    #expect(store.pendingCount() == 0)
    #expect(try store.failedCount() == 0)
    #expect(try store.quarantinedCount() == 0)
    #expect(try store.swiftMigration() == nil, "a store made here has been through no migration")
    #expect(try store.failedPage(order: .oldestFirst, from: nil, limit: 10).isEmpty)
    #expect(try store.failedPage(order: .newestFirst, from: nil, limit: 10).isEmpty)
    #expect(!store.connectionHealth().isOpen)
    // Disconnecting a store that never connected is no error, and nothing is open after.
    try store.disconnect()
    #expect(store.connectionHealth().state == .idle)
    // No result is stored for the query yet, so there is nothing for a peer's frame to lie over.
    #expect(throws: FfiError.self) { try store.peerVersion(queryJson: #"{"lines":{}}"#) }

    let subscription = try store.subscribe(queryJson: #"{"lines":{}}"#)
    #expect(subscription != 0)
    // Nothing has ever answered this query and nothing is on disk: there is no patch, or one with no rows.
    var buffer = Data(count: 4_096)
    let written = store.pullPatch(subscription: subscription, sinceEpoch: 0, sinceVersion: 0, out: &buffer)
    #expect(written >= 0)
    if written > 0 {
      var mirror = QueryMirror<Line>()
      #expect(try mirror.apply(buffer.prefix(Int(written)), with: LineBuilder()) == .applied)
      #expect(mirror.rows.isEmpty)
    }

    // A write before the app's schema has ever been read is refused, not lost: the store cannot name the
    // attributes yet.
    var write = WriteBuffer()
    write.update(namespace: "lines", id: lineID(1), fields: [("text", .string("hello"))])
    #expect(throws: FfiError.self) {
      try store.transact(mutationId: UUID().uuidString.lowercased(), writes: write.finish())
    }
    #expect(store.pendingCount() == 0)

    // Bytes that are not a write are refused at the door.
    #expect(throws: FfiError.self) {
      try store.transact(mutationId: UUID().uuidString.lowercased(), writes: Data([1, 2, 3]))
    }

    let telemetry = store.telemetry()
    #expect(telemetry.callsIn >= 8, "every call across the boundary is counted")
    #expect(telemetry.bytesIn > 0)

    store.unsubscribe(subscription: subscription)
    engine.close()
    // A closed store refuses, it does not crash.
    #expect(throws: FfiError.self) { try store.subscribe(queryJson: #"{"lines":{}}"#) }
  }

  /// A store asked to answers a query no server has answered from the writes it holds, read by the attributes the
  /// host declared: what a screen that reads its own writes needs before any session.
  @Test(.timeLimit(.minutes(1))) func aStoreAskedToShowsWhatItWroteBeforeAnySession() async throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    let declared = """
      [{"id":"lines/id","forward-identity":["lines/id#forward","lines","id"],"value-type":"blob","cardinality":"one",\
      "unique?":true,"index?":true},
      {"id":"lines/text","forward-identity":["lines/text#forward","lines","text"],"value-type":"blob",\
      "cardinality":"one"}]
      """
    let heard = Heard()
    let engine = try RustEngine(
      options: .init(
        appID: "00000000-0000-4000-8000-000000000001",
        websocketURI: URL(string: "ws://127.0.0.1:9/runtime/session")!,
        sqlitePath: file.path,
        transport: .hostURLSession,
        localAnswers: true,
        declaredAttributes: declared
      ),
      events: .init(
        queryChanged: { heard.note($0) }, connectionChanged: {}, outboxChanged: { _ in }, mutationChanged: { _, _ in }
      )
    )
    let store = engine.store
    let subscription = try store.subscribe(queryJson: #"{"lines":{}}"#)
    var buffer = Data(count: 4_096)
    var mirror = QueryMirror<Line>()
    func pull() throws {
      let written = store.pullPatch(
        subscription: subscription, sinceEpoch: mirror.epoch, sinceVersion: mirror.version, out: &buffer)
      guard written > 0 else { return }
      #expect(try mirror.apply(buffer.prefix(Int(written)), with: LineBuilder()) == .applied)
    }
    // The question is open once its first answer is in, with no row. From then on a write's rows are ready to pull when
    // the write returns.
    while heard.all.isEmpty { try await Task.sleep(for: .milliseconds(1)) }
    func triple(_ attribute: String, _ value: String) -> String {
      #"{"insert":{"_0":{"attributeID":"\#(attribute)","entityID":"\#(lineID(1))","txID":"t","#
        + #""txTime":{"milliseconds":1},"value":{"string":{"_0":"\#(value)"}}}}}"#
    }
    try store.transactStored(
      mutationId: UUID().uuidString.lowercased(),
      operationsJson: "[\(triple("lines/id", lineID(1))),\(triple("lines/text", "said before any session"))]"
    )
    try pull()
    #expect(mirror.rows.map(\.id) == [lineID(1)])
    #expect(mirror.rows.first?.text == "said before any session")
    #expect(!mirror.isFromServer)
    #expect(store.pendingCount() == 1)
    store.unsubscribe(subscription: subscription)
    engine.close()
  }

  @Test func aSwiftStoreThatIsNotThereIsRefusedAndNothingIsMigrated() throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    #expect(throws: FfiError.self) {
      try migrateFromSwiftSqlite(
        swiftPath: file.deletingLastPathComponent().appendingPathComponent("no-such.sqlite").path,
        rustPath: file.path,
        appId: "00000000-0000-4000-8000-000000000001",
        wsUri: "ws://127.0.0.1:9/runtime/session"
      )
    }
    // The store opens after, with no receipt: a later run with the Swift file in place starts from nothing.
    let engine = try engine(at: file, transport: .hostURLSession, heard: Heard())
    #expect(try engine.store.swiftMigration() == nil)
    #expect(engine.store.pendingCount() == 0)
    engine.close()
  }

  @Test func aSecondOpenOfTheSameFileFindsTheSameStore() throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    let first = try engine(at: file, transport: .hostURLSession, heard: Heard())
    try first.store.flush()
    first.close()
    let second = try engine(at: file, transport: .hostURLSession, heard: Heard())
    #expect(second.store.pendingCount() == 0)
    second.close()
  }
}
