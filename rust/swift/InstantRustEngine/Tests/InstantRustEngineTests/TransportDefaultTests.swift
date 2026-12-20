import Foundation
import InstantRustEngine
import Testing

/// Which socket a host gets when it names none, and what a store says its own socket has carried.
///
///     platform                              the socket a host gets by default
///     iOS, iPadOS, macOS, tvOS, visionOS    the client's own, which asks the server to compress each message
///     watchOS                               the host's (URLSessionWebSocketTask): a Watch app may not open its own
///
/// No socket is opened here: the address is one nothing listens on, and `connect` is never called. That messages
/// do cross compressed is tested where the peer is (crates/instant-ffi/tests/round_trip.rs).
@Suite struct TransportDefaultTests {
  private let nowhere = URL(string: "ws://127.0.0.1:9/runtime/session")!
  private let quiet = RustEngine.Events(
    queryChanged: { _ in }, connectionChanged: {}, outboxChanged: { _ in }, mutationChanged: { _, _ in })

  private func temporaryStore() throws -> URL {
    let folder = FileManager.default.temporaryDirectory
      .appendingPathComponent("instant-rust-engine-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: folder, withIntermediateDirectories: true)
    return folder.appendingPathComponent("store.sqlite")
  }

  @Test func aHostThatNamesNoTransportGetsThePlatformsOwnWithCompressedMessages() throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    let options = RustEngine.Options(
      appID: "00000000-0000-4000-8000-000000000001", websocketURI: nowhere, sqlitePath: file.path)

    #expect(options.transport == RustEngine.Transport.platformDefault)
    #if os(watchOS)
      #expect(RustEngine.Transport.platformDefault == .hostURLSession)
    #else
      #expect(RustEngine.Transport.platformDefault == .rustSocket)
    #endif
    #expect(options.socketCompression, "the client's own socket asks for compressed messages unless told not to")

    // A store opens with what a host that named nothing was given.
    let engine = try RustEngine(options: options, events: quiet)
    #expect(engine.store.connectionHealth().state == .idle)
    engine.close()
  }

  @Test func theHostsSocketAndPlainMessagesStaySelectable() throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    var options = RustEngine.Options(
      appID: "00000000-0000-4000-8000-000000000001", websocketURI: nowhere, sqlitePath: file.path,
      transport: .hostURLSession)
    #expect(options.transport == .hostURLSession)
    options.socketCompression = false
    #expect(!options.socketCompression)

    let engine = try RustEngine(options: options, events: quiet)
    #expect(engine.options.transport == .hostURLSession)
    engine.close()
  }

  @Test func aStoreThatHasOpenedNoSocketHasCarriedNothing() throws {
    let file = try temporaryStore()
    defer { try? FileManager.default.removeItem(at: file.deletingLastPathComponent()) }
    let engine = try RustEngine(
      options: .init(appID: "00000000-0000-4000-8000-000000000001", websocketURI: nowhere, sqlitePath: file.path),
      events: quiet)
    #expect(
      engine.socketTotals
        == FfiSocketTotals(compressed: false, wireBytesIn: 0, wireBytesOut: 0, textBytesIn: 0, textBytesOut: 0))
    engine.close()
  }
}
