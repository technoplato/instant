import Foundation
import InstantRustEngine
import Testing

/// A text frame held for the client where it lies. `URLSessionWebSocketTask` hands a frame over as a string; when
/// the string's UTF-8 lies in one block that stays put, the client reads it there and nothing is copied.
@Suite struct HeldTextTests {
  /// A string as the system's WebSocket makes one: an `NSString` over bytes of its own.
  private func systemString(_ utf8: [UInt8]) -> String {
    NSString(data: Data(utf8), encoding: String.Encoding.utf8.rawValue)! as String
  }

  private func bytes(of held: HeldText) -> [UInt8] {
    let start = UnsafePointer<UInt8>(bitPattern: UInt(held.address))!
    return Array(UnsafeBufferPointer(start: start, count: Int(held.length)))
  }

  private func frame(rows: Int) -> [UInt8] {
    Array(("[" + (0..<rows).map { #"{"id":\#($0),"text":"line \#($0)"}"# }.joined(separator: ",") + "]").utf8)
  }

  @Test func aTextFromTheSystemIsHeldWhereItLies() throws {
    let utf8 = frame(rows: 4_000)
    var text = systemString(utf8)
    let held = try #require(HeldText(text))
    #expect(held.length == UInt64(utf8.count))
    #expect(bytes(of: held) == utf8)
    // The very block the string reads its own UTF-8 from: nothing was copied to hold it.
    let own = text.withUTF8 { UInt64(UInt(bitPattern: $0.baseAddress)) }
    #expect(held.address == own)
  }

  @Test func theBytesStayWhileTheTextIsHeldAndTheStringIsGone() throws {
    let utf8 = frame(rows: 4_000)
    var held: HeldText?
    do {
      let text = systemString(utf8)
      held = HeldText(text)
    }
    #expect(try bytes(of: #require(held)) == utf8)
  }

  @Test func aTextThatIsNotAllASCIIIsNotHeld() {
    // One character of two bytes: the system keeps such a string as 16-bit units, and its UTF-8 lies nowhere.
    let utf8 = Array(("[\"caf\u{e9}\"," + String(repeating: "\"line\",", count: 4_000) + "0]").utf8)
    #expect(HeldText(systemString(utf8)) == nil)
  }

  @Test func aTextShorterThanAskedForIsNotHeld() {
    let utf8 = frame(rows: 100)
    #expect(HeldText(systemString(utf8), atLeast: utf8.count + 1) == nil)
    #expect(HeldText(systemString(utf8), atLeast: utf8.count) != nil)
    #expect(HeldText("") == nil)
  }

  /// The whole way round: the store is handed a held frame for a connection it does not have, refuses it, and lets
  /// go of it before the call returns.
  @Test func aHeldFrameTheStoreRefusesIsLetGoAtOnce() throws {
    let folder = FileManager.default.temporaryDirectory
      .appendingPathComponent("instant-rust-engine-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: folder, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(at: folder) }
    let engine = try RustEngine(
      options: .init(
        appID: "00000000-0000-4000-8000-000000000001",
        websocketURI: URL(string: "ws://127.0.0.1:9/runtime/session")!,
        sqlitePath: folder.appendingPathComponent("store.sqlite").path,
        transport: .hostURLSession
      ),
      events: .init(queryChanged: { _ in }, connectionChanged: {}, outboxChanged: { _ in }, mutationChanged: { _, _ in })
    )
    weak var letGo: HeldText?
    do {
      let held = try #require(HeldText(systemString(frame(rows: 4_000))))
      letGo = held
      let taken = engine.store.hostFeedHeld(
        connection: 9_999, address: held.address, length: held.length, holder: held)
      #expect(!taken, "no such connection")
    }
    #expect(letGo == nil, "the store still holds a frame it refused")
    engine.close()
  }
}
