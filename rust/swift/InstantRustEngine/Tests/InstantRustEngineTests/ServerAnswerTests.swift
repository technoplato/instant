import Foundation
import InstantRustEngine
import Testing

/// A question asked by a store that reaches no server: whoever waits for its answer is let go when it gives up, and
/// when the store closes.
@Suite struct ServerAnswerTests {
  private static let question = #"{"todos":{"$":{"limit":2}}}"#

  /// The two ways to wait for an answer: to a question asked for this reader alone, and to a subscription's.
  enum Way: CaseIterable {
    case once, subscribed

    func ask(_ store: FfiStore) async throws {
      switch self {
      case .once: _ = try await store.answerOnce(ServerAnswerTests.question)
      case .subscribed: try await store.answered(store.subscribe(queryJson: ServerAnswerTests.question))
      }
    }
  }

  /// A store of its own, closed when `body` is done.
  private func withStore(_ body: (FfiStore) async throws -> Void) async throws {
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
    defer { engine.close() }
    try await body(engine.store)
  }

  @Test(.timeLimit(.minutes(1)), arguments: Way.allCases)
  func aQuestionThatIsCancelledIsGivenUp(_ way: Way) async throws {
    try await withStore { store in
      let waits = Task { try await way.ask(store) }
      try await Task.sleep(for: .milliseconds(20))
      waits.cancel()
      await #expect(throws: CancellationError.self) { try await waits.value }

      // One that is cancelled before it asks.
      let late = Task {
        withUnsafeCurrentTask { $0?.cancel() }
        try await way.ask(store)
      }
      await #expect(throws: CancellationError.self) { try await late.value }
    }
  }

  @Test(.timeLimit(.minutes(1)), arguments: Way.allCases)
  func aQuestionThatStillWaitsWhenTheStoreClosesIsToldSo(_ way: Way) async throws {
    try await withStore { store in
      let waits = Task { try await way.ask(store) }
      try await Task.sleep(for: .milliseconds(20))
      store.close()
      await #expect(throws: FfiError.self) { try await waits.value }
      await #expect(throws: FfiError.self) { try await way.ask(store) }
    }
  }

  @Test(.timeLimit(.minutes(1))) func whatIsNoQuestionIsRefusedAtOnce() async throws {
    try await withStore { store in
      await #expect(throws: FfiError.self) { try await store.answerOnce("not json") }
      await #expect(throws: FfiError.self) { try await store.answered(7) }
    }
  }
}
