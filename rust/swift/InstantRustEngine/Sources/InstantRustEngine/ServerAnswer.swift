import Foundation

/// What the server answered a question that was asked once.
public struct ServerAnswer: Sendable {
  /// Every entity the answer names, with all it says of it: the question's rows, and what they link to where the
  /// question reads across. The device keeps none of them.
  public var rows: DeviceRows
  /// Where the page starts and ends. Nil for a question that is neither ordered nor paged.
  public var pageInfo: FfiPageInfo?

  public init(rows: DeviceRows, pageInfo: FfiPageInfo? = nil) {
    self.rows = rows
    self.pageInfo = pageInfo
  }
}

/// Whoever waits for an answer is thrown it when the server gives none.
extension QueryFailure: Error {}

extension FfiStore {
  /// Asks the server a question once, for this caller alone.
  ///
  /// The answer is the server's: no write that waits on this device is laid over it. And nothing of it stays: its
  /// rows do not join the device's, and no result is kept for it. It waits for as long as the answer takes, without a
  /// connection for the next one. Cancelled, it gives the question up.
  ///
  /// - Parameter query: The question in InstaQL, as JSON text.
  /// - Throws: A ``QueryFailure`` when the server gave no answer, `FfiError.Unavailable` when the store was closed.
  public func answerOnce(_ query: String) async throws -> ServerAnswer {
    try await answer { try $0.answerOnce(queryJson: query, reader: $1) }
  }

  /// Waits for the server's word on a subscription's question: what it says over the connection that is open now, or
  /// over the next one. One that has its answer over this connection is no wait. One that the server failed is asked
  /// again now.
  ///
  /// When it returns the subscription holds the answer, with the writes that wait on this device laid over it: pull it
  /// then (`pullPatch`). Cancelled, it waits no longer, and the subscription goes on.
  ///
  /// - Throws: A ``QueryFailure`` when the server gave no answer, `FfiError.Unavailable` when the store was closed.
  public func answered(_ subscription: UInt64) async throws {
    _ = try await answer { try $0.whenAnswered(subscription: subscription, reader: $1) }
  }

  /// - Parameter ask: Puts the question for the reader, and returns its number.
  private func answer(_ ask: (FfiStore, any FfiAnswerReader) throws -> UInt64) async throws -> ServerAnswer {
    let reader = AnswerReader(of: self)
    let answer = try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { reader.wait($0, ask) }
    } onCancel: {
      reader.giveUp()
    }
    switch answer {
    case let .rows(rows, pageInfo): return try ServerAnswer(rows: DeviceRows(decoding: rows), pageInfo: pageInfo)
    case let .failed(why): throw QueryFailure(why)
    case .closed: throw FfiError.Unavailable(message: "the store was closed")
    }
  }
}

extension QueryFailure {
  public init(_ why: FfiQueryFailure) {
    self.init(
      Meaning(why.means), message: why.message, status: why.status, serverType: why.serverType, hint: why.hint,
      traceID: why.traceId)
  }
}

extension QueryFailure.Meaning {
  public init(_ why: FfiFailure) {
    self =
      switch why {
      case .permissionDenied: .permissionDenied
      case .invalid: .invalid
      case .refused: .refused
      case .transient: .passing
      }
  }
}

/// Hears one answer, for one caller.
// SAFETY: `store` is immutable, and all else is read and changed under `lock`.
private final class AnswerReader: FfiAnswerReader, @unchecked Sendable {
  private let store: FfiStore
  private let lock = NSLock()
  private var caller: CheckedContinuation<FfiAnswer, any Error>?
  private var question: UInt64?
  private var isOver = false

  init(of store: FfiStore) {
    self.store = store
  }

  func wait(
    _ caller: CheckedContinuation<FfiAnswer, any Error>, _ ask: (FfiStore, any FfiAnswerReader) throws -> UInt64
  ) {
    let isGivenUp = lock.withLock {
      if !isOver { self.caller = caller }
      return isOver
    }
    guard !isGivenUp else { return caller.resume(throwing: CancellationError()) }
    do {
      let question = try ask(store, self)
      let isOver = lock.withLock {
        self.question = question
        return self.isOver
      }
      // Given up while it was being asked. One that was answered meanwhile is over in the store too.
      if isOver { store.giveUpAnswer(question: question) }
    } catch {
      end(with: .failure(error))
    }
  }

  func giveUp() {
    end(with: .failure(CancellationError()))
    if let question = lock.withLock({ question }) { store.giveUpAnswer(question: question) }
  }

  func answered(answer: FfiAnswer) { end(with: .success(answer)) }

  private func end(with answer: Result<FfiAnswer, any Error>) {
    let caller = lock.withLock {
      isOver = true
      defer { self.caller = nil }
      return self.caller
    }
    caller?.resume(with: answer)
  }
}
