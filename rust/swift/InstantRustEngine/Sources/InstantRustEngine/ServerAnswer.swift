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

/// A question asked once throws it when the server gives no answer.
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
    let reader = AnswerReader(of: self)
    let answer = try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { reader.ask(query, for: $0) }
    } onCancel: {
      reader.giveUp()
    }
    switch answer {
    case let .rows(rows, pageInfo): return try ServerAnswer(rows: DeviceRows(decoding: rows), pageInfo: pageInfo)
    case let .failed(why, message): throw QueryFailure(QueryFailure.Meaning(why), message: message)
    case .closed: throw FfiError.Unavailable(message: "the store was closed")
    }
  }
}

extension QueryFailure.Meaning {
  fileprivate init(_ why: FfiFailure) {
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
private final class AnswerReader: FfiAnswerReader, @unchecked Sendable {
  // SAFETY: `store` is immutable, and all else is read and changed under `lock`.
  private let store: FfiStore
  private let lock = NSLock()
  private var caller: CheckedContinuation<FfiAnswer, any Error>?
  private var question: UInt64?
  private var isOver = false

  init(of store: FfiStore) {
    self.store = store
  }

  func ask(_ query: String, for caller: CheckedContinuation<FfiAnswer, any Error>) {
    let isGivenUp = lock.withLock {
      if !isOver { self.caller = caller }
      return isOver
    }
    guard !isGivenUp else { return caller.resume(throwing: CancellationError()) }
    do {
      let question = try store.answerOnce(queryJson: query, reader: self)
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
