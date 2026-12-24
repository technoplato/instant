import Foundation

/// What happened to the lists a host keeps by small questions, up to one moment.
public struct ListNews: Sendable {
  /// What ``FfiStore/listsHeard(number:)`` is told once the host is done with all of it.
  public var number: UInt64
  public var words: [FfiListWord]

  public init(number: UInt64, words: [FfiListWord]) {
    self.number = number
    self.words = words
  }
}

extension FfiStore {
  /// All that happens to the lists that are followed from here on (`follow`), in order, until the store is closed.
  ///
  /// The client takes in nothing newer of what the server says until ``FfiStore/listsHeard(number:)`` names the last of
  /// it. So whatever a host does about a list, it does before anything newer is there.
  ///
  /// Nil when somebody hears of this store's lists already. They are followed for as long as the stream is read.
  ///
  /// - Parameter now: The host's clock, by which it is told until when it missed nothing. It is read on the client's
  ///   thread that takes in what the server says, and must do nothing else.
  public func listNews(now: @escaping @Sendable () -> Date) throws -> AsyncStream<ListNews>? {
    let (news, told) = AsyncStream<ListNews>.makeStream()
    return try keepLists(keeper: ListKeeper(told, now: now)) ? news : nil
  }

  /// The rows of one table that this device holds of a followed list, by their ids, each with the value of one field:
  /// `.null` for a row without one. This device's own writes are not in it.
  ///
  /// Nil when the device holds no answer of the list.
  ///
  /// - Parameter table: The list's own, or one that its rows link to.
  public func heldValues(of field: String, table: String, in list: UInt64) throws -> [String: EngineValue]? {
    guard let held = try heldRows(list: list, field: field, table: table) else { return nil }
    let rows = try DeviceRows(decoding: held).entities
    return Dictionary(rows.map { ($0.id, $0.facts.first?.value ?? .null) }, uniquingKeysWith: { $1 })
  }
}

extension FfiServerAnswer {
  /// Every entity the answer names, with all it says of it. The device keeps none of them.
  public func deviceRows() throws -> DeviceRows {
    try DeviceRows(decoding: rows())
  }
}

/// Hears what happens to the lists, and ends the news when the client lets go of it.
private final class ListKeeper: FfiListKeeper {
  private let news: AsyncStream<ListNews>.Continuation
  private let now: @Sendable () -> Date

  init(_ news: AsyncStream<ListNews>.Continuation, now: @escaping @Sendable () -> Date) {
    self.news = news
    self.now = now
  }

  deinit { news.finish() }

  func told(number: UInt64, words: [FfiListWord]) {
    news.yield(ListNews(number: number, words: words))
  }

  func nowMs() -> Int64 {
    Int64(now().timeIntervalSince1970 * 1_000)
  }
}
