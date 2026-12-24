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
  public func listNews() throws -> AsyncStream<ListNews>? {
    let (news, told) = AsyncStream<ListNews>.makeStream()
    return try keepLists(keeper: ListKeeper(told)) ? news : nil
  }

  /// Every row this device holds of a followed list, by its id, with the value of one field: `.null` for a row without
  /// one. This device's own writes are not in it.
  ///
  /// Nil when the device holds no answer of the list.
  public func heldValues(of field: String, in list: UInt64) throws -> [String: EngineValue]? {
    guard let held = try heldRows(list: list, field: field) else { return nil }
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

  init(_ news: AsyncStream<ListNews>.Continuation) {
    self.news = news
  }

  deinit { news.finish() }

  func told(number: UInt64, words: [FfiListWord]) {
    news.yield(ListNews(number: number, words: words))
  }
}
