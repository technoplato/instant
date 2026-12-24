import Foundation

/// Entities of the device's own copy: what any query brought and what the server took of this device's writes, each
/// entity once, with the writes the server has not answered laid on top.
///
/// A query's rows are that query's. These are the device's: read by namespace, by one value of one attribute, across
/// links, or by ids, with no query open and nothing asked of the server.
///
/// ```text
///   FfiStore.deviceRead / deviceEntities ──▶ IDR1 bytes ──▶ DeviceRows
///                                            (rust/crates/instant-ffi/src/wire.rs)
/// ```
public struct DeviceRows: Sendable, Hashable {
  /// One thing held of an entity.
  public struct Fact: Sendable, Hashable {
    /// `namespace/label`, by the end of a link that holds it.
    public var attribute: String
    public var value: EngineValue
    /// When the server, or the write, made it: milliseconds since 1970.
    public var timeMs: Int64

    public init(attribute: String, value: EngineValue, timeMs: Int64) {
      self.attribute = attribute
      self.value = value
      self.timeMs = timeMs
    }
  }

  public struct Entity: Sendable, Hashable {
    public var id: String
    public var facts: [Fact]

    public init(id: String, facts: [Fact]) {
      self.id = id
      self.facts = facts
    }
  }

  public var entities: [Entity]
  /// Of the ids a read by ids named: those the device holds nothing of.
  public var gone: [String]

  public init(entities: [Entity] = [], gone: [String] = []) {
    self.entities = entities
    self.gone = gone
  }

  /// Reads `IDR1`.
  public init(decoding data: Data) throws {
    self = try data.withUnsafeBytes { bytes in
      var reader = ByteReader(bytes)
      guard try reader.u32() == 0x3152_4449 else {  // "IDR1", little-endian
        throw EngineFormatError("the bytes are not device rows (IDR1)")
      }
      let nameCount = Int(try reader.u32())
      var names: [String] = []
      names.reserveCapacity(min(nameCount, bytes.count))
      for _ in 0..<nameCount { names.append(try reader.text16()) }

      let entityCount = Int(try reader.u32())
      var entities: [Entity] = []
      entities.reserveCapacity(min(entityCount, bytes.count))
      for _ in 0..<entityCount {
        let id = try reader.text16()
        let factCount = Int(try reader.u32())
        var facts: [Fact] = []
        facts.reserveCapacity(min(factCount, bytes.count))
        for _ in 0..<factCount {
          let name = Int(try reader.u32())
          guard name < names.count else {
            throw EngineFormatError("a fact names attribute \(name), and the rows name \(names.count)")
          }
          let value = try reader.value()
          let time = Int64(bitPattern: try reader.u64())
          facts.append(Fact(attribute: names[name], value: value, timeMs: time))
        }
        entities.append(Entity(id: id, facts: facts))
      }
      let goneCount = Int(try reader.u32())
      var gone: [String] = []
      gone.reserveCapacity(min(goneCount, bytes.count))
      for _ in 0..<goneCount { gone.append(try reader.text16()) }
      return DeviceRows(entities: entities, gone: gone)
    }
  }
}

/// Which entities pass, in the terms the engine's store answers itself.
///
/// The store answers what it can be sure of and hands over the rest: an entity it cannot decide (``any``, or a text
/// with a character past ASCII, which a host compares by characters) is kept, and never counted against a bound.
public indirect enum DevicePredicate: Sendable, Hashable {
  /// A value a filter compares with.
  public enum Scalar: Sendable, Hashable {
    case text(String)
    /// A finite number: the text a scope is sent as holds no other.
    case number(Double)
    case bool(Bool)

    fileprivate var json: Any {
      switch self {
      case let .text(text): text
      case let .number(number): number
      case let .bool(bool): bool
      }
    }
  }

  public enum Comparison: String, Sendable, Hashable {
    case less = "lt"
    case lessOrEqual = "le"
    case greater = "gt"
    case greaterOrEqual = "ge"
  }

  /// A part only the host can say: it may hold of any entity.
  case any
  case and([DevicePredicate])
  case or([DevicePredicate])
  /// The entity holds no value of the attribute (`namespace/label`), or null. `one`: the attribute holds one value.
  case null(attribute: String, one: Bool)
  /// The entity holds a value of the attribute that is not null.
  case held(attribute: String, one: Bool)
  case equals(attribute: String, value: Scalar, one: Bool)
  /// The entity holds no value, a null, or a value that is not this one.
  case notEquals(attribute: String, value: Scalar, one: Bool)
  case among(attribute: String, values: [Scalar], one: Bool)
  /// A number of the entity's compares so with this finite one.
  case compares(attribute: String, Comparison, to: Double, one: Bool)

  /// Whether every part is the host's alone: the store can drop no entity by it.
  public var saysNothing: Bool {
    switch self {
    case .any: true
    case let .and(parts): parts.allSatisfy(\.saysNothing)
    case let .or(parts): parts.contains(where: \.saysNothing)
    default: false
    }
  }

  fileprivate var json: [String: Any] {
    switch self {
    case .any: ["any": true]
    case let .and(parts): ["and": parts.map(\.json)]
    case let .or(parts): ["or": parts.map(\.json)]
    case let .null(attribute, one): ["null": attribute, "one": one]
    case let .held(attribute, one): ["held": attribute, "one": one]
    case let .equals(attribute, value, one): ["eq": attribute, "v": value.json, "one": one]
    case let .notEquals(attribute, value, one): ["ne": attribute, "v": value.json, "one": one]
    case let .among(attribute, values, one): ["in": attribute, "vs": values.map(\.json), "one": one]
    case let .compares(attribute, comparison, value, one): [comparison.rawValue: attribute, "v": value, "one": one]
    }
  }
}

/// The part of a read's filter, order and bound the engine's store answers itself, so that a host is handed a page
/// of a namespace and not the namespace.
///
/// What comes back is never less than the page and may be more: rows that tie with the last one kept, rows whose
/// order only the host can say (a text), rows the store cannot decide, and rows an unanswered write touches. The host
/// answers its query over what it is handed.
public struct DevicePage: Sendable, Hashable {
  /// One attribute to order by.
  public struct Order: Sendable, Hashable {
    /// `namespace/label`.
    public var attribute: String
    public var descending: Bool
    /// The attribute holds one value.
    public var one: Bool

    public init(attribute: String, descending: Bool, one: Bool) {
      self.attribute = attribute
      self.descending = descending
      self.one = one
    }
  }

  /// Which entities pass. Nil: all of them.
  public var predicate: DevicePredicate?
  public var order: Order?
  /// With an order: keep the first so many in it.
  public var keep: Int?

  public init(predicate: DevicePredicate? = nil, order: Order? = nil, keep: Int? = nil) {
    self.predicate = predicate
    self.order = order
    self.keep = keep
  }

  fileprivate var json: [String: Any] {
    var object: [String: Any] = [:]
    if let predicate { object["pred"] = predicate.json }
    if let order {
      object["order"] = ["attr": order.attribute, "desc": order.descending, "one": order.one]
      if let keep { object["keep"] = max(0, keep) }
    }
    return object
  }
}

/// Which entities a device read wants: those of a namespace, perhaps only those with one value of one attribute, and
/// what they link to; perhaps only a page of them (``DevicePage``).
public struct DeviceScope: Sendable, Hashable {
  /// A link to read across from the entities one level up.
  public struct Follow: Sendable, Hashable {
    /// `namespace/label`, by the end of the link that holds it.
    public var attribute: String
    /// The entities one level up are the link's values, not its holders.
    public var reverse: Bool
    public var follow: [Follow]
    /// Which of the entities across the link to hand over for each entity one level up, when not all.
    public var page: DevicePage?
    /// Optional column projection (`namespace/label` names) for entities reached across this link.
    /// Nil hands over every fact held of each entity.
    public var fields: [String]?

    public init(
      attribute: String, reverse: Bool, follow: [Follow] = [], page: DevicePage? = nil, fields: [String]? = nil
    ) {
      self.attribute = attribute
      self.reverse = reverse
      self.follow = follow
      self.page = page
      self.fields = fields
    }

    /// The link with no page and no field projection, here or below: every entity and fact across it.
    public var whole: Follow {
      Follow(attribute: attribute, reverse: reverse, follow: follow.map(\.whole), fields: nil)
    }

    /// Whether a page is carried on this link or below.
    public var isPaged: Bool {
      page != nil || follow.contains(where: \.isPaged)
    }

    fileprivate var json: [String: Any] {
      var object: [String: Any] = ["attr": attribute, "reverse": reverse, "follow": follow.map(\.json)]
      if let page { object["page"] = page.json }
      if let fields { object["fields"] = fields }
      return object
    }
  }

  public var namespace: String
  /// Only the entities whose attribute (`namespace/label`) is this text.
  public var filter: (attribute: String, value: String)?
  public var follow: [Follow]
  /// Which of those entities to hand over, when not all.
  public var page: DevicePage?
  /// Optional column projection (`namespace/label` names) for entities of `namespace`.
  /// Nil hands over every fact held of each entity.
  public var fields: [String]?
  /// Hand over which entities the read reaches, and no fact of them: for a host that holds the rows and asks which
  /// are in the scope now.
  public var onlyIDs: Bool

  public init(
    namespace: String, filter: (attribute: String, value: String)? = nil, follow: [Follow] = [],
    page: DevicePage? = nil, fields: [String]? = nil, onlyIDs: Bool = false
  ) {
    self.namespace = namespace
    self.filter = filter
    self.follow = follow
    self.page = page
    self.fields = fields
    self.onlyIDs = onlyIDs
  }

  /// Whether a page is carried, here or on a link.
  public var isPaged: Bool { page != nil || follow.contains(where: \.isPaged) }

  public static func == (lhs: DeviceScope, rhs: DeviceScope) -> Bool {
    lhs.namespace == rhs.namespace && lhs.filter?.attribute == rhs.filter?.attribute
      && lhs.filter?.value == rhs.filter?.value && lhs.follow == rhs.follow && lhs.page == rhs.page
      && lhs.fields == rhs.fields && lhs.onlyIDs == rhs.onlyIDs
  }

  public func hash(into hasher: inout Hasher) {
    hasher.combine(namespace)
    hasher.combine(filter?.attribute)
    hasher.combine(filter?.value)
    hasher.combine(follow)
    hasher.combine(page)
    hasher.combine(fields)
    hasher.combine(onlyIDs)
  }

  /// The scope as `FfiStore.deviceRead` takes it.
  public var json: String {
    var object: [String: Any] = ["ns": namespace, "follow": follow.map(\.json)]
    if let filter { object["where"] = [filter.attribute, filter.value] }
    if let page { object["page"] = page.json }
    if let fields { object["fields"] = fields }
    if onlyIDs { object["only"] = "ids" }
    let data = (try? JSONSerialization.data(withJSONObject: object, options: [.sortedKeys])) ?? Data("{}".utf8)
    return String(decoding: data, as: UTF8.self)
  }
}

extension FfiStore {
  /// The entities of `scope` as this device holds them: of a scope that carries a page, the page, which is never
  /// less than the host's own answer over the namespace would hold.
  public func deviceRows(in scope: DeviceScope) throws -> DeviceRows {
    try DeviceRows(decoding: deviceRead(scopeJson: scope.json))
  }

  /// Which entities `scope` reads now, and no fact of them.
  public func deviceIDs(in scope: DeviceScope) throws -> [String] {
    var scope = scope
    scope.onlyIDs = true
    return try deviceRows(in: scope).entities.map(\.id)
  }

  /// The entities `ids` name as this device holds them; `gone` names those it holds nothing of.
  public func deviceRows(ids: [String]) throws -> DeviceRows {
    try DeviceRows(decoding: deviceEntities(ids: ids))
  }

  /// The entities `ids` name as this device holds them, projected to `fields` (`namespace/label`) when non-nil.
  /// Uses the ABI-compatible JSON channel on `deviceRead` and falls back to `deviceEntities` on older binaries.
  public func deviceRows(ids: [String], fields: [String]?) throws -> DeviceRows {
    guard let fields else { return try deviceRows(ids: ids) }
    let payload: [String: Any] = ["ids": ids, "fields": fields]
    guard let data = try? JSONSerialization.data(withJSONObject: payload, options: [.sortedKeys]) else {
      return try deviceRows(ids: ids)
    }
    do {
      return try DeviceRows(decoding: deviceRead(scopeJson: String(decoding: data, as: UTF8.self)))
    } catch FfiError.BadInput(_) {
      return try deviceRows(ids: ids)
    }
  }
}

extension RustEngine {
  /// Calls `changed` each time the device's copy changes, until the store is closed. It runs on one of the client's
  /// threads and must return at once: note it, and ask `store.deviceChanges()` from a thread of the host's.
  public func watchDevice(_ changed: @escaping @Sendable () -> Void) throws {
    try store.watchDevice(listener: DeviceListener(changed))
  }
}

private final class DeviceListener: FfiDeviceListener, @unchecked Sendable {
  // SAFETY: immutable after init.
  private let changed: @Sendable () -> Void

  init(_ changed: @escaping @Sendable () -> Void) {
    self.changed = changed
  }

  func deviceChanged() { changed() }
}
