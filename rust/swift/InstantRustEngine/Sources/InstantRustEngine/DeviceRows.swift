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

/// Which entities a device read wants: those of a namespace, perhaps only those with one value of one attribute, and
/// what they link to.
public struct DeviceScope: Sendable, Hashable {
  /// A link to read across from the entities one level up.
  public struct Follow: Sendable, Hashable {
    /// `namespace/label`, by the end of the link that holds it.
    public var attribute: String
    /// The entities one level up are the link's values, not its holders.
    public var reverse: Bool
    public var follow: [Follow]

    public init(attribute: String, reverse: Bool, follow: [Follow] = []) {
      self.attribute = attribute
      self.reverse = reverse
      self.follow = follow
    }

    fileprivate var json: [String: Any] {
      ["attr": attribute, "reverse": reverse, "follow": follow.map(\.json)]
    }
  }

  public var namespace: String
  /// Only the entities whose attribute (`namespace/label`) is this text.
  public var filter: (attribute: String, value: String)?
  public var follow: [Follow]

  public init(namespace: String, filter: (attribute: String, value: String)? = nil, follow: [Follow] = []) {
    self.namespace = namespace
    self.filter = filter
    self.follow = follow
  }

  public static func == (lhs: DeviceScope, rhs: DeviceScope) -> Bool {
    lhs.namespace == rhs.namespace && lhs.filter?.attribute == rhs.filter?.attribute
      && lhs.filter?.value == rhs.filter?.value && lhs.follow == rhs.follow
  }

  public func hash(into hasher: inout Hasher) {
    hasher.combine(namespace)
    hasher.combine(filter?.attribute)
    hasher.combine(filter?.value)
    hasher.combine(follow)
  }

  /// The scope as `FfiStore.deviceRead` takes it.
  public var json: String {
    var object: [String: Any] = ["ns": namespace, "follow": follow.map(\.json)]
    if let filter { object["where"] = [filter.attribute, filter.value] }
    let data = (try? JSONSerialization.data(withJSONObject: object, options: [.sortedKeys])) ?? Data("{}".utf8)
    return String(decoding: data, as: UTF8.self)
  }
}

extension FfiStore {
  /// The entities of `scope` as this device holds them.
  public func deviceRows(in scope: DeviceScope) throws -> DeviceRows {
    try DeviceRows(decoding: deviceRead(scopeJson: scope.json))
  }

  /// The entities `ids` name as this device holds them; `gone` names those it holds nothing of.
  public func deviceRows(ids: [String]) throws -> DeviceRows {
    try DeviceRows(decoding: deviceEntities(ids: ids))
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
