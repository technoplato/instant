import Foundation

/// The bytes `FfiStore.transact` takes (`ITX1`, rust/crates/instant-ffi/src/wire.rs): one write of one or more chunks,
/// each setting fields of an entity or deleting it.
public struct WriteBuffer: Sendable {
  private var bytes: Data
  private var chunkCount: UInt32 = 0

  public init(reservingCapacity capacity: Int = 256) {
    bytes = Data(capacity: capacity)
    bytes.append(contentsOf: [0x49, 0x54, 0x58, 0x31])  // "ITX1"
    bytes.appendLittleEndian(UInt32(0))
  }

  public var isEmpty: Bool { chunkCount == 0 }

  /// Set `fields` of the entity `id` in `namespace`, creating it when it is new.
  public mutating func update(namespace: String, id: String, fields: [(name: String, value: EngineValue)]) {
    bytes.append(1)
    bytes.appendText16(namespace)
    bytes.appendText16(id)
    bytes.appendLittleEndian(UInt16(clamping: fields.count))
    for (name, value) in fields.prefix(Int(UInt16.max)) {
      bytes.appendText16(name)
      bytes.appendValue(value)
    }
    chunkCount += 1
  }

  /// Delete the entity `id` of `namespace`.
  public mutating func delete(namespace: String, id: String) {
    bytes.append(2)
    bytes.appendText16(namespace)
    bytes.appendText16(id)
    bytes.appendLittleEndian(UInt16(0))
    chunkCount += 1
  }

  /// The write, ready for `transact`.
  public func finish() -> Data {
    var finished = bytes
    Swift.withUnsafeBytes(of: chunkCount.littleEndian) { count in
      finished.replaceSubrange(4..<8, with: count)
    }
    return finished
  }
}
