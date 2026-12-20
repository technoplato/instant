import Foundation

/// A value as the store holds it and the wire carries it. A whole number and a number with a fraction are two kinds,
/// as they are in the server's JSON; nothing is coerced.
public enum EngineValue: Sendable, Hashable {
  case null
  case bool(Bool)
  case integer(Int64)
  case double(Double)
  case string(String)
  case array([EngineValue])
  case object([String: EngineValue])
}

/// Bytes that are not what the layout says (rust/crates/instant-ffi/src/wire.rs).
public struct EngineFormatError: Error, Sendable, Hashable, CustomStringConvertible {
  public var description: String

  public init(_ description: String) {
    self.description = description
  }
}

enum ValueTag {
  static let null: UInt8 = 0
  static let falseValue: UInt8 = 1
  static let trueValue: UInt8 = 2
  static let integer: UInt8 = 3
  static let double: UInt8 = 4
  static let string: UInt8 = 5
  static let array: UInt8 = 6
  static let object: UInt8 = 7
}

/// Reads a buffer from its start and refuses to read past its end.
struct ByteReader {
  let bytes: UnsafeRawBufferPointer
  var offset = 0

  init(_ bytes: UnsafeRawBufferPointer) {
    self.bytes = bytes
  }

  var isAtEnd: Bool { offset >= bytes.count }

  @inline(__always)
  mutating func take(_ count: Int) throws -> UnsafeRawBufferPointer {
    guard count >= 0, count <= bytes.count - offset else {
      throw EngineFormatError("\(count) bytes wanted at offset \(offset), and the buffer has \(bytes.count)")
    }
    let taken = UnsafeRawBufferPointer(rebasing: bytes[offset..<(offset + count)])
    offset += count
    return taken
  }

  mutating func seek(_ to: Int) throws {
    guard to >= 0, to <= bytes.count else {
      throw EngineFormatError("offset \(to) is past the buffer's \(bytes.count) bytes")
    }
    offset = to
  }

  @inline(__always)
  mutating func u8() throws -> UInt8 {
    guard offset < bytes.count else {
      throw EngineFormatError("1 byte wanted at offset \(offset), and the buffer has \(bytes.count)")
    }
    defer { offset += 1 }
    return bytes[offset]
  }

  @inline(__always)
  private mutating func fixed<T: FixedWidthInteger>(_ type: T.Type) throws -> T {
    let size = MemoryLayout<T>.size
    guard size <= bytes.count - offset else {
      throw EngineFormatError("\(size) bytes wanted at offset \(offset), and the buffer has \(bytes.count)")
    }
    defer { offset += size }
    return T(littleEndian: bytes.loadUnaligned(fromByteOffset: offset, as: T.self))
  }

  @inline(__always) mutating func u16() throws -> UInt16 { try fixed(UInt16.self) }
  @inline(__always) mutating func u32() throws -> UInt32 { try fixed(UInt32.self) }
  @inline(__always) mutating func u64() throws -> UInt64 { try fixed(UInt64.self) }

  @inline(__always)
  mutating func text(_ count: Int) throws -> String {
    let taken = try take(count)
    return String(decoding: taken.bindMemory(to: UInt8.self), as: UTF8.self)
  }

  mutating func text16() throws -> String {
    try text(Int(try u16()))
  }

  mutating func value(depth: Int = 0) throws -> EngineValue {
    guard depth <= 64 else { throw EngineFormatError("a value nests deeper than 64 levels") }
    let tag = try u8()
    switch tag {
    case ValueTag.null: return .null
    case ValueTag.falseValue: return .bool(false)
    case ValueTag.trueValue: return .bool(true)
    case ValueTag.integer: return .integer(Int64(bitPattern: try u64()))
    case ValueTag.double: return .double(Double(bitPattern: try u64()))
    case ValueTag.string: return .string(try text(Int(try u32())))
    case ValueTag.array:
      let count = Int(try u32())
      var items: [EngineValue] = []
      items.reserveCapacity(min(count, bytes.count - offset))
      for _ in 0..<count { items.append(try value(depth: depth + 1)) }
      return .array(items)
    case ValueTag.object:
      let count = Int(try u32())
      var items: [String: EngineValue] = [:]
      items.reserveCapacity(min(count, bytes.count - offset))
      for _ in 0..<count {
        let key = try text16()
        items[key] = try value(depth: depth + 1)
      }
      return .object(items)
    default:
      throw EngineFormatError("unknown value tag \(tag) at offset \(offset - 1)")
    }
  }
}

extension Data {
  @inline(__always)
  mutating func appendLittleEndian<T: FixedWidthInteger>(_ value: T) {
    Swift.withUnsafeBytes(of: value.littleEndian) { append(contentsOf: $0) }
  }

  /// A text of at most 65,535 bytes; a longer one is cut at a character.
  mutating func appendText16(_ text: String) {
    var text = text
    if text.utf8.count > Int(UInt16.max) {
      var end = text.utf8.index(text.utf8.startIndex, offsetBy: Int(UInt16.max))
      while text.utf8.count > 0, String.Index(end, within: text) == nil { end = text.utf8.index(before: end) }
      text = String(text[..<end])
    }
    text.withUTF8 { utf8 in
      appendLittleEndian(UInt16(utf8.count))
      append(contentsOf: utf8)
    }
  }

  mutating func appendValue(_ value: EngineValue) {
    switch value {
    case .null: append(ValueTag.null)
    case .bool(false): append(ValueTag.falseValue)
    case .bool(true): append(ValueTag.trueValue)
    case let .integer(number):
      append(ValueTag.integer)
      appendLittleEndian(UInt64(bitPattern: number))
    case let .double(number):
      append(ValueTag.double)
      appendLittleEndian(number.bitPattern)
    case let .string(text):
      append(ValueTag.string)
      var text = text
      text.withUTF8 { utf8 in
        appendLittleEndian(UInt32(utf8.count))
        append(contentsOf: utf8)
      }
    case let .array(items):
      append(ValueTag.array)
      appendLittleEndian(UInt32(items.count))
      for item in items { appendValue(item) }
    case let .object(items):
      append(ValueTag.object)
      appendLittleEndian(UInt32(items.count))
      // In key order, so the same value is always the same bytes.
      for key in items.keys.sorted() {
        appendText16(key)
        appendValue(items[key]!)
      }
    }
  }
}
