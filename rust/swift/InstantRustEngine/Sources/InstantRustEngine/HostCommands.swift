import Foundation

/// One thing the host is to do with a connection's socket (the bytes `FfiStore.hostDrain` writes).
public enum HostCommand: Sendable, Hashable {
  case send(connection: UInt64, text: String)
  case ping(connection: UInt64)
  case close(connection: UInt64)

  public var connection: UInt64 {
    switch self {
    case let .send(connection, _), let .ping(connection), let .close(connection): connection
    }
  }

  /// The commands in a buffer `hostDrain` filled, in order.
  public static func read(_ bytes: UnsafeRawBufferPointer) throws -> [HostCommand] {
    var reader = ByteReader(bytes)
    var commands: [HostCommand] = []
    while !reader.isAtEnd {
      let kind = try reader.u8()
      let connection = try reader.u64()
      let text = try reader.text(Int(try reader.u32()))
      switch kind {
      case 1: commands.append(.send(connection: connection, text: text))
      case 2: commands.append(.ping(connection: connection))
      case 3: commands.append(.close(connection: connection))
      default: throw EngineFormatError("unknown host command \(kind)")
      }
    }
    return commands
  }
}
