import Foundation
import InstantRustEngine
import Testing

@Suite struct WireTests {
  @Test func aWriteIsTheBytesTheRustStoreReads() throws {
    var write = WriteBuffer()
    #expect(write.isEmpty)
    write.update(
      namespace: "lines",
      id: lineID(1),
      fields: [
        ("text", .string("a text, 文字, 🙂")),
        ("seq", .integer(4)),
        ("final", .bool(true)),
        ("score", .double(0.25)),
        ("nothing", .null),
        ("shape", .object(["n": .integer(.min), "list": .array([.null, .bool(true), .bool(false)])])),
      ]
    )
    write.delete(namespace: "lines", id: lineID(2))
    #expect(!write.isEmpty)
    // Byte for byte what the Rust crate's own writer makes, which its reader is tested against.
    #expect(write.finish() == (try fixture("write.itx")))
  }

  @Test func hostCommandsReadBackInOrder() throws {
    let bytes = try fixture("host.cmds")
    let commands = try bytes.withUnsafeBytes { try HostCommand.read($0) }
    #expect(
      commands == [
        .send(connection: 3, text: #"{"op":"init"}"#),
        .ping(connection: 3),
        .close(connection: .max),
      ]
    )
    #expect(commands.map(\.connection) == [3, 3, .max])
    #expect(throws: EngineFormatError.self) {
      try bytes.dropLast().withUnsafeBytes { try HostCommand.read($0) }
    }
    #expect(try Data().withUnsafeBytes { try HostCommand.read($0) } == [])
  }
}
