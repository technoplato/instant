import Foundation
import Testing

@testable import InstantRustEngine

#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

/// What a host says of the sockets that are made for it: over which networks one may go, and how long it may take.
/// Nothing is opened here.
@Suite struct HostSocketTests {
  private let nowhere = URL(string: "ws://127.0.0.1:9/runtime/session")!

  @Test func theHostHasTheLastWordOnTheRequestOfEachSocket() {
    let socket = URLSessionHostSocket(prepare: { request in
      request.allowsCellularAccess = false
      request.timeoutInterval += 2
    })
    defer { socket.invalidate() }
    let request = socket.request(for: nowhere)
    #expect(request.url == nowhere)
    #expect(!request.allowsCellularAccess)
    #expect(request.timeoutInterval == 7, "The socket's own five seconds, and what the host adds to them.")
  }

  @Test func aSocketThatNobodySaysAnythingOfMayUseAnyNetwork() {
    let socket = URLSessionHostSocket()
    defer { socket.invalidate() }
    let request = socket.request(for: nowhere)
    #expect(request.allowsCellularAccess)
    #expect(request.timeoutInterval == 5)
  }

  @Test(arguments: [
    (nil, 0), (.seconds(5), 5_000), (.milliseconds(1_500), 1_500), (.microseconds(1), 1), (.seconds(-1), 1),
  ] as [(Duration?, UInt32)])
  func theLimitOfAnAttemptIsInWholeMilliseconds(limit: Duration?, milliseconds: UInt32) {
    let options = RustEngine.Options(
      appID: "00000000-0000-4000-8000-000000000001", websocketURI: nowhere, sqlitePath: "", connectTimeout: limit)
    #expect(options.connectTimeoutMilliseconds == milliseconds)
  }
}
