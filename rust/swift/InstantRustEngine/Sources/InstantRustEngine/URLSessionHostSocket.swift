import Foundation

#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

/// Carries the Rust client's WebSocket on `URLSessionWebSocketTask`.
///
/// ```text
///   Rust client                         this class                      server
///   hostOpen(connection, uri) ────────▶ webSocketTask(uri).resume()
///   ◀──────────── hostOpened(connection)  didOpenWithProtocol
///   hostWake() ───────────────────────▶ hostDrain(&buffer) ───────────▶ send(.string)
///   ◀──── hostFeedFrame(connection, utf8) ◀──────────────────────────── receive()
///   ◀──── hostFeedHeld(connection, address, length, held)              (a long frame, read in place)
/// ```
///
/// It is what a Watch app has to do (a Watch may not open a BSD socket), and on every Apple platform it gives the
/// connection URLSession's compression (permessage-deflate), the device's certificates and its route policy.
/// Everything is sent from one serial queue, in the order the client queued it.
// SAFETY: `lock` guards `tasks`, `connections` and `store`; `queue` runs every drain, the only place `drainBuffer` is
// touched. URLSession calls the delegate on its own serial queue.
public final class URLSessionHostSocket: NSObject, RustEngineHostSocket, URLSessionWebSocketDelegate, @unchecked Sendable {
  private let lock = NSLock()
  private var tasks: [UInt64: URLSessionWebSocketTask] = [:]
  private var connections: [Int: UInt64] = [:]
  private weak var store: FfiStore?
  private let queue = DispatchQueue(label: "instant-rust-engine.host-socket")
  /// A text frame of this many bytes or more is held for the client where it lies (``HeldText``); a shorter one is
  /// lent and copied, which costs less than holding it.
  static let heldFrameMinimum = 64 * 1_024
  private var drainBuffer = Data(count: 64 * 1_024)
  private var session: URLSession!
  private let cause: @Sendable (any Error) -> FfiCause
  private let prepare: @Sendable (inout URLRequest) -> Void

  /// - Parameters:
  ///   - cause: What stands in the way when URLSession gives a socket up with an error. A host that sorts such errors
  ///     for itself gives its own answer, so that both say the same.
  ///   - prepare: Has the last word on the request of each socket, the moment the client asks for one: a host that
  ///     sees which networks there are says over which of them this one may go.
  public init(
    cause: @escaping @Sendable (any Error) -> FfiCause = { URLSessionHostSocket.cause(of: $0) },
    prepare: @escaping @Sendable (inout URLRequest) -> Void = { _ in }
  ) {
    self.cause = cause
    self.prepare = prepare
    super.init()
    // The same session the Swift client's own socket uses (InstantURLSessionLiveWebSocket).
    let configuration = URLSessionConfiguration.ephemeral
    #if !os(Linux)  // nothing there can set it
      configuration.waitsForConnectivity = true
    #endif
    configuration.timeoutIntervalForRequest = 5
    configuration.timeoutIntervalForResource = 7 * 24 * 60 * 60
    let delegateQueue = OperationQueue()
    delegateQueue.maxConcurrentOperationCount = 1
    session = URLSession(configuration: configuration, delegate: self, delegateQueue: delegateQueue)
  }

  public func attach(_ store: FfiStore) {
    lock.withLock { self.store = store }
  }

  /// What stands in the way when URLSession gives a socket up with `error`.
  public static func cause(of error: any Error) -> FfiCause {
    switch (error as? URLError)?.code {
    case .notConnectedToInternet, .dataNotAllowed, .internationalRoamingOff, .callIsActive: .noNetwork
    case .userAuthenticationRequired: .signIn
    case nil, .timedOut, .networkConnectionLost: .link
    default: .server
    }
  }

  private func failure(_ error: any Error) -> FfiSocketFailure {
    FfiSocketFailure(cause: cause(error), detail: String(describing: error))
  }

  public func invalidate() {
    let open = lock.withLock {
      defer { tasks = [:]; connections = [:]; store = nil }
      return Array(tasks.values)
    }
    for task in open { task.cancel(with: .goingAway, reason: nil) }
    session.invalidateAndCancel()
  }

  // MARK: What the client asks for

  public func open(connection: UInt64, uri: String, maxMessageSize: UInt64) {
    guard let url = URL(string: uri) else {
      current()?.hostClosed(
        connection: connection, failure: FfiSocketFailure(cause: .other, detail: "not a URL: \(uri)"))
      return
    }
    let task = session.webSocketTask(with: request(for: url))
    task.maximumMessageSize = Int(clamping: maxMessageSize)
    lock.withLock {
      tasks[connection] = task
      connections[task.taskIdentifier] = connection
    }
    task.resume()
    receive(on: task, connection: connection)
  }

  /// What the next socket is asked for with.
  func request(for url: URL) -> URLRequest {
    var request = URLRequest(url: url)
    request.timeoutInterval = session.configuration.timeoutIntervalForRequest
    prepare(&request)
    return request
  }

  public func wake() {
    queue.async { [self] in drain() }
  }

  // MARK: Frames in

  private func receive(on task: URLSessionWebSocketTask, connection: UInt64) {
    task.receive { [weak self] result in
      guard let self, let store = current() else { return }
      switch result {
      case let .success(.string(text)):
        if let held = HeldText(text, atLeast: Self.heldFrameMinimum) {
          // A long frame that lies in one block: the client reads it there, now and after this call, and copies
          // nothing. It frees `held` when it reads the frame no longer.
          _ = store.hostFeedHeld(connection: connection, address: held.address, length: held.length, holder: held)
        } else {
          var text = text
          // The frame is read where it lies: the bytes are lent for the length of the call, and the client copies a
          // frame of results to keep it.
          _ = text.withUTF8 { utf8 in
            store.hostFeedFrame(
              connection: connection,
              frame: Data(
                bytesNoCopy: UnsafeMutableRawPointer(mutating: utf8.baseAddress!), count: utf8.count,
                deallocator: .none)
            )
          }
        }
      case let .success(.data(data)):
        _ = store.hostFeedFrame(connection: connection, frame: data)
      case let .failure(error):
        forget(connection, task: task)
        store.hostClosed(connection: connection, failure: failure(error))
        return
      @unknown default:
        break
      }
      receive(on: task, connection: connection)
    }
  }

  // MARK: Frames out

  private func drain() {
    guard let store = current() else { return }
    while true {
      let written = store.hostDrain(out: &drainBuffer)
      if written == 0 { return }
      if written < 0 {
        drainBuffer = Data(count: Int(-written))
        continue
      }
      let commands: [HostCommand]
      do {
        commands = try drainBuffer.withUnsafeBytes { bytes in
          try HostCommand.read(UnsafeRawBufferPointer(rebasing: bytes[0..<Int(written)]))
        }
      } catch {
        assertionFailure("host commands the reader refused: \(error)")
        return
      }
      for command in commands {
        guard let task = lock.withLock({ tasks[command.connection] }) else { continue }
        switch command {
        case let .send(connection, text):
          task.send(.string(text)) { [weak self] error in
            guard let error, let self else { return }
            forget(connection, task: task)
            current()?.hostClosed(connection: connection, failure: failure(error))
          }
        case let .ping(connection):
          task.sendPing { [weak self] error in
            if error == nil { self?.current()?.hostAlive(connection: connection) }
          }
        case let .close(connection):
          forget(connection, task: task)
          task.cancel(with: .normalClosure, reason: nil)
        }
      }
    }
  }

  // MARK: URLSessionWebSocketDelegate

  public func urlSession(
    _ session: URLSession, webSocketTask: URLSessionWebSocketTask, didOpenWithProtocol protocol: String?
  ) {
    guard let connection = lock.withLock({ connections[webSocketTask.taskIdentifier] }) else { return }
    current()?.hostOpened(connection: connection)
  }

  public func urlSession(
    _ session: URLSession, webSocketTask: URLSessionWebSocketTask,
    didCloseWith closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?
  ) {
    guard let connection = lock.withLock({ connections[webSocketTask.taskIdentifier] }) else { return }
    forget(connection, task: webSocketTask)
    current()?.hostClosed(connection: connection, failure: nil)
  }

  public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: (any Error)?) {
    guard let connection = lock.withLock({ connections[task.taskIdentifier] }) else { return }
    lock.withLock {
      tasks[connection] = nil
      connections[task.taskIdentifier] = nil
    }
    current()?.hostClosed(connection: connection, failure: error.map(failure))
  }

  private func current() -> FfiStore? {
    lock.withLock { store }
  }

  /// Forgets a connection the client was told is gone (or asked to close), so it is reported once.
  private func forget(_ connection: UInt64, task: URLSessionWebSocketTask) {
    lock.withLock {
      tasks[connection] = nil
      connections[task.taskIdentifier] = nil
    }
  }
}
