import Foundation

/// Carries the client's socket for it. ``URLSessionHostSocket`` does under ``RustEngine/Transport/hostURLSession``; a
/// host that reaches its server another way gives its own to ``RustEngine/init(options:events:socket:)``.
///
/// The client calls from its own threads: each call returns at once and does its work elsewhere.
public protocol RustEngineHostSocket: AnyObject, Sendable {
  /// The store whose frames this carries. Hold it weakly: the store's owner keeps it alive.
  func attach(_ store: FfiStore)
  /// Open `connection`, then tell the store with `hostOpened`, or with `hostClosed` and why it could not be opened,
  /// which is what the client says stands in the way (``FfiConnectionHealth/interruption``).
  func open(connection: UInt64, uri: String, maxMessageSize: UInt64)
  /// The client has something to send, ping or close: `hostDrain` says what.
  func wake()
  /// Stop every connection. The store is closing, and is told nothing.
  func invalidate()
}

/// The Instant Rust client, opened over a store on disk, for a Swift host.
///
/// It owns the `FfiStore`, hears its signals, and, when the host owns the socket, carries it on URLSession. What a
/// signal means is the host's business: each is handed to a closure that must return at once (it runs on one of the
/// client's own threads) and do its work elsewhere.
public final class RustEngine: Sendable {
  public enum Transport: Sendable, Hashable {
    /// The client opens its own socket, and asks the server to compress each message (`Options.socketCompression`).
    /// A message of megabytes is read into one block and inflated once.
    ///
    /// Not on a Watch: a Watch app may not open a socket of its own, and the Watch build of the client carries
    /// none. Code that names this case does not compile for watchOS.
    @available(watchOS, unavailable, message: "A Watch app may not open its own socket: use .hostURLSession")
    case rustSocket
    /// Swift carries the socket on `URLSessionWebSocketTask`.
    case hostURLSession

    /// The transport a host gets when it names none: the client's own socket wherever a process may open one,
    /// and the host's on a Watch.
    public static var platformDefault: Transport {
      #if os(watchOS)
        .hostURLSession
      #else
        .rustSocket
      #endif
    }
  }

  public struct Options: Sendable {
    public var appID: String
    public var websocketURI: URL
    public var sqlitePath: String
    public var transport: Transport
    public var refreshDelta: Bool
    /// Restate every row on every pull, as a binding without patches would: for measuring patches against.
    public var emitWholeResult: Bool
    public var refreshToken: String?
    /// The client's own socket asks the server to compress each message (RFC 7692, permessage-deflate). Off for
    /// measuring against. It says nothing about a socket the host carries: URLSession asks by itself.
    public var socketCompression: Bool
    /// Show a query the server has not answered, and the store holds no result of, from the writes this device
    /// holds: those writes over nothing, in a patch that says its rows are not the server's, until the server
    /// answers. Off, such a query has nothing to pull until then.
    public var localAnswers: Bool
    /// The attributes the host declares, as JSON: an array, each as the server states one (`id`,
    /// `forward-identity`, `value-type`, `cardinality`…). What the device holds is shown by the server's and by
    /// those of these that the server has not said. So a device that never had a session shows its own writes (a
    /// query, with `localAnswers`), and so does an app whose new version names a new field. Nothing is sent or
    /// stored by them.
    public var declaredAttributes: String?
    /// Let go of each refused write once later accepted writes of this device have set everything it set. Those
    /// already covered go when the store opens, each later one as it is covered. A refusal nothing covers is the
    /// only copy of what was written and always stays. Off, every refusal stays until the host discards it.
    public var retiresSupersededRefusals: Bool
    /// How long each step of an attempt to connect may take: the socket, and the server's answer to the client's
    /// hello. Nil: the client's own. A host that has another way to its server when one leads nowhere says how soon
    /// it wants to hear of that.
    public var connectTimeout: Duration?
    /// The file system SQLite goes through for the store, by the name the host registered it under in the SQLite this
    /// package runs on (`sqlite3_vfs_register`): one that counts what is read and written, say. Nil, or a name SQLite
    /// does not know: its own.
    public var sqliteVFS: String?

    public init(
      appID: String, websocketURI: URL, sqlitePath: String, transport: Transport = .platformDefault,
      refreshDelta: Bool = true, emitWholeResult: Bool = false, refreshToken: String? = nil,
      socketCompression: Bool = true, localAnswers: Bool = false, declaredAttributes: String? = nil,
      retiresSupersededRefusals: Bool = false, connectTimeout: Duration? = nil, sqliteVFS: String? = nil
    ) {
      self.appID = appID
      self.websocketURI = websocketURI
      self.sqlitePath = sqlitePath
      self.transport = transport
      self.refreshDelta = refreshDelta
      self.emitWholeResult = emitWholeResult
      self.refreshToken = refreshToken
      self.socketCompression = socketCompression
      self.localAnswers = localAnswers
      self.declaredAttributes = declaredAttributes
      self.retiresSupersededRefusals = retiresSupersededRefusals
      self.connectTimeout = connectTimeout
      self.sqliteVFS = sqliteVFS
    }

    /// The limit as the client takes it: whole milliseconds, and 0 for its own.
    var connectTimeoutMilliseconds: UInt32 {
      guard let (seconds, attoseconds) = connectTimeout?.components else { return 0 }
      return UInt32(clamping: max(1, seconds * 1_000 + attoseconds / 1_000_000_000_000_000))
    }
  }

  /// What the host hears. Each closure runs on one of the client's threads and must return at once.
  public struct Events: Sendable {
    public var queryChanged: @Sendable (_ subscription: UInt64) -> Void
    public var connectionChanged: @Sendable () -> Void
    public var outboxChanged: @Sendable (_ unanswered: UInt64) -> Void
    public var mutationChanged: @Sendable (_ mutationID: String, _ state: FfiMutationState) -> Void
    /// The connection did this, each thing once and in its order: for a host that keeps a log.
    public var connectionEvent: @Sendable (_ event: FfiConnectionEvent) -> Void
    /// The client says this of its own work: a line for a host that keeps a log. It may come before `init` returns,
    /// and while the client holds its own locks.
    public var said: @Sendable (_ line: FfiLogLine) -> Void

    public init(
      queryChanged: @escaping @Sendable (UInt64) -> Void,
      connectionChanged: @escaping @Sendable () -> Void,
      outboxChanged: @escaping @Sendable (UInt64) -> Void,
      mutationChanged: @escaping @Sendable (String, FfiMutationState) -> Void,
      connectionEvent: @escaping @Sendable (FfiConnectionEvent) -> Void = { _ in },
      said: @escaping @Sendable (FfiLogLine) -> Void = { _ in }
    ) {
      self.queryChanged = queryChanged
      self.connectionChanged = connectionChanged
      self.outboxChanged = outboxChanged
      self.mutationChanged = mutationChanged
      self.connectionEvent = connectionEvent
      self.said = said
    }
  }

  public let store: FfiStore
  public let options: Options
  private let socket: (any RustEngineHostSocket)?

  /// - Parameter socket: Carries the client's socket, whatever `options.transport` names. Without one, `options` says
  ///   who does.
  public init(options: Options, events: Events, socket: (any RustEngineHostSocket)? = nil) throws {
    self.options = options
    let socket = socket ?? (options.transport == .hostURLSession ? URLSessionHostSocket() : nil)
    self.socket = socket
    store = try FfiStore.open(
      options: FfiOpenOptions(
        appId: options.appID,
        wsUri: options.websocketURI.absoluteString,
        sqlitePath: options.sqlitePath,
        durability: .normal,
        transport: socket == nil ? .rustSocket : .hostTransport,
        refreshDelta: options.refreshDelta,
        emitWholeResult: options.emitWholeResult,
        refreshToken: options.refreshToken,
        runtimeThreads: 0,
        reconnectBaseMs: 0,
        reconnectMaxMs: 0,
        connectTimeoutMs: options.connectTimeoutMilliseconds,
        socketCompression: options.socketCompression,
        localAnswers: options.localAnswers,
        declaredAttrs: options.declaredAttributes,
        retireSupersededRefusals: options.retiresSupersededRefusals,
        sqliteVfs: options.sqliteVFS
      ),
      signals: Signals(events: events, socket: socket)
    )
    socket?.attach(store)
  }

  /// What the client's own socket has carried since the store was opened: bytes on the wire and bytes of text,
  /// each way, and whether the server compresses. All zero when the host carries the socket.
  public var socketTotals: FfiSocketTotals { store.socketTotals() }

  /// Stops the client and lets go of the store's file. Every later call on `store` fails.
  public func close() {
    store.close()
    socket?.invalidate()
  }

  deinit {
    socket?.invalidate()
  }
}

private final class Signals: FfiSignals, Sendable {
  private let events: RustEngine.Events
  private let socket: (any RustEngineHostSocket)?

  init(events: RustEngine.Events, socket: (any RustEngineHostSocket)?) {
    self.events = events
    self.socket = socket
  }

  func queryChanged(subscription: UInt64) { events.queryChanged(subscription) }
  func connectionChanged() { events.connectionChanged() }
  func connectionEvent(event: FfiConnectionEvent) { events.connectionEvent(event) }
  func outboxChanged(unanswered: UInt64) { events.outboxChanged(unanswered) }
  func mutationChanged(mutationId: String, state: FfiMutationState) { events.mutationChanged(mutationId, state) }
  func hostOpen(connection: UInt64, uri: String, maxMessageSize: UInt64) {
    socket?.open(connection: connection, uri: uri, maxMessageSize: maxMessageSize)
  }
  func hostWake() { socket?.wake() }
  func said(line: FfiLogLine) { events.said(line) }
}
