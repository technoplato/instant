import Foundation

// The two calls that fill a buffer the host owns are generated as functions (`pullPatch(store:…)`,
// `hostDrain(store:…)`): UniFFI 0.33 writes a method's in-out buffer wrongly in the protocol it declares beside the
// class. Here they read as the methods they are.
extension FfiStore {
  /// Writes what changed in `subscription` since `(sinceEpoch, sinceVersion)` into `out` (0 and 0 the first time).
  ///
  /// Returns how many bytes were written; 0 when the host holds the newest version or there is no result yet. When
  /// `out` is too small it returns the size needed, negated, and writes nothing.
  public func pullPatch(subscription: UInt64, sinceEpoch: UInt64, sinceVersion: UInt64, out: inout Data) -> Int64 {
    InstantRustEngine.pullPatch(
      store: self, subscription: subscription, sinceEpoch: sinceEpoch, sinceVersion: sinceVersion, out: &out
    )
  }

  /// Host transport: writes what the client wants sent into `out`, as many commands as fit.
  ///
  /// Returns how many bytes were written; 0 when there is nothing more. When the next command alone does not fit,
  /// returns the size it needs, negated. After a `hostWake`, call until it returns 0.
  public func hostDrain(out: inout Data) -> Int64 {
    InstantRustEngine.hostDrain(store: self, out: &out)
  }
}
