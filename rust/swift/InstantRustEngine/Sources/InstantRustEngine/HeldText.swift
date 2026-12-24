import Foundation

/// A text frame held for the client where it lies.
///
/// `URLSessionWebSocketTask` hands a text frame over as a string. Lending the string's UTF-8 for one call makes the
/// client copy a frame of query results, megabytes of it on a first sync, to read it after the call. When the
/// string's UTF-8 lies in one block that stays where it is for as long as the string lives, the client can read it
/// there instead: this keeps the string alive until the client frees it, and nothing is copied.
///
/// ```text
///   URLSession ──String──▶ HeldText(text) ──address, length, self──▶ hostFeedHeld ──▶ the client reads in place
///                             ▲                                                          │
///                             └───────────────── freed when nothing reads it ◀───────────┘
/// ```
// SAFETY: nothing changes after `init`, so nothing needs a lock. `string` is immutable: its bytes may be read from any
// thread, and they stay where they are until it is released.
public final class HeldText: FfiHeldFrame, @unchecked Sendable {
  #if canImport(ObjectiveC)
    private let string: CFString
  #endif
  /// Where the frame's UTF-8 lies.
  public let address: UInt64
  /// How many bytes it is.
  public let length: UInt64

  /// Holds `text` when its UTF-8 lies in one block that stays put and is `minimum` bytes or longer.
  ///
  /// `nil` for any other text: one that is not all ASCII (the system keeps it as 16-bit units, and its UTF-8 lies
  /// nowhere), an empty or a very short one (kept inside the reference itself), or one shorter than `minimum`,
  /// which costs less to copy than to hold. Such a frame is lent for the length of one call instead, and so is every
  /// frame on Linux: a string that is not the system's own promises no place its bytes stay at.
  public init?(_ text: String, atLeast minimum: Int = 1) {
    #if canImport(ObjectiveC)
      let string = text as CFString
      guard let bytes = CFStringGetCStringPtr(string, CFStringBuiltInEncodings.UTF8.rawValue) else { return nil }
      let count = CFStringGetLength(string)
      // One byte to a character, or the block is not the text's UTF-8 as it lies.
      guard count >= max(minimum, 1), count == text.utf8.count else { return nil }
      self.string = string
      address = UInt64(UInt(bitPattern: bytes))
      length = UInt64(count)
    #else
      return nil
    #endif
  }
}
