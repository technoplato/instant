// swift-tools-version: 6.0

import PackageDescription

// The Instant Rust client for Swift hosts.
//
//   InstantRustFFI      the Rust client as static libraries (crates/instant-ffi), with its C header
//   InstantRustEngine   the generated bindings, the patch reader, the mirror that patches keep in step,
//                       and the socket a Swift host carries for the client (URLSessionWebSocketTask) where the
//                       client may not open its own (a Watch)
//
// The framework and the generated bindings are build output, not sources: make them first with
//   rust/scripts/build_instant_xcframework.sh [--all-apple]
// or, on a Linux machine, where the tests of a Swift host can run too:
//   rust/scripts/build_instant_linux.sh
#if os(Linux)
  let clientLibrary = "InstantRustFFI.artifactbundle"
  // One holds a string of the system's where it lies, one reads the meters of Apple's kernel.
  let testsOfApplesSystem = ["HeldTextTests.swift", "TrustedPeerLaunchTests.swift"]
#else
  let clientLibrary = "InstantRustFFI.xcframework"
  let testsOfApplesSystem: [String] = []
#endif

let package = Package(
  name: "InstantRustEngine",
  platforms: [.macOS(.v14), .iOS(.v16), .tvOS(.v16), .watchOS(.v9), .visionOS(.v2)],
  products: [
    .library(name: "InstantRustEngine", targets: ["InstantRustEngine"])
  ],
  targets: [
    .binaryTarget(name: "InstantRustFFI", path: clientLibrary),
    .target(
      name: "InstantRustEngine",
      dependencies: ["InstantRustFFI"],
      linkerSettings: [
        // The client's store runs on Apple's SQLite, the one the host's own code opens the same file with: a
        // process holds one SQLite, never two (crates/instant-ffi, feature `bundled-sqlite`, off in every slice).
        .linkedLibrary("sqlite3"),
        // The client's own socket inflates and compresses its messages with the system's zlib. The Watch build
        // carries no socket, and asks for none.
        .linkedLibrary("z", .when(platforms: [.macOS, .iOS, .tvOS, .visionOS, .linux])),
        // On the Mac the client's HTTP reads the system's proxy settings (hyper-util, macOS only).
        .linkedFramework("SystemConfiguration", .when(platforms: [.macOS])),
      ]
    ),
    .testTarget(
      name: "InstantRustEngineTests",
      dependencies: ["InstantRustEngine"],
      exclude: testsOfApplesSystem,
      // Buffers written by the Rust crate's own tests (crates/instant-ffi/src/wire.rs): the reader here is held
      // against what Rust writes.
      resources: [.copy("Fixtures")]
    ),
  ]
)
