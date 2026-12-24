#!/usr/bin/env bash
# Build the Rust client for a Swift host on Linux, and the bindings of crates/instant-ffi.
#
#   scripts/build_instant_linux.sh                    for the machine it runs on, with Cargo's release profile
#   scripts/build_instant_linux.sh --profile dev      any other of Cargo's profiles
#   scripts/build_instant_linux.sh --package <dir>    the Swift package that receives both (default: swift/InstantRustEngine)
#
# What it makes:
#   <package>/InstantRustFFI.artifactbundle                 a static library, the C header, the module map
#   <package>/Sources/InstantRustEngine/Generated/InstantRustBindings.swift
#
# No app is built for Linux. This is for the tests of a Swift host, which can then run on any Linux machine:
# scripts/build_instant_xcframework.sh makes what an app carries.
#
# It links the system's SQLite and zlib (libsqlite3-dev, zlib1g-dev), as an Apple slice does: the host opens the same file,
# and a process holds one SQLite, not two.
set -euo pipefail

RUST_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PACKAGE="$RUST_ROOT/swift/InstantRustEngine"
PROFILE=release
while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) PROFILE="$2"; shift 2 ;;
    --package) PACKAGE="$2"; shift 2 ;;
    -h|--help) sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1 (see --help)" >&2; exit 64 ;;
  esac
done
[[ "$(uname -s)" == Linux ]] || { echo "this is a $(uname -s) machine: scripts/build_instant_xcframework.sh is its script" >&2; exit 69; }

cd "$RUST_ROOT"
TARGET_DIR="${CARGO_TARGET_DIR:-$RUST_ROOT/target}"
TRIPLE="$(rustc -vV | sed -n 's/^host: //p')"
BUILT="$TARGET_DIR/$([[ "$PROFILE" == dev ]] && echo debug || echo "$PROFILE")"

cargo rustc --locked -p instant-ffi --lib --profile "$PROFILE" --no-default-features --features rust-socket \
  --crate-type staticlib --crate-type cdylib --config "profile.$PROFILE.lto=false"
cargo build --locked -p instant-ffi-bindgen
BINDINGS="$(mktemp -d)"
trap 'rm -rf "$BINDINGS"' EXIT
"$TARGET_DIR/debug/instant-ffi-bindgen" generate "$BUILT/libinstant_ffi.so" --language swift --no-format --out-dir "$BINDINGS"

BUNDLE="$PACKAGE/InstantRustFFI.artifactbundle"
rm -rf "$BUNDLE" "$PACKAGE/Sources/InstantRustEngine/Generated"
mkdir -p "$BUNDLE/$TRIPLE/include" "$PACKAGE/Sources/InstantRustEngine/Generated"
cp "$BUILT/libinstant_ffi.a" "$BUNDLE/$TRIPLE/"
cp "$BINDINGS/InstantRustFFI.h" "$BUNDLE/$TRIPLE/include/"
cp "$BINDINGS/InstantRustFFI.modulemap" "$BUNDLE/$TRIPLE/include/module.modulemap"
cp "$BINDINGS/InstantRustBindings.swift" "$PACKAGE/Sources/InstantRustEngine/Generated/"
cat > "$BUNDLE/info.json" <<JSON
{
  "schemaVersion": "1.0",
  "artifacts": {
    "InstantRustFFI": {
      "type": "staticLibrary",
      "version": "1.0.0",
      "variants": [
        {
          "path": "$TRIPLE/libinstant_ffi.a",
          "supportedTriples": ["$TRIPLE"],
          "staticLibraryMetadata": {
            "headerPaths": ["$TRIPLE/include"],
            "moduleMapPath": "$TRIPLE/include/module.modulemap"
          }
        }
      ]
    }
  }
}
JSON
echo "made $BUNDLE ($(du -h "$BUNDLE/$TRIPLE/libinstant_ffi.a" | cut -f1))"
