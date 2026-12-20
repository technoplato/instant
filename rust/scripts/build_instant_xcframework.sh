#!/usr/bin/env bash
# Build InstantRustFFI.xcframework and the bindings of crates/instant-ffi.
#
#   scripts/build_instant_xcframework.sh                macOS arm64 only
#   scripts/build_instant_xcframework.sh --all-apple    the nine 64-bit Apple targets
#
# Each slice is built with one of two Cargo profiles. `release` is Cargo's
# own release profile, built for speed: what the arena's Rust entrant is
# built with. `ffi-size` is the same code optimised for size. With nothing
# named, a Watch slice is built for size and every other slice for speed:
# a Watch app has the least room, and its slice holds no socket.
#
#   slice                                  profile
#   macOS, iOS, tvOS, visionOS (7 slices)  release
#   watchOS, watchOS Simulator             ffi-size
#
#   --profile <name>        Every slice's profile, the Watch's too.
#   --watch-profile <name>  The Watch slices' profile alone; it wins over
#                           --profile for them.
#   --print-plan            Print "triple profile" for each slice and stop:
#                           nothing is compiled.
#   --sizes-out <file>      Also write the sizes table as tab-separated text.
#   --allow-large-watch     Do not fail when a Watch slice links to more than
#                           the line below (a speed build of it does).
#   --package <dir>         The Swift package that receives the framework and
#                           the generated Swift file (default:
#                           swift/InstantRustEngine).
#
# What it makes:
#   <package>/InstantRustFFI.xcframework                    static libraries, the C header, the module map
#   <package>/Sources/InstantRustEngine/Generated/InstantRustBindings.swift
#   target/instant-ffi/bindings/kotlin/…/instant_ffi.kt     the Kotlin bindings
#
# What it checks before it says it is done: the Swift file type-checks in
# Swift 6 with complete concurrency checking and no warning; the framework
# holds no symlink, no LLVM bitcode and no path of this machine; `xcrun nm`
# reads every slice without a word on stderr, and every function the header
# declares is exported by every slice; zlib is the system's where a slice
# has the socket, and absent from a Watch slice; and a Watch slice, linked as
# an app links it (the system linker, around the functions the bindings call,
# dead code stripped, symbols stripped), is no more than WATCH_LINKED_LIMIT
# bytes (2,800,000 unless the environment names another). Every slice's size
# linked that way is printed.
#
# Every slice links Apple's own SQLite (`-lsqlite3`, which the Swift package
# asks for), never a second copy compiled in: the Swift host opens the same
# file with Apple's, and one process must hold one SQLite.
#
# watchOS slices are built without the client's own socket (a Watch app may
# not open a BSD socket, and its TLS library, ring, does not build there):
# on a Watch the store opens in host-transport mode only.
#
# The socket compresses its messages with the system's zlib (`-lz`, which the
# Swift package asks for on every platform but the Watch). A slice with the
# socket must call it and carry none of its own; a Watch slice must not call
# it at all. Both are checked.
#
# It compiles for minutes: on a shared build machine, run it through that machine's build queue.
set -euo pipefail

RUST_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# Empty until named: what is built then is the plan in the header.
PROFILE=""
WATCH_PROFILE=""
PRINT_PLAN=0
SIZES_OUT=""
ALLOW_LARGE_WATCH=0
WATCH_LINKED_LIMIT="${WATCH_LINKED_LIMIT:-2800000}"
PACKAGE="$RUST_ROOT/swift/InstantRustEngine"
ALL_APPLE=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --all-apple) ALL_APPLE=1; shift ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --watch-profile) WATCH_PROFILE="$2"; shift 2 ;;
    --print-plan) PRINT_PLAN=1; shift ;;
    --sizes-out) SIZES_OUT="$2"; shift 2 ;;
    --allow-large-watch) ALLOW_LARGE_WATCH=1; shift ;;
    --package) PACKAGE="$2"; shift 2 ;;
    -h|--help) sed -n '2,58p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1 (see --help)" >&2; exit 64 ;;
  esac
done

if [[ "$ALL_APPLE" -eq 1 ]]; then
  TARGETS=(
    aarch64-apple-darwin
    aarch64-apple-ios
    aarch64-apple-ios-sim
    aarch64-apple-tvos
    aarch64-apple-tvos-sim
    aarch64-apple-watchos
    aarch64-apple-watchos-sim
    aarch64-apple-visionos
    aarch64-apple-visionos-sim
  )
else
  TARGETS=(aarch64-apple-darwin)
fi

HOST_TARGET="aarch64-apple-darwin"

# The Cargo profile `triple`'s slice is built with. Cargo keeps what it builds in a folder of the profile's name.
profile_of() {
  case "$1" in
    *-watchos*) echo "${WATCH_PROFILE:-${PROFILE:-ffi-size}}" ;;
    *) echo "${PROFILE:-release}" ;;
  esac
}

if [[ "$PRINT_PLAN" -eq 1 ]]; then
  for triple in "${TARGETS[@]}"; do
    echo "$triple $(profile_of "$triple")"
  done
  exit 0
fi

TARGET_DIR="${CARGO_TARGET_DIR:-$RUST_ROOT/target}"
OUT_XCFW="$PACKAGE/InstantRustFFI.xcframework"
GENERATED_SWIFT="$PACKAGE/Sources/InstantRustEngine/Generated"
BINDINGS="$TARGET_DIR/instant-ffi/bindings"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
say() { echo "[build_instant_xcframework] $*"; }

# The toolchain's own objcopy is the same LLVM that made the objects. It is
# linked against @rpath/libLLVM.dylib, which rustup keeps one folder away
# from where that rpath points, so it is run with the toolchain's lib folder
# as the place to fall back to. A candidate counts only if it runs.
RUST_SYSROOT="$(rustc --print sysroot 2>/dev/null || true)"
runs() { DYLD_FALLBACK_LIBRARY_PATH="$RUST_SYSROOT/lib" "$1" --version >/dev/null 2>&1; }
find_objcopy() {
  local candidate
  for candidate in \
    "$RUST_SYSROOT"/lib/rustlib/*/bin/llvm-objcopy \
    "$RUST_SYSROOT"/lib/rustlib/*/bin/rust-objcopy \
    "$(command -v llvm-objcopy 2>/dev/null || true)" \
    "$(xcrun --find llvm-objcopy 2>/dev/null || true)" \
    /opt/homebrew/opt/llvm/bin/llvm-objcopy \
    "${ANDROID_HOME:-$HOME/Library/Android/sdk}"/ndk/*/toolchains/llvm/prebuilt/*/bin/llvm-objcopy; do
    if [[ -n "$candidate" && -x "$candidate" ]] && runs "$candidate"; then echo "$candidate"; return 0; fi
  done
  return 1
}
OBJCOPY="$(find_objcopy || true)"
if [[ -z "$OBJCOPY" ]]; then
  echo "ERROR: no llvm-objcopy (needed to strip the bitcode the prebuilt standard library carries)." >&2
  echo "       rustup component add llvm-tools, or brew install llvm" >&2
  exit 1
fi

# No path of this machine goes into the libraries.
CARGO_HOME_DIR="${CARGO_HOME:-$HOME/.cargo}"
RUSTUP_HOME_DIR="${RUSTUP_HOME:-$HOME/.rustup}"
SYSROOT="$(rustc --print sysroot)"
REMAP="--remap-path-prefix=${CARGO_HOME_DIR}=/cargo --remap-path-prefix=${RUST_ROOT}=/instant --remap-path-prefix=${RUSTUP_HOME_DIR}=/rustup"
if [[ "$SYSROOT" != "$RUSTUP_HOME_DIR"* ]]; then
  REMAP="$REMAP --remap-path-prefix=${SYSROOT}=/rustup/sysroot"
fi
if [[ "$TARGET_DIR" != "$RUST_ROOT"* ]]; then
  REMAP="$REMAP --remap-path-prefix=${TARGET_DIR}=/instant-target"
fi
export RUSTFLAGS="${RUSTFLAGS:+${RUSTFLAGS} }-C embed-bitcode=no ${REMAP}"
# The C a dependency compiles (ring's) is told the same: clang writes a
# source's path into the text of its assertions.
C_REMAP="-ffile-prefix-map=${CARGO_HOME_DIR}=/cargo -ffile-prefix-map=${RUST_ROOT}=/instant -ffile-prefix-map=${RUSTUP_HOME_DIR}=/rustup"
if [[ "$TARGET_DIR" != "$RUST_ROOT"* ]]; then
  C_REMAP="$C_REMAP -ffile-prefix-map=${TARGET_DIR}=/instant-target"
fi
export CFLAGS="${CFLAGS:+${CFLAGS} }${C_REMAP}"

# Each slice is built for the oldest system the Swift package names (Package.swift), not for this machine's SDK:
# without these the C a dependency compiles says it needs the newest system, and every link of the package warns.
#
# Only the slice's own is in the environment while it is built. clang that is run with two of them set and no
# target named refuses to choose between them ("conflicting deployment targets"), and it is run so: by a
# compiler cache that asks which compiler it wraps, and by a build script that asks whether the system has a
# library.
MACOS_MINIMUM="${MACOSX_DEPLOYMENT_TARGET:-14.0}"
IOS_MINIMUM="${IPHONEOS_DEPLOYMENT_TARGET:-16.0}"
TVOS_MINIMUM="${TVOS_DEPLOYMENT_TARGET:-16.0}"
WATCHOS_MINIMUM="${WATCHOS_DEPLOYMENT_TARGET:-9.0}"
VISIONOS_MINIMUM="${XROS_DEPLOYMENT_TARGET:-2.0}"
unset IPHONEOS_DEPLOYMENT_TARGET TVOS_DEPLOYMENT_TARGET WATCHOS_DEPLOYMENT_TARGET XROS_DEPLOYMENT_TARGET
# What is built for this machine (the bindings generator) is built for the Mac's.
export MACOSX_DEPLOYMENT_TARGET="$MACOS_MINIMUM"

# Run a command with the oldest system of `triple` as the one deployment target in its environment.
for_oldest_system_of() {
  local triple="$1" minimum
  shift
  case "$triple" in
    *-ios*) minimum="IPHONEOS_DEPLOYMENT_TARGET=$IOS_MINIMUM" ;;
    *-tvos*) minimum="TVOS_DEPLOYMENT_TARGET=$TVOS_MINIMUM" ;;
    *-watchos*) minimum="WATCHOS_DEPLOYMENT_TARGET=$WATCHOS_MINIMUM" ;;
    *-visionos*) minimum="XROS_DEPLOYMENT_TARGET=$VISIONOS_MINIMUM" ;;
    *) minimum="MACOSX_DEPLOYMENT_TARGET=$MACOS_MINIMUM" ;;
  esac
  env -u MACOSX_DEPLOYMENT_TARGET "$minimum" "$@"
}

cd "$RUST_ROOT"

build_lib() {
  local triple="$1"
  local features=(--no-default-features --features rust-socket)
  # The library the bindings are read from is built for this machine only.
  local kinds=(--crate-type staticlib)
  case "$triple" in
    *-watchos*) features=(--no-default-features) ;;
    "$HOST_TARGET") kinds=(--crate-type staticlib --crate-type cdylib) ;;
  esac
  local profile
  profile="$(profile_of "$triple")"
  say "building instant-ffi for $triple (profile $profile, ${features[*]})"
  for_oldest_system_of "$triple" cargo rustc -p instant-ffi --lib --profile "$profile" --target "$triple" \
    "${features[@]}" "${kinds[@]}" \
    --config "profile.$profile.lto=false"
}

for triple in "${TARGETS[@]}"; do
  build_lib "$triple"
done

# ---------------------------------------------------------------------------
# Bindings, read from the library just built
# ---------------------------------------------------------------------------

say "building the bindings generator"
cargo build -p instant-ffi-bindgen
# The generator is built for this machine with Cargo's dev profile and no
# --target, so it is always here.
BINDGEN="$TARGET_DIR/debug/instant-ffi-bindgen"
HOST_DYLIB="$TARGET_DIR/$HOST_TARGET/$(profile_of "$HOST_TARGET")/libinstant_ffi.dylib"
for needed in "$BINDGEN" "$HOST_DYLIB"; do
  if [[ ! -e "$needed" ]]; then
    echo "ERROR: missing $needed" >&2
    exit 1
  fi
done

rm -rf "$BINDINGS"
mkdir -p "$BINDINGS/swift" "$BINDINGS/kotlin"
"$BINDGEN" generate "$HOST_DYLIB" --language swift --no-format --out-dir "$BINDINGS/swift"
"$BINDGEN" generate "$HOST_DYLIB" --language kotlin --no-format --out-dir "$BINDINGS/kotlin"
SWIFT_FILE="$BINDINGS/swift/InstantRustBindings.swift"
HEADER="$BINDINGS/swift/InstantRustFFI.h"
MODULEMAP="$BINDINGS/swift/InstantRustFFI.modulemap"
KOTLIN_FILE="$(find "$BINDINGS/kotlin" -name '*.kt' | head -1)"
for needed in "$SWIFT_FILE" "$HEADER" "$MODULEMAP" "${KOTLIN_FILE:-$BINDINGS/kotlin/instant_ffi.kt}"; do
  if [[ ! -s "$needed" ]]; then
    echo "ERROR: the generator did not write $needed" >&2
    ls -R "$BINDINGS" >&2
    exit 1
  fi
done

# The header and its module map sit in a folder named for the module, so
# two frameworks on one header search path never both offer a
# `module.modulemap` at its top.
HEADERS="$STAGE/Headers"
mkdir -p "$HEADERS/InstantRustFFI"
cp "$HEADER" "$HEADERS/InstantRustFFI/InstantRustFFI.h"
cp "$MODULEMAP" "$HEADERS/InstantRustFFI/module.modulemap"

say "type-checking the Swift bindings (Swift 6, complete concurrency checking)"
SWIFT_ERR="$STAGE/swift-typecheck.txt"
if ! xcrun swiftc -typecheck -swift-version 6 -strict-concurrency=complete \
    -I "$HEADERS" "$SWIFT_FILE" 2>"$SWIFT_ERR" || [[ -s "$SWIFT_ERR" ]]; then
  echo "ERROR: the generated Swift bindings do not type-check cleanly in Swift 6:" >&2
  cat "$SWIFT_ERR" >&2
  exit 1
fi

# Every function the header declares: each slice must export every one.
REQUIRED_SYMS=()
while IFS= read -r name; do
  REQUIRED_SYMS+=("_$name")
done < <(grep -oE '(uniffi_instant_ffi_[a-z0-9_]+|ffi_instant_ffi_[a-z0-9_]+)\(' "$HEADER" | tr -d '(' | sort -u)
if [[ "${#REQUIRED_SYMS[@]}" -lt 20 ]]; then
  echo "ERROR: only ${#REQUIRED_SYMS[@]} functions found in $HEADER; the header is not what was expected" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# The framework
# ---------------------------------------------------------------------------

XCFW_ARGS=()
for triple in "${TARGETS[@]}"; do
  LIB="$TARGET_DIR/$triple/$(profile_of "$triple")/libinstant_ffi.a"
  if [[ ! -f "$LIB" ]]; then
    echo "ERROR: missing $LIB" >&2
    exit 1
  fi
  mkdir -p "$STAGE/libs/$triple"
  CLEAN="$STAGE/libs/$triple/libinstant_ffi.a"
  DYLD_FALLBACK_LIBRARY_PATH="$RUST_SYSROOT/lib" \
    "$OBJCOPY" --remove-section=__LLVM,__bitcode --remove-section=__LLVM,__cmdline "$LIB" "$CLEAN"
  # No time of day goes into the library's index: the same compiled library gives the same slice, byte for byte.
  ZERO_AR_DATE=1 xcrun ranlib "$CLEAN" 2>/dev/null
  XCFW_ARGS+=(-library "$CLEAN" -headers "$HEADERS")
done

rm -rf "$OUT_XCFW"
mkdir -p "$PACKAGE"
xcodebuild -create-xcframework "${XCFW_ARGS[@]}" -output "$OUT_XCFW" >/dev/null

rm -rf "$GENERATED_SWIFT"
mkdir -p "$GENERATED_SWIFT"
cp "$SWIFT_FILE" "$GENERATED_SWIFT/InstantRustBindings.swift"

SYMLINKS="$(find "$OUT_XCFW" -type l)"
if [[ -n "$SYMLINKS" ]]; then
  echo "ERROR: symlinks inside $OUT_XCFW:" >&2
  echo "$SYMLINKS" >&2
  exit 1
fi

python3 - "$OUT_XCFW" <<'PY'
import os, pathlib, re, sys
root = pathlib.Path(sys.argv[1])
home = os.environ.get("HOME", "").encode()
needles = [b"/" + b"Users/", b"/" + b"home/"]
if len(home) > 1:
    needles.append(home)
bad = 0
archives = sorted(root.rglob("*.a"))
for archive in archives:
    raw = archive.read_bytes()
    bitcode = raw.count(b"BC\xc0\xde")
    if bitcode:
        print(f"ERROR: {archive} holds {bitcode} LLVM bitcode streams", file=sys.stderr)
        bad += 1
    runs = re.findall(rb"[\x20-\x7e]{6,}", raw)
    paths = [run for run in runs if any(n in run for n in needles)]
    if paths:
        print(f"ERROR: {archive} holds {len(paths)} paths of this machine, the first: {paths[0][:160]!r}", file=sys.stderr)
        bad += 1
if bad:
    sys.exit(1)
print(f"[build_instant_xcframework] no LLVM bitcode and no path of this machine in {len(archives)} slices")
PY

NM_ERR="$STAGE/nm-stderr.txt"
SLICES=0
for slice in "$OUT_XCFW"/*/libinstant_ffi.a; do
  SLICES=$((SLICES + 1))
  NAME="$(basename "$(dirname "$slice")")"
  NM_OUT="$(xcrun nm -gU "$slice" 2>"$NM_ERR")"
  if [[ -s "$NM_ERR" ]]; then
    echo "ERROR: xcrun nm complained about $NAME/libinstant_ffi.a:" >&2
    cat "$NM_ERR" >&2
    exit 1
  fi
  EXPORTED="$(awk '{print $NF}' <<<"$NM_OUT" | sort -u)"
  MISSING="$(comm -23 <(printf '%s\n' "${REQUIRED_SYMS[@]}" | sort -u) <(echo "$EXPORTED"))"
  if [[ -n "$MISSING" ]]; then
    echo "ERROR: $NAME/libinstant_ffi.a does not export:" >&2
    echo "$MISSING" >&2
    exit 1
  fi
  # zlib: defined by no slice (the system has one), called by every slice with the socket and by no Watch slice.
  if grep -qE ' T _(inflate|deflate)$' <<<"$NM_OUT"; then
    echo "ERROR: $NAME/libinstant_ffi.a carries a zlib of its own; it must call the system's" >&2
    exit 1
  fi
  CALLS_ZLIB="$({ xcrun nm -u "$slice" 2>/dev/null || true; } | grep -cx '_inflate' || true)"
  case "$NAME" in
    watchos-*)
      if [[ "$CALLS_ZLIB" -ne 0 ]]; then
        echo "ERROR: $NAME/libinstant_ffi.a calls zlib: a Watch slice has no socket to compress for" >&2
        exit 1
      fi ;;
    *)
      if [[ "$CALLS_ZLIB" -eq 0 ]]; then
        echo "ERROR: $NAME/libinstant_ffi.a does not call zlib: its socket cannot compress" >&2
        exit 1
      fi ;;
  esac
done
if [[ "$SLICES" -ne "${#TARGETS[@]}" ]]; then
  echo "ERROR: ${#TARGETS[@]} slices were built and the framework holds $SLICES" >&2
  exit 1
fi

say "every slice exports the header's ${#REQUIRED_SYMS[@]} functions; xcrun nm wrote nothing to stderr"
say "zlib is the system's in every slice with the socket, and no Watch slice calls it"
say "Swift bindings: $GENERATED_SWIFT/InstantRustBindings.swift"
say "Kotlin bindings: $KOTLIN_FILE"

# ---------------------------------------------------------------------------
# What each slice weighs in an app
# ---------------------------------------------------------------------------

# The framework's folder for `triple`, the SDK it links against and the linker's name for its oldest system.
slice_of() {
  case "$1" in
    aarch64-apple-darwin) echo "macos-arm64 macosx arm64-apple-macos$MACOS_MINIMUM" ;;
    aarch64-apple-ios) echo "ios-arm64 iphoneos arm64-apple-ios$IOS_MINIMUM" ;;
    aarch64-apple-ios-sim) echo "ios-arm64-simulator iphonesimulator arm64-apple-ios$IOS_MINIMUM-simulator" ;;
    aarch64-apple-tvos) echo "tvos-arm64 appletvos arm64-apple-tvos$TVOS_MINIMUM" ;;
    aarch64-apple-tvos-sim) echo "tvos-arm64-simulator appletvsimulator arm64-apple-tvos$TVOS_MINIMUM-simulator" ;;
    aarch64-apple-watchos) echo "watchos-arm64 watchos arm64-apple-watchos$WATCHOS_MINIMUM" ;;
    aarch64-apple-watchos-sim) echo "watchos-arm64-simulator watchsimulator arm64-apple-watchos$WATCHOS_MINIMUM-simulator" ;;
    aarch64-apple-visionos) echo "xros-arm64 xros arm64-apple-xros$VISIONOS_MINIMUM" ;;
    aarch64-apple-visionos-sim) echo "xros-arm64-simulator xrsimulator arm64-apple-xros$VISIONOS_MINIMUM-simulator" ;;
    *) echo "ERROR: no slice is named for $1" >&2; return 1 ;;
  esac
}

# A slice as an app's linker leaves it: one shared library around the functions the bindings call, with what none
# of them reaches stripped, and then its symbols. Close to what an app gains; the static library is mostly objects
# no app links.
EXPORTED_LIST="$STAGE/exported.txt"
printf '%s\n' "${REQUIRED_SYMS[@]}" | sort -u > "$EXPORTED_LIST"
SIZE_ROWS=()
LARGE_WATCH=""
for triple in "${TARGETS[@]}"; do
  read -r NAME SDK LINK_TARGET <<<"$(slice_of "$triple")"
  SLICE="$OUT_XCFW/$NAME/libinstant_ffi.a"
  SHARED="$STAGE/$NAME.dylib"
  # What the Swift package asks the linker for (swift/InstantRustEngine/Package.swift), and what the socket's
  # TLS and HTTP ask of the system.
  LINKS=(-lsqlite3 -liconv)
  case "$triple" in
    *-watchos*) ;;
    "$HOST_TARGET") LINKS+=(-lz -framework CoreFoundation -framework Security -framework SystemConfiguration) ;;
    *) LINKS+=(-lz -framework CoreFoundation -framework Security) ;;
  esac
  LINK_ERR="$STAGE/link-$NAME.txt"
  if ! xcrun --sdk "$SDK" clang -target "$LINK_TARGET" -dynamiclib \
      -Wl,-all_load "$SLICE" -Wl,-dead_strip -Wl,-dead_strip_dylibs -Wl,-exported_symbols_list,"$EXPORTED_LIST" \
      "${LINKS[@]}" -o "$SHARED" 2>"$LINK_ERR"; then
    echo "ERROR: the system linker could not make a library of $NAME/libinstant_ffi.a:" >&2
    cat "$LINK_ERR" >&2
    exit 1
  fi
  LINKED_BYTES="$(stat -f %z "$SHARED")"
  xcrun strip -x "$SHARED" 2>/dev/null
  STRIPPED_BYTES="$(stat -f %z "$SHARED")"
  rm -f "$SHARED"
  SIZE_ROWS+=("$NAME	$(profile_of "$triple")	$(stat -f %z "$SLICE")	$LINKED_BYTES	$STRIPPED_BYTES")
  case "$triple" in
    *-watchos*)
      if [[ "$STRIPPED_BYTES" -gt "$WATCH_LINKED_LIMIT" ]]; then
        LARGE_WATCH="$LARGE_WATCH $NAME ($STRIPPED_BYTES bytes, profile $(profile_of "$triple"))"
      fi ;;
  esac
done

say "built $OUT_XCFW ($SLICES slices); bytes, static as the framework holds it, linked as an app links it:"
{
  printf 'slice\tprofile\tstatic_bytes\tlinked_bytes\tlinked_stripped_bytes\n'
  printf '%s\n' "${SIZE_ROWS[@]}"
} | tee "${SIZES_OUT:-/dev/null}" | awk -F'\t' '
  NR == 1 { printf "    %-26s %-9s %12s %12s %16s\n", $1, $2, "static", "linked", "linked, stripped"; next }
  { printf "    %-26s %-9s %12d %12d %16d\n", $1, $2, $3, $4, $5 }'

if [[ -n "$LARGE_WATCH" ]]; then
  if [[ "$ALLOW_LARGE_WATCH" -eq 1 ]]; then
    say "WARNING: over the Watch's line of $WATCH_LINKED_LIMIT bytes, and allowed:$LARGE_WATCH"
  else
    echo "ERROR: over the Watch's line of $WATCH_LINKED_LIMIT bytes linked and stripped:$LARGE_WATCH" >&2
    echo "       build the Watch slices with the size profile (the default), or pass --allow-large-watch" >&2
    exit 1
  fi
elif [[ "$ALL_APPLE" -eq 1 ]]; then
  say "each Watch slice links to no more than $WATCH_LINKED_LIMIT bytes"
fi
