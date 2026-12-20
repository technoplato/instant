#!/usr/bin/env bash
# Measure what instant-ffi weighs when built for size, on four targets.
#
#   scripts/measure_instant_ffi_sizes.sh [--profile ffi-size] [--out sizes.tsv]
#
# Profile `ffi-size` (rust/Cargo.toml): opt-level "z", one codegen unit, no
# LTO, panics unwind (UniFFI turns a panic into an error for the host).
#
#   target                    how it is built
#   aarch64-apple-darwin      its own socket, Apple's SQLite
#   aarch64-apple-ios         its own socket, Apple's SQLite
#   aarch64-apple-watchos     host transport only (no socket, no rustls or ring,
#                             no zlib), Apple's SQLite
#   aarch64-linux-android     its own socket, SQLite compiled in
#
# Three numbers a target, in bytes:
#   staticlib   libinstant_ffi.a, what a framework carries: every object of
#               every dependency, most of it never linked into an app.
#   linked      the shared library the linker makes of it, dead code
#               stripped: close to what an app gains. rustc makes no shared
#               library for a Watch target, so there the system linker makes
#               one of the static library, keeping every function the
#               bindings call and stripping what none of them reaches.
#   stripped    that library with its symbol table removed.
#
# It also lists, for the Watch build, any of the socket's crates (rustls,
# ring, flate2 and the rest) and reqwest that Cargo would still compile:
# there must be none.
#
# It compiles for minutes: on a shared build machine, run it through that machine's build queue.
set -euo pipefail

RUST_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROFILE="ffi-size"
OUT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) PROFILE="$2"; shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    -h|--help) sed -n '2,26p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1 (see --help)" >&2; exit 64 ;;
  esac
done

TARGET_DIR="${CARGO_TARGET_DIR:-$RUST_ROOT/target}"
cd "$RUST_ROOT"
# The oldest systems the Swift package names, as build_instant_xcframework.sh builds for, and as it does: only
# the target's own is in the environment while it is built (clang refuses to choose between two).
MACOS_MINIMUM="${MACOSX_DEPLOYMENT_TARGET:-14.0}"
IOS_MINIMUM="${IPHONEOS_DEPLOYMENT_TARGET:-16.0}"
WATCHOS_MINIMUM="${WATCHOS_DEPLOYMENT_TARGET:-9.0}"
unset MACOSX_DEPLOYMENT_TARGET IPHONEOS_DEPLOYMENT_TARGET WATCHOS_DEPLOYMENT_TARGET
for_oldest_system_of() {
  local triple="$1"
  shift
  case "$triple" in
    *-ios*) env "IPHONEOS_DEPLOYMENT_TARGET=$IOS_MINIMUM" "$@" ;;
    *-watchos*) env "WATCHOS_DEPLOYMENT_TARGET=$WATCHOS_MINIMUM" "$@" ;;
    *-apple-darwin) env "MACOSX_DEPLOYMENT_TARGET=$MACOS_MINIMUM" "$@" ;;
    *) "$@" ;;
  esac
}
say() { echo "[measure_instant_ffi_sizes] $*"; }

# The Android linker and C compiler come from the NDK.
NDK="${ANDROID_NDK_HOME:-}"
if [[ -z "$NDK" ]]; then
  NDK="$(ls -d "${ANDROID_HOME:-$HOME/Library/Android/sdk}"/ndk/* 2>/dev/null | sort -V | tail -1 || true)"
fi
NDK_BIN=""
if [[ -n "$NDK" ]]; then
  NDK_BIN="$(ls -d "$NDK"/toolchains/llvm/prebuilt/*/bin 2>/dev/null | head -1 || true)"
fi

features_of() {
  case "$1" in
    *-watchos*) echo "--no-default-features" ;;
    *-apple-*) echo "--no-default-features --features rust-socket" ;;
    *) echo "" ;;
  esac
}

# The Watch's shared library, made by the system linker from the static one.
link_for_watch() {
  local dir="$1" shared="$2" exported="$1/instant-ffi-exported.txt"
  # nm ends with an error when one member of the library holds no symbol; its list is still whole.
  { xcrun nm -gU "$dir/libinstant_ffi.a" 2>/dev/null || true; } \
    | awk 'NF == 3 && $2 == "T" && ($3 ~ /^_uniffi_instant_ffi_/ || $3 ~ /^_ffi_instant_ffi_/) { print $3 }' \
    | sort -u > "$exported"
  if [[ ! -s "$exported" ]]; then
    echo "ERROR: the Watch library exports no function of the bindings" >&2
    exit 1
  fi
  rm -f "$dir/$shared"
  xcrun --sdk watchos clang -target "arm64-apple-watchos$WATCHOS_MINIMUM" -dynamiclib \
    -Wl,-all_load "$dir/libinstant_ffi.a" -Wl,-dead_strip -Wl,-exported_symbols_list,"$exported" \
    -lsqlite3 -liconv -o "$dir/$shared"
  say "the Watch's shared library was linked by the system linker around $(wc -l < "$exported" | tr -d ' ') functions of the bindings"
}

ROWS=()
measure() {
  local triple="$1" shared="$2"
  local features
  features="$(features_of "$triple")"
  say "building for $triple (profile $PROFILE${features:+, $features})"
  local kinds="--crate-type staticlib --crate-type cdylib"
  case "$triple" in *-watchos*) kinds="--crate-type staticlib" ;; esac
  # shellcheck disable=SC2086
  for_oldest_system_of "$triple" cargo rustc -p instant-ffi --lib --profile "$PROFILE" --target "$triple" $features \
    $kinds \
    --config "profile.$PROFILE.lto=false"
  local dir="$TARGET_DIR/$triple/$PROFILE"
  case "$triple" in *-watchos*) link_for_watch "$dir" "$shared" ;; esac
  local static_bytes linked_bytes stripped_bytes stripped="$dir/$shared.stripped"
  static_bytes="$(stat -f %z "$dir/libinstant_ffi.a")"
  linked_bytes="$(stat -f %z "$dir/$shared")"
  cp "$dir/$shared" "$stripped"
  case "$triple" in
    *-android*) "$NDK_BIN/llvm-strip" "$stripped" ;;
    *) xcrun strip -x "$stripped" 2>/dev/null ;;
  esac
  stripped_bytes="$(stat -f %z "$stripped")"
  rm -f "$stripped"
  ROWS+=("$triple	${features:-default features}	$static_bytes	$linked_bytes	$stripped_bytes")
}

measure aarch64-apple-darwin libinstant_ffi.dylib
measure aarch64-apple-ios libinstant_ffi.dylib

# The Watch build must compile no TLS and no socket library.
WATCH_NETWORK="$(cargo tree -p instant-ffi --no-default-features --target aarch64-apple-watchos -e normal --prefix none 2>/dev/null \
  | awk '{print $1}' | sort -u | grep -E '^(tokio-tungstenite|tokio-rustls|rustls|ring|reqwest|hyper|h2|webpki-roots|flate2|libz-sys)$' || true)"
if [[ -n "$WATCH_NETWORK" ]]; then
  echo "ERROR: the Watch build still compiles: $(echo "$WATCH_NETWORK" | tr '\n' ' ')" >&2
  exit 1
fi
say "the Watch build compiles none of tokio-tungstenite, tokio-rustls, rustls, ring, reqwest, hyper, h2, webpki-roots, flate2, libz-sys"
measure aarch64-apple-watchos libinstant_ffi.dylib

if [[ -z "$NDK_BIN" || ! -x "$NDK_BIN/aarch64-linux-android24-clang" ]]; then
  echo "ERROR: no Android NDK found (looked in ANDROID_NDK_HOME and ~/Library/Android/sdk/ndk): android not measured" >&2
  exit 1
fi
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$NDK_BIN/aarch64-linux-android24-clang"
export CC_aarch64_linux_android="$NDK_BIN/aarch64-linux-android24-clang"
export AR_aarch64_linux_android="$NDK_BIN/llvm-ar"
measure aarch64-linux-android libinstant_ffi.so

{
  printf 'target\tfeatures\tstaticlib_bytes\tlinked_bytes\tstripped_bytes\n'
  printf '%s\n' "${ROWS[@]}"
} | tee "${OUT:-/dev/null}" | awk -F'\t' '
  NR == 1 { printf "%-26s %-44s %12s %12s %12s\n", $1, $2, "staticlib", "linked", "stripped"; next }
  { printf "%-26s %-44s %9.2f MB %9.2f MB %9.2f MB\n", $1, $2, $3 / 1048576, $4 / 1048576, $5 / 1048576 }'
say "rustc $(rustc --version | awk '{print $2}'), profile $PROFILE; MB is 1,048,576 bytes"
