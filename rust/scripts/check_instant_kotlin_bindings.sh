#!/bin/bash
# Compile the generated Kotlin bindings and run them against the library on a JVM.
#
#   rust/scripts/check_instant_kotlin_bindings.sh
#
# It needs what build_instant_xcframework.sh leaves in target/instant-ffi/bindings (the .kt file) and the host
# library beside it, a JDK, the Kotlin compiler's jars and JNA. By default the last two are looked for in a Gradle
# distribution and its cache; name others with KOTLIN_LIB (a folder of kotlin-*.jar) and JNA_JAR.
set -euo pipefail

RUST="$(cd "$(dirname "$0")/.." && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-$RUST/target}"
OUT="$TARGET_DIR/instant-ffi/kotlin-check"
KOTLIN_FILE="$(find "$TARGET_DIR/instant-ffi/bindings/kotlin" -name '*.kt' 2>/dev/null | head -1)"
[[ -n "$KOTLIN_FILE" ]] || { echo "ERROR: no generated Kotlin bindings; run scripts/build_instant_xcframework.sh first" >&2; exit 66; }
# The library the bindings were read from: build_instant_xcframework.sh builds it for this machine. (A search of
# the target folder could find one built for a phone.)
HOST_TRIPLE="$(rustc -vV | awk '/^host:/ { print $2 }')"
DYLIB="${INSTANT_FFI_DYLIB:-$TARGET_DIR/$HOST_TRIPLE/release/libinstant_ffi.dylib}"
[[ -f "$DYLIB" ]] || { echo "ERROR: no $DYLIB; run scripts/build_instant_xcframework.sh first, or set INSTANT_FFI_DYLIB" >&2; exit 66; }

JAVA="${JAVA:-}"
if [[ -z "$JAVA" ]]; then
  for candidate in /opt/homebrew/opt/openjdk@21/bin/java /opt/homebrew/opt/openjdk/bin/java "$(command -v java || true)"; do
    if [[ -x "$candidate" ]] && "$candidate" -version >/dev/null 2>&1; then JAVA="$candidate"; break; fi
  done
fi
[[ -n "$JAVA" ]] || { echo "ERROR: no JDK found; set JAVA" >&2; exit 69; }
KOTLIN_LIB="${KOTLIN_LIB:-$(find "$HOME/.gradle/wrapper/dists" -name 'kotlin-compiler-embeddable-*.jar' 2>/dev/null | sort | tail -1 | xargs -I{} dirname {})}"
[[ -d "$KOTLIN_LIB" ]] || { echo "ERROR: no Kotlin compiler jars found; set KOTLIN_LIB" >&2; exit 69; }
# JNA 5.7 is the first with a library for Apple Silicon. One put in target/instant-ffi/jars is taken first:
#   curl -fsSLO https://repo1.maven.org/maven2/net/java/dev/jna/jna/5.14.0/jna-5.14.0.jar
JNA_JAR="${JNA_JAR:-$(find "$TARGET_DIR/instant-ffi/jars" -name 'jna-5*.jar' 2>/dev/null | sort | tail -1)}"
[[ -n "$JNA_JAR" ]] || JNA_JAR="$(find "$HOME/.gradle/caches" -name 'jna-5*.jar' 2>/dev/null | sort | tail -1)"
[[ -f "$JNA_JAR" ]] || { echo "ERROR: no JNA jar found; set JNA_JAR" >&2; exit 69; }

one() { find "$KOTLIN_LIB" -name "$1" | sort | tail -1; }
STDLIB="$(one 'kotlin-stdlib-[0-9]*.jar')"
COMPILER_CP="$(one 'kotlin-compiler-embeddable-*.jar'):$STDLIB:$(one 'kotlin-script-runtime-*.jar'):$(one 'kotlin-reflect-*.jar'):$(one 'kotlin-daemon-embeddable-*.jar'):$(one 'kotlinx-coroutines-core-jvm-*.jar'):$(one 'annotations-[0-9]*.jar')"

rm -rf "$OUT"
mkdir -p "$OUT/classes" "$OUT/store"
echo "[check_instant_kotlin_bindings] compiling $(basename "$KOTLIN_FILE") ($(wc -l < "$KOTLIN_FILE" | tr -d ' ') lines) and the smoke with $(basename "$(one 'kotlin-compiler-embeddable-*.jar')")"
"$JAVA" -cp "$COMPILER_CP" org.jetbrains.kotlin.cli.jvm.K2JVMCompiler \
  -no-stdlib -no-reflect \
  -classpath "$STDLIB:$JNA_JAR" -d "$OUT/classes" \
  "$KOTLIN_FILE" "$RUST/crates/instant-ffi/kotlin-smoke/Smoke.kt"
echo "[check_instant_kotlin_bindings] running the smoke against $DYLIB with $(basename "$JNA_JAR") on $("$JAVA" -version 2>&1 | head -1)"
"$JAVA" -Djna.library.path="$(dirname "$DYLIB")" --enable-native-access=ALL-UNNAMED \
  -cp "$OUT/classes:$STDLIB:$JNA_JAR" SmokeKt "$OUT/store/store.sqlite"
