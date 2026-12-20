#!/usr/bin/env bash
# Which Cargo profile each slice of the framework is built with, as build_instant_xcframework.sh plans it.
# It compiles nothing: every case asks the script for its plan (--print-plan) and reads it.
#
#   scripts/tests/build_instant_xcframework_plan_test.sh
set -uo pipefail

SCRIPT="$(cd "$(dirname "$0")/.." && pwd)/build_instant_xcframework.sh"
FAILED=0

# plan <arguments...>: the script's plan, one "triple profile" line a slice.
plan() { "$SCRIPT" "$@" --print-plan 2>&1; }

# expect <what> <plan> <triple> <profile>
expect() {
  local what="$1" plan="$2" triple="$3" profile="$4" found
  found="$(awk -v triple="$triple" '$1 == triple { print $2 }' <<<"$plan")"
  if [[ "$found" != "$profile" ]]; then
    echo "FAILED: $what: $triple is built with '${found:-nothing}', expected '$profile'"
    FAILED=1
  fi
}

# expect_count <what> <plan> <slices>
expect_count() {
  local what="$1" plan="$2" slices="$3" found
  found="$(grep -c -E '^aarch64-apple-[a-z-]+ [a-z-]+$' <<<"$plan" || true)"
  if [[ "$found" != "$slices" ]]; then
    echo "FAILED: $what: the plan names $found slices, expected $slices"
    echo "$plan" | sed 's/^/    /'
    FAILED=1
  fi
}

SPEED=(aarch64-apple-darwin aarch64-apple-ios aarch64-apple-ios-sim aarch64-apple-tvos aarch64-apple-tvos-sim
  aarch64-apple-visionos aarch64-apple-visionos-sim)
WATCH=(aarch64-apple-watchos aarch64-apple-watchos-sim)

# With nothing said, a Watch slice is built for size and every other for speed.
PLAN="$(plan --all-apple)"
expect_count "the nine slices" "$PLAN" 9
for triple in "${SPEED[@]}"; do expect "the nine slices" "$PLAN" "$triple" release; done
for triple in "${WATCH[@]}"; do expect "the nine slices" "$PLAN" "$triple" ffi-size; done

# This machine's slice alone is built for speed.
PLAN="$(plan)"
expect_count "this machine's slice" "$PLAN" 1
expect "this machine's slice" "$PLAN" aarch64-apple-darwin release

# A named profile is every slice's.
PLAN="$(plan --all-apple --profile ffi-size)"
expect_count "--profile ffi-size" "$PLAN" 9
for triple in "${SPEED[@]}" "${WATCH[@]}"; do expect "--profile ffi-size" "$PLAN" "$triple" ffi-size; done
PLAN="$(plan --all-apple --profile release)"
for triple in "${SPEED[@]}" "${WATCH[@]}"; do expect "--profile release" "$PLAN" "$triple" release; done

# The Watch's can be named alone, and beside the others'.
PLAN="$(plan --all-apple --watch-profile release)"
for triple in "${SPEED[@]}" "${WATCH[@]}"; do expect "--watch-profile release" "$PLAN" "$triple" release; done
PLAN="$(plan --all-apple --profile ffi-size --watch-profile release)"
for triple in "${SPEED[@]}"; do expect "--profile ffi-size --watch-profile release" "$PLAN" "$triple" ffi-size; done
for triple in "${WATCH[@]}"; do expect "--profile ffi-size --watch-profile release" "$PLAN" "$triple" release; done

if [[ "$FAILED" -ne 0 ]]; then
  echo "build_instant_xcframework_plan_test: FAILED"
  exit 1
fi
echo "build_instant_xcframework_plan_test: every plan is as expected"
