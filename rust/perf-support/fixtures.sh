# Sourced by rust/perf and rust/mem: the live-line fixtures both run against.
#
#   ensure_fixtures <fixtures dir> <kept dir> <lines>...
#
# A size is generated once and kept under <kept dir>/<lines>. A kept one whose hash is not the pinned one
# (protocol/fixtures/live-line/pins.json) is made again, so a run never measures frames other than the pinned ones.

pin_for() {
  node -e '
    const pins = JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"));
    const key = Object.keys(pins.sizes).find((k) => k.startsWith(process.argv[2] + "x"));
    if (!key) { console.error(`no pinned size of ${process.argv[2]} lines in pins.json`); process.exit(1); }
    console.log(key.split("x")[1] + " " + pins.sizes[key]);
  ' "$1/pins.json" "$2"
}

ensure_fixtures() {
  local fixtures="$1" kept="$2" lines steps pin have
  shift 2
  mkdir -p "$kept"
  for lines in "$@"; do
    read -r steps pin < <(pin_for "$fixtures" "$lines")
    have="$(node -e 'try { console.log(JSON.parse(require("fs").readFileSync(process.argv[1], "utf8")).sha256) } catch { console.log("") }' "$kept/$lines/manifest.json")"
    if [[ "$have" != "$pin" ]]; then
      rm -rf "${kept:?}/$lines"
      node "$fixtures/generate.mjs" --out "$kept/$lines" --lines "$lines" --steps "$steps" >/dev/null
    fi
  done
}
