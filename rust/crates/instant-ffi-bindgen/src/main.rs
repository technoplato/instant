//! `instant-ffi-bindgen generate <libinstant_ffi.dylib> --language swift --out-dir <dir>`
//!
//! UniFFI's own generator, built at the version instant-ffi's scaffolding
//! was built with, so the bindings and the library agree on every checksum.
//! `scripts/build_instant_xcframework.sh` runs it.

fn main() {
    uniffi::uniffi_bindgen_main()
}
