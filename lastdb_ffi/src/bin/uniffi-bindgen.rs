//! Host UniFFI CLI. The iOS simulator job writes Swift bindings with it.
//! An app does not link this binary.

fn main() {
    uniffi::uniffi_bindgen_main();
}
