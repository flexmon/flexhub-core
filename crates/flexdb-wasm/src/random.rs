//! Randomness on wasm64. getrandom's JS backends only build for wasm32, so this
//! module provides `crypto.getRandomValues` (window and workers) through
//! getrandom's custom-backend hooks, for both getrandom 0.2 and 0.3.

use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = crypto, js_name = getRandomValues, catch)]
    fn get_random_values(buf: &js_sys::Uint8Array) -> Result<JsValue, JsValue>;
}

/// Fill `dest` with cryptographically secure random bytes. getRandomValues takes at
/// most 64 KiB per call and can't write into shared memory, so it fills a JS-owned
/// buffer that is then copied in.
fn fill(dest: &mut [u8]) -> Result<(), ()> {
    for chunk in dest.chunks_mut(65536) {
        let tmp = js_sys::Uint8Array::new_with_length(chunk.len() as u32);
        get_random_values(&tmp).map_err(|_| ())?;
        tmp.copy_to(chunk);
    }
    Ok(())
}

/// getrandom 0.3 custom backend (selected by `--cfg getrandom_backend="custom"`).
///
/// # Safety
/// getrandom passes a valid, writable `dest` of `len` bytes.
#[no_mangle]
unsafe extern "Rust" fn __getrandom_v03_custom(dest: *mut u8, len: usize) -> Result<(), getrandom_03::Error> {
    let dest = unsafe { core::slice::from_raw_parts_mut(dest, len) };
    fill(dest).map_err(|_| getrandom_03::Error::UNSUPPORTED)
}

fn fill_02(dest: &mut [u8]) -> Result<(), getrandom_02::Error> {
    fill(dest).map_err(|_| getrandom_02::Error::UNSUPPORTED)
}

getrandom_02::register_custom_getrandom!(fill_02);
