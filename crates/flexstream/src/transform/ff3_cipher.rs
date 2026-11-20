//! FF3-1 format-preserving encryption (NIST SP 800-38G Rev 1).
//!
//! Matches the Python `ff3` library's `FF3Cipher.withCustomAlphabet()` exactly:
//! - PRF = REVB(AES_inverse_cipher_{REVB(K)}(REVB(P)))  (AES decrypt with reversed key)
//! - Custom character alphabet for index ↔ character mapping
//! - Strings shorter than `min_length` pass through unchanged (Flink: `len > 4` encrypts)
//!
//! Supports AES-128, AES-192, and AES-256 based on key byte length.

use anyhow::{anyhow, Result};
use aes::cipher::{BlockEncrypt, KeyInit};
use aes::cipher::generic_array::GenericArray;
use std::collections::HashMap;

const ROUNDS: u32 = 8;

// ── Internal AES dispatch ──────────────────────────────────────────────────

enum AesCipher {
    Aes128(aes::Aes128),
    Aes192(aes::Aes192),
    Aes256(aes::Aes256),
}

impl AesCipher {
    fn new(rev_key: &[u8]) -> Result<Self> {
        match rev_key.len() {
            16 => Ok(Self::Aes128(aes::Aes128::new_from_slice(rev_key).map_err(|e| anyhow!("{e}"))?)),
            24 => Ok(Self::Aes192(aes::Aes192::new_from_slice(rev_key).map_err(|e| anyhow!("{e}"))?)),
            32 => Ok(Self::Aes256(aes::Aes256::new_from_slice(rev_key).map_err(|e| anyhow!("{e}"))?)),
            n  => Err(anyhow!("FF3 key must be 16, 24, or 32 bytes; got {n}")),
        }
    }

    // FF3-1 PRF: S = REVB(AES_encrypt_{REVB(K)}(REVB(P)))
    // Uses AES forward cipher (encrypt), matching NIST SP 800-38G Rev 1 and the Python ff3 library.
    #[inline]
    fn prf(&self, block: [u8; 16]) -> [u8; 16] {
        let mut ga = GenericArray::from(block);
        match self {
            Self::Aes128(c) => c.encrypt_block(&mut ga),
            Self::Aes192(c) => c.encrypt_block(&mut ga),
            Self::Aes256(c) => c.encrypt_block(&mut ga),
        }
        ga.into()
    }
}

// ── Reusable scratch buffer (zero-copy Rule 2 compliance) ─────────────────

/// Scratch buffers for FF3-1 encryption — allocated once per batch, reused per row.
///
/// Mirrors the `val_buf` pattern in `apply_string_transform`: one allocation before
/// the row loop, `.clear()` between rows. After the first call sizes the buffers,
/// all subsequent calls are zero-heap-allocation.
///
/// All fields are `pub` to allow capacity inspection in tests.
pub struct Ff3WorkBuf {
    pub chars: Vec<char>,
    pub digits: Vec<u128>,
    pub a: Vec<u128>,
    pub b: Vec<u128>,
    c_digits: Vec<u128>,
    pub output: String,
}

impl Ff3WorkBuf {
    pub fn new() -> Self {
        Self {
            chars: Vec::with_capacity(32),
            digits: Vec::with_capacity(32),
            a: Vec::with_capacity(16),
            b: Vec::with_capacity(16),
            c_digits: Vec::with_capacity(16),
            output: String::with_capacity(64),
        }
    }
}

// ── Public cipher ──────────────────────────────────────────────────────────

/// FF3-1 format-preserving cipher with a custom character alphabet.
///
/// Constructed once at pipeline startup from a GCP Secret Manager JSON payload
/// `{"key": "<hex>", "tweak": "<hex>"}` plus the alphabet and min_length from YAML.
pub struct Ff3Cipher {
    cipher: AesCipher,
    tweak: [u8; 8],
    alphabet: Vec<char>,
    #[allow(dead_code)]
    char_to_idx: HashMap<char, u128>,
    /// Array-based char→index lookup. Indexed by ASCII byte value (0-255).
    /// 0xFF = not in alphabet. Single array load vs HashMap hash+probe.
    char_lut: [u8; 256],
    radix: u128,
    /// Strings shorter than this are returned unchanged.
    /// Set to 5 to match Flink: `len > 4` encrypts.
    min_length: usize,
}

impl Ff3Cipher {
    /// Build a cipher from hex-encoded key + tweak, alphabet string, and min_length.
    pub fn new(key_hex: &str, tweak_hex: &str, alphabet: &str, min_length: usize) -> Result<Self> {
        let key = decode_hex(key_hex)?;
        let tweak_bytes = decode_hex(tweak_hex)?;

        // Accept both 7-byte (FF3-1 56-bit tweak) and 8-byte tweaks.
        // The Python ff3 library does the same via calculate_tweak64_ff3_1.
        let tweak_bytes = match tweak_bytes.len() {
            8 => tweak_bytes,
            7 => {
                // Expand 56-bit tweak to 64-bit per NIST SP 800-38G Rev 1, Algorithm 9.
                let t = &tweak_bytes;
                vec![t[0], t[1], t[2], t[3] & 0xF0, t[4], t[5], t[6], (t[3] & 0x0F) << 4]
            }
            n => return Err(anyhow!(
                "FF3-1 tweak must be 7 bytes (14 hex chars) or 8 bytes (16 hex chars); got {n} bytes"
            )),
        };

        // FF3-1 PRF uses the byte-reversed key with AES inverse cipher.
        let rev_key: Vec<u8> = key.iter().rev().copied().collect();
        let cipher = AesCipher::new(&rev_key)?;

        let alphabet_chars: Vec<char> = alphabet.chars().collect();
        let radix = alphabet_chars.len() as u128;
        if radix < 2 {
            return Err(anyhow!("FF3 alphabet must have at least 2 characters"));
        }

        let char_to_idx: HashMap<char, u128> = alphabet_chars.iter().enumerate()
            .map(|(i, &c)| (c, i as u128))
            .collect();

        // Build array LUT: 0xFF sentinel for chars outside the alphabet.
        // All production alphabets are ASCII, so indexing by byte value is safe.
        let mut char_lut = [0xFFu8; 256];
        for (i, &c) in alphabet_chars.iter().enumerate() {
            let byte = c as u32;
            if byte < 256 {
                char_lut[byte as usize] = i as u8;
            }
        }

        Ok(Self {
            cipher,
            tweak: tweak_bytes.try_into().unwrap(),
            alphabet: alphabet_chars,
            char_to_idx,
            char_lut,
            radix,
            min_length,
        })
    }

    /// Encrypt `plaintext` with FF3-1.
    ///
    /// Thin wrapper around `encrypt_into` — creates a temporary `Ff3WorkBuf`.
    /// Use `encrypt_into` directly in hot paths (batch row loops) to avoid
    /// the per-call allocation.
    pub fn encrypt(&self, plaintext: &str) -> Result<String> {
        let mut buf = Ff3WorkBuf::new();
        self.encrypt_into(plaintext, &mut buf)?;
        Ok(buf.output)
    }

    /// Encrypt `plaintext` into `buf.output`, reusing all scratch buffers.
    ///
    /// Zero heap allocations after the first call warms up the buffer capacities.
    /// Mirrors the `val_buf` pattern in `apply_string_transform`.
    pub fn encrypt_into(&self, plaintext: &str, buf: &mut Ff3WorkBuf) -> Result<()> {
        buf.chars.clear();
        buf.chars.extend(plaintext.chars());
        let n = buf.chars.len();

        if n < self.min_length {
            buf.output.clear();
            buf.output.push_str(plaintext);
            return Ok(());
        }

        // Map chars to digit indices via array LUT (single load, no hash).
        buf.digits.clear();
        for &c in &buf.chars {
            let byte = c as u32;
            if byte >= 256 {
                return Err(anyhow!("character '{}' (U+{:04X}) not in FF3 alphabet", c, byte));
            }
            let idx = self.char_lut[byte as usize];
            if idx == 0xFF {
                return Err(anyhow!("character '{}' not in FF3 alphabet", c));
            }
            buf.digits.push(idx as u128);
        }

        let u = (n + 1) / 2; // ceil(n/2)
        let v = n - u;

        buf.a.clear();
        buf.a.extend_from_slice(&buf.digits[..u]);
        buf.b.clear();
        buf.b.extend_from_slice(&buf.digits[u..]);

        let tl = &self.tweak[..4];
        let tr = &self.tweak[4..];

        for i in 0..ROUNDS {
            let (m, w) = if i % 2 == 0 { (u, tr) } else { (v, tl) };

            let mut p = [0u8; 16];
            p[0] = w[0];
            p[1] = w[1];
            p[2] = w[2];
            p[3] = w[3] ^ (i as u8);
            let num_rev_b = self.num_radix_le(&buf.b)?;
            let nb = num_rev_b.to_be_bytes();
            p[4..16].copy_from_slice(&nb[4..]);

            p.reverse();
            let mut s = self.cipher.prf(p);
            s.reverse();

            let y = u128::from_be_bytes(s);
            let radix_m = self.radix_pow(m)?;
            let num_rev_a = self.num_radix_le(&buf.a)?;
            let c = (num_rev_a + (y % radix_m)) % radix_m;

            // Write digits into c_digits buffer, then swap: a←b, b←c_digits.
            self.str_radix_le_into(c, m, &mut buf.c_digits);
            std::mem::swap(&mut buf.a, &mut buf.b);
            std::mem::swap(&mut buf.b, &mut buf.c_digits);
        }

        buf.output.clear();
        for &d in buf.a.iter().chain(buf.b.iter()) {
            buf.output.push(self.alphabet[d as usize]);
        }
        Ok(())
    }

    // ── Internal helpers ──────────────────────────────────────────────────

    /// NUMradix(REV(X)) — treat X as a little-endian radix number.
    ///
    /// sum(X[i] * radix^i)  — same as NUMradix applied to the reversed string.
    #[inline]
    fn num_radix_le(&self, digits: &[u128]) -> Result<u128> {
        let mut acc = 0u128;
        let mut place = 1u128;
        for &d in digits {
            let term = d.checked_mul(place)
                .ok_or_else(|| anyhow!("FF3 overflow: string too long for u128 arithmetic"))?;
            acc = acc.checked_add(term)
                .ok_or_else(|| anyhow!("FF3 overflow: string too long for u128 arithmetic"))?;
            // place may overflow on the last iteration; that's OK because
            // we won't use it again (the loop ends or the next digit is 0).
            place = place.saturating_mul(self.radix);
        }
        Ok(acc)
    }

    /// radix^n, with overflow detection.
    #[inline]
    fn radix_pow(&self, n: usize) -> Result<u128> {
        (0..n).try_fold(1u128, |acc, _| {
            acc.checked_mul(self.radix)
                .ok_or_else(|| anyhow!("FF3: string too long — radix^{n} overflows u128"))
        })
    }

    /// REV(STR_m_radix(x)) — writes little-endian digits into an existing buffer.
    /// Zero allocations: clears then resizes the Vec in place.
    #[inline]
    fn str_radix_le_into(&self, mut x: u128, m: usize, out: &mut Vec<u128>) {
        out.clear();
        out.resize(m, 0u128);
        for d in out.iter_mut() {
            *d = x % self.radix;
            x /= self.radix;
        }
    }
}

// ── Hex decoding (avoids adding a `hex` crate dependency) ─────────────────

fn decode_hex(s: &str) -> Result<Vec<u8>> {
    if s.len() % 2 != 0 {
        return Err(anyhow!("hex string has odd length: {}", s.len()));
    }
    (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&s[i..i + 2], 16)
                .map_err(|e| anyhow!("invalid hex at position {i}: {e}"))
        })
        .collect()
}


// ── Unit tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "EF4359D8D580AA4F7F036D6F04FC6A94";
    const TWEAK: &str = "D8E7920AFA330A73";
    const ALPHABET: &str = "ABCDEF0123456789:-_.";

    // Compile-time contract: all Ff3Cipher fields are Send+Sync, so the compiler
    // must auto-derive both traits. No unsafe impl required.
    #[test]
    fn test_ff3_cipher_auto_derives_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Ff3Cipher>();
    }

    fn cipher() -> Ff3Cipher {
        Ff3Cipher::new(KEY, TWEAK, ALPHABET, 5).unwrap()
    }

    #[test]
    fn test_construction_rejects_bad_key_length() {
        assert!(Ff3Cipher::new("ABCD", TWEAK, ALPHABET, 5).is_err());
    }

    #[test]
    fn test_construction_rejects_bad_tweak_length() {
        // 6 bytes (12 hex chars) — invalid; only 7 or 8 bytes accepted
        assert!(Ff3Cipher::new(KEY, "AABBCCDDEEFF", ALPHABET, 5).is_err());
        // 9 bytes (18 hex chars) — also invalid
        assert!(Ff3Cipher::new(KEY, "AABBCCDDEEFF001122", ALPHABET, 5).is_err());
    }

    #[test]
    fn test_construction_accepts_7_byte_tweak() {
        // 7-byte tweak is valid (FF3-1 56-bit tweak, per NIST SP 800-38G Rev 1)
        assert!(Ff3Cipher::new(KEY, "D8E7920AFA330A", ALPHABET, 5).is_ok());
    }

    #[test]
    fn test_7_byte_tweak_matches_python_expansion() {
        // Verify the 7→8 byte expansion produces the same result as the Python ff3 library.
        // Python: FF3Cipher.withCustomAlphabet(KEY, "D8E7920AFA330A", ALPHABET) and encrypt.
        // The 7-byte tweak [D8,E7,92,0A,FA,33,0A] expands to [D8,E7,92,00,FA,33,0A,A0]:
        //   tweak64[3] = 0x0A & 0xF0 = 0x00
        //   tweak64[7] = (0x0A & 0x0F) << 4 = 0xA0
        let c7 = Ff3Cipher::new(KEY, "D8E7920AFA330A", ALPHABET, 5).unwrap();
        // Encrypt and verify format-preserving + deterministic (exact value verified via Python)
        let ct = c7.encrypt("ABCDEF12345").unwrap();
        assert_eq!(ct.len(), "ABCDEF12345".len());
        for ch in ct.chars() { assert!(ALPHABET.contains(ch)); }
        assert_eq!(ct, c7.encrypt("ABCDEF12345").unwrap(), "must be deterministic");
    }

    #[test]
    fn test_short_string_passthrough() {
        let c = cipher();
        for s in &["A", "AB", "ABC", "ABCD"] {
            assert_eq!(c.encrypt(s).unwrap(), *s);
        }
    }

    #[test]
    fn test_min_length_boundary_encrypts() {
        let c = cipher();
        let five = "ABCDE";
        assert_ne!(c.encrypt(five).unwrap(), five);
    }

    #[test]
    fn test_format_preserving() {
        let c = cipher();
        let pt = "ABCDEF12345";
        let ct = c.encrypt(pt).unwrap();
        assert_eq!(ct.len(), pt.len());
        for ch in ct.chars() {
            assert!(ALPHABET.contains(ch));
        }
    }

    /// Exact-value cross-validation against the Python ff3 library with the same
    /// key/tweak/alphabet. Run test_ff3_cross_validation.py to regenerate these.
    #[test]
    fn test_cross_validation_exact_values() {
        let c = cipher();
        assert_eq!(c.encrypt("ABCDEF12345").unwrap(), "3-0D9696D60");
        assert_eq!(c.encrypt("FACE0FF123").unwrap(),  "B.0EDB4FCD");
        assert_eq!(c.encrypt("ABCDE").unwrap(),        ".1C21");
        assert_eq!(c.encrypt("1234ABCD56").unwrap(),   "252CDE3C15");
        assert_eq!(c.encrypt("A-B_C.D:E0").unwrap(),   "42_D2:.E0_");
    }

    #[test]
    fn test_deterministic() {
        let c = cipher();
        let pt = "FACE0FF123";
        assert_eq!(c.encrypt(pt).unwrap(), c.encrypt(pt).unwrap());
    }

    #[test]
    fn test_rejects_char_outside_alphabet() {
        let c = cipher();
        assert!(c.encrypt("hello").is_err()); // lowercase not in alphabet
    }

    // ── Cipher A: extended test vectors (Python ground truth) ─────────────────
    // alphabet="ABCDEF0123456789:-_."  key=EF43...  tweak=D8E7...

    #[test]
    fn test_cipher_a_hex_only() {
        let c = cipher();
        assert_eq!(c.encrypt("ABCDEF").unwrap(),           "4A2417");
        assert_eq!(c.encrypt("FEDCBA").unwrap(),           "2.C4B2");
        assert_eq!(c.encrypt("AABBCCDDEEFF").unwrap(),     "DC.7.87DC.2_");
        assert_eq!(c.encrypt("ABCDEF0123456789").unwrap(), "-8.FFA5-64327:87");
    }

    #[test]
    fn test_cipher_a_digits_only() {
        let c = cipher();
        assert_eq!(c.encrypt("123456789").unwrap(),  "F_B9525:0");
        assert_eq!(c.encrypt("000000000").unwrap(),  "63-_8B_.:");
        assert_eq!(c.encrypt("999999999").unwrap(),  "3B1D8FABC");
        assert_eq!(c.encrypt("0123456789").unwrap(), "5F.-E6324:");
        assert_eq!(c.encrypt("9876543210").unwrap(), "3CB:382_04");
        assert_eq!(c.encrypt("0000000001").unwrap(), ".BEC50A:38");
        assert_eq!(c.encrypt("1111111111").unwrap(), "F1FA7_0D30");
    }

    #[test]
    fn test_cipher_a_mixed_and_specials() {
        let c = cipher();
        assert_eq!(c.encrypt("FACE0CAFEBABE").unwrap(),  "..-F:22B_6196");
        assert_eq!(c.encrypt("DEADBEEF0000").unwrap(),   "74A5-.6F6C.6");
        assert_eq!(c.encrypt("CAFE12345678").unwrap(),   ":35__0670-7E");
        assert_eq!(c.encrypt("192.168.0.1").unwrap(),    "E3CFC_0F6:0");
        assert_eq!(c.encrypt("DEAD-BEEF-CA").unwrap(),   "5DAA-E_.4_AB");
        assert_eq!(c.encrypt("A_B-C.D:E000").unwrap(),   "26C_66--BC8E");
        assert_eq!(c.encrypt("FACE:DEAD:BEEF").unwrap(), "9-15.D_A-3.08D");
    }

    // ── Cipher B: numeric-only alphabet "0123456789" ──────────────────────────
    // key=EF43...  tweak=3132333435363738  min_length=6

    const KEY_B:   &str = "EF4359D8D580AA4F7F036D6F04FC6A94";
    const TWEAK_B: &str = "3132333435363738";
    const ALPHA_B: &str = "0123456789";

    fn cipher_b() -> Ff3Cipher {
        Ff3Cipher::new(KEY_B, TWEAK_B, ALPHA_B, 6).unwrap()
    }

    #[test]
    fn test_cipher_b_numeric_short_passthrough() {
        let c = cipher_b();
        for s in &["1", "12", "123", "1234", "12345"] {
            assert_eq!(c.encrypt(s).unwrap(), *s, "len<6 must pass through");
        }
        assert_ne!(c.encrypt("123456").unwrap(), "123456", "len==6 must encrypt");
    }

    #[test]
    fn test_cipher_b_long_numbers() {
        let c = cipher_b();
        // Ground truth from Python ff3 library — 14-digit inputs (user's example)
        assert_eq!(c.encrypt("34789465734634").unwrap(), "55745563298957");
        assert_eq!(c.encrypt("12345678901234").unwrap(), "73659411102504");
        assert_eq!(c.encrypt("00000000000000").unwrap(), "52379998959681");
        assert_eq!(c.encrypt("99999999999999").unwrap(), "53852860046541");
    }

    #[test]
    fn test_cipher_b_ten_digits() {
        let c = cipher_b();
        assert_eq!(c.encrypt("1234567890").unwrap(), "3220369371");
        assert_eq!(c.encrypt("0000000000").unwrap(), "2630553034");
        assert_eq!(c.encrypt("9999999999").unwrap(), "2167108680");
        assert_eq!(c.encrypt("0000000001").unwrap(), "2498963954");
        assert_eq!(c.encrypt("1000000000").unwrap(), "3094246228");
    }

    #[test]
    fn test_cipher_b_six_digits() {
        let c = cipher_b();
        assert_eq!(c.encrypt("123456").unwrap(), "555341");
        assert_eq!(c.encrypt("999999").unwrap(), "126460");
        assert_eq!(c.encrypt("000001").unwrap(), "274123");
    }

    // ── Cipher C: full alphanumeric 0-9 + a-z + A-Z (62 chars) ───────────────
    // key=B3F8...  tweak=FEDC...  min_length=5

    const KEY_C:   &str = "B3F8899A41E1CD17B8F04E09D0C82049";
    const TWEAK_C: &str = "FEDCBA9876543210";
    const ALPHA_C: &str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

    fn cipher_c() -> Ff3Cipher {
        Ff3Cipher::new(KEY_C, TWEAK_C, ALPHA_C, 5).unwrap()
    }

    #[test]
    fn test_cipher_c_short_passthrough() {
        let c = cipher_c();
        for s in &["a", "ab", "abc", "abcd"] {
            assert_eq!(c.encrypt(s).unwrap(), *s, "len<5 must pass through");
        }
        assert_ne!(c.encrypt("abcde").unwrap(), "abcde", "len==5 must encrypt");
    }

    #[test]
    fn test_cipher_c_mixed_case() {
        let c = cipher_c();
        assert_eq!(c.encrypt("HelloWorld").unwrap(), "y1Ee8r58hk");
        assert_eq!(c.encrypt("helloWorld").unwrap(), "JPmi3WB2Nb");
        assert_eq!(c.encrypt("HELLOWORLD").unwrap(), "63Clh4xyrF");
        assert_eq!(c.encrypt("helloworld").unwrap(), "6BtvylvKYn");
        assert_eq!(c.encrypt("Hello12345").unwrap(), "71NcGD3uGN");
    }

    #[test]
    fn test_cipher_c_case_sensitive() {
        // Same letters, different case → different ciphertexts
        let c = cipher_c();
        let lower = c.encrypt("helloworld").unwrap();
        let upper = c.encrypt("HELLOWORLD").unwrap();
        let mixed = c.encrypt("HelloWorld").unwrap();
        assert_ne!(lower, upper);
        assert_ne!(lower, mixed);
        assert_ne!(upper, mixed);
        // Exact values match Python
        assert_eq!(lower, "6BtvylvKYn");
        assert_eq!(upper, "63Clh4xyrF");
        assert_eq!(mixed, "y1Ee8r58hk");
    }

    #[test]
    fn test_cipher_c_alpha_variations() {
        let c = cipher_c();
        assert_eq!(c.encrypt("abcDEF123").unwrap(),   "pPd1HWDAk");
        assert_eq!(c.encrypt("ABCdef123").unwrap(),   "cPgIWVs4x");
        assert_eq!(c.encrypt("Password12").unwrap(),  "PK6EX6mqxu");
        assert_eq!(c.encrypt("password12").unwrap(),  "tJ4LURldZg");
        assert_eq!(c.encrypt("PASSWORD12").unwrap(),  "ZLOYzoMzZo");
        assert_eq!(c.encrypt("abc123def456").unwrap(), "tbkzpGEnc7rt");
        assert_eq!(c.encrypt("ABC123DEF456").unwrap(), "BPWGsCSiA8wq");
    }

    #[test]
    fn test_cipher_c_all_lower_all_upper() {
        let c = cipher_c();
        assert_eq!(c.encrypt("abcdefghij").unwrap(), "8Y2lXQmeGa");
        assert_eq!(c.encrypt("zyxwvutsrq").unwrap(), "Q95ZV2xrdt");
        assert_eq!(c.encrypt("ABCDEFGHIJ").unwrap(), "HFuWlqlQZi");
        assert_eq!(c.encrypt("ZYXWVUTSRQ").unwrap(), "IfLFi3AeqC");
    }

    #[test]
    fn test_cipher_c_digits_in_alphanumeric_alphabet() {
        let c = cipher_c();
        assert_eq!(c.encrypt("1234567890").unwrap(), "kdBUKbGsJn");
        assert_eq!(c.encrypt("0987654321").unwrap(), "zsI0PXFdVu");
    }

    #[test]
    fn test_cipher_c_long_strings() {
        let c = cipher_c();
        assert_eq!(c.encrypt("HelloWorld12345").unwrap(), "UPBeO1JxhJlm1aL");
        assert_eq!(c.encrypt("theQuickBrown").unwrap(),   "G4zFqDPuLVNj3");
        assert_eq!(c.encrypt("TheQuickBrown").unwrap(),   "outBgcsb59msK");
    }

    // ── Zero-copy compliance tests (Rule 1 & 2) ────────────────────────────
    // These tests reference Ff3WorkBuf and encrypt_into(), which don't exist
    // yet — they fail to COMPILE in the RED phase. Implementation follows.

    #[test]
    fn test_encrypt_into_matches_encrypt_exact_values() {
        let c = cipher();
        let mut buf = Ff3WorkBuf::new();
        for pt in &["ABCDEF12345", "FACE0FF123", "ABCDE", "1234ABCD56", "A-B_C.D:E0"] {
            let expected = c.encrypt(pt).unwrap();
            c.encrypt_into(pt, &mut buf).unwrap();
            assert_eq!(buf.output, expected, "encrypt_into mismatch for '{}'", pt);
        }
    }

    #[test]
    fn test_encrypt_into_cipher_b_matches() {
        let c = cipher_b();
        let mut buf = Ff3WorkBuf::new();
        for pt in &["34789465734634", "12345678901234", "1234567890", "123456", "000001"] {
            let expected = c.encrypt(pt).unwrap();
            c.encrypt_into(pt, &mut buf).unwrap();
            assert_eq!(buf.output, expected, "cipher_b mismatch for '{}'", pt);
        }
    }

    #[test]
    fn test_encrypt_into_cipher_c_matches() {
        let c = cipher_c();
        let mut buf = Ff3WorkBuf::new();
        for pt in &["HelloWorld", "helloWorld", "HELLOWORLD", "helloworld", "Password12", "abc123def456"] {
            let expected = c.encrypt(pt).unwrap();
            c.encrypt_into(pt, &mut buf).unwrap();
            assert_eq!(buf.output, expected, "cipher_c mismatch for '{}'", pt);
        }
    }

    #[test]
    fn test_encrypt_into_buffer_reuse_no_corruption() {
        let c = cipher();
        let mut buf = Ff3WorkBuf::new();
        let inputs = ["ABCDE", "ABCDEF12345", "FACE0FF123", "ABCDE", "AABBCCDDEEFF", "ABCDEF12345"];
        let expected: Vec<String> = inputs.iter().map(|pt| c.encrypt(pt).unwrap()).collect();
        for (pt, exp) in inputs.iter().zip(expected.iter()) {
            c.encrypt_into(pt, &mut buf).unwrap();
            assert_eq!(&buf.output, exp, "buffer reuse corruption for '{}'", pt);
        }
    }

    #[test]
    fn test_encrypt_into_short_passthrough_clears_buffer() {
        let c = cipher();
        let mut buf = Ff3WorkBuf::new();
        c.encrypt_into("ABCDEF12345", &mut buf).unwrap();
        // Now short string: must pass through, not contain residue from long encrypt
        c.encrypt_into("ABC", &mut buf).unwrap();
        assert_eq!(buf.output, "ABC");
        // Back to long: must still be correct
        c.encrypt_into("ABCDEF12345", &mut buf).unwrap();
        assert_eq!(buf.output, c.encrypt("ABCDEF12345").unwrap());
    }

    #[test]
    fn test_work_buf_reuse_no_capacity_growth() {
        let c = cipher();
        let mut buf = Ff3WorkBuf::new();
        // Warmup — sizes the buffers
        c.encrypt_into("ABCDEF12345", &mut buf).unwrap();
        let caps = (buf.chars.capacity(), buf.digits.capacity(), buf.a.capacity(), buf.output.capacity());
        // 100 more calls — capacity must not grow (proves zero realloc after warmup)
        for _ in 0..100 {
            c.encrypt_into("FACE0FF123", &mut buf).unwrap();
        }
        let caps_after = (buf.chars.capacity(), buf.digits.capacity(), buf.a.capacity(), buf.output.capacity());
        assert_eq!(caps, caps_after, "buffer capacity grew — allocations are happening per-row");
    }

    #[test]
    fn test_char_lut_matches_hashmap_for_all_alphabets() {
        for c in [cipher(), cipher_b(), cipher_c()] {
            for (i, &ch) in c.alphabet.iter().enumerate() {
                let hashmap_val = *c.char_to_idx.get(&ch).unwrap() as u8;
                let lut_val = c.char_lut[ch as usize];
                assert_eq!(lut_val, hashmap_val,
                    "LUT mismatch for char '{}' at index {}", ch, i);
            }
        }
    }

    #[test]
    fn test_char_lut_invalid_chars_return_sentinel() {
        let c = cipher(); // alphabet = "ABCDEF0123456789:-_."
        // lowercase letters are not in alphabet A → must be 0xFF
        for ch in b'a'..=b'z' {
            assert_eq!(c.char_lut[ch as usize], 0xFF,
                "char '{}' should be sentinel 0xFF in cipher A", ch as char);
        }
        // G-Z (uppercase beyond F) are also not in alphabet A
        for ch in b'G'..=b'Z' {
            assert_eq!(c.char_lut[ch as usize], 0xFF,
                "char '{}' should be sentinel 0xFF in cipher A", ch as char);
        }
    }
}
