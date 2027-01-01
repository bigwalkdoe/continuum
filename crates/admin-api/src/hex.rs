//! Lowercase hex encoding for digest outputs.

/// Encode bytes as lowercase hexadecimal.
///
/// Digest output types changed between sha2 0.10 (`generic-array` 0.x, which
/// implemented `LowerHex`) and 0.11 (`generic-array` 1.x, which does not), so
/// hex encoding is done explicitly here.
pub fn encode_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
