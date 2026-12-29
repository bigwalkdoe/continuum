//! Envelope encryption for sensitive fields.
//!
//! Encrypts plaintext with a fresh per-write DEK (AES-256-GCM), then wraps
//! the DEK under a KEK. Only the wrapped DEK (and ciphertext) is stored;
//! plaintext never reaches the database.

use std::sync::Arc;

use aes_gcm::Aes256Gcm;
use aes_gcm::{aead::Aead, KeyInit};
use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};

use crate::encryption::kek::KekProvider;

/// Concrete nonce size for AES-256-GCM (96-bit), derived from the cipher.
type AesNonce = aes_gcm::aead::Nonce<Aes256Gcm>;

/// An encrypted envelope: ciphertext plus the KEK-wrapped DEK needed to open it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnvelopePacket {
    /// Ciphertext of the sensitive plaintext (AES-256-GCM under the DEK).
    pub ciphertext: Vec<u8>,
    /// Nonce used to encrypt the plaintext (12 bytes).
    pub nonce: Vec<u8>,
    /// KEK version used to wrap the DEK (for rotation lookup).
    pub kek_version: String,
    /// DEK wrapped under the KEK (AES-256-GCM, with wrap nonce prepended).
    pub wrapped_dek: Vec<u8>,
}

impl EnvelopePacket {
    /// Total stored size (approximate on-disk footprint).
    pub fn stored_len(&self) -> usize {
        self.ciphertext.len() + self.nonce.len() + self.kek_version.len() + self.wrapped_dek.len()
    }
}

/// Envelope encryptor/decryptor bound to a single KEK provider.
pub struct Envelope {
    provider: Arc<dyn KekProvider>,
}

impl Envelope {
    /// Bind to a KEK provider. Rotations are handled by provider versioning,
    /// not by replacing this instance; `decrypt` looks up the packet's
    /// `kek_version` and requires the provider to match.
    pub fn new(provider: Arc<dyn KekProvider>) -> Self {
        Self { provider }
    }

    /// Encrypt `plaintext`: generate a fresh DEK, encrypt plaintext under it,
    /// wrap the DEK under the KEK.
    pub fn encrypt(&self, plaintext: &[u8]) -> Result<EnvelopePacket> {
        let dek: [u8; 32] = rand::random();
        let nonce = new_nonce();
        let cipher =
            aes_gcm::Aes256Gcm::new_from_slice(&dek).map_err(|e| anyhow!("invalid key: {e}"))?;
        let ciphertext = cipher
            .encrypt(&nonce, plaintext)
            .map_err(|e| anyhow!("encrypt failed: {e}"))?;

        let wrapped_dek = self.provider.wrap(&dek)?;

        Ok(EnvelopePacket {
            ciphertext,
            nonce: nonce.to_vec(),
            kek_version: self.provider.version().to_string(),
            wrapped_dek,
        })
    }

    /// Decrypt `packet`: unwrap the DEK under the KEK, then decrypt the
    /// ciphertext under the DEK. Errors if the ciphertext is tampered with or
    /// the KEK cannot unwrap the DEK.
    pub fn decrypt(&self, packet: &EnvelopePacket) -> Result<Vec<u8>> {
        let dek = self
            .provider
            .unwrap(&packet.kek_version, &packet.wrapped_dek)?;
        let nonce = nonce_from_bytes(&packet.nonce)?;
        let cipher =
            aes_gcm::Aes256Gcm::new_from_slice(&dek).map_err(|e| anyhow!("invalid key: {e}"))?;
        cipher
            .decrypt(&nonce, packet.ciphertext.as_slice())
            .map_err(|e| anyhow!("decrypt failed: {e}"))
    }
}

/// Open an envelope using a potentially different KEK provider (e.g. an older
/// key version during rotation).
pub fn open_with(
    provider: &(dyn KekProvider + Send + Sync),
    packet: &EnvelopePacket,
) -> Result<Vec<u8>> {
    let dek = provider.unwrap(&packet.kek_version, &packet.wrapped_dek)?;
    let nonce = nonce_from_bytes(&packet.nonce)?;
    let cipher =
        aes_gcm::Aes256Gcm::new_from_slice(&dek).map_err(|e| anyhow!("invalid key: {e}"))?;
    cipher
        .decrypt(&nonce, packet.ciphertext.as_slice())
        .map_err(|e| anyhow!("decrypt failed: {e}"))
}

/// Fresh 96-bit nonce for AES-GCM.
fn new_nonce() -> AesNonce {
    let mut n = [0u8; 12];
    getrandom::getrandom(&mut n).expect("getrandom failed");
    n.into()
}

/// Convert a 12-byte slice into a nonce.
fn nonce_from_bytes(bytes: &[u8]) -> Result<AesNonce> {
    let arr: [u8; 12] = bytes
        .try_into()
        .map_err(|_| anyhow!("nonce must be 12 bytes"))?;
    Ok(arr.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::kek::MemoryKekProvider;

    #[test]
    fn encrypt_decrypt_round_trip() {
        let provider = Arc::new(MemoryKekProvider::new_for_test(
            "test-key",
            "v1",
            &[0x42u8; 32],
        ));
        let env = Envelope::new(provider.clone());
        let plaintext = b"sensitive memory content";
        let packet = env.encrypt(plaintext).expect("encrypt");
        let recovered = env.decrypt(&packet).expect("decrypt");
        assert_eq!(recovered, plaintext);
        assert_ne!(packet.ciphertext, plaintext);
        assert_eq!(packet.kek_version, "v1");
        assert!(packet.wrapped_dek.len() > 32); // nonce + ciphertext
    }

    #[test]
    fn ciphertext_changes_each_encrypt() {
        let provider = Arc::new(MemoryKekProvider::new_for_test(
            "test-key",
            "v1",
            &[0x42u8; 32],
        ));
        let env = Envelope::new(provider);
        let p1 = env.encrypt(b"same plaintext").expect("encrypt");
        let p2 = env.encrypt(b"same plaintext").expect("encrypt");
        assert_ne!(p1.ciphertext, p2.ciphertext);
        assert_ne!(p1.wrapped_dek, p2.wrapped_dek);
        // Both decrypt to the same plaintext.
        assert_eq!(
            env.decrypt(&p1).expect("decrypt"),
            env.decrypt(&p2).expect("decrypt")
        );
    }

    #[test]
    fn tampered_ciphertext_fails() {
        let provider = Arc::new(MemoryKekProvider::new_for_test(
            "test-key",
            "v1",
            &[0x42u8; 32],
        ));
        let env = Envelope::new(provider.clone());
        let mut packet = env.encrypt(b"tamper me").expect("encrypt");
        let last = packet.ciphertext.len() - 1;
        packet.ciphertext[last] ^= 0xff;
        assert!(env.decrypt(&packet).is_err());
    }

    #[test]
    fn different_kek_fails_to_unwrap() {
        let env = Envelope::new(Arc::new(MemoryKekProvider::new_for_test(
            "test-key",
            "v1",
            &[0x42u8; 32],
        )));
        let packet = env.encrypt(b"sensitive").expect("encrypt");

        let other = Arc::new(MemoryKekProvider::new_for_test(
            "other-key",
            "v1",
            &[0x11u8; 32],
        ));
        assert!(open_with(other.as_ref(), &packet).is_err());
    }

    #[test]
    fn empty_plaintext_round_trip() {
        let provider = Arc::new(MemoryKekProvider::new_for_test(
            "test-key",
            "v1",
            &[0x42u8; 32],
        ));
        let env = Envelope::new(provider);
        let packet = env.encrypt(b"").expect("encrypt");
        assert!(env.decrypt(&packet).expect("decrypt").is_empty());
    }
}
