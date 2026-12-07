//! Encryption-at-rest and PII-safe derivation for call history.
//!
//! Stored call records are encrypted with AES-256-GCM using a key derived
//! per record from the LiveKit master key via HKDF-SHA256, mirroring the
//! media chunk encryption in [`crate::service::media::turso_chunks`].
//!
//! Layout of a stored record: `nonce(12) || salt(16) || ciphertext || tag`.
//!
//! LiveKit warns that participant identities and room names are written to
//! LiveKit logs, so both are derived as opaque hashes and never contain
//! Matrix identifiers.

use aes_gcm::{
    Aes256Gcm, KeyInit, Nonce,
    aead::Aead,
};
use hkdf::Hkdf;
use rand::{RngCore, rng};
use ruma::UserId;
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::{Error, Result};

/// HKDF info label for per-record call history keys.
const RECORD_INFO: &[u8] = b"echo-call-record";
/// Domain separation salt prefix for LiveKit room name derivation.
const ROOM_INFO: &[u8] = b"echo-livekit-room";

const NONCE_LEN: usize = 12;
const SALT_LEN: usize = 16;
const TAG_LEN: usize = 16;

/// Decodes a 64-character hex string into a 32-byte master key.
pub fn decode_master_key(hex_key: &str) -> Result<[u8; 32]> {
    let bytes =
        hex::decode(hex_key).map_err(|_| Error::bad_database("Invalid LiveKit master key hex"))?;

    bytes
        .try_into()
        .map_err(|_| Error::bad_database("LiveKit master key is not 32 bytes"))
}

/// Derives the opaque LiveKit room name for a call from its identifier
/// (the Matrix `call_id`, falling back to the room id).
///
/// Both call participants derive the same name from the same identifier, so
/// no extra coordination is needed. The result never contains the raw
/// identifier.
pub fn derive_livekit_room(identifier: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(ROOM_INFO);
    hasher.update(identifier.as_bytes());
    let digest = hasher.finalize();

    format!("call_{}", hex::encode(&digest[..16]))
}

/// Derives the opaque LiveKit participant identity for a user in a call.
///
/// Deterministic per `(master_key, livekit_room, user_id)` so webhook events
/// can be mapped back to users known from the call routing entry without
/// storing an extra mapping.
pub fn derive_identity(master_key: &[u8; 32], livekit_room: &str, user_id: &UserId) -> String {
    let mut hasher = Sha256::new();
    hasher.update(master_key);
    hasher.update(livekit_room.as_bytes());
    hasher.update(user_id.as_bytes());
    let digest = hasher.finalize();

    hex::encode(&digest[..16])
}

/// Encrypts a serializable record for storage.
pub fn encrypt_record<T: Serialize>(master_key: &[u8; 32], record: &T) -> Result<Vec<u8>> {
    let plaintext = serde_json::to_vec(record)
        .map_err(|_| Error::bad_database("Failed to serialize call record"))?;

    let mut salt = [0u8; SALT_LEN];
    let mut nonce = [0u8; NONCE_LEN];
    let mut rng = rng();
    rng.fill_bytes(&mut salt);
    rng.fill_bytes(&mut nonce);

    let cipher = Aes256Gcm::new_from_slice(&derive_record_key(master_key, &salt))
        .expect("HKDF output is a valid AES-256 key");

    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce), plaintext.as_slice())
        .map_err(|_| Error::bad_database("Failed to encrypt call record"))?;

    let mut stored = Vec::with_capacity(NONCE_LEN + SALT_LEN + ciphertext.len());
    stored.extend_from_slice(&nonce);
    stored.extend_from_slice(&salt);
    stored.extend_from_slice(&ciphertext);

    Ok(stored)
}

/// Decrypts and deserializes a stored record.
///
/// Any failure (truncation, tampering, wrong key) is reported as a database
/// error; no partial plaintext is ever returned.
pub fn decrypt_record<T: DeserializeOwned>(master_key: &[u8; 32], stored: &[u8]) -> Result<T> {
    if stored.len() < NONCE_LEN + SALT_LEN + TAG_LEN {
        return Err(Error::bad_database("Stored call record is truncated"));
    }

    let (nonce, rest) = stored.split_at(NONCE_LEN);
    let (salt, ciphertext) = rest.split_at(SALT_LEN);

    let cipher = Aes256Gcm::new_from_slice(&derive_record_key(master_key, salt))
        .expect("HKDF output is a valid AES-256 key");

    let plaintext = cipher
        .decrypt(Nonce::from_slice(nonce), ciphertext)
        .map_err(|_| Error::bad_database("Failed to decrypt call record (wrong key or tampered)"))?;

    serde_json::from_slice(&plaintext)
        .map_err(|_| Error::bad_database("Decrypted call record is not valid JSON"))
}

/// Derives the per-record AES-256 key: HKDF-SHA256(master_key, salt, info).
fn derive_record_key(master_key: &[u8; 32], salt: &[u8]) -> [u8; 32] {
    let hkdf = Hkdf::<Sha256>::new(Some(salt), master_key);
    let mut key = [0u8; 32];
    hkdf.expand(RECORD_INFO, &mut key)
        .expect("32 bytes is a valid HKDF output length");
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct TestRecord {
        room_id: String,
        state: String,
        started_at: u64,
    }

    fn master_key() -> [u8; 32] {
        [7u8; 32]
    }

    #[test]
    fn roundtrip() {
        let record = TestRecord {
            room_id: "!room:example.org".to_owned(),
            state: "ended".to_owned(),
            started_at: 1_700_000_000_000,
        };

        let stored = encrypt_record(&master_key(), &record).unwrap();
        let decrypted: TestRecord = decrypt_record(&master_key(), &stored).unwrap();

        assert_eq!(record, decrypted);
    }

    #[test]
    fn nondeterministic() {
        let record = TestRecord {
            room_id: "!room:example.org".to_owned(),
            state: "active".to_owned(),
            started_at: 1,
        };

        let a = encrypt_record(&master_key(), &record).unwrap();
        let b = encrypt_record(&master_key(), &record).unwrap();

        // Fresh random salt and nonce per encryption.
        assert_ne!(a, b);
    }

    #[test]
    fn tamper_detection() {
        let record = TestRecord {
            room_id: "!room:example.org".to_owned(),
            state: "active".to_owned(),
            started_at: 1,
        };

        let mut stored = encrypt_record(&master_key(), &record).unwrap();
        let last = stored.len() - 1;
        stored[last] ^= 0xff;

        let result = decrypt_record::<TestRecord>(&master_key(), &stored);
        assert!(result.is_err());
    }

    #[test]
    fn wrong_key_rejected() {
        let record = TestRecord {
            room_id: "!room:example.org".to_owned(),
            state: "active".to_owned(),
            started_at: 1,
        };

        let stored = encrypt_record(&master_key(), &record).unwrap();
        let result = decrypt_record::<TestRecord>(&[8u8; 32], &stored);
        assert!(result.is_err());
    }

    #[test]
    fn truncated_rejected() {
        let result = decrypt_record::<TestRecord>(&master_key(), &[0u8; 10]);
        assert!(result.is_err());
    }

    #[test]
    fn livekit_room_is_opaque_and_stable() {
        let a = derive_livekit_room("call-id-abc");
        let b = derive_livekit_room("call-id-abc");
        let c = derive_livekit_room("call-id-other");

        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(a.starts_with("call_"));
        assert_eq!(a.len(), "call_".len() + 32);
        // Must not leak the identifier.
        assert!(!a.contains("call-id-abc"));
    }

    #[test]
    fn identity_is_opaque_per_room_and_user() {
        let master = master_key();
        let user = UserId::parse("@alice:example.org").unwrap();

        let a = derive_identity(&master, "call_abc", &user);
        let b = derive_identity(&master, "call_abc", &user);
        let other_room = derive_identity(&master, "call_def", &user);

        assert_eq!(a, b);
        assert_ne!(a, other_room);
        assert_eq!(a.len(), 32);
        assert!(!a.contains("alice"));
    }
}
