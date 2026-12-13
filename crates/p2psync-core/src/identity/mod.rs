//! Device identity management.
//!
//! Each device has a unique identity consisting of:
//! - device_id (UUID)
//! - keypair (ed25519 for signing)
//! - peer_id (derived for libp2p, placeholder for Phase 1)

use crate::error::{Error, Result};
use crate::types::DeviceId;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use zeroize::Zeroize;

/// Device identity containing keys and identifiers.
#[derive(Clone)]
pub struct DeviceIdentity {
    pub device_id: DeviceId,
    pub device_name: String,
    signing_key: SigningKey,
    verifying_key: VerifyingKey,
}

impl DeviceIdentity {
    /// Generate a new device identity.
    pub fn generate(device_name: &str) -> Self {
        let signing_key = SigningKey::generate(&mut OsRng);
        let verifying_key = signing_key.verifying_key();
        Self {
            device_id: DeviceId::new(),
            device_name: device_name.to_string(),
            signing_key,
            verifying_key,
        }
    }

    /// Load identity from a directory, or create a new one if not found.
    pub fn load_or_create(data_dir: &Path, device_name: &str) -> Result<Self> {
        let identity_path = data_dir.join("identity.json");
        if identity_path.exists() {
            Self::load(&identity_path)
        } else {
            fs::create_dir_all(data_dir)?;
            let identity = Self::generate(device_name);
            identity.save(&identity_path)?;
            Ok(identity)
        }
    }

    /// Load identity from file.
    pub fn load(path: &Path) -> Result<Self> {
        let data = fs::read_to_string(path)?;
        let stored: StoredIdentity = serde_json::from_str(&data)?;
        let signing_key_bytes: [u8; 32] = stored
            .signing_key
            .try_into()
            .map_err(|_| Error::Identity("Invalid signing key length".into()))?;
        let signing_key = SigningKey::from_bytes(&signing_key_bytes);
        let verifying_key = signing_key.verifying_key();
        Ok(Self {
            device_id: DeviceId(stored.device_id),
            device_name: stored.device_name,
            signing_key,
            verifying_key,
        })
    }

    /// Save identity to file.
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let stored = StoredIdentity {
            device_id: self.device_id.0.clone(),
            device_name: self.device_name.clone(),
            signing_key: self.signing_key.to_bytes().to_vec(),
            verifying_key: self.verifying_key.to_bytes().to_vec(),
        };
        let data = serde_json::to_string_pretty(&stored)?;
        fs::write(path, data)?;
        // Set restrictive permissions on Unix
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = fs::metadata(path)?.permissions();
            perms.set_mode(0o600);
            fs::set_permissions(path, perms)?;
        }
        Ok(())
    }

    /// Get the public verifying key bytes.
    pub fn public_key_bytes(&self) -> [u8; 32] {
        self.verifying_key.to_bytes()
    }

    /// Sign a message.
    pub fn sign(&self, message: &[u8]) -> Signature {
        self.signing_key.sign(message)
    }

    /// Verify a signature.
    pub fn verify(&self, message: &[u8], signature: &Signature) -> bool {
        self.verifying_key.verify(message, signature).is_ok()
    }

    /// Get a display-friendly peer ID placeholder (for Phase 1, before libp2p).
    pub fn peer_id_placeholder(&self) -> String {
        self.libp2p_peer_id()
            .map(|p| p.to_string())
            .unwrap_or_else(|_| {
                format!(
                    "peer-{}",
                    &self.device_id.0[..8.min(self.device_id.0.len())]
                )
            })
    }

    /// Derive the deterministic libp2p Ed25519 keypair from this device's signing key.
    pub fn libp2p_keypair(&self) -> Result<libp2p::identity::Keypair> {
        let mut secret = self.signing_key.to_bytes();
        let kp = libp2p::identity::Keypair::ed25519_from_bytes(&mut secret)
            .map_err(|e| Error::Identity(format!("Failed to derive libp2p keypair: {e}")))?;
        secret.zeroize();
        Ok(kp)
    }

    /// Derive the deterministic libp2p PeerId for this device.
    pub fn libp2p_peer_id(&self) -> Result<libp2p::PeerId> {
        Ok(self.libp2p_keypair()?.public().to_peer_id())
    }
}

/// Serializable form of identity (keys stored as bytes).
#[derive(Serialize, Deserialize)]
struct StoredIdentity {
    device_id: String,
    device_name: String,
    signing_key: Vec<u8>,
    verifying_key: Vec<u8>,
}

impl Drop for DeviceIdentity {
    fn drop(&mut self) {
        // Best-effort zeroize of key material
        let mut bytes = self.signing_key.to_bytes();
        bytes.zeroize();
    }
}

/// Default data directory for P2PSync (relative for simplicity in Phase 1).
pub fn default_data_dir() -> PathBuf {
    PathBuf::from(".p2psync")
}
