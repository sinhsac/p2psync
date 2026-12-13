//! P2PSync Core Library
//!
//! Decentralized, eventually consistent, encrypted folder synchronization.
//!
//! Layers:
//! - **identity** – device keypair & ID
//! - **db** – local SQLite metadata
//! - **fs** – scanner + BLAKE3 hasher
//! - **protocol** – wire message types
//! - **conflict** – vector-clock comparison & resolution policy
//! - **network** – connection manager + backend trait (libp2p later)
//! - **sync** – high-level SyncClient

pub mod config;
pub mod conflict;
pub mod coordinator;
pub mod db;
pub mod error;
pub mod fs;
pub mod identity;
pub mod network;
pub mod protocol;
pub mod sync;
pub mod types;

pub use error::{Error, Result};
pub use types::*;

pub mod prelude {
    pub use crate::conflict::{compare_versions, resolve, ConflictAction, VersionRelation};
    pub use crate::db::Database;
    pub use crate::error::{Error, Result};
    pub use crate::identity::DeviceIdentity;
    pub use crate::sync::SyncClient;
    pub use crate::types::*;
}
