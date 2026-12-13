//! P2PSync wire protocol definitions.
//!
//! Messages are defined as Rust structs for Phase 1–3. In production these
//! map 1:1 to Protocol Buffers under `/p2psync/*/1.0.0` protocol IDs.
//!
//! Protocol IDs:
//!   /p2psync/control/1.0.0
//!   /p2psync/sync/1.0.0
//!   /p2psync/transfer/1.0.0
//!   /p2psync/manifest/1.0.0

use crate::types::{ChunkDescriptor, DeviceId, VectorClock};
use serde::{Deserialize, Serialize};

pub const PROTOCOL_MAJOR: u32 = 1;
pub const PROTOCOL_MINOR: u32 = 0;

/// Initial handshake.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hello {
    pub protocol_major: u32,
    pub protocol_minor: u32,
    pub device_id: String,
    pub device_name: String,
    pub supported_features: Vec<String>,
    pub compression_algorithms: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloAck {
    pub protocol_major: u32,
    pub protocol_minor: u32,
    #[serde(default)]
    pub device_id: String,
    #[serde(default)]
    pub device_name: String,
    pub negotiated_features: Vec<String>,
    pub session_id: String,
}

/// Folder membership.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderJoin {
    pub folder_id: String,
    pub permission: String, // "read_write" | "read_only"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderJoinAck {
    pub folder_id: String,
    pub accepted: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderLeave {
    pub folder_id: String,
}

/// Manifest exchange (paginated).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestRequest {
    pub folder_id: String,
    pub cursor: Option<String>,
    pub limit: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub relative_path: String,
    pub version_id: String,
    #[serde(default)]
    pub origin_device_id: String,
    pub content_hash: Vec<u8>,
    pub file_size: u64,
    pub vector_clock: VectorClock,
    pub deleted: bool,
    pub modified_at: i64,
    #[serde(default)]
    pub chunks: Vec<ChunkDescriptor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestResponse {
    pub folder_id: String,
    pub entries: Vec<ManifestEntry>,
    pub next_cursor: Option<String>,
    pub manifest_digest: Vec<u8>,
}

/// Event log exchange.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventAnnounce {
    pub folder_id: String,
    pub device_id: String,
    pub sequence_number: u64,
    pub manifest_digest: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventRequest {
    pub folder_id: String,
    pub after_sequence: u64,
    pub limit: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncEvent {
    pub event_id: String,
    pub folder_id: String,
    pub origin_device_id: String,
    pub sequence_number: u64,
    pub event_type: EventType,
    pub relative_path: String,
    pub version_id: Option<String>,
    pub content_hash: Option<Vec<u8>>,
    pub file_size: Option<u64>,
    pub vector_clock: Option<VectorClock>,
    pub deleted: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum EventType {
    Create = 1,
    Update = 2,
    Delete = 3,
    Rename = 4,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventResponse {
    pub folder_id: String,
    pub events: Vec<SyncEvent>,
    pub has_more: bool,
}

/// Chunk transfer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkManifestRequest {
    pub folder_id: String,
    pub version_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkManifestResponse {
    pub folder_id: String,
    pub version_id: String,
    pub chunks: Vec<ChunkDescriptor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkRequest {
    pub folder_id: String,
    pub version_id: String,
    pub chunk_hashes: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkResponse {
    pub version_id: String,
    pub chunk_hash: Vec<u8>,
    pub offset: u64,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkBatchResponse {
    pub version_id: String,
    pub chunks: Vec<ChunkResponse>,
}

/// Notify peer that local folder has new changes to pull.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushNotify {
    pub folder_id: String,
    pub device_id: String,
}

/// Offer a newer local file version (or tombstone) to a peer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushOffer {
    pub folder_id: String,
    pub entry: ManifestEntry,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushOfferAck {
    pub folder_id: String,
    pub version_id: String,
    pub accepted: bool,
    pub missing_chunks: Vec<Vec<u8>>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushChunkBatch {
    pub folder_id: String,
    pub entry: ManifestEntry,
    pub chunks: Vec<ChunkResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferAck {
    pub version_id: String,
    pub chunk_hash: Vec<u8>,
    pub success: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferResume {
    pub version_id: String,
    pub received_chunks: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConflictNotice {
    pub folder_id: String,
    pub relative_path: String,
    pub local_version_id: String,
    pub remote_version_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncComplete {
    pub folder_id: String,
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtocolError {
    pub code: u32,
    pub message: String,
}

/// Top-level envelope for request-response.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum Message {
    Hello(Hello),
    HelloAck(HelloAck),
    FolderJoin(FolderJoin),
    FolderJoinAck(FolderJoinAck),
    FolderLeave(FolderLeave),
    ManifestRequest(ManifestRequest),
    ManifestResponse(ManifestResponse),
    EventAnnounce(EventAnnounce),
    EventRequest(EventRequest),
    EventResponse(EventResponse),
    ChunkManifestRequest(ChunkManifestRequest),
    ChunkManifestResponse(ChunkManifestResponse),
    ChunkRequest(ChunkRequest),
    ChunkResponse(ChunkResponse),
    ChunkBatchResponse(ChunkBatchResponse),
    TransferAck(TransferAck),
    TransferResume(TransferResume),
    ConflictNotice(ConflictNotice),
    PushNotify(PushNotify),
    PushOffer(PushOffer),
    PushOfferAck(PushOfferAck),
    PushChunkBatch(PushChunkBatch),
    SyncComplete(SyncComplete),
    Error(ProtocolError),
}

impl Hello {
    pub fn new(device_id: &DeviceId, device_name: &str) -> Self {
        Self {
            protocol_major: PROTOCOL_MAJOR,
            protocol_minor: PROTOCOL_MINOR,
            device_id: device_id.as_str().to_string(),
            device_name: device_name.to_string(),
            supported_features: vec![
                "vector-clock".into(),
                "chunk-transfer".into(),
                "resume".into(),
            ],
            compression_algorithms: vec!["none".into()],
        }
    }
}
