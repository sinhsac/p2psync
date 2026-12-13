//! Core types for P2PSync.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use uuid::Uuid;

/// Unique identifier for a device.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeviceId(pub String);

impl DeviceId {
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for DeviceId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for DeviceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Unique identifier for a folder.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FolderId(pub String);

impl FolderId {
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for FolderId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for FolderId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Unique identifier for a file version.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VersionId(pub String);

impl VersionId {
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for VersionId {
    fn default() -> Self {
        Self::new()
    }
}

/// Vector clock for causal ordering of versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct VectorClock {
    /// Map of device_id -> counter
    pub counters: BTreeMap<String, u64>,
}

impl VectorClock {
    pub fn new() -> Self {
        Self {
            counters: BTreeMap::new(),
        }
    }

    /// Increment the counter for the given device.
    pub fn increment(&mut self, device_id: &str) {
        let entry = self.counters.entry(device_id.to_string()).or_insert(0);
        *entry += 1;
    }

    /// Get the counter for a device (0 if not present).
    pub fn get(&self, device_id: &str) -> u64 {
        self.counters.get(device_id).copied().unwrap_or(0)
    }

    /// Check if this clock dominates (is a descendant of) another.
    pub fn dominates(&self, other: &VectorClock) -> bool {
        let mut strictly_greater = false;
        for (device, &other_count) in &other.counters {
            let self_count = self.get(device);
            if self_count < other_count {
                return false;
            }
            if self_count > other_count {
                strictly_greater = true;
            }
        }
        // Also check devices only in self
        for (device, &self_count) in &self.counters {
            if !other.counters.contains_key(device) && self_count > 0 {
                strictly_greater = true;
            }
        }
        strictly_greater || (self.counters == other.counters && !self.counters.is_empty())
    }

    /// Check if every component in `self` is >= the corresponding component in `other`.
    pub fn ge_all(&self, other: &VectorClock) -> bool {
        other
            .counters
            .iter()
            .all(|(device, &other_count)| self.get(device) >= other_count)
    }

    /// Check if two clocks are semantically equal (ignoring missing vs 0 entries).
    pub fn semantically_equal(&self, other: &VectorClock) -> bool {
        self.ge_all(other) && other.ge_all(self)
    }

    /// Check if two clocks are concurrent (neither dominates the other).
    pub fn concurrent(&self, other: &VectorClock) -> bool {
        !self.dominates(other) && !other.dominates(self) && self != other
    }

    /// Merge two vector clocks (component-wise max).
    pub fn merge(&self, other: &VectorClock) -> VectorClock {
        let mut result = self.clone();
        for (device, &count) in &other.counters {
            let entry = result.counters.entry(device.clone()).or_insert(0);
            *entry = (*entry).max(count);
        }
        result
    }
}

/// Device information.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Device {
    pub device_id: DeviceId,
    pub peer_id: Option<String>,
    pub public_key: Option<Vec<u8>>,
    pub device_name: String,
    pub last_seen_at: Option<i64>,
    pub created_at: i64,
    pub trusted: bool,
}

/// Folder configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Folder {
    pub folder_id: FolderId,
    pub folder_name: String,
    pub local_path: PathBuf,
    pub created_at: i64,
    pub enabled: bool,
}

/// File metadata (current known state).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileEntry {
    pub file_id: String,
    pub folder_id: FolderId,
    pub relative_path: String,
    pub current_version_id: Option<VersionId>,
    pub file_type: FileType,
    pub deleted: bool,
    pub last_scanned_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum FileType {
    File = 0,
    Directory = 1,
    Symlink = 2,
}

/// A specific version of a file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileVersion {
    pub version_id: VersionId,
    pub file_id: String,
    pub event_id: String,
    pub origin_device_id: DeviceId,
    pub vector_clock: VectorClock,
    pub content_hash: Vec<u8>,
    pub file_size: u64,
    pub modified_at: i64,
    pub deleted: bool,
    pub created_at: i64,
}

/// Chunk descriptor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkDescriptor {
    pub hash: Vec<u8>,
    pub offset: u64,
    pub size: u32,
}

/// Sync status summary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncStatus {
    pub device_id: DeviceId,
    pub device_name: String,
    pub folders: Vec<FolderStatus>,
    pub connected_peers: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FolderStatus {
    pub folder_id: FolderId,
    pub folder_name: String,
    pub local_path: PathBuf,
    pub file_count: u64,
    pub enabled: bool,
}

/// Stored chunk record for a file version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileChunkRecord {
    pub version_id: VersionId,
    pub chunk_index: u32,
    pub chunk_hash: Vec<u8>,
    pub chunk_offset: u64,
    pub chunk_size: u32,
}

/// Authorized peer membership for a folder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerFolder {
    pub folder_id: FolderId,
    pub device_id: DeviceId,
    pub permission: String,
    pub joined_at: i64,
    pub last_sync_at: Option<i64>,
}

/// Status of a chunked transfer job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(i32)]
pub enum TransferStatus {
    Pending = 0,
    InProgress = 1,
    Completed = 2,
    Failed = 3,
}

impl TransferStatus {
    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => Self::InProgress,
            2 => Self::Completed,
            3 => Self::Failed,
            _ => Self::Pending,
        }
    }
}

/// Persistent transfer job for resume & crash recovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferJob {
    pub job_id: String,
    pub peer_id: String,
    pub folder_id: FolderId,
    pub version_id: VersionId,
    pub direction: String,
    pub status: TransferStatus,
    pub total_bytes: u64,
    pub transferred_bytes: u64,
    pub retry_count: u32,
    pub updated_at: i64,
}

/// Status of a recorded file conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(i32)]
pub enum ConflictStatus {
    Open = 0,
    Resolved = 1,
}

impl ConflictStatus {
    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => Self::Resolved,
            _ => Self::Open,
        }
    }
}

/// Recorded conflict metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConflictRecord {
    pub conflict_id: String,
    pub folder_id: FolderId,
    pub relative_path: String,
    pub local_version_id: VersionId,
    pub remote_version_id: VersionId,
    pub status: ConflictStatus,
    pub created_at: i64,
    pub resolved_at: Option<i64>,
}

/// Sync checkpoint per (peer_id, folder_id).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncCheckpoint {
    pub peer_id: String,
    pub folder_id: FolderId,
    pub last_event_sequence: u64,
    pub last_manifest_hash: Option<Vec<u8>>,
    pub updated_at: i64,
}
