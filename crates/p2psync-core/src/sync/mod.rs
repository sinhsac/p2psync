//! Sync engine (Phases 1–4): local indexing, libp2p peer sync, chunked transfer, and conflict handling.

use crate::config::resolve_server_endpoint;
use crate::conflict::{self, ConflictAction};
use crate::coordinator::{folder_discovery_token, CoordRequest, CoordResponse, DiscoveredPeer};
use crate::db::Database;
use crate::error::{Error, Result};
use crate::fs::chunker::{self, ChunkStore};
use crate::fs::hasher::hash_to_hex;
use crate::fs::Scanner;
use crate::identity::DeviceIdentity;
use crate::network::{InboundHandler, NetworkConfig, P2pHandle};
use crate::protocol::{
    ChunkBatchResponse, ChunkManifestResponse, ChunkRequest, ChunkResponse, EventResponse,
    EventType, FolderJoin, FolderJoinAck, Hello, HelloAck, ManifestEntry, ManifestRequest,
    ManifestResponse, Message, ProtocolError, PushChunkBatch, PushOffer, PushOfferAck,
    SyncComplete, SyncEvent, TransferAck, PROTOCOL_MAJOR, PROTOCOL_MINOR,
};
use crate::types::*;
use libp2p::{Multiaddr, PeerId};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};
use uuid::Uuid;

const MANIFEST_PAGE_LIMIT: u32 = 500;
const CHUNK_BATCH_MAX_BYTES: usize = 512 * 1024; // 512 KB raw bytes per batch

/// Summary of a synchronization session with a peer.
#[derive(Debug, Clone, Default)]
pub struct SyncReport {
    pub peer_id: String,
    pub remote_device_id: String,
    pub remote_device_name: String,
    pub folders_synced: usize,
    pub folders_skipped: usize,
    pub files_pulled: usize,
    pub files_pushed: usize,
    pub tombstones_applied: usize,
    pub conflicts_created: usize,
}

/// High-level sync client managing local metadata, identity, chunk store, and P2P sync.
#[derive(Clone)]
pub struct SyncClient {
    identity: DeviceIdentity,
    db: Database,
    data_dir: PathBuf,
    chunk_store: ChunkStore,
    auto_trust: bool,
}

impl SyncClient {
    /// Initialize a new sync client, loading or creating identity, database, and chunk store.
    pub fn new(data_dir: &Path, device_name: &str) -> Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let identity = DeviceIdentity::load_or_create(data_dir, device_name)?;
        let db_path = data_dir.join("p2psync.db");
        let db = Database::open(&db_path)?;
        let chunk_store = ChunkStore::new(data_dir.join("chunks"), Some(db.clone()))?;

        // Ensure local device is recorded
        let now = now_secs();
        let device = Device {
            device_id: identity.device_id.clone(),
            peer_id: Some(identity.peer_id_placeholder()),
            public_key: Some(identity.public_key_bytes().to_vec()),
            device_name: identity.device_name.clone(),
            last_seen_at: Some(now),
            created_at: now,
            trusted: true,
        };
        db.upsert_device(&device)?;

        info!(
            "SyncClient initialized: device={} ({})",
            identity.device_name, identity.device_id
        );

        Ok(Self {
            identity,
            db,
            data_dir: data_dir.to_path_buf(),
            chunk_store,
            auto_trust: false,
        })
    }

    /// Enable or disable automatic trusting of peers on handshake (useful for LAN/testing).
    pub fn with_auto_trust(mut self, enabled: bool) -> Self {
        self.auto_trust = enabled;
        self
    }

    pub fn device_id(&self) -> &DeviceId {
        &self.identity.device_id
    }

    pub fn device_name(&self) -> &str {
        &self.identity.device_name
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn db(&self) -> &Database {
        &self.db
    }

    pub fn identity(&self) -> &DeviceIdentity {
        &self.identity
    }

    pub fn chunk_store(&self) -> &ChunkStore {
        &self.chunk_store
    }

    pub fn libp2p_peer_id(&self) -> Result<PeerId> {
        self.identity.libp2p_peer_id()
    }

    /// Add a new folder with a freshly generated FolderId.
    pub fn add_folder(&self, name: &str, path: &Path) -> Result<FolderId> {
        let folder_id = FolderId::new();
        self.join_folder(folder_id.clone(), name, path)?;
        Ok(folder_id)
    }

    /// Register a folder with a known FolderId (used when joining a folder shared by another peer).
    pub fn join_folder(&self, folder_id: FolderId, name: &str, path: &Path) -> Result<FolderId> {
        std::fs::create_dir_all(path)?;
        let abs_path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let folder = Folder {
            folder_id: folder_id.clone(),
            folder_name: name.to_string(),
            local_path: abs_path.clone(),
            created_at: now_secs(),
            enabled: true,
        };
        self.db.insert_folder(&folder)?;
        info!("Added folder '{}' ({}) at {:?}", name, folder_id, abs_path);
        Ok(folder_id)
    }

    /// List configured folders.
    pub fn list_folders(&self) -> Result<Vec<Folder>> {
        self.db.list_folders()
    }

    /// Remove a folder from configuration (does not delete files on disk).
    pub fn remove_folder(&self, folder_id: &str) -> Result<()> {
        self.db.remove_folder(folder_id)?;
        info!("Removed folder {}", folder_id);
        Ok(())
    }

    /// Run an incremental scan of a folder and index its contents/changes.
    pub fn scan_folder(&self, folder_id: &str) -> Result<crate::fs::scanner::ScanResult> {
        let folder = self
            .db
            .get_folder(folder_id)?
            .ok_or_else(|| Error::FolderNotFound(folder_id.to_string()))?;
        let scanner = Scanner::new(self.db.clone(), self.identity.device_id.clone());
        scanner.scan_folder(&folder)
    }

    /// Get overall sync status.
    pub fn status(&self) -> Result<SyncStatus> {
        let folders = self.db.list_folders()?;
        let mut folder_statuses = Vec::new();
        for f in folders {
            let count = self.db.count_files(f.folder_id.as_str())?;
            folder_statuses.push(FolderStatus {
                folder_id: f.folder_id,
                folder_name: f.folder_name,
                local_path: f.local_path,
                file_count: count,
                enabled: f.enabled,
            });
        }
        let trusted_peers = self
            .db
            .list_devices()?
            .into_iter()
            .filter(|d| d.trusted && d.device_id != self.identity.device_id)
            .count();

        Ok(SyncStatus {
            device_id: self.identity.device_id.clone(),
            device_name: self.identity.device_name.clone(),
            folders: folder_statuses,
            connected_peers: trusted_peers,
        })
    }

    /// List files in a folder.
    pub fn list_files(&self, folder_id: &str) -> Result<Vec<FileEntry>> {
        self.db.list_files(folder_id)
    }

    /// List known peer devices.
    pub fn list_peers(&self) -> Result<Vec<Device>> {
        Ok(self
            .db
            .list_devices()?
            .into_iter()
            .filter(|d| d.device_id != self.identity.device_id)
            .collect())
    }

    /// Mark a known peer device as trusted or untrusted.
    pub fn trust_peer(&self, device_id: &str, trusted: bool) -> Result<bool> {
        self.db.set_device_trusted(device_id, trusted)
    }

    /// Explicitly authorize a device for a folder.
    pub fn authorize_peer_for_folder(
        &self,
        folder_id: &str,
        device_id: &str,
        permission: &str,
    ) -> Result<()> {
        let pf = PeerFolder {
            folder_id: FolderId(folder_id.to_string()),
            device_id: DeviceId(device_id.to_string()),
            permission: permission.to_string(),
            joined_at: now_secs(),
            last_sync_at: None,
        };
        self.db.upsert_peer_folder(&pf)
    }

    /// List recorded conflicts (optionally filtered by folder_id).
    pub fn list_conflicts(&self, folder_id: Option<&str>) -> Result<Vec<ConflictRecord>> {
        self.db.list_conflicts(folder_id)
    }

    /// Mark a conflict resolved and merge the conflicting remote vector clock into the local file version.
    pub fn resolve_conflict(&self, conflict_id: &str) -> Result<bool> {
        let conflicts = self.db.list_conflicts(None)?;
        let Some(conflict) = conflicts.into_iter().find(|c| c.conflict_id == conflict_id) else {
            return Ok(false);
        };
        if let Some((entry, local_ver)) = self
            .db
            .get_latest_version_for_path(conflict.folder_id.as_str(), &conflict.relative_path)?
        {
            if let Some(remote_ver) = self
                .db
                .get_file_version(conflict.remote_version_id.as_str())?
            {
                let mut merged_vc = local_ver.vector_clock.merge(&remote_ver.vector_clock);
                merged_vc.increment(self.identity.device_id.as_str());

                let new_vid = VersionId::new();
                let new_eid = Uuid::new_v4().to_string();
                let now = now_secs();

                let mut updated_entry = entry;
                updated_entry.current_version_id = Some(new_vid.clone());
                updated_entry.last_scanned_at = Some(now);
                self.db.upsert_file(&updated_entry)?;

                let merged_ver = FileVersion {
                    version_id: new_vid.clone(),
                    file_id: updated_entry.file_id,
                    event_id: new_eid,
                    origin_device_id: self.identity.device_id.clone(),
                    vector_clock: merged_vc,
                    content_hash: local_ver.content_hash,
                    file_size: local_ver.file_size,
                    modified_at: now,
                    deleted: local_ver.deleted,
                    created_at: now,
                };
                self.db.insert_file_version(&merged_ver)?;

                let old_chunks = self.db.list_file_chunks(local_ver.version_id.as_str())?;
                let new_chunks: Vec<FileChunkRecord> = old_chunks
                    .into_iter()
                    .map(|mut c| {
                        c.version_id = new_vid.clone();
                        c
                    })
                    .collect();
                self.db.replace_file_chunks(new_vid.as_str(), &new_chunks)?;
            }
        }
        self.db.resolve_conflict(conflict_id, now_secs())
    }

    pub fn list_transfer_jobs(&self) -> Result<Vec<TransferJob>> {
        self.db.list_transfer_jobs(None)
    }

    /// Start the libp2p node wired to this `SyncClient`'s inbound message handler.
    pub async fn start_p2p(
        &self,
        config: NetworkConfig,
        listen_addrs: Vec<Multiaddr>,
    ) -> Result<P2pHandle> {
        let keypair = self.identity.libp2p_keypair()?;
        let engine = Arc::new(self.clone());
        let handler: InboundHandler = Arc::new(move |peer_id, msg| {
            let engine = engine.clone();
            Box::pin(async move { engine.handle_inbound_message(peer_id, msg).await })
        });
        P2pHandle::spawn(keypair, config, listen_addrs, handler).await
    }

    /// Handle an inbound protocol message from a remote libp2p `PeerId`.
    pub async fn handle_inbound_message(&self, remote_peer: PeerId, msg: Message) -> Message {
        match self.try_handle_inbound(remote_peer, msg).await {
            Ok(resp) => resp,
            Err(err) => {
                warn!("Inbound handler error for {}: {}", remote_peer, err);
                Message::Error(ProtocolError {
                    code: 500,
                    message: err.to_string(),
                })
            }
        }
    }

    async fn try_handle_inbound(&self, remote_peer: PeerId, msg: Message) -> Result<Message> {
        let peer_str = remote_peer.to_string();
        let now = now_secs();

        match msg {
            Message::Hello(hello) => {
                if hello.protocol_major != PROTOCOL_MAJOR {
                    return Ok(Message::Error(ProtocolError {
                        code: 400,
                        message: format!(
                            "Incompatible protocol version {}.{}",
                            hello.protocol_major, hello.protocol_minor
                        ),
                    }));
                }

                let existing = self.db.get_device(&hello.device_id)?;
                let trusted =
                    existing.as_ref().map(|d| d.trusted).unwrap_or(false) || self.auto_trust;

                let dev = Device {
                    device_id: DeviceId(hello.device_id.clone()),
                    peer_id: Some(peer_str),
                    public_key: existing.and_then(|d| d.public_key),
                    device_name: hello.device_name,
                    last_seen_at: Some(now),
                    created_at: now,
                    trusted,
                };
                self.db.upsert_device(&dev)?;

                Ok(Message::HelloAck(HelloAck {
                    protocol_major: PROTOCOL_MAJOR,
                    protocol_minor: PROTOCOL_MINOR,
                    device_id: self.identity.device_id.as_str().to_string(),
                    device_name: self.identity.device_name.clone(),
                    negotiated_features: hello.supported_features,
                    session_id: Uuid::new_v4().to_string(),
                }))
            }

            Message::FolderJoin(join) => {
                let Some(folder) = self.db.get_folder(&join.folder_id)? else {
                    return Ok(Message::FolderJoinAck(FolderJoinAck {
                        folder_id: join.folder_id,
                        accepted: false,
                        reason: Some("Folder not configured on peer".into()),
                    }));
                };
                if !folder.enabled {
                    return Ok(Message::FolderJoinAck(FolderJoinAck {
                        folder_id: join.folder_id,
                        accepted: false,
                        reason: Some("Folder is disabled".into()),
                    }));
                }

                let device = self.ensure_peer_device_for_access(&peer_str)?;
                if !device.trusted {
                    return Ok(Message::FolderJoinAck(FolderJoinAck {
                        folder_id: join.folder_id,
                        accepted: false,
                        reason: Some(format!(
                            "Device {} ({}) is not trusted yet",
                            device.device_name, device.device_id
                        )),
                    }));
                }

                let pf = PeerFolder {
                    folder_id: FolderId(join.folder_id.clone()),
                    device_id: device.device_id,
                    permission: join.permission,
                    joined_at: now,
                    last_sync_at: Some(now),
                };
                self.db.upsert_peer_folder(&pf)?;

                Ok(Message::FolderJoinAck(FolderJoinAck {
                    folder_id: join.folder_id,
                    accepted: true,
                    reason: None,
                }))
            }

            Message::ManifestRequest(req) => {
                self.authorize_request(&peer_str, &req.folder_id)?;
                let folder = self
                    .db
                    .get_folder(&req.folder_id)?
                    .ok_or_else(|| Error::FolderNotFound(req.folder_id.clone()))?;

                // Ensure local DB reflects disk state before serving manifest
                let scanner = Scanner::new(self.db.clone(), self.identity.device_id.clone());
                let _ = scanner.scan_folder(&folder);

                let entries = self.build_manifest_entries(&req.folder_id)?;
                let offset: usize = req
                    .cursor
                    .as_deref()
                    .and_then(|c| c.parse::<usize>().ok())
                    .unwrap_or(0);
                let limit = (req.limit as usize).clamp(1, MANIFEST_PAGE_LIMIT as usize);
                let end = (offset + limit).min(entries.len());
                let page = if offset < entries.len() {
                    entries[offset..end].to_vec()
                } else {
                    Vec::new()
                };
                let next_cursor = if end < entries.len() {
                    Some(end.to_string())
                } else {
                    None
                };
                let manifest_digest = compute_manifest_digest(&entries);

                Ok(Message::ManifestResponse(ManifestResponse {
                    folder_id: req.folder_id,
                    entries: page,
                    next_cursor,
                    manifest_digest,
                }))
            }

            Message::EventRequest(req) => {
                self.authorize_request(&peer_str, &req.folder_id)?;
                let limit = req.limit.clamp(1, 500);
                let mut events = self.db.list_sync_events_after(
                    &req.folder_id,
                    req.after_sequence,
                    limit + 1,
                )?;
                let has_more = events.len() > limit as usize;
                events.truncate(limit as usize);
                Ok(Message::EventResponse(EventResponse {
                    folder_id: req.folder_id,
                    events,
                    has_more,
                }))
            }

            Message::ChunkManifestRequest(req) => {
                self.authorize_request(&peer_str, &req.folder_id)?;
                let chunks = self
                    .db
                    .list_file_chunks(&req.version_id)?
                    .into_iter()
                    .map(|c| ChunkDescriptor {
                        hash: c.chunk_hash,
                        offset: c.chunk_offset,
                        size: c.chunk_size,
                    })
                    .collect();
                Ok(Message::ChunkManifestResponse(ChunkManifestResponse {
                    folder_id: req.folder_id,
                    version_id: req.version_id,
                    chunks,
                }))
            }

            Message::ChunkRequest(req) => {
                self.authorize_request(&peer_str, &req.folder_id)?;
                let folder = self
                    .db
                    .get_folder(&req.folder_id)?
                    .ok_or_else(|| Error::FolderNotFound(req.folder_id.clone()))?;
                let chunks =
                    self.read_chunks_for_version(&folder, &req.version_id, &req.chunk_hashes)?;
                Ok(Message::ChunkBatchResponse(ChunkBatchResponse {
                    version_id: req.version_id,
                    chunks,
                }))
            }

            Message::PushOffer(offer) => {
                let device = self.authorize_request(&peer_str, &offer.folder_id)?;
                let folder = self
                    .db
                    .get_folder(&offer.folder_id)?
                    .ok_or_else(|| Error::FolderNotFound(offer.folder_id.clone()))?;

                validate_relative_path(&folder.local_path, &offer.entry.relative_path)?;

                let remote_ver = manifest_entry_to_version(&offer.entry);
                let local = self
                    .db
                    .get_latest_version_for_path(&offer.folder_id, &offer.entry.relative_path)?;
                let local_ver = local.as_ref().map(|(_, v)| v);

                let action = conflict::resolve(local_ver, Some(&remote_ver), &device.device_name);
                match action {
                    ConflictAction::None | ConflictAction::PushLocal => {
                        Ok(Message::PushOfferAck(PushOfferAck {
                            folder_id: offer.folder_id,
                            version_id: offer.entry.version_id,
                            accepted: false,
                            missing_chunks: Vec::new(),
                            reason: Some("Local version is equal or newer".into()),
                        }))
                    }
                    ConflictAction::ApplyTombstone => {
                        self.apply_local_tombstone(&folder, &offer.entry)?;
                        Ok(Message::PushOfferAck(PushOfferAck {
                            folder_id: offer.folder_id,
                            version_id: offer.entry.version_id,
                            accepted: true,
                            missing_chunks: Vec::new(),
                            reason: None,
                        }))
                    }
                    ConflictAction::PullRemote | ConflictAction::KeepBoth { .. } => {
                        if offer.entry.deleted {
                            if let Some((local_entry, local_v)) = local {
                                self.record_conflict(
                                    &offer.folder_id,
                                    &offer.entry.relative_path,
                                    &local_entry,
                                    &local_v,
                                    &offer.entry,
                                )?;
                            }
                            return Ok(Message::PushOfferAck(PushOfferAck {
                                folder_id: offer.folder_id,
                                version_id: offer.entry.version_id,
                                accepted: true,
                                missing_chunks: Vec::new(),
                                reason: None,
                            }));
                        }

                        let missing: Vec<Vec<u8>> = offer
                            .entry
                            .chunks
                            .iter()
                            .filter(|c| !self.chunk_store.has_chunk(&c.hash))
                            .map(|c| c.hash.clone())
                            .collect();

                        if missing.is_empty() {
                            self.finalize_received_file(
                                &folder,
                                &offer.entry,
                                &device.device_name,
                                action,
                            )?;
                        }

                        Ok(Message::PushOfferAck(PushOfferAck {
                            folder_id: offer.folder_id,
                            version_id: offer.entry.version_id,
                            accepted: true,
                            missing_chunks: missing,
                            reason: None,
                        }))
                    }
                }
            }

            Message::PushChunkBatch(batch) => {
                let device = self.authorize_request(&peer_str, &batch.folder_id)?;
                let folder = self
                    .db
                    .get_folder(&batch.folder_id)?
                    .ok_or_else(|| Error::FolderNotFound(batch.folder_id.clone()))?;

                validate_relative_path(&folder.local_path, &batch.entry.relative_path)?;

                let mut last_hash = Vec::new();
                for chunk in &batch.chunks {
                    self.chunk_store
                        .put_chunk(&chunk.chunk_hash, &chunk.data, now)?;
                    last_hash = chunk.chunk_hash.clone();
                }

                // Check if all chunks for this version are now present
                let all_present = batch
                    .entry
                    .chunks
                    .iter()
                    .all(|c| self.chunk_store.has_chunk(&c.hash));

                if all_present {
                    let remote_ver = manifest_entry_to_version(&batch.entry);
                    let local = self.db.get_latest_version_for_path(
                        &batch.folder_id,
                        &batch.entry.relative_path,
                    )?;
                    let local_ver = local.as_ref().map(|(_, v)| v);
                    let action =
                        conflict::resolve(local_ver, Some(&remote_ver), &device.device_name);
                    self.finalize_received_file(
                        &folder,
                        &batch.entry,
                        &device.device_name,
                        action,
                    )?;
                }

                Ok(Message::TransferAck(TransferAck {
                    version_id: batch.entry.version_id,
                    chunk_hash: last_hash,
                    success: true,
                }))
            }

            Message::PushNotify(notify) => Ok(Message::SyncComplete(SyncComplete {
                folder_id: notify.folder_id,
                session_id: String::new(),
            })),

            Message::SyncComplete(sc) => Ok(Message::SyncComplete(sc)),

            other => Ok(Message::Error(ProtocolError {
                code: 400,
                message: format!("Unsupported request message: {:?}", other),
            })),
        }
    }

    /// Run a full bidirectional sync session against a connected peer.
    pub async fn sync_with_peer(
        &self,
        p2p: &P2pHandle,
        peer_id: PeerId,
        folder_filter: Option<&str>,
    ) -> Result<SyncReport> {
        let mut report = SyncReport {
            peer_id: peer_id.to_string(),
            ..Default::default()
        };

        // 1. Handshake
        let hello = Message::Hello(Hello::new(
            &self.identity.device_id,
            &self.identity.device_name,
        ));
        let ack = match p2p.send_request(peer_id, hello).await? {
            Message::HelloAck(ack) => ack,
            Message::Error(e) => {
                return Err(Error::Protocol(format!(
                    "Handshake rejected: {}",
                    e.message
                )))
            }
            other => {
                return Err(Error::Protocol(format!(
                    "Unexpected handshake response: {:?}",
                    other
                )))
            }
        };

        let remote_device_id = if ack.device_id.is_empty() {
            peer_id.to_string()
        } else {
            ack.device_id.clone()
        };
        let remote_device_name = if ack.device_name.is_empty() {
            peer_id.to_string()
        } else {
            ack.device_name.clone()
        };
        report.remote_device_id = remote_device_id.clone();
        report.remote_device_name = remote_device_name.clone();

        let now = now_secs();
        let existing_dev = self.db.get_device(&remote_device_id)?;
        let trusted = existing_dev.as_ref().map(|d| d.trusted).unwrap_or(false) || self.auto_trust;
        self.db.upsert_device(&Device {
            device_id: DeviceId(remote_device_id.clone()),
            peer_id: Some(peer_id.to_string()),
            public_key: existing_dev.and_then(|d| d.public_key),
            device_name: remote_device_name.clone(),
            last_seen_at: Some(now),
            created_at: now,
            trusted,
        })?;

        // 2. Sync each enabled matching folder
        let folders = self.db.list_folders()?;
        for folder in folders {
            if !folder.enabled {
                continue;
            }
            if let Some(filter) = folder_filter {
                if folder.folder_id.as_str() != filter && folder.folder_name != filter {
                    continue;
                }
            }

            // Refresh local state from disk first
            let scanner = Scanner::new(self.db.clone(), self.identity.device_id.clone());
            scanner.scan_folder(&folder)?;

            // Join folder on remote peer
            let join_resp = p2p
                .send_request(
                    peer_id,
                    Message::FolderJoin(FolderJoin {
                        folder_id: folder.folder_id.as_str().to_string(),
                        permission: "read_write".into(),
                    }),
                )
                .await?;
            match join_resp {
                Message::FolderJoinAck(j) if j.accepted => {
                    self.db.upsert_peer_folder(&PeerFolder {
                        folder_id: folder.folder_id.clone(),
                        device_id: DeviceId(remote_device_id.clone()),
                        permission: "read_write".into(),
                        joined_at: now,
                        last_sync_at: Some(now),
                    })?;
                }
                Message::FolderJoinAck(j) => {
                    warn!(
                        "Peer {} declined folder {}: {:?}",
                        peer_id, folder.folder_id, j.reason
                    );
                    report.folders_skipped += 1;
                    continue;
                }
                Message::Error(e) => {
                    warn!("FolderJoin error for {}: {}", folder.folder_id, e.message);
                    report.folders_skipped += 1;
                    continue;
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "Unexpected FolderJoin response: {:?}",
                        other
                    )));
                }
            }

            // Fetch remote manifest (paginated)
            let mut remote_entries = Vec::new();
            let mut cursor: Option<String> = None;
            let mut manifest_digest;
            loop {
                let resp = p2p
                    .send_request(
                        peer_id,
                        Message::ManifestRequest(ManifestRequest {
                            folder_id: folder.folder_id.as_str().to_string(),
                            cursor: cursor.clone(),
                            limit: MANIFEST_PAGE_LIMIT,
                        }),
                    )
                    .await?;
                match resp {
                    Message::ManifestResponse(m) => {
                        remote_entries.extend(m.entries);
                        manifest_digest = m.manifest_digest;
                        if m.next_cursor.is_none() {
                            break;
                        }
                        cursor = m.next_cursor;
                    }
                    Message::Error(e) => {
                        return Err(Error::Protocol(format!(
                            "ManifestRequest error: {}",
                            e.message
                        )));
                    }
                    other => {
                        return Err(Error::Protocol(format!(
                            "Unexpected ManifestResponse: {:?}",
                            other
                        )));
                    }
                }
            }

            let local_entries = self.build_manifest_entries(folder.folder_id.as_str())?;
            let local_map: BTreeMap<String, ManifestEntry> = local_entries
                .into_iter()
                .map(|e| (e.relative_path.clone(), e))
                .collect();
            let remote_map: BTreeMap<String, ManifestEntry> = remote_entries
                .into_iter()
                .map(|e| (e.relative_path.clone(), e))
                .collect();

            let mut all_paths: HashSet<String> = local_map.keys().cloned().collect();
            all_paths.extend(remote_map.keys().cloned());

            let mut push_candidates = Vec::new();

            for rel_path in all_paths {
                if let Err(e) = validate_relative_path(&folder.local_path, &rel_path) {
                    warn!("Skipping unsafe path '{}': {}", rel_path, e);
                    continue;
                }

                let local_entry = local_map.get(&rel_path);
                let remote_entry = remote_map.get(&rel_path);

                let local_ver = local_entry.map(manifest_entry_to_version);
                let remote_ver = remote_entry.map(manifest_entry_to_version);

                let action =
                    conflict::resolve(local_ver.as_ref(), remote_ver.as_ref(), &remote_device_name);

                match action {
                    ConflictAction::None => {}
                    ConflictAction::ApplyTombstone => {
                        if let Some(re) = remote_entry {
                            self.apply_local_tombstone(&folder, re)?;
                            report.tombstones_applied += 1;
                        }
                    }
                    ConflictAction::PullRemote => {
                        if let Some(re) = remote_entry {
                            self.pull_remote_file(
                                p2p,
                                peer_id,
                                &folder,
                                re,
                                &remote_device_name,
                                ConflictAction::PullRemote,
                            )
                            .await?;
                            report.files_pulled += 1;
                        }
                    }
                    ConflictAction::KeepBoth {
                        ref conflict_suffix,
                    } => {
                        if let Some(re) = remote_entry {
                            if re.deleted {
                                if let Some((le, lv)) = self.db.get_latest_version_for_path(
                                    folder.folder_id.as_str(),
                                    &rel_path,
                                )? {
                                    self.record_conflict(
                                        folder.folder_id.as_str(),
                                        &rel_path,
                                        &le,
                                        &lv,
                                        re,
                                    )?;
                                    report.conflicts_created += 1;
                                }
                            } else {
                                self.pull_remote_file(
                                    p2p,
                                    peer_id,
                                    &folder,
                                    re,
                                    &remote_device_name,
                                    ConflictAction::KeepBoth {
                                        conflict_suffix: conflict_suffix.clone(),
                                    },
                                )
                                .await?;
                                report.conflicts_created += 1;
                            }
                        }
                    }
                    ConflictAction::PushLocal => {
                        if let Some(le) = local_entry {
                            push_candidates.push(le.clone());
                        }
                    }
                }
            }

            // Push all local-dominating files/tombstones to the remote peer
            for entry in push_candidates {
                let pushed = self.push_local_file(p2p, peer_id, &folder, &entry).await?;
                if pushed {
                    report.files_pushed += 1;
                }
            }

            self.db.upsert_sync_checkpoint(&SyncCheckpoint {
                peer_id: peer_id.to_string(),
                folder_id: folder.folder_id.clone(),
                last_event_sequence: 0,
                last_manifest_hash: Some(manifest_digest),
                updated_at: now_secs(),
            })?;

            let _ = p2p
                .send_request(
                    peer_id,
                    Message::SyncComplete(SyncComplete {
                        folder_id: folder.folder_id.as_str().to_string(),
                        session_id: ack.session_id.clone(),
                    }),
                )
                .await;

            report.folders_synced += 1;
        }

        info!(
            "Sync with {} ({}) complete: {} folders, pulled {}, pushed {}, tombstones {}, conflicts {}",
            report.remote_device_name,
            report.peer_id,
            report.folders_synced,
            report.files_pulled,
            report.files_pushed,
            report.tombstones_applied,
            report.conflicts_created
        );

        Ok(report)
    }

    async fn pull_remote_file(
        &self,
        p2p: &P2pHandle,
        peer_id: PeerId,
        folder: &Folder,
        remote_entry: &ManifestEntry,
        remote_device_name: &str,
        action: ConflictAction,
    ) -> Result<()> {
        let now = now_secs();
        let job_id = format!(
            "pull-{}-{}",
            folder.folder_id.as_str(),
            remote_entry.version_id
        );
        let mut job = TransferJob {
            job_id,
            peer_id: peer_id.to_string(),
            folder_id: folder.folder_id.clone(),
            version_id: VersionId(remote_entry.version_id.clone()),
            direction: "download".into(),
            status: TransferStatus::InProgress,
            total_bytes: remote_entry.file_size,
            transferred_bytes: 0,
            retry_count: 0,
            updated_at: now,
        };
        self.db.upsert_transfer_job(&job)?;

        let missing_hashes: Vec<Vec<u8>> = remote_entry
            .chunks
            .iter()
            .filter(|c| !self.chunk_store.has_chunk(&c.hash))
            .map(|c| c.hash.clone())
            .collect();

        // Download missing chunks in bounded batches (resume skips chunks already in store)
        let mut batch_start = 0;
        while batch_start < missing_hashes.len() {
            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            for hash in &missing_hashes[batch_start..] {
                let est_size = remote_entry
                    .chunks
                    .iter()
                    .find(|c| &c.hash == hash)
                    .map(|c| c.size as usize)
                    .unwrap_or(chunker::AVG_CHUNK_SIZE as usize);
                if !batch.is_empty() && batch_bytes + est_size > CHUNK_BATCH_MAX_BYTES {
                    break;
                }
                batch.push(hash.clone());
                batch_bytes += est_size;
            }
            batch_start += batch.len();

            let resp = p2p
                .send_request(
                    peer_id,
                    Message::ChunkRequest(ChunkRequest {
                        folder_id: folder.folder_id.as_str().to_string(),
                        version_id: remote_entry.version_id.clone(),
                        chunk_hashes: batch,
                    }),
                )
                .await?;

            match resp {
                Message::ChunkBatchResponse(cbr) => {
                    for c in cbr.chunks {
                        self.chunk_store
                            .put_chunk(&c.chunk_hash, &c.data, now_secs())?;
                        job.transferred_bytes += c.data.len() as u64;
                    }
                    job.updated_at = now_secs();
                    self.db.upsert_transfer_job(&job)?;
                }
                Message::Error(e) => {
                    job.status = TransferStatus::Failed;
                    job.retry_count += 1;
                    job.updated_at = now_secs();
                    self.db.upsert_transfer_job(&job)?;
                    return Err(Error::Protocol(format!(
                        "ChunkRequest failed: {}",
                        e.message
                    )));
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "Unexpected ChunkRequest response: {:?}",
                        other
                    )));
                }
            }
        }

        self.finalize_received_file(folder, remote_entry, remote_device_name, action)?;
        job.status = TransferStatus::Completed;
        job.transferred_bytes = job.total_bytes;
        job.updated_at = now_secs();
        self.db.upsert_transfer_job(&job)?;

        Ok(())
    }

    async fn push_local_file(
        &self,
        p2p: &P2pHandle,
        peer_id: PeerId,
        folder: &Folder,
        local_entry: &ManifestEntry,
    ) -> Result<bool> {
        let resp = p2p
            .send_request(
                peer_id,
                Message::PushOffer(PushOffer {
                    folder_id: folder.folder_id.as_str().to_string(),
                    entry: local_entry.clone(),
                }),
            )
            .await?;

        let ack = match resp {
            Message::PushOfferAck(ack) => ack,
            Message::Error(e) => {
                warn!(
                    "PushOffer error for {}: {}",
                    local_entry.relative_path, e.message
                );
                return Ok(false);
            }
            other => {
                return Err(Error::Protocol(format!(
                    "Unexpected PushOffer response: {:?}",
                    other
                )));
            }
        };

        if !ack.accepted {
            debug!(
                "Peer {} declined PushOffer for {}: {:?}",
                peer_id, local_entry.relative_path, ack.reason
            );
            return Ok(false);
        }

        if ack.missing_chunks.is_empty() {
            return Ok(true);
        }

        let chunks_data =
            self.read_chunks_for_version(folder, &local_entry.version_id, &ack.missing_chunks)?;

        let mut idx = 0;
        while idx < chunks_data.len() {
            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            for c in &chunks_data[idx..] {
                if !batch.is_empty() && batch_bytes + c.data.len() > CHUNK_BATCH_MAX_BYTES {
                    break;
                }
                batch_bytes += c.data.len();
                batch.push(c.clone());
            }
            idx += batch.len();

            let ack_resp = p2p
                .send_request(
                    peer_id,
                    Message::PushChunkBatch(PushChunkBatch {
                        folder_id: folder.folder_id.as_str().to_string(),
                        entry: local_entry.clone(),
                        chunks: batch,
                    }),
                )
                .await?;

            match ack_resp {
                Message::TransferAck(ta) if ta.success => {}
                Message::Error(e) => {
                    return Err(Error::Protocol(format!(
                        "PushChunkBatch failed: {}",
                        e.message
                    )));
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "Unexpected PushChunkBatch response: {:?}",
                        other
                    )));
                }
            }
        }

        Ok(true)
    }

    fn build_manifest_entries(&self, folder_id: &str) -> Result<Vec<ManifestEntry>> {
        let files = self.db.list_files(folder_id)?;
        let mut entries = Vec::new();
        for f in files {
            if f.file_type != FileType::File {
                continue;
            }
            let Some(ref vid) = f.current_version_id else {
                continue;
            };
            let Some(ver) = self.db.get_file_version(vid.as_str())? else {
                continue;
            };
            let chunks = if ver.deleted {
                Vec::new()
            } else {
                self.db
                    .list_file_chunks(vid.as_str())?
                    .into_iter()
                    .map(|c| ChunkDescriptor {
                        hash: c.chunk_hash,
                        offset: c.chunk_offset,
                        size: c.chunk_size,
                    })
                    .collect()
            };
            entries.push(ManifestEntry {
                relative_path: f.relative_path,
                version_id: ver.version_id.as_str().to_string(),
                origin_device_id: ver.origin_device_id.as_str().to_string(),
                content_hash: ver.content_hash,
                file_size: ver.file_size,
                vector_clock: ver.vector_clock,
                deleted: ver.deleted,
                modified_at: ver.modified_at,
                chunks,
            });
        }
        Ok(entries)
    }

    fn read_chunks_for_version(
        &self,
        folder: &Folder,
        version_id: &str,
        requested_hashes: &[Vec<u8>],
    ) -> Result<Vec<ChunkResponse>> {
        let chunk_records = self.db.list_file_chunks(version_id)?;
        let mut by_hash: HashMap<Vec<u8>, FileChunkRecord> = chunk_records
            .into_iter()
            .map(|c| (c.chunk_hash.clone(), c))
            .collect();

        // Find the local file path if this version is currently active on disk
        let version = self.db.get_file_version(version_id)?;
        let active_path: Option<PathBuf> = if let Some(ref ver) = version {
            self.db
                .list_files(folder.folder_id.as_str())?
                .into_iter()
                .find(|f| f.file_id == ver.file_id && !f.deleted)
                .map(|f| folder.local_path.join(f.relative_path))
        } else {
            None
        };

        let mut out = Vec::with_capacity(requested_hashes.len());
        for req_hash in requested_hashes {
            if let Some(cached) = self.chunk_store.get_chunk(req_hash)? {
                let offset = by_hash.get(req_hash).map(|c| c.chunk_offset).unwrap_or(0);
                out.push(ChunkResponse {
                    version_id: version_id.to_string(),
                    chunk_hash: req_hash.clone(),
                    offset,
                    data: cached,
                });
                continue;
            }

            if let Some(rec) = by_hash.remove(req_hash) {
                if let Some(ref file_path) = active_path {
                    let data = chunker::read_chunk_from_file(
                        file_path,
                        rec.chunk_offset,
                        rec.chunk_size,
                        &rec.chunk_hash,
                    )?;
                    out.push(ChunkResponse {
                        version_id: version_id.to_string(),
                        chunk_hash: req_hash.clone(),
                        offset: rec.chunk_offset,
                        data,
                    });
                    continue;
                }
            }

            return Err(Error::Other(format!(
                "Requested chunk {} not available for version {}",
                hash_to_hex(req_hash),
                version_id
            )));
        }
        Ok(out)
    }

    fn finalize_received_file(
        &self,
        folder: &Folder,
        remote_entry: &ManifestEntry,
        _remote_device_name: &str,
        action: ConflictAction,
    ) -> Result<()> {
        let now = now_secs();
        let tmp_dir = folder.local_path.join(".p2psync-tmp");

        let chunk_records: Vec<FileChunkRecord> = remote_entry
            .chunks
            .iter()
            .enumerate()
            .map(|(idx, c)| FileChunkRecord {
                version_id: VersionId(remote_entry.version_id.clone()),
                chunk_index: idx as u32,
                chunk_hash: c.hash.clone(),
                chunk_offset: c.offset,
                chunk_size: c.size,
            })
            .collect();

        match action {
            ConflictAction::PullRemote => {
                let dest_path =
                    validate_relative_path(&folder.local_path, &remote_entry.relative_path)?;
                self.chunk_store.assemble_file(
                    &chunk_records,
                    &remote_entry.content_hash,
                    &dest_path,
                    &tmp_dir,
                )?;

                let existing = self
                    .db
                    .get_file_by_path(folder.folder_id.as_str(), &remote_entry.relative_path)?;
                let file_id = existing
                    .map(|e| e.file_id)
                    .unwrap_or_else(|| Uuid::new_v4().to_string());

                let version_id = VersionId(remote_entry.version_id.clone());
                let entry = FileEntry {
                    file_id: file_id.clone(),
                    folder_id: folder.folder_id.clone(),
                    relative_path: remote_entry.relative_path.clone(),
                    current_version_id: Some(version_id.clone()),
                    file_type: FileType::File,
                    deleted: false,
                    last_scanned_at: Some(now),
                };
                self.db.upsert_file(&entry)?;

                let origin_dev = if remote_entry.origin_device_id.is_empty() {
                    self.identity.device_id.clone()
                } else {
                    DeviceId(remote_entry.origin_device_id.clone())
                };
                let event_id = Uuid::new_v4().to_string();
                let ver = FileVersion {
                    version_id: version_id.clone(),
                    file_id,
                    event_id: event_id.clone(),
                    origin_device_id: origin_dev.clone(),
                    vector_clock: remote_entry.vector_clock.clone(),
                    content_hash: remote_entry.content_hash.clone(),
                    file_size: remote_entry.file_size,
                    modified_at: remote_entry.modified_at,
                    deleted: false,
                    created_at: now,
                };
                self.db.insert_file_version(&ver)?;
                self.db
                    .replace_file_chunks(version_id.as_str(), &chunk_records)?;

                let seq = self
                    .db
                    .next_event_sequence(folder.folder_id.as_str(), origin_dev.as_str())?;
                self.db.insert_sync_event(
                    &SyncEvent {
                        event_id,
                        folder_id: folder.folder_id.as_str().to_string(),
                        origin_device_id: origin_dev.as_str().to_string(),
                        sequence_number: seq,
                        event_type: EventType::Update,
                        relative_path: remote_entry.relative_path.clone(),
                        version_id: Some(remote_entry.version_id.clone()),
                        content_hash: Some(remote_entry.content_hash.clone()),
                        file_size: Some(remote_entry.file_size),
                        vector_clock: Some(remote_entry.vector_clock.clone()),
                        deleted: false,
                        created_at: now,
                    },
                    Some(now),
                )?;
            }

            ConflictAction::KeepBoth { conflict_suffix } => {
                let conflict_rel =
                    conflict::conflict_path(&remote_entry.relative_path, &conflict_suffix);
                let conflict_dest = validate_relative_path(&folder.local_path, &conflict_rel)?;
                self.chunk_store.assemble_file(
                    &chunk_records,
                    &remote_entry.content_hash,
                    &conflict_dest,
                    &tmp_dir,
                )?;

                if let Some((local_entry, local_ver)) = self.db.get_latest_version_for_path(
                    folder.folder_id.as_str(),
                    &remote_entry.relative_path,
                )? {
                    self.record_conflict(
                        folder.folder_id.as_str(),
                        &remote_entry.relative_path,
                        &local_entry,
                        &local_ver,
                        remote_entry,
                    )?;
                }
            }

            ConflictAction::ApplyTombstone => {
                self.apply_local_tombstone(folder, remote_entry)?;
            }

            ConflictAction::None | ConflictAction::PushLocal => {}
        }

        let _ = std::fs::remove_dir(&tmp_dir);
        Ok(())
    }

    fn apply_local_tombstone(&self, folder: &Folder, remote_entry: &ManifestEntry) -> Result<()> {
        let dest_path = validate_relative_path(&folder.local_path, &remote_entry.relative_path)?;
        if dest_path.exists() {
            std::fs::remove_file(&dest_path)?;
        }

        let now = now_secs();
        let existing = self
            .db
            .get_file_by_path(folder.folder_id.as_str(), &remote_entry.relative_path)?;
        let file_id = existing
            .map(|e| e.file_id)
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        let version_id = VersionId(remote_entry.version_id.clone());
        let entry = FileEntry {
            file_id: file_id.clone(),
            folder_id: folder.folder_id.clone(),
            relative_path: remote_entry.relative_path.clone(),
            current_version_id: Some(version_id.clone()),
            file_type: FileType::File,
            deleted: true,
            last_scanned_at: Some(now),
        };
        self.db.upsert_file(&entry)?;

        let origin_dev = if remote_entry.origin_device_id.is_empty() {
            self.identity.device_id.clone()
        } else {
            DeviceId(remote_entry.origin_device_id.clone())
        };
        let ver = FileVersion {
            version_id,
            file_id,
            event_id: Uuid::new_v4().to_string(),
            origin_device_id: origin_dev,
            vector_clock: remote_entry.vector_clock.clone(),
            content_hash: Vec::new(),
            file_size: 0,
            modified_at: remote_entry.modified_at,
            deleted: true,
            created_at: now,
        };
        self.db.insert_file_version(&ver)?;
        Ok(())
    }

    fn record_conflict(
        &self,
        folder_id: &str,
        relative_path: &str,
        local_entry: &FileEntry,
        local_ver: &FileVersion,
        remote_entry: &ManifestEntry,
    ) -> Result<()> {
        let now = now_secs();
        let remote_vid = VersionId(remote_entry.version_id.clone());
        let origin_dev = if remote_entry.origin_device_id.is_empty() {
            self.identity.device_id.clone()
        } else {
            DeviceId(remote_entry.origin_device_id.clone())
        };
        self.db.insert_file_version(&FileVersion {
            version_id: remote_vid.clone(),
            file_id: local_entry.file_id.clone(),
            event_id: Uuid::new_v4().to_string(),
            origin_device_id: origin_dev,
            vector_clock: remote_entry.vector_clock.clone(),
            content_hash: remote_entry.content_hash.clone(),
            file_size: remote_entry.file_size,
            modified_at: remote_entry.modified_at,
            deleted: remote_entry.deleted,
            created_at: now,
        })?;

        self.db.insert_conflict(&ConflictRecord {
            conflict_id: Uuid::new_v4().to_string(),
            folder_id: FolderId(folder_id.to_string()),
            relative_path: relative_path.to_string(),
            local_version_id: local_ver.version_id.clone(),
            remote_version_id: remote_vid,
            status: ConflictStatus::Open,
            created_at: now,
            resolved_at: None,
        })?;
        Ok(())
    }

    fn ensure_peer_device_for_access(&self, peer_str: &str) -> Result<Device> {
        if let Some(dev) = self.db.get_device_by_peer_id(peer_str)? {
            return Ok(dev);
        }
        let now = now_secs();
        let dev = Device {
            device_id: DeviceId(peer_str.to_string()),
            peer_id: Some(peer_str.to_string()),
            public_key: None,
            device_name: peer_str.to_string(),
            last_seen_at: Some(now),
            created_at: now,
            trusted: self.auto_trust,
        };
        self.db.upsert_device(&dev)?;
        Ok(dev)
    }

    fn authorize_request(&self, peer_str: &str, folder_id: &str) -> Result<Device> {
        let dev = self.ensure_peer_device_for_access(peer_str)?;
        if !dev.trusted {
            return Err(Error::Unauthorized(format!(
                "Device {} is not trusted",
                dev.device_id
            )));
        }
        if self.db.get_folder(folder_id)?.is_none() {
            return Err(Error::FolderNotFound(folder_id.to_string()));
        }
        Ok(dev)
    }

    // -----------------------------------------------------------------------
    // Zero-config WAN Coordinator & Relay Auto-Discovery
    // -----------------------------------------------------------------------

    /// Probe a `p2psync-server` endpoint (`"IP:PORT"`, `"DOMAIN:PORT"`, or Multiaddr)
    /// and return its `CoordResponse::ServerStatus`.
    pub async fn probe_coordinator_server(
        &self,
        p2p: &P2pHandle,
        server_endpoint: &str,
    ) -> Result<CoordResponse> {
        let server_addr = resolve_server_endpoint(server_endpoint).await?;
        let server_peer_id = p2p.dial(server_addr).await?;
        p2p.send_coord_request(server_peer_id, CoordRequest::Status)
            .await
    }

    /// Connect to a `p2psync-server` VPS using only `IP:PORT` (or `DOMAIN:PORT`),
    /// optionally reserve an automatic Circuit Relay v2 listener slot for NAT traversal,
    /// register zero-knowledge folder tokens, and return discovered peers sharing our folders.
    pub async fn register_and_discover_wan(
        &self,
        p2p: &P2pHandle,
        server_endpoint: &str,
        reserve_relay: bool,
    ) -> Result<(PeerId, Vec<DiscoveredPeer>)> {
        let server_addr = resolve_server_endpoint(server_endpoint).await?;
        let server_peer_id = p2p.dial(server_addr.clone()).await?;

        let folder_tokens: Vec<String> = self
            .db
            .list_folders()?
            .into_iter()
            .filter(|f| f.enabled)
            .map(|f| folder_discovery_token(f.folder_id.as_str()))
            .collect();

        let server_hint = Some(server_addr.to_string());

        if reserve_relay {
            let direct_addrs: Vec<String> = p2p
                .listen_addrs()
                .into_iter()
                .map(|a| a.to_string())
                .filter(|s| !s.contains("/p2p-circuit"))
                .collect();

            let resp = p2p
                .send_coord_request(
                    server_peer_id,
                    CoordRequest::Announce {
                        device_id: self.identity.device_id.as_str().to_string(),
                        device_name: self.identity.device_name.clone(),
                        folder_tokens,
                        direct_addrs,
                        server_addr_hint: server_hint,
                        ttl_secs: 120,
                    },
                )
                .await?;

            match resp {
                CoordResponse::AnnounceAck {
                    relay_listen_addr,
                    peers,
                    ..
                } => {
                    if let Ok(circuit_ma) = relay_listen_addr.parse::<Multiaddr>() {
                        if let Ok(newly_added) = p2p.listen_on(circuit_ma).await {
                            if newly_added {
                                p2p.wait_for_relay_listener(std::time::Duration::from_secs(2))
                                    .await;
                            }
                        }
                    }
                    Ok((server_peer_id, peers))
                }
                CoordResponse::Error { message } => {
                    Err(Error::Protocol(format!("Coordinator error: {message}")))
                }
                other => Err(Error::Protocol(format!(
                    "Unexpected coordinator response: {:?}",
                    other
                ))),
            }
        } else {
            let resp = p2p
                .send_coord_request(
                    server_peer_id,
                    CoordRequest::Lookup {
                        folder_tokens,
                        server_addr_hint: server_hint,
                    },
                )
                .await?;
            match resp {
                CoordResponse::LookupAck { peers, .. } => Ok((server_peer_id, peers)),
                CoordResponse::Error { message } => Err(Error::Protocol(format!(
                    "Coordinator lookup error: {message}"
                ))),
                other => Err(Error::Protocol(format!(
                    "Unexpected coordinator lookup response: {:?}",
                    other
                ))),
            }
        }
    }

    /// Discover all online peers sharing our folders via `p2psync-server`, connect to each
    /// (trying direct addresses first, then automatic Circuit Relay v2 fallback), and run
    /// bidirectional synchronization.
    pub async fn sync_via_coordinator(
        &self,
        p2p: &P2pHandle,
        server_endpoint: &str,
        folder_filter: Option<&str>,
    ) -> Result<Vec<SyncReport>> {
        let (_server_pid, discovered) = self
            .register_and_discover_wan(p2p, server_endpoint, true)
            .await?;

        let mut reports = Vec::new();
        for peer in discovered {
            let Ok(target_pid) = peer.peer_id.parse::<PeerId>() else {
                continue;
            };
            if target_pid == p2p.local_peer_id() {
                continue;
            }

            let mut connected = false;
            for addr_str in &peer.addresses {
                let Ok(ma) = addr_str.parse::<Multiaddr>() else {
                    continue;
                };
                match p2p.dial(ma.clone()).await {
                    Ok(_) => {
                        connected = true;
                        break;
                    }
                    Err(e) => {
                        debug!("Failed candidate address {} for {}: {}", ma, target_pid, e);
                    }
                }
            }

            if !connected {
                warn!(
                    "Could not reach discovered peer {} ({}) via any address",
                    peer.device_name, peer.peer_id
                );
                continue;
            }

            match self.sync_with_peer(p2p, target_pid, folder_filter).await {
                Ok(rep) => reports.push(rep),
                Err(e) => warn!("Sync failed with discovered peer {}: {}", target_pid, e),
            }
        }

        Ok(reports)
    }
}

/// Validate a relative path from a peer and resolve it strictly within `folder_root`.
pub fn validate_relative_path(folder_root: &Path, relative_path: &str) -> Result<PathBuf> {
    if relative_path.is_empty() || relative_path.contains('\0') || relative_path.contains('\\') {
        return Err(Error::PathTraversal(relative_path.to_string()));
    }
    if relative_path == ".p2psync"
        || relative_path.starts_with(".p2psync/")
        || relative_path == ".p2psync-tmp"
        || relative_path.starts_with(".p2psync-tmp/")
    {
        return Err(Error::PathTraversal(relative_path.to_string()));
    }

    let rel = Path::new(relative_path);
    if rel.is_absolute() {
        return Err(Error::PathTraversal(relative_path.to_string()));
    }
    for comp in rel.components() {
        match comp {
            Component::Normal(_) => {}
            _ => return Err(Error::PathTraversal(relative_path.to_string())),
        }
    }

    let canonical_root = folder_root.canonicalize()?;
    let full = canonical_root.join(rel);

    // Check any existing ancestor does not symlink-escape outside canonical_root
    let mut probe = full.as_path();
    while let Some(parent) = probe.parent() {
        if parent.exists() {
            let canon_parent = parent.canonicalize()?;
            if !canon_parent.starts_with(&canonical_root) {
                return Err(Error::PathTraversal(relative_path.to_string()));
            }
            break;
        }
        probe = parent;
    }

    Ok(full)
}

fn manifest_entry_to_version(entry: &ManifestEntry) -> FileVersion {
    FileVersion {
        version_id: VersionId(entry.version_id.clone()),
        file_id: String::new(),
        event_id: String::new(),
        origin_device_id: DeviceId(entry.origin_device_id.clone()),
        vector_clock: entry.vector_clock.clone(),
        content_hash: entry.content_hash.clone(),
        file_size: entry.file_size,
        modified_at: entry.modified_at,
        deleted: entry.deleted,
        created_at: entry.modified_at,
    }
}

fn compute_manifest_digest(entries: &[ManifestEntry]) -> Vec<u8> {
    let mut sorted: Vec<&ManifestEntry> = entries.iter().collect();
    sorted.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    let mut hasher = blake3::Hasher::new();
    for e in sorted {
        hasher.update(e.relative_path.as_bytes());
        hasher.update(&[e.deleted as u8]);
        hasher.update(&e.content_hash);
    }
    hasher.finalize().as_bytes().to_vec()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn path_traversal_is_rejected() {
        let dir = TempDir::new().unwrap();
        assert!(validate_relative_path(dir.path(), "../escape.txt").is_err());
        assert!(validate_relative_path(dir.path(), "/etc/passwd").is_err());
        assert!(validate_relative_path(dir.path(), "a/../../b").is_err());
        assert!(validate_relative_path(dir.path(), ".p2psync/identity.json").is_err());
        assert!(validate_relative_path(dir.path(), "sub/valid.txt").is_ok());
    }

    #[tokio::test]
    async fn two_peers_bidirectional_sync_delete_and_conflict() {
        let dir_a = TempDir::new().unwrap();
        let dir_b = TempDir::new().unwrap();
        let sync_a = dir_a.path().join("shared");
        let sync_b = dir_b.path().join("shared");

        let client_a = SyncClient::new(&dir_a.path().join("data"), "peer-A")
            .unwrap()
            .with_auto_trust(true);
        let client_b = SyncClient::new(&dir_b.path().join("data"), "peer-B")
            .unwrap()
            .with_auto_trust(true);

        let folder_id = client_a.add_folder("docs", &sync_a).unwrap();
        client_b
            .join_folder(folder_id.clone(), "docs", &sync_b)
            .unwrap();

        // Peer A has file1.txt; Peer B has file2.txt
        std::fs::write(sync_a.join("file1.txt"), b"from peer A").unwrap();
        std::fs::write(sync_b.join("file2.txt"), b"from peer B").unwrap();

        let cfg = NetworkConfig {
            enable_mdns: false,
            ..Default::default()
        };
        let p2p_a = client_a
            .start_p2p(cfg.clone(), vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()])
            .await
            .unwrap();
        let p2p_b = client_b
            .start_p2p(cfg, vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()])
            .await
            .unwrap();

        let addrs_b = p2p_b.wait_for_listen_addrs(Duration::from_secs(5)).await;
        assert!(!addrs_b.is_empty());
        let dial_b: Multiaddr = format!("{}/p2p/{}", addrs_b[0], p2p_b.local_peer_id())
            .parse()
            .unwrap();

        p2p_a.dial(dial_b).await.unwrap();

        // 1. Bidirectional sync: A pulls file2.txt and pushes file1.txt
        let rep1 = client_a
            .sync_with_peer(&p2p_a, p2p_b.local_peer_id(), None)
            .await
            .unwrap();
        assert_eq!(rep1.files_pulled, 1);
        assert_eq!(rep1.files_pushed, 1);
        assert_eq!(
            std::fs::read(sync_a.join("file2.txt")).unwrap(),
            b"from peer B"
        );
        assert_eq!(
            std::fs::read(sync_b.join("file1.txt")).unwrap(),
            b"from peer A"
        );

        // 2. Delete on B -> sync -> tombstone removes file1.txt on A
        std::fs::remove_file(sync_b.join("file1.txt")).unwrap();
        let rep2 = client_a
            .sync_with_peer(&p2p_a, p2p_b.local_peer_id(), None)
            .await
            .unwrap();
        assert_eq!(rep2.tombstones_applied, 1);
        assert!(!sync_a.join("file1.txt").exists());

        // 3. Concurrent edit on file2.txt on both A and B -> conflict copy created, no overwrite
        std::fs::write(sync_a.join("file2.txt"), b"edited on A").unwrap();
        std::fs::write(sync_b.join("file2.txt"), b"edited on B").unwrap();
        let rep3 = client_a
            .sync_with_peer(&p2p_a, p2p_b.local_peer_id(), None)
            .await
            .unwrap();
        assert_eq!(rep3.conflicts_created, 1);
        assert_eq!(
            std::fs::read(sync_a.join("file2.txt")).unwrap(),
            b"edited on A"
        );

        let conflicts_a = client_a.list_conflicts(Some(folder_id.as_str())).unwrap();
        assert_eq!(conflicts_a.len(), 1);

        let conflict_files: Vec<_> = std::fs::read_dir(&sync_a)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .contains(".conflict-peer-B-")
            })
            .collect();
        assert_eq!(conflict_files.len(), 1);
        assert_eq!(
            std::fs::read(conflict_files[0].path()).unwrap(),
            b"edited on B"
        );

        p2p_a.shutdown().await;
        p2p_b.shutdown().await;
    }

    #[tokio::test]
    async fn three_peer_mesh_convergence_and_multichunk_transfer() {
        let dir_a = TempDir::new().unwrap();
        let dir_b = TempDir::new().unwrap();
        let dir_c = TempDir::new().unwrap();
        let sync_a = dir_a.path().join("mesh");
        let sync_b = dir_b.path().join("mesh");
        let sync_c = dir_c.path().join("mesh");

        let client_a = SyncClient::new(&dir_a.path().join("data"), "node-A")
            .unwrap()
            .with_auto_trust(true);
        let client_b = SyncClient::new(&dir_b.path().join("data"), "node-B")
            .unwrap()
            .with_auto_trust(true);
        let client_c = SyncClient::new(&dir_c.path().join("data"), "node-C")
            .unwrap()
            .with_auto_trust(true);

        let folder_id = client_a.add_folder("mesh", &sync_a).unwrap();
        client_b
            .join_folder(folder_id.clone(), "mesh", &sync_b)
            .unwrap();
        client_c
            .join_folder(folder_id.clone(), "mesh", &sync_c)
            .unwrap();

        // Create a 300 KB deterministic binary file on A (spans multiple FastCDC chunks)
        let mut big_payload = vec![0u8; 300 * 1024];
        for (i, b) in big_payload.iter_mut().enumerate() {
            *b = ((i * 73 + 19) % 253) as u8;
        }
        std::fs::write(sync_a.join("dataset.bin"), &big_payload).unwrap();
        std::fs::write(sync_c.join("from_c.txt"), b"created on C").unwrap();

        let cfg = NetworkConfig {
            enable_mdns: false,
            ..Default::default()
        };
        let p2p_a = client_a
            .start_p2p(cfg.clone(), vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()])
            .await
            .unwrap();
        let p2p_b = client_b
            .start_p2p(cfg.clone(), vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()])
            .await
            .unwrap();
        let p2p_c = client_c
            .start_p2p(cfg, vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()])
            .await
            .unwrap();

        let addr_b: Multiaddr = format!(
            "{}/p2p/{}",
            p2p_b.wait_for_listen_addrs(Duration::from_secs(5)).await[0],
            p2p_b.local_peer_id()
        )
        .parse()
        .unwrap();
        let addr_c: Multiaddr = format!(
            "{}/p2p/{}",
            p2p_c.wait_for_listen_addrs(Duration::from_secs(5)).await[0],
            p2p_c.local_peer_id()
        )
        .parse()
        .unwrap();

        // Sync A <-> B, then B <-> C, then A <-> B -> all 3 nodes converge!
        p2p_a.dial(addr_b.clone()).await.unwrap();
        client_a
            .sync_with_peer(&p2p_a, p2p_b.local_peer_id(), None)
            .await
            .unwrap();

        p2p_b.dial(addr_c).await.unwrap();
        client_b
            .sync_with_peer(&p2p_b, p2p_c.local_peer_id(), None)
            .await
            .unwrap();

        client_a
            .sync_with_peer(&p2p_a, p2p_b.local_peer_id(), None)
            .await
            .unwrap();

        assert_eq!(
            std::fs::read(sync_b.join("dataset.bin")).unwrap(),
            big_payload
        );
        assert_eq!(
            std::fs::read(sync_c.join("dataset.bin")).unwrap(),
            big_payload
        );
        assert_eq!(
            std::fs::read(sync_a.join("from_c.txt")).unwrap(),
            b"created on C"
        );
        assert_eq!(
            std::fs::read(sync_b.join("from_c.txt")).unwrap(),
            b"created on C"
        );

        p2p_a.shutdown().await;
        p2p_b.shutdown().await;
        p2p_c.shutdown().await;
    }

    #[tokio::test]
    async fn wan_two_peers_auto_discover_and_relay_sync_via_server_ip_port() {
        use crate::coordinator::{spawn_coordinator_server, CoordinatorServerConfig};
        use libp2p::core::multiaddr::Protocol;

        // 1. Start p2psync-server on ephemeral localhost TCP port (simulating VPS)
        let server_dir = TempDir::new().unwrap();
        let server_id = DeviceIdentity::load_or_create(server_dir.path(), "vps-coord").unwrap();
        let server_kp = server_id.libp2p_keypair().unwrap();
        let server = spawn_coordinator_server(
            server_kp,
            CoordinatorServerConfig {
                listen_addrs: vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
                public_host: Some("127.0.0.1".into()),
                public_port: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let srv_addrs = server.wait_for_listen_addrs(Duration::from_secs(5)).await;
        assert!(!srv_addrs.is_empty());
        let srv_port = srv_addrs[0]
            .iter()
            .find_map(|p| match p {
                Protocol::Tcp(port) => Some(port),
                _ => None,
            })
            .unwrap();

        // Notice: clients ONLY know "127.0.0.1:<port>" — NO server PeerId, NO Multiaddr!
        let vps_endpoint = format!("127.0.0.1:{srv_port}");

        // 2. Create two isolated clients behind simulated strict NAT (ZERO inbound listen ports!)
        let dir_a = TempDir::new().unwrap();
        let dir_b = TempDir::new().unwrap();
        let sync_a = dir_a.path().join("wan_folder");
        let sync_b = dir_b.path().join("wan_folder");

        let client_a = SyncClient::new(&dir_a.path().join("data"), "home-linux")
            .unwrap()
            .with_auto_trust(true);
        let client_b = SyncClient::new(&dir_b.path().join("data"), "roaming-win")
            .unwrap()
            .with_auto_trust(true);

        let shared_fid = client_a.add_folder("docs", &sync_a).unwrap();
        client_b.join_folder(shared_fid, "docs", &sync_b).unwrap();

        std::fs::write(sync_a.join("from_linux.txt"), b"hello over WAN relay!").unwrap();
        std::fs::write(
            sync_b.join("from_windows.txt"),
            b"reply from Windows CGNAT!",
        )
        .unwrap();

        let nat_cfg = NetworkConfig {
            enable_mdns: false,
            ..Default::default()
        };
        // Both peers pass vec![] for listen_addrs -> zero direct inbound ports!
        let p2p_a = client_a.start_p2p(nat_cfg.clone(), vec![]).await.unwrap();
        let p2p_b = client_b.start_p2p(nat_cfg, vec![]).await.unwrap();

        // Peer A registers on VPS & reserves automatic /p2p-circuit slot
        let (_, initial_peers) = client_a
            .register_and_discover_wan(&p2p_a, &vps_endpoint, true)
            .await
            .unwrap();
        assert!(initial_peers.is_empty());

        // Peer B only knows vps_endpoint ("127.0.0.1:<port>") -> auto-discovers Peer A & syncs over relay!
        let reports = client_b
            .sync_via_coordinator(&p2p_b, &vps_endpoint, None)
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].files_pulled, 1);
        assert_eq!(reports[0].files_pushed, 1);

        assert_eq!(
            std::fs::read(sync_b.join("from_linux.txt")).unwrap(),
            b"hello over WAN relay!"
        );
        assert_eq!(
            std::fs::read(sync_a.join("from_windows.txt")).unwrap(),
            b"reply from Windows CGNAT!"
        );

        p2p_a.shutdown().await;
        p2p_b.shutdown().await;
        server.shutdown().await;
    }
}
