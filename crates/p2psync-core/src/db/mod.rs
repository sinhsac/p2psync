//! SQLite database layer for local metadata.
//!
//! Each client has its own SQLite database. No shared database between devices.

use crate::error::Result;
use crate::types::*;
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tracing::{debug, info};

/// Database handle (thread-safe wrapper around rusqlite Connection).
#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
}

impl Database {
    /// Open or create a database at the given path.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        db.configure()?;
        db.migrate()?;
        Ok(db)
    }

    /// Open an in-memory database (for tests).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        db.configure()?;
        db.migrate()?;
        Ok(db)
    }

    fn configure(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;
            ",
        )?;
        Ok(())
    }

    /// Run schema migrations.
    fn migrate(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS schema_version (
                version INTEGER PRIMARY KEY
            );

            CREATE TABLE IF NOT EXISTS devices (
                device_id TEXT PRIMARY KEY,
                peer_id TEXT UNIQUE,
                public_key BLOB,
                device_name TEXT NOT NULL,
                last_seen_at INTEGER,
                created_at INTEGER NOT NULL,
                trusted INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS folders (
                folder_id TEXT PRIMARY KEY,
                folder_name TEXT NOT NULL,
                local_path TEXT NOT NULL,
                folder_key BLOB,
                created_at INTEGER NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS peer_folders (
                folder_id TEXT NOT NULL,
                device_id TEXT NOT NULL,
                permission TEXT NOT NULL DEFAULT 'read_write',
                joined_at INTEGER NOT NULL,
                last_sync_at INTEGER,
                PRIMARY KEY (folder_id, device_id),
                FOREIGN KEY (folder_id) REFERENCES folders(folder_id),
                FOREIGN KEY (device_id) REFERENCES devices(device_id)
            );

            CREATE TABLE IF NOT EXISTS files (
                file_id TEXT PRIMARY KEY,
                folder_id TEXT NOT NULL,
                relative_path TEXT NOT NULL,
                current_version_id TEXT,
                file_type INTEGER NOT NULL DEFAULT 0,
                deleted INTEGER NOT NULL DEFAULT 0,
                local_inode TEXT,
                last_scanned_at INTEGER,
                UNIQUE (folder_id, relative_path),
                FOREIGN KEY (folder_id) REFERENCES folders(folder_id)
            );

            CREATE TABLE IF NOT EXISTS file_versions (
                version_id TEXT PRIMARY KEY,
                file_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                origin_device_id TEXT NOT NULL,
                vector_clock BLOB NOT NULL,
                content_hash BLOB NOT NULL,
                file_size INTEGER NOT NULL,
                modified_at INTEGER NOT NULL,
                deleted INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                FOREIGN KEY (file_id) REFERENCES files(file_id)
            );

            CREATE TABLE IF NOT EXISTS file_chunks (
                version_id TEXT NOT NULL,
                chunk_index INTEGER NOT NULL,
                chunk_hash BLOB NOT NULL,
                chunk_offset INTEGER NOT NULL,
                chunk_size INTEGER NOT NULL,
                PRIMARY KEY (version_id, chunk_index),
                FOREIGN KEY (version_id) REFERENCES file_versions(version_id)
            );

            CREATE TABLE IF NOT EXISTS chunk_cache (
                chunk_hash BLOB PRIMARY KEY,
                storage_path TEXT NOT NULL,
                size INTEGER NOT NULL,
                verified INTEGER NOT NULL DEFAULT 0,
                ref_count INTEGER NOT NULL DEFAULT 1,
                last_accessed_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sync_events (
                event_id TEXT PRIMARY KEY,
                folder_id TEXT NOT NULL,
                origin_device_id TEXT NOT NULL,
                sequence_number INTEGER NOT NULL,
                event_type INTEGER NOT NULL,
                payload BLOB,
                signature BLOB,
                created_at INTEGER NOT NULL,
                applied_at INTEGER,
                UNIQUE (folder_id, origin_device_id, sequence_number),
                FOREIGN KEY (folder_id) REFERENCES folders(folder_id)
            );

            CREATE TABLE IF NOT EXISTS transfer_jobs (
                job_id TEXT PRIMARY KEY,
                peer_id TEXT NOT NULL,
                folder_id TEXT NOT NULL,
                version_id TEXT NOT NULL,
                direction TEXT NOT NULL,
                status INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER NOT NULL DEFAULT 0,
                transferred_bytes INTEGER NOT NULL DEFAULT 0,
                retry_count INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS conflicts (
                conflict_id TEXT PRIMARY KEY,
                folder_id TEXT NOT NULL,
                relative_path TEXT NOT NULL,
                local_version_id TEXT NOT NULL,
                remote_version_id TEXT NOT NULL,
                status INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                resolved_at INTEGER,
                FOREIGN KEY (folder_id) REFERENCES folders(folder_id)
            );

            CREATE TABLE IF NOT EXISTS sync_checkpoints (
                peer_id TEXT NOT NULL,
                folder_id TEXT NOT NULL,
                last_event_sequence INTEGER NOT NULL DEFAULT 0,
                last_manifest_hash BLOB,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (peer_id, folder_id)
            );

            CREATE INDEX IF NOT EXISTS idx_files_folder ON files(folder_id);
            CREATE INDEX IF NOT EXISTS idx_file_versions_file ON file_versions(file_id);
            CREATE INDEX IF NOT EXISTS idx_sync_events_folder ON sync_events(folder_id);
            CREATE INDEX IF NOT EXISTS idx_transfer_jobs_status ON transfer_jobs(status);
            "#,
        )?;

        // Set schema version
        conn.execute(
            "INSERT OR IGNORE INTO schema_version (version) VALUES (1)",
            [],
        )?;
        info!("Database schema migrated to version 1");
        Ok(())
    }

    // --- Device operations ---

    pub fn upsert_device(&self, device: &Device) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO devices (device_id, peer_id, public_key, device_name, last_seen_at, created_at, trusted)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(device_id) DO UPDATE SET
                peer_id = excluded.peer_id,
                public_key = excluded.public_key,
                device_name = excluded.device_name,
                last_seen_at = excluded.last_seen_at,
                trusted = excluded.trusted",
            params![
                device.device_id.as_str(),
                device.peer_id,
                device.public_key,
                device.device_name,
                device.last_seen_at,
                device.created_at,
                device.trusted as i32,
            ],
        )?;
        Ok(())
    }

    pub fn get_device(&self, device_id: &str) -> Result<Option<Device>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT device_id, peer_id, public_key, device_name, last_seen_at, created_at, trusted
             FROM devices WHERE device_id = ?1",
        )?;
        let device = stmt
            .query_row(params![device_id], |row| {
                Ok(Device {
                    device_id: DeviceId(row.get(0)?),
                    peer_id: row.get(1)?,
                    public_key: row.get(2)?,
                    device_name: row.get(3)?,
                    last_seen_at: row.get(4)?,
                    created_at: row.get(5)?,
                    trusted: row.get::<_, i32>(6)? != 0,
                })
            })
            .optional()?;
        Ok(device)
    }

    pub fn list_devices(&self) -> Result<Vec<Device>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT device_id, peer_id, public_key, device_name, last_seen_at, created_at, trusted
             FROM devices ORDER BY device_name",
        )?;
        let devices = stmt
            .query_map([], |row| {
                Ok(Device {
                    device_id: DeviceId(row.get(0)?),
                    peer_id: row.get(1)?,
                    public_key: row.get(2)?,
                    device_name: row.get(3)?,
                    last_seen_at: row.get(4)?,
                    created_at: row.get(5)?,
                    trusted: row.get::<_, i32>(6)? != 0,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(devices)
    }

    // --- Folder operations ---

    pub fn insert_folder(&self, folder: &Folder) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO folders (folder_id, folder_name, local_path, created_at, enabled)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                folder.folder_id.as_str(),
                folder.folder_name,
                folder.local_path.to_string_lossy(),
                folder.created_at,
                folder.enabled as i32,
            ],
        )?;
        debug!("Inserted folder {}", folder.folder_id);
        Ok(())
    }

    pub fn get_folder(&self, folder_id: &str) -> Result<Option<Folder>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, folder_name, local_path, created_at, enabled
             FROM folders WHERE folder_id = ?1",
        )?;
        let folder = stmt
            .query_row(params![folder_id], |row| {
                Ok(Folder {
                    folder_id: FolderId(row.get(0)?),
                    folder_name: row.get(1)?,
                    local_path: std::path::PathBuf::from(row.get::<_, String>(2)?),
                    created_at: row.get(3)?,
                    enabled: row.get::<_, i32>(4)? != 0,
                })
            })
            .optional()?;
        Ok(folder)
    }

    pub fn list_folders(&self) -> Result<Vec<Folder>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, folder_name, local_path, created_at, enabled
             FROM folders ORDER BY folder_name",
        )?;
        let folders = stmt
            .query_map([], |row| {
                Ok(Folder {
                    folder_id: FolderId(row.get(0)?),
                    folder_name: row.get(1)?,
                    local_path: std::path::PathBuf::from(row.get::<_, String>(2)?),
                    created_at: row.get(3)?,
                    enabled: row.get::<_, i32>(4)? != 0,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(folders)
    }

    pub fn remove_folder(&self, folder_id: &str) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM file_chunks WHERE version_id IN (
                SELECT fv.version_id FROM file_versions fv
                JOIN files f ON fv.file_id = f.file_id
                WHERE f.folder_id = ?1
            )",
            params![folder_id],
        )?;
        tx.execute(
            "DELETE FROM file_versions WHERE file_id IN (
                SELECT file_id FROM files WHERE folder_id = ?1
            )",
            params![folder_id],
        )?;
        tx.execute("DELETE FROM files WHERE folder_id = ?1", params![folder_id])?;
        tx.execute(
            "DELETE FROM sync_events WHERE folder_id = ?1",
            params![folder_id],
        )?;
        tx.execute(
            "DELETE FROM transfer_jobs WHERE folder_id = ?1",
            params![folder_id],
        )?;
        tx.execute(
            "DELETE FROM conflicts WHERE folder_id = ?1",
            params![folder_id],
        )?;
        tx.execute(
            "DELETE FROM sync_checkpoints WHERE folder_id = ?1",
            params![folder_id],
        )?;
        tx.execute(
            "DELETE FROM peer_folders WHERE folder_id = ?1",
            params![folder_id],
        )?;
        tx.execute(
            "DELETE FROM folders WHERE folder_id = ?1",
            params![folder_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn get_device_by_peer_id(&self, peer_id: &str) -> Result<Option<Device>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT device_id, peer_id, public_key, device_name, last_seen_at, created_at, trusted
             FROM devices WHERE peer_id = ?1",
        )?;
        let device = stmt
            .query_row(params![peer_id], |row| {
                Ok(Device {
                    device_id: DeviceId(row.get(0)?),
                    peer_id: row.get(1)?,
                    public_key: row.get(2)?,
                    device_name: row.get(3)?,
                    last_seen_at: row.get(4)?,
                    created_at: row.get(5)?,
                    trusted: row.get::<_, i32>(6)? != 0,
                })
            })
            .optional()?;
        Ok(device)
    }

    pub fn set_device_trusted(&self, device_id: &str, trusted: bool) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE devices SET trusted = ?2 WHERE device_id = ?1",
            params![device_id, trusted as i32],
        )?;
        Ok(updated > 0)
    }

    // --- Peer folder ACL operations ---

    pub fn upsert_peer_folder(&self, pf: &PeerFolder) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO peer_folders (folder_id, device_id, permission, joined_at, last_sync_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(folder_id, device_id) DO UPDATE SET
                permission = excluded.permission,
                last_sync_at = COALESCE(excluded.last_sync_at, peer_folders.last_sync_at)",
            params![
                pf.folder_id.as_str(),
                pf.device_id.as_str(),
                pf.permission,
                pf.joined_at,
                pf.last_sync_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_peer_folder(&self, folder_id: &str, device_id: &str) -> Result<Option<PeerFolder>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, device_id, permission, joined_at, last_sync_at
             FROM peer_folders WHERE folder_id = ?1 AND device_id = ?2",
        )?;
        let pf = stmt
            .query_row(params![folder_id, device_id], |row| {
                Ok(PeerFolder {
                    folder_id: FolderId(row.get(0)?),
                    device_id: DeviceId(row.get(1)?),
                    permission: row.get(2)?,
                    joined_at: row.get(3)?,
                    last_sync_at: row.get(4)?,
                })
            })
            .optional()?;
        Ok(pf)
    }

    pub fn list_peer_folders(&self, folder_id: &str) -> Result<Vec<PeerFolder>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, device_id, permission, joined_at, last_sync_at
             FROM peer_folders WHERE folder_id = ?1 ORDER BY joined_at",
        )?;
        let rows = stmt
            .query_map(params![folder_id], |row| {
                Ok(PeerFolder {
                    folder_id: FolderId(row.get(0)?),
                    device_id: DeviceId(row.get(1)?),
                    permission: row.get(2)?,
                    joined_at: row.get(3)?,
                    last_sync_at: row.get(4)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // --- File operations ---

    pub fn upsert_file(&self, entry: &FileEntry) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO files (file_id, folder_id, relative_path, current_version_id, file_type, deleted, last_scanned_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(folder_id, relative_path) DO UPDATE SET
                current_version_id = excluded.current_version_id,
                file_type = excluded.file_type,
                deleted = excluded.deleted,
                last_scanned_at = excluded.last_scanned_at",
            params![
                entry.file_id,
                entry.folder_id.as_str(),
                entry.relative_path,
                entry.current_version_id.as_ref().map(|v| v.as_str()),
                entry.file_type as u8,
                entry.deleted as i32,
                entry.last_scanned_at,
            ],
        )?;
        Ok(())
    }

    pub fn count_files(&self, folder_id: &str) -> Result<u64> {
        let conn = self.conn.lock().unwrap();
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM files WHERE folder_id = ?1 AND deleted = 0",
            params![folder_id],
            |row| row.get(0),
        )?;
        Ok(count as u64)
    }

    pub fn list_files(&self, folder_id: &str) -> Result<Vec<FileEntry>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT file_id, folder_id, relative_path, current_version_id, file_type, deleted, last_scanned_at
             FROM files WHERE folder_id = ?1 ORDER BY relative_path",
        )?;
        let files = stmt
            .query_map(params![folder_id], |row| {
                let version_id: Option<String> = row.get(3)?;
                Ok(FileEntry {
                    file_id: row.get(0)?,
                    folder_id: FolderId(row.get(1)?),
                    relative_path: row.get(2)?,
                    current_version_id: version_id.map(VersionId),
                    file_type: match row.get::<_, u8>(4)? {
                        1 => FileType::Directory,
                        2 => FileType::Symlink,
                        _ => FileType::File,
                    },
                    deleted: row.get::<_, i32>(5)? != 0,
                    last_scanned_at: row.get(6)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(files)
    }

    pub fn get_file_by_path(
        &self,
        folder_id: &str,
        relative_path: &str,
    ) -> Result<Option<FileEntry>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT file_id, folder_id, relative_path, current_version_id, file_type, deleted, last_scanned_at
             FROM files WHERE folder_id = ?1 AND relative_path = ?2",
        )?;
        let entry = stmt
            .query_row(params![folder_id, relative_path], |row| {
                let version_id: Option<String> = row.get(3)?;
                Ok(FileEntry {
                    file_id: row.get(0)?,
                    folder_id: FolderId(row.get(1)?),
                    relative_path: row.get(2)?,
                    current_version_id: version_id.map(VersionId),
                    file_type: match row.get::<_, u8>(4)? {
                        1 => FileType::Directory,
                        2 => FileType::Symlink,
                        _ => FileType::File,
                    },
                    deleted: row.get::<_, i32>(5)? != 0,
                    last_scanned_at: row.get(6)?,
                })
            })
            .optional()?;
        Ok(entry)
    }

    // --- Version operations ---

    pub fn insert_file_version(&self, version: &FileVersion) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let vc_bytes = serde_json::to_vec(&version.vector_clock)?;
        conn.execute(
            "INSERT OR REPLACE INTO file_versions
             (version_id, file_id, event_id, origin_device_id, vector_clock, content_hash, file_size, modified_at, deleted, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                version.version_id.as_str(),
                version.file_id,
                version.event_id,
                version.origin_device_id.as_str(),
                vc_bytes,
                version.content_hash,
                version.file_size as i64,
                version.modified_at,
                version.deleted as i32,
                version.created_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_file_version(&self, version_id: &str) -> Result<Option<FileVersion>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT version_id, file_id, event_id, origin_device_id, vector_clock, content_hash, file_size, modified_at, deleted, created_at
             FROM file_versions WHERE version_id = ?1",
        )?;
        let row = stmt
            .query_row(params![version_id], |row| {
                let vc_bytes: Vec<u8> = row.get(4)?;
                let vector_clock: VectorClock = serde_json::from_slice(&vc_bytes)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                Ok(FileVersion {
                    version_id: VersionId(row.get(0)?),
                    file_id: row.get(1)?,
                    event_id: row.get(2)?,
                    origin_device_id: DeviceId(row.get(3)?),
                    vector_clock,
                    content_hash: row.get(5)?,
                    file_size: row.get::<_, i64>(6)? as u64,
                    modified_at: row.get(7)?,
                    deleted: row.get::<_, i32>(8)? != 0,
                    created_at: row.get(9)?,
                })
            })
            .optional()?;
        Ok(row)
    }

    pub fn get_latest_version_for_path(
        &self,
        folder_id: &str,
        relative_path: &str,
    ) -> Result<Option<(FileEntry, FileVersion)>> {
        let Some(entry) = self.get_file_by_path(folder_id, relative_path)? else {
            return Ok(None);
        };
        let Some(ref vid) = entry.current_version_id else {
            return Ok(None);
        };
        let Some(version) = self.get_file_version(vid.as_str())? else {
            return Ok(None);
        };
        Ok(Some((entry, version)))
    }

    // --- Chunk operations ---

    pub fn replace_file_chunks(&self, version_id: &str, chunks: &[FileChunkRecord]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM file_chunks WHERE version_id = ?1",
            params![version_id],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO file_chunks (version_id, chunk_index, chunk_hash, chunk_offset, chunk_size)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for c in chunks {
                stmt.execute(params![
                    version_id,
                    c.chunk_index as i64,
                    c.chunk_hash,
                    c.chunk_offset as i64,
                    c.chunk_size as i64,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_file_chunks(&self, version_id: &str) -> Result<Vec<FileChunkRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT version_id, chunk_index, chunk_hash, chunk_offset, chunk_size
             FROM file_chunks WHERE version_id = ?1 ORDER BY chunk_index ASC",
        )?;
        let rows = stmt
            .query_map(params![version_id], |row| {
                Ok(FileChunkRecord {
                    version_id: VersionId(row.get(0)?),
                    chunk_index: row.get::<_, i64>(1)? as u32,
                    chunk_hash: row.get(2)?,
                    chunk_offset: row.get::<_, i64>(3)? as u64,
                    chunk_size: row.get::<_, i64>(4)? as u32,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn upsert_chunk_cache(
        &self,
        chunk_hash: &[u8],
        storage_path: &str,
        size: u64,
        verified: bool,
        now: i64,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO chunk_cache (chunk_hash, storage_path, size, verified, ref_count, last_accessed_at)
             VALUES (?1, ?2, ?3, ?4, 1, ?5)
             ON CONFLICT(chunk_hash) DO UPDATE SET
                storage_path = excluded.storage_path,
                size = excluded.size,
                verified = excluded.verified,
                last_accessed_at = excluded.last_accessed_at",
            params![chunk_hash, storage_path, size as i64, verified as i32, now],
        )?;
        Ok(())
    }

    pub fn get_chunk_cache(&self, chunk_hash: &[u8]) -> Result<Option<(String, u64, bool)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT storage_path, size, verified FROM chunk_cache WHERE chunk_hash = ?1",
        )?;
        let row = stmt
            .query_row(params![chunk_hash], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)? as u64,
                    row.get::<_, i32>(2)? != 0,
                ))
            })
            .optional()?;
        Ok(row)
    }

    // --- Event log operations ---

    pub fn next_event_sequence(&self, folder_id: &str, origin_device_id: &str) -> Result<u64> {
        let conn = self.conn.lock().unwrap();
        let max_seq: Option<i64> = conn.query_row(
            "SELECT MAX(sequence_number) FROM sync_events WHERE folder_id = ?1 AND origin_device_id = ?2",
            params![folder_id, origin_device_id],
            |row| row.get(0),
        )?;
        Ok(max_seq.unwrap_or(0) as u64 + 1)
    }

    pub fn insert_sync_event(
        &self,
        event: &crate::protocol::SyncEvent,
        applied_at: Option<i64>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let payload = serde_json::to_vec(event)?;
        conn.execute(
            "INSERT OR IGNORE INTO sync_events
             (event_id, folder_id, origin_device_id, sequence_number, event_type, payload, signature, created_at, applied_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, ?7, ?8)",
            params![
                event.event_id,
                event.folder_id,
                event.origin_device_id,
                event.sequence_number as i64,
                event.event_type as u8 as i32,
                payload,
                event.created_at,
                applied_at,
            ],
        )?;
        Ok(())
    }

    pub fn list_sync_events_after(
        &self,
        folder_id: &str,
        after_sequence: u64,
        limit: u32,
    ) -> Result<Vec<crate::protocol::SyncEvent>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT payload FROM sync_events
             WHERE folder_id = ?1 AND sequence_number > ?2
             ORDER BY sequence_number ASC, created_at ASC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(
                params![folder_id, after_sequence as i64, limit as i64],
                |row| {
                    let bytes: Vec<u8> = row.get(0)?;
                    let event: crate::protocol::SyncEvent = serde_json::from_slice(&bytes)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                    Ok(event)
                },
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // --- Checkpoints ---

    pub fn upsert_sync_checkpoint(&self, cp: &SyncCheckpoint) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO sync_checkpoints (peer_id, folder_id, last_event_sequence, last_manifest_hash, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(peer_id, folder_id) DO UPDATE SET
                last_event_sequence = excluded.last_event_sequence,
                last_manifest_hash = excluded.last_manifest_hash,
                updated_at = excluded.updated_at",
            params![
                cp.peer_id,
                cp.folder_id.as_str(),
                cp.last_event_sequence as i64,
                cp.last_manifest_hash,
                cp.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_sync_checkpoint(
        &self,
        peer_id: &str,
        folder_id: &str,
    ) -> Result<Option<SyncCheckpoint>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT peer_id, folder_id, last_event_sequence, last_manifest_hash, updated_at
             FROM sync_checkpoints WHERE peer_id = ?1 AND folder_id = ?2",
        )?;
        let row = stmt
            .query_row(params![peer_id, folder_id], |row| {
                Ok(SyncCheckpoint {
                    peer_id: row.get(0)?,
                    folder_id: FolderId(row.get(1)?),
                    last_event_sequence: row.get::<_, i64>(2)? as u64,
                    last_manifest_hash: row.get(3)?,
                    updated_at: row.get(4)?,
                })
            })
            .optional()?;
        Ok(row)
    }

    // --- Transfer jobs ---

    pub fn upsert_transfer_job(&self, job: &TransferJob) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO transfer_jobs
             (job_id, peer_id, folder_id, version_id, direction, status, total_bytes, transferred_bytes, retry_count, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(job_id) DO UPDATE SET
                status = excluded.status,
                total_bytes = excluded.total_bytes,
                transferred_bytes = excluded.transferred_bytes,
                retry_count = excluded.retry_count,
                updated_at = excluded.updated_at",
            params![
                job.job_id,
                job.peer_id,
                job.folder_id.as_str(),
                job.version_id.as_str(),
                job.direction,
                job.status as i32,
                job.total_bytes as i64,
                job.transferred_bytes as i64,
                job.retry_count as i64,
                job.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_transfer_job(
        &self,
        peer_id: &str,
        folder_id: &str,
        version_id: &str,
    ) -> Result<Option<TransferJob>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT job_id, peer_id, folder_id, version_id, direction, status, total_bytes, transferred_bytes, retry_count, updated_at
             FROM transfer_jobs
             WHERE peer_id = ?1 AND folder_id = ?2 AND version_id = ?3
             ORDER BY updated_at DESC LIMIT 1",
        )?;
        let row = stmt
            .query_row(params![peer_id, folder_id, version_id], |row| {
                Ok(TransferJob {
                    job_id: row.get(0)?,
                    peer_id: row.get(1)?,
                    folder_id: FolderId(row.get(2)?),
                    version_id: VersionId(row.get(3)?),
                    direction: row.get(4)?,
                    status: TransferStatus::from_i32(row.get(5)?),
                    total_bytes: row.get::<_, i64>(6)? as u64,
                    transferred_bytes: row.get::<_, i64>(7)? as u64,
                    retry_count: row.get::<_, i64>(8)? as u32,
                    updated_at: row.get(9)?,
                })
            })
            .optional()?;
        Ok(row)
    }

    pub fn list_transfer_jobs(
        &self,
        status_filter: Option<TransferStatus>,
    ) -> Result<Vec<TransferJob>> {
        let conn = self.conn.lock().unwrap();
        let (sql, filter_val): (&str, Option<i32>) = match status_filter {
            Some(st) => (
                "SELECT job_id, peer_id, folder_id, version_id, direction, status, total_bytes, transferred_bytes, retry_count, updated_at
                 FROM transfer_jobs WHERE status = ?1 ORDER BY updated_at DESC",
                Some(st as i32),
            ),
            None => (
                "SELECT job_id, peer_id, folder_id, version_id, direction, status, total_bytes, transferred_bytes, retry_count, updated_at
                 FROM transfer_jobs ORDER BY updated_at DESC",
                None,
            ),
        };
        let mut stmt = conn.prepare(sql)?;
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<TransferJob> {
            Ok(TransferJob {
                job_id: row.get(0)?,
                peer_id: row.get(1)?,
                folder_id: FolderId(row.get(2)?),
                version_id: VersionId(row.get(3)?),
                direction: row.get(4)?,
                status: TransferStatus::from_i32(row.get(5)?),
                total_bytes: row.get::<_, i64>(6)? as u64,
                transferred_bytes: row.get::<_, i64>(7)? as u64,
                retry_count: row.get::<_, i64>(8)? as u32,
                updated_at: row.get(9)?,
            })
        };
        let rows = if let Some(val) = filter_val {
            stmt.query_map(params![val], map_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?
        } else {
            stmt.query_map([], map_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        Ok(rows)
    }

    // --- Conflicts ---

    pub fn insert_conflict(&self, conflict: &ConflictRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO conflicts
             (conflict_id, folder_id, relative_path, local_version_id, remote_version_id, status, created_at, resolved_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                conflict.conflict_id,
                conflict.folder_id.as_str(),
                conflict.relative_path,
                conflict.local_version_id.as_str(),
                conflict.remote_version_id.as_str(),
                conflict.status as i32,
                conflict.created_at,
                conflict.resolved_at,
            ],
        )?;
        Ok(())
    }

    pub fn list_conflicts(&self, folder_id: Option<&str>) -> Result<Vec<ConflictRecord>> {
        let conn = self.conn.lock().unwrap();
        let (sql, fid) = match folder_id {
            Some(f) => (
                "SELECT conflict_id, folder_id, relative_path, local_version_id, remote_version_id, status, created_at, resolved_at
                 FROM conflicts WHERE folder_id = ?1 ORDER BY created_at DESC",
                Some(f),
            ),
            None => (
                "SELECT conflict_id, folder_id, relative_path, local_version_id, remote_version_id, status, created_at, resolved_at
                 FROM conflicts ORDER BY created_at DESC",
                None,
            ),
        };
        let mut stmt = conn.prepare(sql)?;
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<ConflictRecord> {
            Ok(ConflictRecord {
                conflict_id: row.get(0)?,
                folder_id: FolderId(row.get(1)?),
                relative_path: row.get(2)?,
                local_version_id: VersionId(row.get(3)?),
                remote_version_id: VersionId(row.get(4)?),
                status: ConflictStatus::from_i32(row.get(5)?),
                created_at: row.get(6)?,
                resolved_at: row.get(7)?,
            })
        };
        let rows = if let Some(f) = fid {
            stmt.query_map(params![f], map_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?
        } else {
            stmt.query_map([], map_row)?
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        Ok(rows)
    }

    pub fn resolve_conflict(&self, conflict_id: &str, resolved_at: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE conflicts SET status = ?2, resolved_at = ?3 WHERE conflict_id = ?1",
            params![conflict_id, ConflictStatus::Resolved as i32, resolved_at],
        )?;
        Ok(updated > 0)
    }
}
