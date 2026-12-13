//! Filesystem scanner for discovering and tracking file changes in a folder.

use crate::db::Database;
use crate::error::Result;
use crate::fs::chunker::chunk_file;
use crate::fs::hasher::{hash_file, hash_to_hex};
use crate::protocol::{EventType, SyncEvent};
use crate::types::*;
use ignore::WalkBuilder;
use std::collections::HashSet;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Scanner that walks a directory tree and incrementally indexes changes into the database.
pub struct Scanner {
    db: Database,
    device_id: DeviceId,
}

impl Scanner {
    pub fn new(db: Database, device_id: DeviceId) -> Self {
        Self { db, device_id }
    }

    /// Validate that `candidate` stays inside `canonical_root` (blocks symlink escape & traversal).
    pub fn validate_path_within_root(canonical_root: &Path, candidate: &Path) -> Result<bool> {
        let canonical = match candidate.canonicalize() {
            Ok(p) => p,
            Err(_) => return Ok(false),
        };
        Ok(canonical.starts_with(canonical_root))
    }

    /// Scan a folder and update the local database with created, updated, and deleted files.
    pub fn scan_folder(&self, folder: &Folder) -> Result<ScanResult> {
        info!(
            "Scanning folder '{}' at {:?}",
            folder.folder_name, folder.local_path
        );

        if !folder.local_path.exists() {
            return Err(crate::error::Error::InvalidPath(format!(
                "Folder path does not exist: {:?}",
                folder.local_path
            )));
        }

        let canonical_root = folder.local_path.canonicalize()?;
        let mut result = ScanResult::default();
        let now = now_secs();
        let mut seen_paths: HashSet<String> = HashSet::new();

        let walker = WalkBuilder::new(&folder.local_path)
            .hidden(false)
            .git_ignore(true)
            .git_global(true)
            .git_exclude(true)
            .require_git(false)
            .follow_links(false)
            .build();

        for entry in walker {
            let entry = match entry {
                Ok(e) => e,
                Err(e) => {
                    warn!("Walk error: {}", e);
                    result.errors += 1;
                    continue;
                }
            };

            let path = entry.path();

            // Skip the root itself
            if path == folder.local_path.as_path() {
                continue;
            }

            let relative = match path.strip_prefix(&folder.local_path) {
                Ok(r) => r,
                Err(_) => {
                    warn!("Failed to strip prefix for {:?}", path);
                    continue;
                }
            };

            // Security: reject path traversal attempts
            if relative
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                warn!("Path traversal detected, skipping: {:?}", relative);
                result.errors += 1;
                continue;
            }

            let relative_str = relative.to_string_lossy().replace('\\', "/");

            // Skip internal p2psync temporary/metadata directories
            if relative_str == ".p2psync"
                || relative_str.starts_with(".p2psync/")
                || relative_str == ".p2psync-tmp"
                || relative_str.starts_with(".p2psync-tmp/")
            {
                continue;
            }

            // Security: block symlink escape outside folder root
            if !Self::validate_path_within_root(&canonical_root, path)? {
                warn!("Path escapes folder root, skipping: {:?}", relative);
                result.errors += 1;
                continue;
            }

            if entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
                seen_paths.insert(relative_str.clone());
                let existing = self
                    .db
                    .get_file_by_path(folder.folder_id.as_str(), &relative_str)?;
                let file_id = existing
                    .as_ref()
                    .map(|e| e.file_id.clone())
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let file_entry = FileEntry {
                    file_id,
                    folder_id: folder.folder_id.clone(),
                    relative_path: relative_str,
                    current_version_id: None,
                    file_type: FileType::Directory,
                    deleted: false,
                    last_scanned_at: Some(now),
                };
                self.db.upsert_file(&file_entry)?;
                result.directories += 1;
                continue;
            }

            if !entry.file_type().map(|ft| ft.is_file()).unwrap_or(false) {
                // Skip symlinks and special files
                continue;
            }

            seen_paths.insert(relative_str.clone());

            // Hash the file
            let content_hash = match hash_file(path) {
                Ok(h) => h,
                Err(e) => {
                    warn!("Failed to hash {:?}: {}", path, e);
                    result.errors += 1;
                    continue;
                }
            };

            let metadata = match std::fs::metadata(path) {
                Ok(m) => m,
                Err(e) => {
                    warn!("Failed to stat {:?}: {}", path, e);
                    result.errors += 1;
                    continue;
                }
            };

            let file_size = metadata.len();
            let modified_at = metadata
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(now);

            result.files += 1;
            result.total_bytes += file_size;

            let existing = self
                .db
                .get_latest_version_for_path(folder.folder_id.as_str(), &relative_str)?;

            if let Some((existing_entry, existing_ver)) = &existing {
                if !existing_entry.deleted
                    && !existing_ver.deleted
                    && existing_ver.content_hash == content_hash
                    && existing_ver.file_size == file_size
                {
                    // Unchanged file: just refresh last_scanned_at
                    let mut refreshed = existing_entry.clone();
                    refreshed.last_scanned_at = Some(now);
                    self.db.upsert_file(&refreshed)?;
                    result.unchanged += 1;
                    continue;
                }
            }

            let (file_id, mut vector_clock, event_type) = match existing {
                Some((entry, ver)) => (
                    entry.file_id,
                    ver.vector_clock,
                    if entry.deleted {
                        EventType::Create
                    } else {
                        EventType::Update
                    },
                ),
                None => (
                    Uuid::new_v4().to_string(),
                    VectorClock::new(),
                    EventType::Create,
                ),
            };
            vector_clock.increment(self.device_id.as_str());

            let chunks = match chunk_file(path) {
                Ok(c) => c,
                Err(e) => {
                    warn!("Failed to chunk {:?}: {}", path, e);
                    result.errors += 1;
                    continue;
                }
            };

            let version_id = VersionId::new();
            let event_id = Uuid::new_v4().to_string();

            let file_entry = FileEntry {
                file_id: file_id.clone(),
                folder_id: folder.folder_id.clone(),
                relative_path: relative_str.clone(),
                current_version_id: Some(version_id.clone()),
                file_type: FileType::File,
                deleted: false,
                last_scanned_at: Some(now),
            };
            self.db.upsert_file(&file_entry)?;

            let version = FileVersion {
                version_id: version_id.clone(),
                file_id,
                event_id: event_id.clone(),
                origin_device_id: self.device_id.clone(),
                vector_clock: vector_clock.clone(),
                content_hash: content_hash.clone(),
                file_size,
                modified_at,
                deleted: false,
                created_at: now,
            };
            self.db.insert_file_version(&version)?;

            let chunk_records: Vec<FileChunkRecord> = chunks
                .into_iter()
                .enumerate()
                .map(|(idx, c)| FileChunkRecord {
                    version_id: version_id.clone(),
                    chunk_index: idx as u32,
                    chunk_hash: c.hash,
                    chunk_offset: c.offset,
                    chunk_size: c.size,
                })
                .collect();
            self.db
                .replace_file_chunks(version_id.as_str(), &chunk_records)?;

            let seq = self
                .db
                .next_event_sequence(folder.folder_id.as_str(), self.device_id.as_str())?;
            let sync_event = SyncEvent {
                event_id,
                folder_id: folder.folder_id.as_str().to_string(),
                origin_device_id: self.device_id.as_str().to_string(),
                sequence_number: seq,
                event_type,
                relative_path: relative_str.clone(),
                version_id: Some(version_id.as_str().to_string()),
                content_hash: Some(content_hash.clone()),
                file_size: Some(file_size),
                vector_clock: Some(vector_clock),
                deleted: false,
                created_at: now,
            };
            self.db.insert_sync_event(&sync_event, Some(now))?;

            if event_type == EventType::Create {
                result.created += 1;
            } else {
                result.updated += 1;
            }

            debug!(
                "Indexed {:?} {} ({} bytes, hash={})",
                event_type,
                relative_str,
                file_size,
                hash_to_hex(&content_hash[..8.min(content_hash.len())])
            );
        }

        // Detect deletions (tombstones) for previously active files missing from disk
        let existing_entries = self.db.list_files(folder.folder_id.as_str())?;
        for entry in existing_entries {
            if entry.deleted || seen_paths.contains(&entry.relative_path) {
                continue;
            }
            if entry.file_type == FileType::Directory {
                let mut deleted_dir = entry.clone();
                deleted_dir.deleted = true;
                deleted_dir.last_scanned_at = Some(now);
                self.db.upsert_file(&deleted_dir)?;
                continue;
            }

            let prev_clock = match entry.current_version_id.as_ref() {
                Some(vid) => self
                    .db
                    .get_file_version(vid.as_str())?
                    .map(|v| v.vector_clock)
                    .unwrap_or_default(),
                None => VectorClock::new(),
            };

            let mut vector_clock = prev_clock;
            vector_clock.increment(self.device_id.as_str());

            let version_id = VersionId::new();
            let event_id = Uuid::new_v4().to_string();

            let tombstone_entry = FileEntry {
                file_id: entry.file_id.clone(),
                folder_id: folder.folder_id.clone(),
                relative_path: entry.relative_path.clone(),
                current_version_id: Some(version_id.clone()),
                file_type: entry.file_type,
                deleted: true,
                last_scanned_at: Some(now),
            };
            self.db.upsert_file(&tombstone_entry)?;

            let tombstone_version = FileVersion {
                version_id: version_id.clone(),
                file_id: entry.file_id,
                event_id: event_id.clone(),
                origin_device_id: self.device_id.clone(),
                vector_clock: vector_clock.clone(),
                content_hash: Vec::new(),
                file_size: 0,
                modified_at: now,
                deleted: true,
                created_at: now,
            };
            self.db.insert_file_version(&tombstone_version)?;

            let seq = self
                .db
                .next_event_sequence(folder.folder_id.as_str(), self.device_id.as_str())?;
            let delete_event = SyncEvent {
                event_id,
                folder_id: folder.folder_id.as_str().to_string(),
                origin_device_id: self.device_id.as_str().to_string(),
                sequence_number: seq,
                event_type: EventType::Delete,
                relative_path: entry.relative_path,
                version_id: Some(version_id.as_str().to_string()),
                content_hash: None,
                file_size: Some(0),
                vector_clock: Some(vector_clock),
                deleted: true,
                created_at: now,
            };
            self.db.insert_sync_event(&delete_event, Some(now))?;
            result.deleted += 1;
        }

        info!(
            "Scan complete for '{}': {} files ({} created, {} updated, {} unchanged, {} deleted), {} dirs, {} errors, {} bytes",
            folder.folder_name,
            result.files,
            result.created,
            result.updated,
            result.unchanged,
            result.deleted,
            result.directories,
            result.errors,
            result.total_bytes
        );

        Ok(result)
    }
}

#[derive(Debug, Default)]
pub struct ScanResult {
    pub files: u64,
    pub directories: u64,
    pub created: u64,
    pub updated: u64,
    pub unchanged: u64,
    pub deleted: u64,
    pub errors: u64,
    pub total_bytes: u64,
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
    use tempfile::TempDir;

    #[test]
    fn incremental_scan_create_unchanged_update_delete() {
        let dir = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        let dev_id = DeviceId::new();
        let folder_id = FolderId::new();
        let folder = Folder {
            folder_id: folder_id.clone(),
            folder_name: "docs".into(),
            local_path: dir.path().to_path_buf(),
            created_at: 1,
            enabled: true,
        };
        db.insert_folder(&folder).unwrap();

        let file_path = dir.path().join("notes.txt");
        std::fs::write(&file_path, b"v1 content").unwrap();

        let scanner = Scanner::new(db.clone(), dev_id.clone());

        // 1st scan: create
        let r1 = scanner.scan_folder(&folder).unwrap();
        assert_eq!(r1.created, 1);
        assert_eq!(r1.unchanged, 0);
        let (entry1, ver1) = db
            .get_latest_version_for_path(folder_id.as_str(), "notes.txt")
            .unwrap()
            .unwrap();
        assert_eq!(ver1.vector_clock.get(dev_id.as_str()), 1);

        // 2nd scan without changes: unchanged, same file_id & version_id
        let r2 = scanner.scan_folder(&folder).unwrap();
        assert_eq!(r2.unchanged, 1);
        assert_eq!(r2.created, 0);
        assert_eq!(r2.updated, 0);
        let (entry2, ver2) = db
            .get_latest_version_for_path(folder_id.as_str(), "notes.txt")
            .unwrap()
            .unwrap();
        assert_eq!(entry1.file_id, entry2.file_id);
        assert_eq!(ver1.version_id, ver2.version_id);

        // 3rd scan after edit: updated, vector clock = 2
        std::fs::write(&file_path, b"v2 updated content").unwrap();
        let r3 = scanner.scan_folder(&folder).unwrap();
        assert_eq!(r3.updated, 1);
        let (entry3, ver3) = db
            .get_latest_version_for_path(folder_id.as_str(), "notes.txt")
            .unwrap()
            .unwrap();
        assert_eq!(entry1.file_id, entry3.file_id);
        assert_eq!(ver3.vector_clock.get(dev_id.as_str()), 2);

        // 4th scan after delete: tombstone, vector clock = 3
        std::fs::remove_file(&file_path).unwrap();
        let r4 = scanner.scan_folder(&folder).unwrap();
        assert_eq!(r4.deleted, 1);
        let (entry4, ver4) = db
            .get_latest_version_for_path(folder_id.as_str(), "notes.txt")
            .unwrap()
            .unwrap();
        assert!(entry4.deleted);
        assert!(ver4.deleted);
        assert_eq!(ver4.vector_clock.get(dev_id.as_str()), 3);
    }
}
