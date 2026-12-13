//! FastCDC content-defined chunking and local chunk store.
//!
//! Splits files into content-defined chunks using FastCDC (v2020), hashes each
//! chunk with BLAKE3, caches/reads chunks by content hash, and reassembles
//! files atomically with full-file hash verification before rename.

use crate::db::Database;
use crate::error::{Error, Result};
use crate::fs::hasher::{hash_bytes, hash_to_hex};
use crate::types::{ChunkDescriptor, FileChunkRecord};
use fastcdc::v2020::{FastCDC, StreamCDC};
use std::fs::{self, File};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub const MIN_CHUNK_SIZE: u32 = 16 * 1024;
pub const AVG_CHUNK_SIZE: u32 = 64 * 1024;
pub const MAX_CHUNK_SIZE: u32 = 256 * 1024;

/// Split a file on disk into FastCDC chunks and return descriptors with BLAKE3 hashes.
pub fn chunk_file(path: &Path) -> Result<Vec<ChunkDescriptor>> {
    let file = File::open(path)?;
    let reader = BufReader::with_capacity(256 * 1024, file);
    let stream = StreamCDC::new(reader, MIN_CHUNK_SIZE, AVG_CHUNK_SIZE, MAX_CHUNK_SIZE);
    let mut descriptors = Vec::new();

    for chunk_res in stream {
        let chunk = chunk_res.map_err(|e| Error::Other(format!("FastCDC error: {e}")))?;
        let hash = hash_bytes(&chunk.data);
        descriptors.push(ChunkDescriptor {
            hash,
            offset: chunk.offset,
            size: chunk.length as u32,
        });
    }

    Ok(descriptors)
}

/// Split an in-memory byte slice into FastCDC chunks.
pub fn chunk_bytes(data: &[u8]) -> Vec<ChunkDescriptor> {
    if data.is_empty() {
        return Vec::new();
    }
    let chunker = FastCDC::new(data, MIN_CHUNK_SIZE, AVG_CHUNK_SIZE, MAX_CHUNK_SIZE);
    chunker
        .map(|entry| {
            let slice = &data[entry.offset..entry.offset + entry.length];
            ChunkDescriptor {
                hash: hash_bytes(slice),
                offset: entry.offset as u64,
                size: entry.length as u32,
            }
        })
        .collect()
}

/// Read a single chunk from an existing file at `[offset .. offset + size]` and verify its BLAKE3 hash.
pub fn read_chunk_from_file(
    file_path: &Path,
    offset: u64,
    size: u32,
    expected_hash: &[u8],
) -> Result<Vec<u8>> {
    let mut file = File::open(file_path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; size as usize];
    file.read_exact(&mut buf)?;

    let actual_hash = hash_bytes(&buf);
    if actual_hash != expected_hash {
        return Err(Error::HashMismatch {
            expected: hash_to_hex(expected_hash),
            got: hash_to_hex(&actual_hash),
        });
    }
    Ok(buf)
}

/// Content-addressed chunk cache on disk under `<data_dir>/chunks/`.
#[derive(Clone)]
pub struct ChunkStore {
    root: PathBuf,
    db: Option<Database>,
}

impl ChunkStore {
    pub fn new(root: PathBuf, db: Option<Database>) -> Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(Self { root, db })
    }

    fn chunk_path(&self, hash: &[u8]) -> PathBuf {
        let hex = hash_to_hex(hash);
        let prefix = &hex[..2.min(hex.len())];
        self.root.join(prefix).join(hex)
    }

    /// Check whether a chunk is already stored locally.
    pub fn has_chunk(&self, hash: &[u8]) -> bool {
        self.chunk_path(hash).is_file()
    }

    /// Store a chunk after verifying its BLAKE3 hash.
    pub fn put_chunk(&self, expected_hash: &[u8], data: &[u8], now: i64) -> Result<PathBuf> {
        let actual = hash_bytes(data);
        if actual != expected_hash {
            return Err(Error::HashMismatch {
                expected: hash_to_hex(expected_hash),
                got: hash_to_hex(&actual),
            });
        }

        let dest = self.chunk_path(expected_hash);
        if !dest.exists() {
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            let tmp = dest.with_extension(format!("tmp-{}", Uuid::new_v4()));
            {
                let mut f = File::create(&tmp)?;
                f.write_all(data)?;
                f.sync_all()?;
            }
            fs::rename(&tmp, &dest)?;
        }

        if let Some(ref db) = self.db {
            db.upsert_chunk_cache(
                expected_hash,
                &dest.to_string_lossy(),
                data.len() as u64,
                true,
                now,
            )?;
        }

        Ok(dest)
    }

    /// Read and verify a cached chunk by its BLAKE3 hash.
    pub fn get_chunk(&self, expected_hash: &[u8]) -> Result<Option<Vec<u8>>> {
        let path = self.chunk_path(expected_hash);
        if !path.is_file() {
            return Ok(None);
        }
        let data = fs::read(&path)?;
        let actual = hash_bytes(&data);
        if actual != expected_hash {
            return Err(Error::HashMismatch {
                expected: hash_to_hex(expected_hash),
                got: hash_to_hex(&actual),
            });
        }
        Ok(Some(data))
    }

    /// Reassemble a file from cached chunks into a temporary file, verify full-file
    /// BLAKE3 hash, and atomically rename to `dest_path`.
    pub fn assemble_file(
        &self,
        chunks: &[FileChunkRecord],
        expected_file_hash: &[u8],
        dest_path: &Path,
        tmp_dir: &Path,
    ) -> Result<()> {
        fs::create_dir_all(tmp_dir)?;
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent)?;
        }

        let tmp_path = tmp_dir.join(format!("assemble-{}.tmp", Uuid::new_v4()));
        let mut out = File::create(&tmp_path)?;
        let mut hasher = blake3::Hasher::new();

        let mut sorted = chunks.to_vec();
        sorted.sort_by_key(|c| c.chunk_index);

        for chunk in &sorted {
            let data = self.get_chunk(&chunk.chunk_hash)?.ok_or_else(|| {
                Error::Other(format!(
                    "Missing chunk {} during file assembly",
                    hash_to_hex(&chunk.chunk_hash)
                ))
            })?;
            hasher.update(&data);
            out.write_all(&data)?;
        }

        out.sync_all()?;
        drop(out);

        let full_hash = hasher.finalize().as_bytes().to_vec();
        if full_hash != expected_file_hash {
            let _ = fs::remove_file(&tmp_path);
            return Err(Error::HashMismatch {
                expected: hash_to_hex(expected_file_hash),
                got: hash_to_hex(&full_hash),
            });
        }

        // Atomic rename when on the same filesystem; fallback copy+rename on cross-device.
        if let Err(_rename_err) = fs::rename(&tmp_path, dest_path) {
            fs::copy(&tmp_path, dest_path)?;
            let _ = fs::remove_file(&tmp_path);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::VersionId;
    use tempfile::TempDir;

    #[test]
    fn test_chunk_and_reassemble_roundtrip() {
        let dir = TempDir::new().unwrap();
        let store = ChunkStore::new(dir.path().join("chunks"), None).unwrap();

        let mut payload = vec![0u8; 180 * 1024];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i * 31 + 7) % 251) as u8;
        }
        let full_hash = hash_bytes(&payload);
        let descriptors = chunk_bytes(&payload);
        assert!(!descriptors.is_empty());

        let version_id = VersionId::new();
        let mut records = Vec::new();
        for (idx, desc) in descriptors.iter().enumerate() {
            let start = desc.offset as usize;
            let end = start + desc.size as usize;
            store
                .put_chunk(&desc.hash, &payload[start..end], 1)
                .unwrap();
            records.push(FileChunkRecord {
                version_id: version_id.clone(),
                chunk_index: idx as u32,
                chunk_hash: desc.hash.clone(),
                chunk_offset: desc.offset,
                chunk_size: desc.size,
            });
        }

        let dest = dir.path().join("restored/test.bin");
        store
            .assemble_file(&records, &full_hash, &dest, &dir.path().join("tmp"))
            .unwrap();

        assert_eq!(fs::read(&dest).unwrap(), payload);
    }

    #[test]
    fn test_put_chunk_rejects_corrupt_hash() {
        let dir = TempDir::new().unwrap();
        let store = ChunkStore::new(dir.path().join("chunks"), None).unwrap();
        let res = store.put_chunk(&[0u8; 32], b"corrupted", 1);
        assert!(matches!(res, Err(Error::HashMismatch { .. })));
    }
}
