//! Content hashing using BLAKE3.

use crate::error::Result;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

/// Compute BLAKE3 hash of a file, streaming to avoid loading entire file into memory.
pub fn hash_file(path: &Path) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(1024 * 1024, file); // 1 MB buffer
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0u8; 64 * 1024]; // 64 KB read buffer

    loop {
        let n = reader.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
    }

    Ok(hasher.finalize().as_bytes().to_vec())
}

/// Compute BLAKE3 hash of in-memory data.
pub fn hash_bytes(data: &[u8]) -> Vec<u8> {
    blake3::hash(data).as_bytes().to_vec()
}

/// Format hash as hex string for display.
pub fn hash_to_hex(hash: &[u8]) -> String {
    hash.iter().map(|b| format!("{:02x}", b)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_hash_file() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"hello p2psync").unwrap();
        tmp.flush().unwrap();

        let hash = hash_file(tmp.path()).unwrap();
        assert_eq!(hash.len(), 32); // BLAKE3 produces 32-byte digests

        let expected = hash_bytes(b"hello p2psync");
        assert_eq!(hash, expected);
    }
}
