//! Filesystem operations: scanning, hashing, chunking, watching.

pub mod chunker;
pub mod hasher;
pub mod scanner;

pub use chunker::{chunk_bytes, chunk_file, ChunkStore};
pub use hasher::hash_file;
pub use scanner::Scanner;
