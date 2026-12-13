# P2PSync — Decentralized Encrypted P2P File & Folder Synchronization in Rust

[![CI](https://github.com/sinhsac/p2psync/actions/workflows/ci.yml/badge.svg)](https://github.com/sinhsac/p2psync/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/sinhsac/p2psync?include_prereleases&label=Release)](https://github.com/sinhsac/p2psync/releases)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)
[![Built with Rust](https://img.shields.io/badge/Language-Rust-orange.svg)](https://www.rust-lang.org/)
[![P2P Engine: libp2p](https://img.shields.io/badge/P2P-libp2p%20%2B%20QUIC-blueviolet.svg)](https://libp2p.io/)

**P2PSync** is a fast, open-source, **decentralized peer-to-peer (P2P) folder synchronization** engine and CLI written in **Rust**. Synchronize directories directly across **Linux, Windows, and macOS** without uploading your private data to third-party cloud storage.

Built on **libp2p (QUIC + TCP/Noise)**, **FastCDC content-defined chunking**, **BLAKE3 cryptographic hashing**, **Vector Clocks**, and **local-first SQLite**, P2PSync guarantees end-to-end encrypted transfers, sub-file deduplication, resumable downloads, and **zero silent data loss** on concurrent edits.

---

## Key Features

- **True Peer-to-Peer & Zero Cloud Storage**: Files transfer directly between your devices over encrypted QUIC or TCP+Noise+Yamux streams. Optional relay servers forward ciphertext only and never see file contents or metadata.
- **FastCDC Content-Defined Chunking & Deduplication**: Large files are split dynamically (16 KB – 256 KB) using FastCDC v2020. Editing the middle of a large file transfers only the modified chunks.
- **BLAKE3 End-to-End Integrity**: Every chunk and every reassembled file is verified with streaming BLAKE3 digests before atomic filesystem rename.
- **Causal Vector Clocks & Conflict Safety**: Causality is tracked via per-device Vector Clocks—never unreliable wall-clock timestamps. Concurrent independent edits never overwrite each other; both versions are preserved (`<name>.conflict-<device>-<YYYYMMDD>.<ext>`) and tracked until resolved.
- **Zero-Config LAN Discovery & NAT Traversal**: Automatic peer discovery over local networks via **mDNS**, plus **AutoNAT**, **DCUtR hole punching**, and built-in **Circuit Relay v2** (`p2psync relay`) for devices behind strict firewalls.
- **Local-First & Crash-Safe**: Each node owns an embedded SQLite WAL database (`rusqlite` bundled) tracking versions, chunk caches, sync events, checkpoints, and resumable transfer jobs.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph PeerA["Device A (Rust / SQLite WAL)"]
        ScanA["Incremental Scanner\n+ FastCDC + BLAKE3"] --> SyncA["SyncEngine\nVector Clocks & Conflict Policy"]
        SyncA --> NetA["libp2p Swarm\nQUIC / TCP+Noise / mDNS"]
    end

    subgraph PeerB["Device B (Rust / SQLite WAL)"]
        NetB["libp2p Swarm\nQUIC / TCP+Noise / mDNS"] --> SyncB["SyncEngine\nVector Clocks & Conflict Policy"]
        SyncB --> StoreB["Verified ChunkStore\n+ Atomic File Rename"]
    end

    Relay["Optional Circuit Relay v2\n(Ciphertext Only)"]

    NetA <-->|"Direct Encrypted P2P (QUIC / TCP)"| NetB
    NetA -.->|"NAT Fallback"| Relay
    Relay -.->|"NAT Fallback"| NetB
```

For deep architectural internals, database schema, security invariants, and developer onboarding, read [`context.md`](context.md).

---

## Download & Installation

### Pre-built Release Binaries

Download ready-to-run standalone binaries (no runtime dependencies, SQLite bundled) from [**GitHub Releases**](https://github.com/sinhsac/p2psync/releases):

| Operating System | Architecture | Release Artifact |
|------------------|--------------|------------------|
| **Linux** | x86_64 (AMD64) | `p2psync-linux-x64.tar.gz` |
| **Linux** | ARM64 (AArch64) | `p2psync-linux-arm64.tar.gz` |
| **Windows** | x86_64 | `p2psync-windows-x64.zip` |
| **Windows** | ARM64 | `p2psync-windows-arm64.zip` |
| **macOS** | Apple Silicon (M1–M4) | `p2psync-macos-arm64.tar.gz` |
| **macOS** | Intel (x86_64) | `p2psync-macos-intel.tar.gz` |

Every release includes per-platform `.sha256` files and a consolidated `SHA256SUMS.txt`.

### Build from Source

Requires Rust `1.78+`:

```bash
git clone https://github.com/sinhsac/p2psync.git
cd p2psync
cargo build --release -p p2psync-cli
./target/release/p2psync --version
```

---

## Quick Start: Sync a Folder Between Two Machines

### 1. On Machine A — Create & Start Daemon

```bash
# Add a folder to synchronize (prints the generated Folder UUID)
p2psync --device-name laptop folder add docs ~/Documents/SharedNotes

# Index initial files
p2psync scan <FOLDER_ID>

# Start the P2P daemon (prints dialable Multiaddrs + enables mDNS LAN discovery)
p2psync --device-name laptop daemon --auto-trust
```

### 2. On Machine B — Join Folder & Sync

```bash
# Join the exact same Folder UUID generated on Machine A
p2psync --device-name workstation folder join <FOLDER_ID> docs ~/Work/SharedNotes

# Run an immediate bidirectional sync against Machine A's Multiaddr
p2psync --device-name workstation sync /ip4/192.168.1.10/tcp/41235/p2p/12D3KooW... --auto-trust

# Or run continuously in daemon mode (auto-discovers LAN peers via mDNS!)
p2psync --device-name workstation daemon --auto-trust
```

---

## CLI Reference

```text
p2psync [--data-dir <DIR>] [--device-name <NAME>] <COMMAND>

Commands:
  status                         Show device identity, PeerId, conflicts, and folder summary
  identity show                  Display Ed25519 public key, Device ID, and libp2p Peer ID
  folder add <name> <path>       Register a new folder and generate its shared Folder UUID
  folder join <id> <name> <path> Join an existing shared folder by Folder UUID
  folder list                    List configured folders
  folder remove <folder-id>      Remove folder metadata (leaves local files untouched)
  scan <folder-id>               Incrementally scan folder for created/updated/deleted files
  files <folder-id>              List indexed files and active/tombstone status
  peer list                      List known peer devices and trust states
  peer trust <device-id>         Authorize a peer device to synchronize shared folders
  peer untrust <device-id>       Revoke synchronization trust for a peer device
  conflicts list [--folder <id>] List concurrent edit conflicts
  conflicts resolve <id>         Mark conflict resolved and merge causal Vector Clocks
  sync <multiaddr>               Connect to a peer and execute bidirectional chunked sync
  daemon                         Run continuous P2P daemon (QUIC + TCP + mDNS + periodic sync)
  relay                          Run a standalone Circuit Relay v2 server for NAT traversal
```

### Deploying a Private Circuit Relay v2 Node (Optional)

If two peers sit behind symmetric NATs where direct hole punching cannot complete, run a lightweight relay on any VPS:

```bash
p2psync relay --listen /ip4/0.0.0.0/tcp/4001 --listen /ip4/0.0.0.0/udp/4001/quic-v1
```

The relay forwards libp2p Noise/TLS-encrypted streams without access to plaintext chunks or folder manifests.

---

## Security & Reliability Guarantees

1. **Path Traversal & Symlink Escape Protection**: All local scans and remote manifest paths reject `..`, absolute paths, internal `.p2psync` directories, and symlinks resolving outside the canonical folder root.
2. **Atomic Verified Writes**: Incoming chunks are hash-verified with BLAKE3, assembled in `.p2psync-tmp`, full-file hash-verified, and atomically renamed into place.
3. **Explicit Device Trust**: Peers must be explicitly trusted (`p2psync peer trust <device-id>`) or opted into `--auto-trust` on private LANs before folder manifests or chunks are served.
4. **Key Material Hygiene**: Ed25519 signing keys are stored with `0600` permissions on Unix and zeroized on drop.

---

## Roadmap

| Phase | Milestone | Status |
|-------|-----------|--------|
| **Phase 1** | Identity (Ed25519), SQLite WAL schema, Vector Clocks, BLAKE3, Incremental Scanner | Completed |
| **Phase 2** | libp2p Networking (QUIC, TCP+Noise+Yamux, mDNS, AutoNAT, DCUtR, Circuit Relay v2) | Completed |
| **Phase 3** | Bidirectional Handshake, Paginated Manifests, Event Log & Tombstone Propagation | Completed |
| **Phase 4** | FastCDC Content-Defined Chunking, Resumable Chunk Cache & Conflict Copy Creation | Completed |
| **Phase 5** | Multi-Peer Mesh Convergence & Causal Vector Clock Conflict Merging | Completed |
| **Phase 6** | Multi-OS CI & 6-Target Release Matrix (Desktop Done; Android UniFFI Planned) | Desktop Completed |
| **Phase 7** | File Watcher (`notify`), OS Keychain Integration & Large-Scale Fuzzing | Planned |

---

## Contributing & Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

---

## License

Dual-licensed under either of:

- **MIT License** ([`LICENSE-MIT`](LICENSE-MIT))
- **Apache License, Version 2.0** ([`LICENSE-APACHE`](LICENSE-APACHE))

at your option.
