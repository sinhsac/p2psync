# P2PSync – Project Context for AI & Developers

> **Read this file first in any new session.** It summarizes the architecture, hard invariants, current implementation status (Phases 1–5 complete, Phase 6 desktop CI/Release complete), codebase layout, and exact next steps so any AI agent or developer can continue immediately without re-deriving the design.

---

## 1. What is P2PSync?

Decentralized, **eventually consistent**, end-to-end encrypted **P2P folder synchronization** written in Rust.

- **Data plane**: direct (or Circuit Relay v2 relayed) encrypted chunk transfer between peers over **libp2p** (`QUIC` + `TCP/Noise/Yamux`).
- **Control plane**: peer discovery (`mDNS` + explicit dial + relay), Ed25519 identity binding, explicit peer trust & folder membership.
- **Sync engine**: incremental filesystem scanning, **FastCDC (v2020)** content-defined chunking, **BLAKE3** chunk + full-file verification, **Vector Clocks** for causal ordering, and non-destructive conflict handling.

**Relay servers never see plaintext file content and never decide which version wins.**

---

## 2. Hard Architectural Invariants (Do Not Reverse)

| Topic | Decision |
|-------|----------|
| Topology | Logical mesh with lazy/on-demand peer sync sessions |
| Consistency | Eventual, bidirectional convergence across $N$ peers |
| Transport | libp2p QUIC + TCP/Noise/Yamux |
| NAT Traversal | Identify + Ping + AutoNAT + DCUtR + Circuit Relay v2 (client & standalone server) |
| Discovery | mDNS (LAN) + bootstrap Multiaddrs (`--peer`) |
| Local DB | Embedded SQLite WAL per device (`rusqlite` with `bundled` feature) |
| Hashing | BLAKE3 (streaming for files, per-chunk verification before write, full-file verification before atomic rename) |
| Chunking | FastCDC v2020 (`min=16KB`, `avg=64KB`, `max=256KB`) |
| Versioning | Vector Clocks (`BTreeMap<DeviceId, u64>`) — **never** wall-clock timestamps |
| Conflicts | Concurrent edits keep both (`<stem>.conflict-<device>-<YYYYMMDD><ext>`) + record in `conflicts` table; `conflicts resolve` merges vector clocks |
| Folder Identity | Shared `FolderId` (UUID) independent of local filesystem paths (`folder add` / `folder join`) |

---

## 3. Repository Layout

```text
p2psync/
├── Cargo.toml                 # Rust workspace (edition 2021, v0.1.0)
├── context.md                 # THIS FILE – AI & developer context
├── README.md                  # SEO-optimized documentation & quick start
├── LICENSE-MIT                # MIT license
├── LICENSE-APACHE             # Apache-2.0 license
├── .github/workflows/
│   ├── ci.yml                 # fmt, clippy (-D warnings), build, test on Linux/Windows/macOS
│   └── release.yml            # Tag v* -> builds 6 desktop targets + SHA256SUMS.txt + GitHub Release
├── docs/
│   └── ROADMAP.md             # Phase-by-phase roadmap summary
└── crates/
    ├── p2psync-core/          # Core library
    │   └── src/
    │       ├── lib.rs         # Public modules & prelude
    │       ├── error.rs       # Typed Error enum (Database, Io, Network, Protocol, Unauthorized, HashMismatch, PathTraversal…)
    │       ├── types.rs       # DeviceId, FolderId, VersionId, VectorClock, FileEntry, FileVersion, TransferJob, ConflictRecord…
    │       ├── identity/      # Ed25519 identity persistence (0600 perms, zeroize) + deterministic libp2p Keypair/PeerId derivation
    │       ├── db/            # Full SQLite WAL schema & CRUD (devices, folders, peer_folders, files, file_versions, file_chunks, chunk_cache, sync_events, transfer_jobs, conflicts, sync_checkpoints)
    │       ├── fs/
    │       │   ├── hasher.rs  # Streaming BLAKE3 hasher
    │       │   ├── chunker.rs # FastCDC v2020 chunking + content-addressed ChunkStore + verified atomic file reassembly
    │       │   └── scanner.rs # Incremental directory scanner (create/update/unchanged/delete tombstones, symlink-escape guard, FastCDC indexing, sync_events)
    │       ├── protocol/      # Wire protocol messages (Hello/HelloAck, FolderJoin/Ack, Manifest*, Event*, Chunk*, PushOffer/Ack/ChunkBatch, SyncComplete)
    │       ├── conflict/      # VectorClock comparison & resolution policy (PullRemote, PushLocal, ApplyTombstone, KeepBoth)
    │       ├── network/       # libp2p Swarm (P2pHandle, SyncCodec 16MB frame limit, QUIC+TCP+Noise+Yamux+mDNS+Relay+DCUtR+AutoNAT) + standalone Relay v2 server
    │       └── sync/          # SyncClient: inbound RPC handler + outbound bidirectional sync engine + security path validator
    └── p2psync-cli/           # CLI binary `p2psync`
        └── src/main.rs        # status, identity, folder (add/join/list/remove), scan, files, peer (list/trust/untrust), conflicts (list/resolve), sync, daemon, relay
```

---

## 4. Implementation Status by Phase

- **Phase 1 – Foundation** ✅ **DONE**: Ed25519 identity + deterministic libp2p `PeerId`, SQLite WAL schema with transactional cascade folder removal, `VectorClock`, BLAKE3 hasher, incremental `Scanner` (unchanged skip, modified clock increment, tombstone detection, symlink-escape & path-traversal rejection).
- **Phase 2 – P2P Networking** ✅ **DONE**: Real `libp2p 0.54` integration (`P2pHandle` + `SyncCodec` + `spawn_relay_server`) with QUIC, TCP+Noise+Yamux, mDNS toggle, Identify, Ping, Relay Client, DCUtR, AutoNAT, and standalone Circuit Relay v2 mode (`p2psync relay`). Uses `ring` (no `aws-lc-rs`) for clean cross-compilation across all 6 desktop targets.
- **Phase 3 – Bidirectional Sync** ✅ **DONE**: End-to-end `Hello` handshake, `FolderJoin` ACL check, paginated `ManifestRequest`/`ManifestResponse`, chunked `PullRemote`, `ApplyTombstone`, and symmetric `PushOffer`/`PushChunkBatch` over a single outbound connection (works seamlessly even when initiator is behind NAT).
- **Phase 4 – Reliable Transfer & Conflicts** ✅ **DONE**: FastCDC (`16KB..256KB`) chunking, `<data_dir>/chunks/` content-addressed `ChunkStore`, resumable deduplicated chunk fetches (`transfer_jobs`), atomic `.p2psync-tmp` reassembly after full-file BLAKE3 check, `.conflict-<device>-<YYYYMMDD>` creation, and `conflicts resolve` causal clock merging.
- **Phase 5 – Multi-Peer Mesh** ✅ **DONE**: Multi-node convergence verified by automated 3-peer libp2p integration test (`three_peer_mesh_convergence_and_multichunk_transfer`), plus `peer list|trust|untrust` and `daemon` periodic mDNS mesh sync.
- **Phase 6 – Cross-Platform CI & Release** 🟢 **Desktop DONE / Android Planned**:
  - `.github/workflows/ci.yml`: `cargo fmt`, `clippy -D warnings`, `build`, `test` on Ubuntu, Windows, macOS.
  - `.github/workflows/release.yml`: builds `linux-x64`, `linux-arm64` (via `gcc-aarch64-linux-gnu`), `windows-x64`, `windows-arm64`, `macos-intel`, `macos-arm64` + `SHA256SUMS.txt` + GitHub Release on `v*` tags.
  - Remaining in Phase 6: Android Kotlin + UniFFI/JNI bindings.
- **Phase 7 – Production Hardening** ⬜ **NEXT**:
  - Real-time filesystem watcher (`notify` crate + debouncer) alongside periodic scanner in `daemon`.
  - Ed25519 signatures verified on every `SyncEvent` payload across untrusted relays.
  - Optional Rendezvous server protocol & Kademlia DHT discovery for WAN peers without static IPs.
  - Tombstone & orphaned chunk garbage-collection (`ChunkStore::gc`) with configurable retention window.
  - OS Keychain integration (`keyring`) for `identity.json` secret key encryption at rest.

---

## 5. Verification Commands (Run Before Committing)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

All unit and multi-peer libp2p integration tests live in `crates/p2psync-core/src/` (`fs::hasher`, `fs::chunker`, `fs::scanner`, `conflict`, `sync`) and run deterministically offline on loopback (`127.0.0.1`, mDNS disabled in tests to prevent cross-talk).

---

*Last updated: 2026-12-13 – Phases 1–5 completed and tested end-to-end; CI/Release and SEO documentation finalized for v0.1.0.*
