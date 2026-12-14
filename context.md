# P2PSync – Project Context for AI & Developers

> **Read this file first in any new session.** It summarizes the architecture, hard invariants, current implementation status (`v0.2.0`), codebase layout, and exact next steps so any AI agent or developer can continue immediately without re-deriving the design.

---

## 1. What is P2PSync?

Decentralized, **eventually consistent**, end-to-end encrypted **P2P folder synchronization** written in Rust, shipping two lightweight standalone binaries:

1. **`p2psync`** (client CLI & background daemon for Linux / Windows / macOS)
2. **`p2psync-server`** (zero-knowledge WAN discovery coordinator + Circuit Relay v2 server for any VPS)

End users only need to point `p2psync` at `VPS_IP:PORT` (or use a binary built with `P2PSYNC_DEFAULT_SERVER`) and share a `FolderId` UUID—no manual `PeerId` copying, no Multiaddr syntax, and no router port-forwarding required.

---

## 2. Hard Architectural Invariants (Do Not Reverse)

| Topic | Decision |
|-------|----------|
| Topology | Logical mesh with lazy/on-demand peer sync sessions |
| Consistency | Eventual, bidirectional convergence across $N$ peers |
| Transport | libp2p 0.55 (`QUIC` + `TCP/Noise/Yamux`, `ring 0.17` across all 6 targets) |
| WAN Discovery | `p2psync-server` (`/p2psync/coord/1.0.0`) matching zero-knowledge `BLAKE3("p2psync-rendezvous-v1:" + folder_id)` tokens |
| NAT Traversal | Automatic `/p2p-circuit` Relay v2 reservation via `p2psync-server` + `DCUtR` hole punching + `AutoNAT` + `Identify` |
| LAN Discovery | `mDNS` (works offline on local Wi-Fi/LAN with zero server) |
| Local DB | Embedded SQLite WAL per device (`rusqlite` bundled) |
| Hashing | BLAKE3 (streaming for files, per-chunk check before cache write, full-file check before atomic rename) |
| Chunking | FastCDC v2020 (`min=16KB`, `avg=64KB`, `max=256KB`) |
| Versioning | Vector Clocks (`BTreeMap<DeviceId, u64>`) — **never** wall-clock timestamps |
| Conflicts | Concurrent edits keep both (`<stem>.conflict-<device>-<YYYYMMDD><ext>`) + record in `conflicts` table; `conflicts resolve` merges vector clocks |

---

## 3. Repository Layout

```text
p2psync/
├── Cargo.toml                 # Rust workspace (v0.2.0: p2psync-core, p2psync-cli, p2psync-server)
├── context.md                 # THIS FILE – AI & developer context
├── README.md                  # SEO-optimized documentation & WAN/LAN quick start
├── LICENSE-MIT / LICENSE-APACHE
├── .github/workflows/
│   ├── ci.yml                 # fmt, clippy (-D warnings), build, test on Ubuntu/Windows/macOS
│   └── release.yml            # Tag v* -> builds p2psync + p2psync-server for 6 targets + GitHub Release
└── crates/
    ├── p2psync-core/          # Core library
    │   └── src/
    │       ├── config.rs      # ClientConfig (config.json), DEFAULT_COORDINATOR_SERVERS, P2PSYNC_DEFAULT_SERVER, IP:PORT / DNS resolver
    │       ├── coordinator.rs # Zero-knowledge WAN discovery + Circuit Relay v2 server engine (`/p2psync/coord/1.0.0`)
    │       ├── identity/      # Ed25519 identity persistence + deterministic libp2p Keypair/PeerId
    │       ├── db/            # Full SQLite WAL schema & transactional CRUD
    │       ├── fs/            # BLAKE3 hasher, FastCDC chunker + ChunkStore, incremental Scanner
    │       ├── protocol/      # P2P sync wire messages (`/p2psync/sync/1.0.0`)
    │       ├── conflict/      # VectorClock comparison & resolution policy
    │       ├── network/       # libp2p Swarm (SyncCodec + CoordCodec + dynamic Relay circuit listener)
    │       └── sync/          # SyncClient: inbound RPC + bidirectional sync + WAN coordinator auto-discovery/relay sync
    ├── p2psync-cli/           # Client binary `p2psync` (incl. tray, daemon, autostart)
    │   └── src/main.rs        # status, config, identity, folder, scan, files, peer, conflicts, sync, daemon, tray, autostart, relay
    ├── p2psync-server/        # Standalone VPS binary `p2psync-server`
    │   └── src/main.rs        # Single-command WAN coordinator & Circuit Relay v2 daemon (`p2psync-server --port 4001`)
    └── p2psync-android/       # Android JNI cdylib (`libp2psync_android.so`) for `android/` Kotlin app
```

---

## 4. Setting a Built-In Default VPS Server for All Users

When ready to ship pre-configured binaries pointing to an official default VPS:

1. **Via GitHub Actions Variable (Zero Code Change)**: Add repository variable `P2PSYNC_DEFAULT_SERVER` (e.g. `sync.yourdomain.com:4001`) under GitHub Repo → *Settings → Secrets and variables → Actions → Variables*. `release.yml` automatically passes it at compile time!
2. **Or in Source Code**: Edit `pub const DEFAULT_COORDINATOR_SERVERS: &[&str] = &["sync.yourdomain.com:4001"];` in [`crates/p2psync-core/src/config.rs`](crates/p2psync-core/src/config.rs).
3. End users can still override it anytime with `p2psync config set-server <MY_VPS_IP:PORT>`, `--server <IP:PORT>`, or `P2PSYNC_SERVER`.

---

## 5. Implementation Status & Remaining Roadmap

- **Phases 1–5 + WAN Coordinator Server (`v0.2.0`)** ✅ **DONE & TESTED**:
  - 13 automated unit & integration tests in `p2psync-core`, including:
    - `two_peers_bidirectional_sync_delete_and_conflict`
    - `three_peer_mesh_convergence_and_multichunk_transfer`
    - `wan_two_peers_auto_discover_and_relay_sync_via_server_ip_port` (verifies two peers with **zero** inbound ports discover each other via `IP:PORT` alone and sync bidirectionally over Circuit Relay v2!)
- **Phase 6 – Cross-Platform Packaging**:
  - Desktop CI + 6-target Release Matrix (`linux-x64`, `linux-arm64`, `windows-x64`, `windows-arm64`, `macos-arm64`, `macos-intel`) packaging both `p2psync` and `p2psync-server` ✅ **DONE**.
  - Android `UniFFI` / JNI library + Kotlin background service ⬜ **PLANNED**.
- **Phase 7 – Future Hardening**:
  - Real-time `notify` filesystem watcher alongside periodic scan in `daemon`.
  - Invite codes / QR pairing (`p2psync folder invite`) combining `FolderId` + device public-key fingerprint so `--auto-trust` isn't needed for first-time pairing.
  - Tombstone & orphaned chunk garbage collection (`ChunkStore::gc`).

---

## 6. Verification Commands

```bash
cargo fmt --all -- --check
RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets -- -D warnings
RUSTFLAGS="-D warnings" cargo test --workspace
```

---

*Last updated: 2026-12-13 – v0.2.0 completed with `p2psync-server`, zero-PeerId `IP:PORT` WAN auto-discovery, and automatic Circuit Relay v2 NAT traversal.*
