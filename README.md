# P2PSync — Decentralized Encrypted P2P File & Folder Synchronization in Rust

[![CI](https://github.com/sinhsac/p2psync/actions/workflows/ci.yml/badge.svg)](https://github.com/sinhsac/p2psync/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/sinhsac/p2psync?include_prereleases&label=Release)](https://github.com/sinhsac/p2psync/releases)
[![Docs](https://img.shields.io/badge/Docs-sinhsac.github.io%2Fp2psync-0f766e.svg)](https://sinhsac.github.io/p2psync/)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)
[![Built with Rust](https://img.shields.io/badge/Language-Rust-orange.svg)](https://www.rust-lang.org/)
[![P2P Engine: libp2p](https://img.shields.io/badge/P2P-libp2p%20%2B%20QUIC-blueviolet.svg)](https://libp2p.io/)

> **Hướng Dẫn Sử Dụng Cho Người Dùng Cuối (Tiếng Việt & English)**: [**https://sinhsac.github.io/p2psync/**](https://sinhsac.github.io/p2psync/) | [**English Guide**](https://sinhsac.github.io/p2psync/en.html)

**P2PSync** is a fast, open-source, **decentralized peer-to-peer (P2P) folder synchronization** engine, CLI (`p2psync`), and lightweight WAN discovery/relay server (`p2psync-server`) written in **Rust**. Synchronize directories directly across **Linux, Windows, and macOS** without uploading your private data to third-party cloud storage.

Built on **libp2p (QUIC + TCP/Noise)**, **FastCDC content-defined chunking**, **BLAKE3 cryptographic hashing**, **Vector Clocks**, and **local-first SQLite**, P2PSync guarantees end-to-end encrypted transfers, sub-file deduplication, resumable downloads, zero-config WAN NAT traversal, and **zero silent data loss** on concurrent edits.

---

## Key Features

- **Zero-PeerId WAN Auto-Discovery (`p2psync-server`)**: Deploy the tiny `p2psync-server` binary on any VPS (`p2psync-server --port 4001`), point your devices to `VPS_IP:4001` (or bake a default server into builds via `P2PSYNC_DEFAULT_SERVER`), and devices behind 4G / CGNAT / home routers automatically discover each other by shared `Folder ID`—no manual `PeerId` or port forwarding required.
- **Zero-Knowledge Privacy**: Clients announce only irreversible **BLAKE3 folder tokens** (`BLAKE3("p2psync-rendezvous-v1:" + folder_id)`) to `p2psync-server`, and all file chunks travel over end-to-end encrypted libp2p Noise/TLS streams. The VPS server never sees folder names, filenames, or plaintext data.
- **FastCDC Content-Defined Chunking & Deduplication**: Large files are split dynamically (16 KB – 256 KB) using FastCDC v2020. Editing the middle of a large file transfers only the modified chunks.
- **BLAKE3 End-to-End Integrity**: Every chunk and every reassembled file is verified with streaming BLAKE3 digests before atomic filesystem rename.
- **Causal Vector Clocks & Conflict Safety**: Causality is tracked via per-device Vector Clocks—never unreliable wall-clock timestamps. Concurrent independent edits never overwrite each other; both versions are preserved (`<name>.conflict-<device>-<YYYYMMDD>.<ext>`) and tracked until resolved.
- **LAN mDNS + WAN Circuit Relay v2 & DCUtR**: Automatic zero-server LAN discovery via **mDNS**, plus automatic **Circuit Relay v2** slot reservation and **DCUtR** hole-punching over WAN.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph PeerA["Device A (Linux / Windows / macOS)"]
        ScanA["Incremental Scanner\n+ FastCDC + BLAKE3"] --> SyncA["SyncEngine\nVector Clocks & Conflict Policy"]
        SyncA --> NetA["libp2p Swarm\nQUIC / TCP+Noise / mDNS"]
    end

    subgraph PeerB["Device B (Behind NAT / CGNAT)"]
        NetB["libp2p Swarm\nQUIC / TCP+Noise / mDNS"] --> SyncB["SyncEngine\nVector Clocks & Conflict Policy"]
        SyncB --> StoreB["Verified ChunkStore\n+ Atomic File Rename"]
    end

    VPS["p2psync-server (VPS IP:4001)\nZero-Knowledge Discovery + Circuit Relay v2\n(Ciphertext & BLAKE3 Tokens Only)"]

    NetA <-->|"1. Announce BLAKE3 Folder Token\n& Reserve Relay Slot"| VPS
    NetB <-->|"1. Lookup Token & Auto-Discover"| VPS
    NetA <-->|"2a. Direct Encrypted P2P (LAN / Hole-Punched)"| NetB
    NetA -.->|"2b. Encrypted Relay Fallback"| VPS
    VPS -.->|"2b. Encrypted Relay Fallback"| NetB
```

For deep architectural internals, database schema, security invariants, and developer onboarding, read [`context.md`](context.md).

---

## Download & Installation

### Pre-built Release Binaries (`p2psync` + `p2psync-server`)

Every archive in [**GitHub Releases**](https://github.com/sinhsac/p2psync/releases) is tagged with **`<version>-<short_commit_sha>`** (plus a scannable **QR Code** in the Release Notes for instant Android APK download) and bundles **both** `p2psync` (client CLI/daemon) and `p2psync-server` (lightweight VPS coordinator/relay) with zero runtime dependencies:

| Operating System | Architecture | Release Artifact (`<ID>` = `vX.Y.Z-<sha>`) | Included Binaries |
|------------------|--------------|--------------------------------------------|-------------------|
| **Android** | ARM64 / ARMv7 / x86_64 | `p2psync-<ID>-android.apk` (+ QR Code) | Android App (Visual Folder Picker + `ForegroundService` + Boot Auto-Start) |
| **Linux** | x86_64 (AMD64) | `p2psync-<ID>-linux-x64.tar.gz` | `p2psync`, `p2psync-server` |
| **Linux** | ARM64 (AArch64) | `p2psync-<ID>-linux-arm64.tar.gz` | `p2psync`, `p2psync-server` |
| **Windows** | x86_64 | `p2psync-<ID>-windows-x64.zip` | `p2psync.exe`, `p2psync-server.exe` |
| **Windows** | ARM64 | `p2psync-<ID>-windows-arm64.zip` | `p2psync.exe`, `p2psync-server.exe` |
| **macOS** | Apple Silicon (M1–M4) | `p2psync-<ID>-macos-arm64.tar.gz` | `p2psync`, `p2psync-server` |
| **macOS** | Intel (x86_64) | `p2psync-<ID>-macos-intel.tar.gz` | `p2psync`, `p2psync-server` |

### Build from Source

```bash
git clone https://github.com/sinhsac/p2psync.git
cd p2psync
cargo build --release -p p2psync-cli -p p2psync-server
```

> **Tip for Custom Distributions**: Set `P2PSYNC_DEFAULT_SERVER="sync.yourdomain.com:4001"` at compile time (or as a GitHub Actions Repository Variable `P2PSYNC_DEFAULT_SERVER`) to bake your default VPS coordinator into `p2psync` so end users don't even need to run `config set-server`!

---

## Quick Start: Sync Across LAN or the Internet (WAN) Out of the Box

Official builds come pre-configured with the public zero-knowledge coordinator & relay endpoint **`sync.hotrogiaiphapso.info:4001`** (plus automatic **mDNS** on local Wi-Fi/LAN) — so end users need **zero server setup or port forwarding**:

### Step 1 — On Machine A (e.g. Linux / macOS)

```bash
# Create a shared folder (prints a Folder ID UUID, e.g. 550e8400-...)
p2psync --device-name linux-pc folder add docs ~/SharedDocs

# Start continuous background sync (LAN mDNS + WAN via sync.hotrogiaiphapso.info:4001)
p2psync --device-name linux-pc daemon --auto-trust
```

### Step 2 — On Machine B (e.g. Windows anywhere on LAN, WAN, or 4G)

```powershell
# Join the Folder ID created on Machine A
.\p2psync.exe --device-name win-pc folder join <FOLDER_ID> docs D:\SharedDocs

# Start continuous daemon (or run `.\p2psync.exe sync --auto-trust` for one-shot sync!)
.\p2psync.exe --device-name win-pc daemon --auto-trust
```

### Optional — Self-Host Your Own Private `p2psync-server` VPS

To run your own private coordinator/relay instead of the built-in default, open TCP & UDP port `4001` on your VPS:

```bash
# On your VPS:
./p2psync-server --port 4001

# On each client (or `p2psync config clear-server` to revert to sync.hotrogiaiphapso.info:4001):
p2psync config set-server your-vps.example.com:4001
```

---

## CLI Reference

### Client (`p2psync`)

```text
p2psync [--data-dir <DIR>] [--device-name <NAME>] <COMMAND>

Commands:
  status                           Show identity, active WAN server, conflicts, and folders
  config show                      Display saved and active WAN coordinator server settings
  config set-server <host[:port]>  Configure WAN coordinator/relay VPS (e.g. 203.0.113.10:4001)
  config clear-server              Revert to built-in default WAN server
  config test-server [host[:port]] Test connectivity, uptime, and peer count of p2psync-server
  identity show                    Display Ed25519 public key, Device ID, and libp2p Peer ID
  folder add <name> <path>         Register a new folder and generate its shared Folder UUID
  folder join <id> <name> <path>   Join an existing shared folder by Folder UUID
  folder list                      List configured folders
  folder remove <folder-id>        Remove folder metadata (leaves local files untouched)
  scan <folder-id>                 Incrementally scan folder for created/updated/deleted files
  files <folder-id>                List indexed files and active/tombstone status
  peer list                        List known peer devices and trust states
  peer trust <device-id>           Authorize a peer device to synchronize shared folders
  peer untrust <device-id>         Revoke synchronization trust for a peer device
  conflicts list [--folder <id>]   List concurrent edit conflicts
  conflicts resolve <id>           Mark conflict resolved and merge causal Vector Clocks
  sync [peer-addr]                 Sync now (auto-discovers via WAN server when peer-addr omitted!)
  daemon [--tray]                  Run continuous P2P daemon (WAN server + Relay + LAN mDNS)
  tray                             Run background sync with system tray icon (Win/macOS/Linux)
  autostart <enable|disable|status> Configure OS login auto-start (Registry / LaunchAgent / XDG or systemd)
```

### Coordinator & Relay Server (`p2psync-server`)

```text
p2psync-server [OPTIONS]

Options:
      --bind <IP>              Bind IP address [default: 0.0.0.0]
  -p, --port <PORT>            TCP & UDP (QUIC) port [default: 4001]
      --public-host <HOST>     Optional public IP or domain name of the VPS
      --data-dir <DIR>         Directory to persist server identity [default: .p2psync-server]
      --max-peers <N>          Max concurrent registered peers & relay slots [default: 1024]
      --max-circuit-mb <MIB>   Max MiB per relayed circuit session [default: 10240]
```

---

## Security & Reliability Guarantees

1. **Zero-Knowledge Discovery & Encrypted Relay**: `p2psync-server` matches peers strictly on `BLAKE3("p2psync-rendezvous-v1:" + folder_id)` hashes and relays libp2p Noise/TLS ciphertext.
2. **Path Traversal & Symlink Escape Protection**: All local scans and remote manifest paths reject `..`, absolute paths, internal `.p2psync` directories, and symlinks resolving outside the canonical folder root.
3. **Atomic Verified Writes**: Incoming chunks are hash-verified with BLAKE3, assembled in `.p2psync-tmp`, full-file hash-verified, and atomically renamed into place.
4. **Explicit Device Trust**: Peers must be explicitly trusted (`p2psync peer trust <device-id>`) or opted into `--auto-trust` before folder manifests or chunks are served.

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
