# P2PSync Development Roadmap

See root [`context.md`](../context.md) for detailed architecture and implementation notes.

- [x] **Phase 1 – Foundation**: Ed25519 identity, SQLite WAL metadata engine, Vector Clocks, BLAKE3 streaming hasher, incremental directory scanner, core CLI.
- [x] **Phase 2 – P2P Networking**: `libp2p` Swarm with QUIC + TCP/Noise/Yamux, mDNS LAN discovery, Identify, Ping, AutoNAT, DCUtR hole punching, and standalone Circuit Relay v2 server (`p2psync relay`).
- [x] **Phase 3 – Bidirectional Sync**: Handshake (`Hello`/`HelloAck`), folder membership (`FolderJoin`), paginated manifest exchange, tombstone deletion sync, and single-connection bidirectional pull + push.
- [x] **Phase 4 – Reliable Chunked Transfer & Conflict Safety**: FastCDC v2020 content-defined chunking, verified `ChunkStore`, resumable `transfer_jobs`, atomic `.p2psync-tmp` rename, and non-destructive `.conflict-...` copies.
- [x] **Phase 5 – Multi-Peer Mesh**: $N$-peer eventual consistency, causal vector clock merging on conflict resolution, peer trust management (`peer trust/untrust`), and continuous `daemon` mode.
- [x] **Phase 6a – Desktop Cross-Platform CI & Release**: GitHub Actions CI + 6-target release binary matrix (Linux x64/ARM64, Windows x64/ARM64, macOS Intel/Apple Silicon).
- [ ] **Phase 6b – Mobile Support**: Android library bindings via `UniFFI` / JNI + Kotlin foreground sync service.
- [ ] **Phase 7 – Hardening & Production Polish**: Real-time `notify` FS watcher, signed event log verification, tombstone/chunk garbage collection, OS keystore integration, and multi-GB stress benchmarks.
