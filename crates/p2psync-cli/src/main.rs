//! P2PSync CLI – Decentralized P2P Folder Synchronization
//!
//! Commands for identity, folder management, incremental scanning, peer trust,
//! conflict resolution, one-shot P2P sync, continuous sync daemon, and relay node.

use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use libp2p::Multiaddr;
use p2psync_core::fs::hasher::hash_to_hex;
use p2psync_core::identity::default_data_dir;
use p2psync_core::network::{spawn_relay_server, ConnState, NetworkConfig};
use p2psync_core::sync::SyncClient;
use p2psync_core::{ConflictStatus, FolderId};
use std::path::PathBuf;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "p2psync")]
#[command(
    about = "Decentralized, eventually consistent, encrypted P2P folder synchronization",
    long_about = None
)]
#[command(version)]
struct Cli {
    /// Data directory for identity, chunk cache, and local SQLite database
    #[arg(long, global = true, env = "P2PSYNC_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// Device name (used when creating a new identity)
    #[arg(long, global = true, default_value = "my-device")]
    device_name: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Show device identity, peer count, conflicts, and folder status
    Status,

    /// Initialize or display device cryptographic identity
    Identity {
        #[command(subcommand)]
        action: Option<IdentityCmd>,
    },

    /// Manage synchronized folders
    Folder {
        #[command(subcommand)]
        action: FolderCmd,
    },

    /// Run an incremental scan of a folder and index changes
    Scan {
        /// Folder ID to scan
        folder_id: String,
    },

    /// List indexed files in a folder
    Files {
        /// Folder ID
        folder_id: String,
    },

    /// Manage known peers and trust settings
    Peer {
        #[command(subcommand)]
        action: PeerCmd,
    },

    /// View and resolve concurrent edit conflicts
    Conflicts {
        #[command(subcommand)]
        action: ConflictCmd,
    },

    /// Connect to a remote peer Multiaddr and run bidirectional sync
    Sync {
        /// Remote peer Multiaddr (e.g. /ip4/192.168.1.10/tcp/4001/p2p/12D3KooW...)
        peer_addr: String,

        /// Optional folder ID or name filter (syncs all shared folders if omitted)
        #[arg(long)]
        folder: Option<String>,

        /// Automatically trust the remote peer during handshake
        #[arg(long)]
        auto_trust: bool,
    },

    /// Run continuous P2P sync daemon (TCP + QUIC + mDNS + periodic scan & sync)
    Daemon {
        /// Listen Multiaddrs (can be passed multiple times)
        #[arg(
            long = "listen",
            default_values_t = vec![
                "/ip4/0.0.0.0/tcp/0".to_string(),
                "/ip4/0.0.0.0/udp/0/quic-v1".to_string()
            ]
        )]
        listen: Vec<String>,

        /// Optional peer Multiaddrs to dial on startup
        #[arg(long = "peer")]
        peers: Vec<String>,

        /// Periodic scan & sync interval in seconds
        #[arg(long, default_value_t = 15)]
        interval: u64,

        /// Automatically trust newly discovered/connecting peers (convenient on trusted LAN)
        #[arg(long)]
        auto_trust: bool,

        /// Disable mDNS local network discovery
        #[arg(long)]
        no_mdns: bool,
    },

    /// Run a standalone Circuit Relay v2 server for NAT traversal
    Relay {
        /// Listen Multiaddrs for the relay server
        #[arg(
            long = "listen",
            default_values_t = vec![
                "/ip4/0.0.0.0/tcp/4001".to_string(),
                "/ip4/0.0.0.0/udp/4001/quic-v1".to_string()
            ]
        )]
        listen: Vec<String>,
    },
}

#[derive(Subcommand)]
enum IdentityCmd {
    /// Show current device identity and libp2p PeerId
    Show,
}

#[derive(Subcommand)]
enum FolderCmd {
    /// Add a new folder for synchronization (generates a new Folder ID)
    Add {
        /// Friendly name for the folder
        name: String,
        /// Local filesystem path
        path: PathBuf,
    },
    /// Join an existing shared folder using its Folder ID from another device
    Join {
        /// Shared Folder ID (UUID)
        folder_id: String,
        /// Friendly name for the folder
        name: String,
        /// Local filesystem path
        path: PathBuf,
    },
    /// List configured folders
    List,
    /// Remove a folder from configuration (does not delete files on disk)
    Remove {
        /// Folder ID
        folder_id: String,
    },
}

#[derive(Subcommand)]
enum PeerCmd {
    /// List known peer devices
    List,
    /// Mark a peer device as trusted
    Trust {
        /// Device ID to trust
        device_id: String,
    },
    /// Revoke trust from a peer device
    Untrust {
        /// Device ID to untrust
        device_id: String,
    },
}

#[derive(Subcommand)]
enum ConflictCmd {
    /// List recorded conflicts
    List {
        /// Optional Folder ID filter
        #[arg(long)]
        folder: Option<String>,
    },
    /// Mark a conflict as resolved and merge causal vector clocks
    Resolve {
        /// Conflict ID
        conflict_id: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    let data_dir = cli.data_dir.unwrap_or_else(default_data_dir);

    let client =
        SyncClient::new(&data_dir, &cli.device_name).context("Failed to initialize SyncClient")?;

    match cli.command {
        Commands::Status => {
            let status = client.status()?;
            let peer_id = client.libp2p_peer_id()?;
            let open_conflicts = client
                .list_conflicts(None)?
                .into_iter()
                .filter(|c| c.status == ConflictStatus::Open)
                .count();

            println!("P2PSync Status");
            println!("==============");
            println!("Device ID     : {}", status.device_id);
            println!("Device Name   : {}", status.device_name);
            println!("libp2p Peer ID: {}", peer_id);
            println!("Data Dir      : {}", data_dir.display());
            println!("Trusted Peers : {}", status.connected_peers);
            println!("Open Conflicts: {}", open_conflicts);
            println!();
            if status.folders.is_empty() {
                println!("No folders configured. Use `p2psync folder add <name> <path>`.");
            } else {
                println!("Folders:");
                for f in &status.folders {
                    let state = if f.enabled { "enabled" } else { "disabled" };
                    println!(
                        "  {}  {}  ({} active files)  [{}]",
                        f.folder_id, f.folder_name, f.file_count, state
                    );
                    println!("      path: {}", f.local_path.display());
                }
            }
        }

        Commands::Identity { action } => match action.unwrap_or(IdentityCmd::Show) {
            IdentityCmd::Show => {
                let peer_id = client.libp2p_peer_id()?;
                let pubkey_hex = hash_to_hex(&client.identity().public_key_bytes());
                println!("Device Identity");
                println!("===============");
                println!("Device ID     : {}", client.device_id());
                println!("Device Name   : {}", client.device_name());
                println!("Public Key    : {}", pubkey_hex);
                println!("libp2p Peer ID: {}", peer_id);
                println!("Data Dir      : {}", client.data_dir().display());
            }
        },

        Commands::Folder { action } => match action {
            FolderCmd::Add { name, path } => {
                std::fs::create_dir_all(&path)?;
                let abs = path.canonicalize().unwrap_or(path);
                let id = client.add_folder(&name, &abs)?;
                println!("Added folder '{}'", name);
                println!("  Folder ID: {}", id);
                println!("  Path     : {}", abs.display());
                println!();
                println!(
                    "Share this Folder ID with other devices: `p2psync folder join {} {} <local-path>`",
                    id, name
                );
                println!("Run `p2psync scan {}` to index files.", id);
            }
            FolderCmd::Join {
                folder_id,
                name,
                path,
            } => {
                let id = client.join_folder(FolderId(folder_id), &name, &path)?;
                println!("Joined shared folder '{}'", name);
                println!("  Folder ID: {}", id);
                println!("  Path     : {}", path.display());
            }
            FolderCmd::List => {
                let folders = client.list_folders()?;
                if folders.is_empty() {
                    println!("No folders configured.");
                } else {
                    for f in folders {
                        println!(
                            "{}  {}  {}",
                            f.folder_id,
                            f.folder_name,
                            f.local_path.display()
                        );
                    }
                }
            }
            FolderCmd::Remove { folder_id } => {
                client.remove_folder(&folder_id)?;
                println!("Removed folder {}", folder_id);
            }
        },

        Commands::Scan { folder_id } => {
            println!("Scanning folder {} ...", folder_id);
            let result = client.scan_folder(&folder_id)?;
            println!();
            println!("Scan complete:");
            println!("  Files      : {}", result.files);
            println!("  Created    : {}", result.created);
            println!("  Updated    : {}", result.updated);
            println!("  Unchanged  : {}", result.unchanged);
            println!("  Deleted    : {}", result.deleted);
            println!("  Directories: {}", result.directories);
            println!("  Errors     : {}", result.errors);
            println!("  Total bytes: {}", result.total_bytes);
        }

        Commands::Files { folder_id } => {
            let files = client.list_files(&folder_id)?;
            if files.is_empty() {
                println!("No files indexed for folder {}.", folder_id);
                println!("Run `p2psync scan {}` first.", folder_id);
            } else {
                println!("{:<8} {:<12} PATH", "TYPE", "STATUS");
                println!("{}", "-".repeat(60));
                for f in files {
                    let ty = match f.file_type {
                        p2psync_core::FileType::File => "file",
                        p2psync_core::FileType::Directory => "dir",
                        p2psync_core::FileType::Symlink => "link",
                    };
                    let status = if f.deleted { "deleted" } else { "active" };
                    println!("{:<8} {:<12} {}", ty, status, f.relative_path);
                }
            }
        }

        Commands::Peer { action } => match action {
            PeerCmd::List => {
                let peers = client.list_peers()?;
                if peers.is_empty() {
                    println!("No remote peers recorded yet.");
                } else {
                    println!(
                        "{:<38} {:<16} {:<10} PEER ID",
                        "DEVICE ID", "NAME", "TRUSTED"
                    );
                    println!("{}", "-".repeat(90));
                    for p in peers {
                        println!(
                            "{:<38} {:<16} {:<10} {}",
                            p.device_id,
                            p.device_name,
                            if p.trusted { "yes" } else { "no" },
                            p.peer_id.unwrap_or_else(|| "-".into())
                        );
                    }
                }
            }
            PeerCmd::Trust { device_id } => {
                if client.trust_peer(&device_id, true)? {
                    println!("Trusted device {}", device_id);
                } else {
                    println!("Device {} not found.", device_id);
                }
            }
            PeerCmd::Untrust { device_id } => {
                if client.trust_peer(&device_id, false)? {
                    println!("Untrusted device {}", device_id);
                } else {
                    println!("Device {} not found.", device_id);
                }
            }
        },

        Commands::Conflicts { action } => match action {
            ConflictCmd::List { folder } => {
                let list = client.list_conflicts(folder.as_deref())?;
                if list.is_empty() {
                    println!("No conflicts recorded.");
                } else {
                    println!(
                        "{:<38} {:<10} {:<38} PATH",
                        "CONFLICT ID", "STATUS", "FOLDER ID"
                    );
                    println!("{}", "-".repeat(100));
                    for c in list {
                        let st = match c.status {
                            ConflictStatus::Open => "open",
                            ConflictStatus::Resolved => "resolved",
                        };
                        println!(
                            "{:<38} {:<10} {:<38} {}",
                            c.conflict_id, st, c.folder_id, c.relative_path
                        );
                    }
                }
            }
            ConflictCmd::Resolve { conflict_id } => {
                if client.resolve_conflict(&conflict_id)? {
                    println!("Resolved conflict {}", conflict_id);
                } else {
                    println!("Conflict {} not found.", conflict_id);
                }
            }
        },

        Commands::Sync {
            peer_addr,
            folder,
            auto_trust,
        } => {
            let client = client.with_auto_trust(auto_trust);
            let addr: Multiaddr = peer_addr
                .parse()
                .with_context(|| format!("Invalid Multiaddr: {}", peer_addr))?;

            let cfg = NetworkConfig {
                enable_mdns: false,
                ..Default::default()
            };
            let p2p = client
                .start_p2p(cfg, vec!["/ip4/0.0.0.0/tcp/0".parse()?])
                .await?;

            println!("Dialing {} ...", addr);
            let remote_peer = p2p.dial(addr).await?;
            println!(
                "Connected to peer {}. Starting bidirectional sync...",
                remote_peer
            );

            let report = client
                .sync_with_peer(&p2p, remote_peer, folder.as_deref())
                .await?;

            println!();
            println!("Sync Report");
            println!("===========");
            println!(
                "Remote Device     : {} ({})",
                report.remote_device_name, report.remote_device_id
            );
            println!("Folders Synced    : {}", report.folders_synced);
            println!("Folders Skipped   : {}", report.folders_skipped);
            println!("Files Pulled      : {}", report.files_pulled);
            println!("Files Pushed      : {}", report.files_pushed);
            println!("Deletions Applied : {}", report.tombstones_applied);
            println!("Conflicts Created : {}", report.conflicts_created);

            p2p.shutdown().await;
        }

        Commands::Daemon {
            listen,
            peers,
            interval,
            auto_trust,
            no_mdns,
        } => {
            let client = client.with_auto_trust(auto_trust);
            let mut listen_addrs = Vec::with_capacity(listen.len());
            for a in &listen {
                listen_addrs.push(
                    a.parse::<Multiaddr>()
                        .with_context(|| format!("Invalid listen Multiaddr: {}", a))?,
                );
            }

            let cfg = NetworkConfig {
                enable_mdns: !no_mdns,
                ..Default::default()
            };
            let p2p = client.start_p2p(cfg, listen_addrs).await?;
            let bound = p2p.wait_for_listen_addrs(Duration::from_secs(3)).await;

            println!("P2PSync Daemon Running");
            println!("======================");
            println!("Device ID     : {}", client.device_id());
            println!("Device Name   : {}", client.device_name());
            println!("libp2p Peer ID: {}", p2p.local_peer_id());
            println!(
                "mDNS Discovery: {}",
                if no_mdns { "disabled" } else { "enabled" }
            );
            println!(
                "Auto-Trust    : {}",
                if auto_trust { "enabled" } else { "disabled" }
            );
            println!("Listen Addresses:");
            for addr in &bound {
                println!("  {}/p2p/{}", addr, p2p.local_peer_id());
            }
            println!();

            for peer_str in &peers {
                match peer_str.parse::<Multiaddr>() {
                    Ok(addr) => match p2p.dial(addr.clone()).await {
                        Ok(pid) => println!("Connected to bootstrap peer {} ({})", pid, addr),
                        Err(e) => eprintln!("Warning: failed to dial {}: {}", addr, e),
                    },
                    Err(e) => eprintln!("Warning: invalid peer multiaddr '{}': {}", peer_str, e),
                }
            }

            println!("Press Ctrl+C to stop.");
            let mut ticker = tokio::time::interval(Duration::from_secs(interval.max(3)));

            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        println!("\nShutting down P2PSync daemon...");
                        p2p.shutdown().await;
                        break;
                    }
                    _ = ticker.tick() => {
                        if let Ok(folders) = client.list_folders() {
                            for f in folders.iter().filter(|f| f.enabled) {
                                let _ = client.scan_folder(f.folder_id.as_str());
                            }
                        }

                        for peer_info in p2p.list_peers() {
                            let Ok(pid) = peer_info.peer_id.parse() else {
                                continue;
                            };
                            if peer_info.state != ConnState::Connected {
                                if let Some(first_addr) = peer_info.addresses.first() {
                                    if let Ok(mut ma) = first_addr.parse::<Multiaddr>() {
                                        if !ma.to_string().contains("/p2p/") {
                                            if let Ok(full) = format!("{}/p2p/{}", ma, pid).parse() {
                                                ma = full;
                                            }
                                        }
                                        let _ = p2p.dial(ma).await;
                                    }
                                }
                            }
                            if let Ok(rep) = client.sync_with_peer(&p2p, pid, None).await {
                                if rep.files_pulled > 0
                                    || rep.files_pushed > 0
                                    || rep.tombstones_applied > 0
                                    || rep.conflicts_created > 0
                                {
                                    println!(
                                        "[sync {}] pulled={} pushed={} deleted={} conflicts={}",
                                        rep.remote_device_name,
                                        rep.files_pulled,
                                        rep.files_pushed,
                                        rep.tombstones_applied,
                                        rep.conflicts_created
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }

        Commands::Relay { listen } => {
            let mut listen_addrs = Vec::with_capacity(listen.len());
            for a in &listen {
                listen_addrs.push(
                    a.parse::<Multiaddr>()
                        .map_err(|e| anyhow!("Invalid listen Multiaddr '{}': {}", a, e))?,
                );
            }
            let keypair = client.identity().libp2p_keypair()?;
            let (peer_id, bound_addrs, stop_tx) = spawn_relay_server(keypair, listen_addrs).await?;
            tokio::time::sleep(Duration::from_millis(250)).await;

            println!("P2PSync Circuit Relay v2 Server");
            println!("===============================");
            println!("Relay Peer ID: {}", peer_id);
            for addr in bound_addrs.lock().unwrap().iter() {
                println!("  {}/p2p/{}", addr, peer_id);
            }
            println!("Press Ctrl+C to stop.");

            tokio::signal::ctrl_c().await?;
            let _ = stop_tx.send(()).await;
            println!("\nRelay stopped.");
        }
    }

    Ok(())
}
