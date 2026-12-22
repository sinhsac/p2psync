//! P2PSync CLI – Decentralized P2P Folder Synchronization
//!
//! Commands for identity, folder management, WAN coordinator server configuration,
//! incremental scanning, peer trust, conflict resolution, zero-PeerId WAN/LAN sync,
//! continuous sync daemon, system tray icon, OS auto-start, and combined coordinator/relay node.

mod autostart;
mod daemon;
mod tray;

use anyhow::{anyhow, bail, Context, Result};
use autostart::AutostartOptions;
use clap::{Args, Parser, Subcommand};
use daemon::{DaemonConfig, DaemonController};
use libp2p::Multiaddr;
use p2psync_core::config::{
    normalize_host_port, resolve_server_endpoint, ClientConfig, DEFAULT_SERVER_PORT,
};
use p2psync_core::coordinator::{spawn_coordinator_server, CoordResponse, CoordinatorServerConfig};
use p2psync_core::fs::hasher::hash_to_hex;
use p2psync_core::identity::default_data_dir;
use p2psync_core::network::NetworkConfig;
use p2psync_core::sync::{SyncClient, SyncReport};
use p2psync_core::{ConflictStatus, FolderId};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "p2psync")]
#[command(
    about = "Decentralized, eventually consistent, encrypted P2P folder synchronization",
    long_about = None
)]
#[command(version = p2psync_core::VERSION_WITH_COMMIT)]
struct Cli {
    /// Data directory for identity, config, chunk cache, and local SQLite database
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
    /// Show device identity, WAN server config, peer count, conflicts, and folder status
    Status,

    /// Configure WAN coordinator/relay server (`IP:PORT` or `DOMAIN:PORT`) and preferences
    Config {
        #[command(subcommand)]
        action: ConfigCmd,
    },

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

    /// Run bidirectional sync (auto-discovers peers via WAN server if no peer address is given)
    Sync {
        /// Optional direct peer address (`IP:PORT` or `/ip4/.../p2p/...`).
        /// Omit to auto-discover peers via the configured WAN coordinator server!
        peer_addr: Option<String>,

        /// Override WAN coordinator server (`IP:PORT` or `DOMAIN:PORT`)
        #[arg(long = "server")]
        servers: Vec<String>,

        /// Optional folder ID or name filter (syncs all shared folders if omitted)
        #[arg(long)]
        folder: Option<String>,

        /// Automatically trust remote peers during handshake
        #[arg(long)]
        auto_trust: bool,
    },

    /// Run continuous P2P sync daemon (WAN server auto-discovery + Relay + LAN mDNS)
    Daemon {
        #[command(flatten)]
        run: DaemonRunArgs,

        /// Show a system tray icon alongside the background sync daemon
        #[arg(long)]
        tray: bool,
    },

    /// Run P2PSync in the system tray with continuous WAN/LAN background synchronization
    Tray {
        #[command(flatten)]
        run: DaemonRunArgs,
    },

    /// Configure automatic startup with the operating system
    Autostart {
        #[command(subcommand)]
        action: AutostartCmd,
    },

    /// Run an embedded WAN coordinator & Circuit Relay v2 server (same as `p2psync-server`)
    Relay {
        /// Port to listen on (TCP + UDP/QUIC)
        #[arg(short, long, default_value_t = DEFAULT_SERVER_PORT)]
        port: u16,

        /// Optional public IP or domain name of this VPS
        #[arg(long)]
        public_host: Option<String>,

        /// Custom listen Multiaddrs (overrides --port if provided)
        #[arg(long = "listen")]
        listen: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ConfigCmd {
    /// Show current WAN coordinator server and client settings
    Show,
    /// Set the WAN coordinator/relay VPS address (e.g. `203.0.113.10:4001` or `sync.example.com`)
    SetServer {
        /// Server IP:PORT or DOMAIN[:PORT] (defaults to port 4001 if omitted)
        server: String,
    },
    /// Clear custom server config (reverts to built-in default server)
    ClearServer,
    /// Test connectivity and status of a `p2psync-server` VPS
    TestServer {
        /// Optional server `IP:PORT` or `DOMAIN[:PORT]` (uses saved/default server if omitted)
        server: Option<String>,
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

#[derive(Args, Clone, Debug)]
struct DaemonRunArgs {
    /// Listen Multiaddrs (defaults to ephemeral TCP + QUIC on 0.0.0.0)
    #[arg(long = "listen")]
    listen: Vec<String>,

    /// WAN coordinator/relay server(s) (`IP:PORT` or `DOMAIN:PORT`), overrides saved config
    #[arg(long = "server")]
    servers: Vec<String>,

    /// Disable connecting to any WAN coordinator server (LAN/direct mode only)
    #[arg(long)]
    no_server: bool,

    /// Optional direct peer addresses (`IP:PORT` or Multiaddr) to dial on startup
    #[arg(long = "peer")]
    peers: Vec<String>,

    /// Periodic scan, WAN discovery & sync interval in seconds
    #[arg(long, default_value_t = 15)]
    interval: u64,

    /// Automatically trust newly discovered/connecting peers
    #[arg(long)]
    auto_trust: bool,

    /// Disable mDNS local network discovery
    #[arg(long)]
    no_mdns: bool,
}

#[derive(Subcommand)]
enum AutostartCmd {
    /// Enable automatic startup on OS login
    Enable {
        /// Launch headless `daemon` instead of `tray` on login
        #[arg(long)]
        no_tray: bool,

        /// On Linux, install a systemd user service instead of an XDG .desktop entry
        #[arg(long)]
        systemd: bool,

        #[command(flatten)]
        run: DaemonRunArgs,
    },
    /// Disable automatic startup on OS login
    Disable {
        /// On Linux, remove the systemd user service instead of an XDG .desktop entry
        #[arg(long)]
        systemd: bool,
    },
    /// Show whether automatic startup on OS login is currently enabled
    Status {
        /// On Linux, check the systemd user service instead of an XDG .desktop entry
        #[arg(long)]
        systemd: bool,
    },
}

fn build_daemon_config(
    data_dir: &Path,
    device_name: &str,
    run: &DaemonRunArgs,
    print_banner: bool,
) -> Result<DaemonConfig> {
    Ok(DaemonConfig {
        data_dir: data_dir.to_path_buf(),
        device_name: device_name.to_string(),
        listen_addrs: daemon::parse_multiaddrs(&run.listen)?,
        servers: run.servers.clone(),
        no_server: run.no_server,
        peers: run.peers.clone(),
        interval_secs: run.interval,
        auto_trust: run.auto_trust,
        no_mdns: run.no_mdns,
        print_banner,
    })
}

fn build_autostart_options(
    data_dir: &Path,
    device_name: &str,
    tray: bool,
    systemd: bool,
    run: &DaemonRunArgs,
) -> AutostartOptions {
    AutostartOptions {
        data_dir: data_dir.to_path_buf(),
        device_name: device_name.to_string(),
        tray,
        systemd,
        auto_trust: run.auto_trust,
        servers: run.servers.clone(),
        no_server: run.no_server,
        peers: run.peers.clone(),
        listen_addrs: run.listen.clone(),
        interval_secs: run.interval,
        no_mdns: run.no_mdns,
    }
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .init();

    let mut cli = Cli::parse();
    let data_dir = cli.data_dir.take().unwrap_or_else(default_data_dir);

    match &cli.command {
        Commands::Daemon { run, tray: true } => {
            let cfg = build_daemon_config(&data_dir, &cli.device_name, run, false)?;
            let autostart_opts =
                build_autostart_options(&data_dir, &cli.device_name, true, false, run);
            return tray::run_tray_app(cfg, autostart_opts);
        }
        Commands::Tray { run } => {
            let cfg = build_daemon_config(&data_dir, &cli.device_name, run, false)?;
            let autostart_opts =
                build_autostart_options(&data_dir, &cli.device_name, true, false, run);
            return tray::run_tray_app(cfg, autostart_opts);
        }
        Commands::Autostart { action } => {
            match action {
                AutostartCmd::Enable {
                    no_tray,
                    systemd,
                    run,
                } => {
                    let opts = build_autostart_options(
                        &data_dir,
                        &cli.device_name,
                        !*no_tray,
                        *systemd,
                        run,
                    );
                    let status = autostart::enable(&opts)?;
                    println!("Auto-start enabled.");
                    println!("  Backend   : {}", status.backend);
                    println!("  Executable: {}", status.app_path);
                    println!(
                        "  Mode      : {}",
                        if !*no_tray && !*systemd {
                            "systray + background sync"
                        } else {
                            "headless daemon"
                        }
                    );
                }
                AutostartCmd::Disable { systemd } => {
                    let status = autostart::disable(*systemd)?;
                    println!(
                        "Auto-start {}.",
                        if status.enabled {
                            "still enabled"
                        } else {
                            "disabled"
                        }
                    );
                    println!("  Backend   : {}", status.backend);
                }
                AutostartCmd::Status { systemd } => {
                    let status = autostart::status(*systemd)?;
                    println!(
                        "Auto-start: {}",
                        if status.enabled {
                            "enabled"
                        } else {
                            "disabled"
                        }
                    );
                    println!("  Backend   : {}", status.backend);
                    println!("  Executable: {}", status.app_path);
                }
            }
            return Ok(());
        }
        _ => {}
    }

    let rt = tokio::runtime::Runtime::new().context("Failed to build Tokio runtime")?;
    rt.block_on(async_main(cli, data_dir))
}

async fn async_main(cli: Cli, data_dir: PathBuf) -> Result<()> {
    let mut client_cfg = ClientConfig::load(&data_dir).unwrap_or_default();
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
            let servers = client_cfg.effective_servers(&[]);
            let server_display = if servers.is_empty() {
                "none configured (LAN mDNS / direct mode)".to_string()
            } else {
                servers.join(", ")
            };

            println!("P2PSync Status");
            println!("==============");
            println!("Version       : {}", p2psync_core::VERSION_WITH_COMMIT);
            println!("Device ID     : {}", status.device_id);
            println!("Device Name   : {}", status.device_name);
            println!("libp2p Peer ID: {}", peer_id);
            println!("Data Dir      : {}", data_dir.display());
            println!("WAN Server    : {}", server_display);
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

        Commands::Config { action } => match action {
            ConfigCmd::Show => {
                let effective = client_cfg.effective_servers(&[]);
                println!("P2PSync Client Configuration");
                println!("============================");
                println!("Config File   : {}", data_dir.join("config.json").display());
                println!(
                    "Saved Servers : {}",
                    if client_cfg.coordinator_servers.is_empty() {
                        "(using default)".to_string()
                    } else {
                        client_cfg.coordinator_servers.join(", ")
                    }
                );
                println!(
                    "Active Servers: {}",
                    if effective.is_empty() {
                        "(none)".to_string()
                    } else {
                        effective.join(", ")
                    }
                );
                println!("Auto-Trust    : {}", client_cfg.auto_trust);
            }
            ConfigCmd::SetServer { server } => {
                let normalized = normalize_host_port(&server);
                // Validate format/DNS resolution upfront so typos are caught immediately
                let resolved = resolve_server_endpoint(&normalized).await?;
                client_cfg.coordinator_servers = vec![normalized.clone()];
                client_cfg.save(&data_dir)?;
                println!("Saved WAN coordinator server: {}", normalized);
                println!("  Resolved Multiaddr: {}", resolved);
                println!();
                println!("Tip: Run `p2psync config test-server` to verify VPS connectivity.");
            }
            ConfigCmd::ClearServer => {
                client_cfg.coordinator_servers.clear();
                client_cfg.save(&data_dir)?;
                println!("Cleared custom server setting (reverted to built-in default).");
            }
            ConfigCmd::TestServer { server } => {
                let target = match server {
                    Some(s) => normalize_host_port(&s),
                    None => client_cfg
                        .effective_servers(&[])
                        .into_iter()
                        .next()
                        .ok_or_else(|| {
                            anyhow!(
                                "No server configured. Pass `p2psync config test-server <IP:PORT>` or run `p2psync config set-server <IP:PORT>` first."
                            )
                        })?,
                };

                let p2p = client
                    .start_p2p(
                        NetworkConfig {
                            enable_mdns: false,
                            ..Default::default()
                        },
                        vec![],
                    )
                    .await?;

                println!("Connecting to p2psync-server at {} ...", target);
                let resp = client.probe_coordinator_server(&p2p, &target).await?;
                match resp {
                    CoordResponse::ServerStatus {
                        server_peer_id,
                        version,
                        online_peers,
                        active_groups,
                        uptime_secs,
                    } => {
                        println!("Connected successfully!");
                        println!("  Server Peer ID : {}", server_peer_id);
                        println!("  Server Version : {}", version);
                        println!("  Uptime         : {}s", uptime_secs);
                        println!("  Online Devices : {}", online_peers);
                        println!("  Active Folders : {}", active_groups);
                    }
                    other => println!("Received response: {:?}", other),
                }
                p2p.shutdown().await;
            }
        },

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
                    "On your other devices, run: `p2psync folder join {} {} <local-path>`",
                    id, name
                );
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
            servers,
            folder,
            auto_trust,
        } => {
            let trust = auto_trust || client_cfg.auto_trust;
            let client = client.with_auto_trust(trust);
            let cfg = NetworkConfig {
                enable_mdns: false,
                ..Default::default()
            };
            let p2p = client
                .start_p2p(cfg, vec!["/ip4/0.0.0.0/tcp/0".parse()?])
                .await?;

            if let Some(direct_target) = peer_addr {
                let addr = resolve_server_endpoint(&direct_target)
                    .await
                    .with_context(|| format!("Invalid peer address: {}", direct_target))?;
                println!("Dialing {} ...", addr);
                let remote_peer = p2p.dial(addr).await?;
                println!(
                    "Connected to peer {}. Starting bidirectional sync...",
                    remote_peer
                );
                let report = client
                    .sync_with_peer(&p2p, remote_peer, folder.as_deref())
                    .await?;
                print_sync_report(&report);
            } else {
                let active_servers = client_cfg.effective_servers(&servers);
                if active_servers.is_empty() {
                    p2p.shutdown().await;
                    bail!(
                        "No peer address given and no WAN coordinator server configured.\n\
                         Either configure your VPS once with:\n\
                         `p2psync config set-server <VPS_IP:PORT>`\n\
                         or pass a direct peer address: `p2psync sync <IP:PORT>`"
                    );
                }

                // Scan folders before announcing/syncing
                for f in client.list_folders()?.into_iter().filter(|f| f.enabled) {
                    let _ = client.scan_folder(f.folder_id.as_str());
                }

                let mut total_reports = 0usize;
                for srv in &active_servers {
                    println!("Discovering peers via WAN server {} ...", srv);
                    let reports = client
                        .sync_via_coordinator(&p2p, srv, folder.as_deref())
                        .await?;
                    if reports.is_empty() {
                        println!("No online peers currently sharing your folders on {}.", srv);
                    } else {
                        for rep in &reports {
                            print_sync_report(rep);
                            total_reports += 1;
                        }
                    }
                }
                if total_reports > 0 {
                    println!("\nSynced with {} peer(s).", total_reports);
                }
            }

            p2p.shutdown().await;
        }

        Commands::Daemon { run, tray: false } => {
            let cfg = build_daemon_config(&data_dir, &cli.device_name, &run, true)?;
            let controller = DaemonController::new(&cfg.device_name);
            daemon::run_daemon_loop(cfg, controller).await?;
        }

        Commands::Daemon { tray: true, .. }
        | Commands::Tray { .. }
        | Commands::Autostart { .. } => {
            unreachable!("handled before Tokio runtime initialization")
        }

        Commands::Relay {
            port,
            public_host,
            listen,
        } => {
            let listen_addrs = if listen.is_empty() {
                vec![
                    format!("/ip4/0.0.0.0/tcp/{port}").parse()?,
                    format!("/ip4/0.0.0.0/udp/{port}/quic-v1").parse()?,
                ]
            } else {
                let mut v = Vec::with_capacity(listen.len());
                for a in &listen {
                    v.push(
                        a.parse::<Multiaddr>()
                            .map_err(|e| anyhow!("Invalid listen Multiaddr '{}': {}", a, e))?,
                    );
                }
                v
            };

            let keypair = client.identity().libp2p_keypair()?;
            let server = spawn_coordinator_server(
                keypair,
                CoordinatorServerConfig {
                    listen_addrs,
                    public_host: public_host.clone(),
                    public_port: port,
                    ..Default::default()
                },
            )
            .await?;
            let bound = server.wait_for_listen_addrs(Duration::from_secs(3)).await;

            println!("P2PSync WAN Coordinator & Circuit Relay v2 Server");
            println!("=================================================");
            println!("Server Peer ID: {}", server.peer_id);
            for addr in &bound {
                println!("  {}/p2p/{}", addr, server.peer_id);
            }
            println!(
                "Clients can connect with: `p2psync config set-server {}:{}`",
                public_host.as_deref().unwrap_or("<VPS_IP>"),
                port
            );
            println!("Press Ctrl+C to stop.");

            tokio::signal::ctrl_c().await?;
            server.shutdown().await;
            println!("\nServer stopped.");
        }
    }

    Ok(())
}

fn print_sync_report(report: &SyncReport) {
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
}
