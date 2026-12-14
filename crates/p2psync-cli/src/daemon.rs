//! Background P2P sync daemon loop (WAN coordinator + Relay + LAN mDNS) and shared runtime state.

use anyhow::{Context, Result};
use chrono::Local;
use libp2p::{Multiaddr, PeerId};
use p2psync_core::config::{resolve_server_endpoint, ClientConfig};
use p2psync_core::network::{ConnState, NetworkConfig, P2pHandle};
use p2psync_core::sync::{SyncClient, SyncReport};
use p2psync_core::ConflictStatus;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tracing::{debug, info, warn};

/// Configuration for the background sync daemon.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub data_dir: PathBuf,
    pub device_name: String,
    pub listen_addrs: Vec<Multiaddr>,
    pub servers: Vec<String>,
    pub no_server: bool,
    pub peers: Vec<String>,
    pub interval_secs: u64,
    pub auto_trust: bool,
    pub no_mdns: bool,
    pub print_banner: bool,
}

/// High-level lifecycle phase reported to CLI logs and the system tray UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncPhase {
    Starting,
    Idle,
    Syncing,
    Paused,
    Error(String),
    Stopped,
}

impl SyncPhase {
    pub fn label(&self) -> &str {
        match self {
            SyncPhase::Starting => "Starting",
            SyncPhase::Idle => "Idle",
            SyncPhase::Syncing => "Syncing",
            SyncPhase::Paused => "Paused",
            SyncPhase::Error(_) => "Error",
            SyncPhase::Stopped => "Stopped",
        }
    }
}

/// Snapshot of daemon status for UI rendering.
#[derive(Debug, Clone)]
pub struct DaemonSnapshot {
    pub phase: SyncPhase,
    pub device_name: String,
    pub device_id: String,
    pub peer_id: String,
    pub folder_count: usize,
    pub connected_peers: usize,
    pub open_conflicts: usize,
    pub last_sync_summary: Option<String>,
    pub paused: bool,
}

type StateCallback = Box<dyn Fn() + Send + Sync>;

/// Thread-safe handle for inspecting and controlling the running sync daemon.
#[derive(Clone)]
pub struct DaemonController {
    snapshot: Arc<Mutex<DaemonSnapshot>>,
    paused: Arc<AtomicBool>,
    shutdown_requested: Arc<AtomicBool>,
    sync_now_notify: Arc<Notify>,
    shutdown_notify: Arc<Notify>,
    on_state_change: Arc<Mutex<Option<StateCallback>>>,
}

impl DaemonController {
    pub fn new(device_name: &str) -> Self {
        Self {
            snapshot: Arc::new(Mutex::new(DaemonSnapshot {
                phase: SyncPhase::Starting,
                device_name: device_name.to_string(),
                device_id: String::new(),
                peer_id: String::new(),
                folder_count: 0,
                connected_peers: 0,
                open_conflicts: 0,
                last_sync_summary: None,
                paused: false,
            })),
            paused: Arc::new(AtomicBool::new(false)),
            shutdown_requested: Arc::new(AtomicBool::new(false)),
            sync_now_notify: Arc::new(Notify::new()),
            shutdown_notify: Arc::new(Notify::new()),
            on_state_change: Arc::new(Mutex::new(None)),
        }
    }

    pub fn set_on_state_change<F>(&self, cb: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        if let Ok(mut guard) = self.on_state_change.lock() {
            *guard = Some(Box::new(cb));
        }
    }

    pub fn snapshot(&self) -> DaemonSnapshot {
        self.snapshot
            .lock()
            .expect("daemon snapshot lock poisoned")
            .clone()
    }

    pub fn request_sync_now(&self) {
        self.sync_now_notify.notify_one();
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
        self.update_snapshot(|s| {
            s.paused = paused;
            if paused {
                s.phase = SyncPhase::Paused;
            } else if matches!(s.phase, SyncPhase::Paused) {
                s.phase = SyncPhase::Idle;
            }
        });
    }

    pub fn toggle_paused(&self) -> bool {
        let next = !self.is_paused();
        self.set_paused(next);
        next
    }

    pub fn request_shutdown(&self) {
        self.shutdown_requested.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();
        self.notify_ui();
    }

    pub fn is_shutdown_requested(&self) -> bool {
        self.shutdown_requested.load(Ordering::SeqCst)
    }

    fn update_snapshot<F: FnOnce(&mut DaemonSnapshot)>(&self, f: F) {
        if let Ok(mut guard) = self.snapshot.lock() {
            f(&mut guard);
        }
        self.notify_ui();
    }

    fn notify_ui(&self) {
        if let Ok(guard) = self.on_state_change.lock() {
            if let Some(cb) = guard.as_ref() {
                cb();
            }
        }
    }
}

/// Default P2P listen multiaddrs (TCP + QUIC on all interfaces, ephemeral ports).
pub fn default_listen_addrs() -> Result<Vec<Multiaddr>> {
    let tcp: Multiaddr = "/ip4/0.0.0.0/tcp/0"
        .parse()
        .context("Invalid default TCP listen multiaddr")?;
    let quic: Multiaddr = "/ip4/0.0.0.0/udp/0/quic-v1"
        .parse()
        .context("Invalid default QUIC listen multiaddr")?;
    Ok(vec![tcp, quic])
}

/// Parse CLI `--listen` multiaddrs.
pub fn parse_multiaddrs(raw: &[String]) -> Result<Vec<Multiaddr>> {
    raw.iter()
        .map(|s| {
            s.parse::<Multiaddr>()
                .with_context(|| format!("Invalid listen Multiaddr: {s}"))
        })
        .collect()
}

/// Run the background P2P sync daemon until shutdown is requested.
pub async fn run_daemon_loop(cfg: DaemonConfig, controller: DaemonController) -> Result<()> {
    let client_cfg = ClientConfig::load(&cfg.data_dir).unwrap_or_default();
    let trust = cfg.auto_trust || client_cfg.auto_trust;
    let client = SyncClient::new(&cfg.data_dir, &cfg.device_name)
        .context("Failed to initialize SyncClient")?
        .with_auto_trust(trust);

    let local_peer_id = client
        .libp2p_peer_id()
        .map(|p| p.to_string())
        .unwrap_or_default();
    let initial_folders = client.list_folders().map(|f| f.len()).unwrap_or(0);
    let initial_conflicts = count_open_conflicts(&client);

    controller.update_snapshot(|s| {
        s.device_name = client.device_name().to_string();
        s.device_id = client.device_id().to_string();
        s.peer_id = local_peer_id.clone();
        s.folder_count = initial_folders;
        s.open_conflicts = initial_conflicts;
    });

    let active_servers = if cfg.no_server {
        Vec::new()
    } else {
        client_cfg.effective_servers(&cfg.servers)
    };

    let listen_addrs = if cfg.listen_addrs.is_empty() {
        default_listen_addrs()?
    } else {
        cfg.listen_addrs.clone()
    };

    let net_cfg = NetworkConfig {
        enable_mdns: !cfg.no_mdns,
        ..Default::default()
    };

    let p2p = match client.start_p2p(net_cfg, listen_addrs).await {
        Ok(handle) => handle,
        Err(err) => {
            controller.update_snapshot(|s| {
                s.phase = SyncPhase::Error(err.to_string());
            });
            return Err(err.into());
        }
    };

    let bound = p2p.wait_for_listen_addrs(Duration::from_secs(3)).await;

    if cfg.print_banner {
        println!("P2PSync Daemon Running");
        println!("======================");
        println!("Device ID     : {}", client.device_id());
        println!("Device Name   : {}", client.device_name());
        println!("libp2p Peer ID: {}", p2p.local_peer_id());
        println!(
            "WAN Server(s) : {}",
            if active_servers.is_empty() {
                "none (LAN / direct only)".to_string()
            } else {
                active_servers.join(", ")
            }
        );
        println!(
            "mDNS Discovery: {}",
            if cfg.no_mdns { "disabled" } else { "enabled" }
        );
        println!(
            "Auto-Trust    : {}",
            if trust { "enabled" } else { "disabled" }
        );
        println!("Listen Addresses:");
        for addr in &bound {
            println!("  {}/p2p/{}", addr, p2p.local_peer_id());
        }
        println!();
    } else {
        info!(
            "P2PSync daemon started: device={} ({}), peer_id={}",
            client.device_name(),
            client.device_id(),
            p2p.local_peer_id()
        );
    }

    // Initial folder scan
    if let Ok(folders) = client.list_folders() {
        for f in folders.iter().filter(|f| f.enabled) {
            let _ = client.scan_folder(f.folder_id.as_str());
        }
    }

    // Connect to WAN coordinator server(s) immediately on startup (non-blocking 6s cap for offline LANs)
    let mut server_peer_ids: Vec<PeerId> = Vec::new();
    for srv in &active_servers {
        match tokio::time::timeout(
            Duration::from_secs(6),
            client.register_and_discover_wan(&p2p, srv, true),
        )
        .await
        {
            Ok(Ok((srv_pid, found))) => {
                server_peer_ids.push(srv_pid);
                if cfg.print_banner {
                    println!(
                        "Registered with WAN server {} (Relay active, {} matching peer(s) online)",
                        srv,
                        found.len()
                    );
                } else {
                    info!(
                        "Registered with WAN server {} ({} matching peer(s) online)",
                        srv,
                        found.len()
                    );
                }
            }
            Ok(Err(e)) => {
                if cfg.print_banner {
                    eprintln!(
                        "Note: WAN server {} not reachable right now ({}); LAN mDNS remains active.",
                        srv, e
                    );
                } else {
                    warn!("WAN server {} not reachable ({}); LAN mDNS active", srv, e);
                }
            }
            Err(_) => {
                if cfg.print_banner {
                    eprintln!(
                        "Note: WAN server {} connection timed out; continuing in LAN mDNS mode (will retry).",
                        srv
                    );
                } else {
                    warn!("WAN server {} timed out; LAN mDNS active", srv);
                }
            }
        }
    }

    // Dial any explicit bootstrap peers
    for peer_str in &cfg.peers {
        match resolve_server_endpoint(peer_str).await {
            Ok(addr) => match p2p.dial(addr.clone()).await {
                Ok(pid) => info!("Connected to peer {} ({})", pid, addr),
                Err(e) => warn!("Failed to dial {}: {}", addr, e),
            },
            Err(e) => warn!("Invalid peer address '{}': {}", peer_str, e),
        }
    }

    // Spawn Ctrl+C listener once so we do not re-register signal handlers on every tick.
    let ctrl_c_controller = controller.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            info!("Interrupt signal received, shutting down P2PSync daemon...");
            ctrl_c_controller.request_shutdown();
        }
    });

    if cfg.print_banner {
        println!("Press Ctrl+C to stop.");
    }

    controller.update_snapshot(|s| {
        s.phase = if controller.is_paused() {
            SyncPhase::Paused
        } else {
            SyncPhase::Idle
        };
    });

    let mut ticker = tokio::time::interval(Duration::from_secs(cfg.interval_secs.max(3)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !controller.is_shutdown_requested() {
        tokio::select! {
            _ = controller.shutdown_notify.notified() => {
                break;
            }
            _ = controller.sync_now_notify.notified() => {
                if controller.is_shutdown_requested() {
                    break;
                }
                run_sync_cycle(
                    &client,
                    &p2p,
                    &active_servers,
                    &mut server_peer_ids,
                    &controller,
                    cfg.print_banner,
                )
                .await;
            }
            _ = ticker.tick() => {
                if !controller.is_paused() && !controller.is_shutdown_requested() {
                    run_sync_cycle(
                        &client,
                        &p2p,
                        &active_servers,
                        &mut server_peer_ids,
                        &controller,
                        cfg.print_banner,
                    )
                    .await;
                }
            }
        }
    }

    p2p.shutdown().await;
    controller.update_snapshot(|s| {
        s.phase = SyncPhase::Stopped;
        s.connected_peers = 0;
    });
    if cfg.print_banner {
        println!("\nShutting down P2PSync daemon...");
    }
    Ok(())
}

async fn run_sync_cycle(
    client: &SyncClient,
    p2p: &P2pHandle,
    active_servers: &[String],
    server_peer_ids: &mut Vec<PeerId>,
    controller: &DaemonController,
    print_logs: bool,
) {
    controller.update_snapshot(|s| {
        s.phase = SyncPhase::Syncing;
    });

    let mut folder_count = 0usize;
    let mut cycle_error: Option<String> = None;

    match client.list_folders() {
        Ok(folders) => {
            folder_count = folders.len();
            for f in folders.iter().filter(|f| f.enabled) {
                if let Err(err) = client.scan_folder(f.folder_id.as_str()) {
                    warn!("Scan error for folder {}: {}", f.folder_name, err);
                    cycle_error = Some(err.to_string());
                }
            }
        }
        Err(err) => {
            warn!("Failed to list folders: {err}");
            cycle_error = Some(err.to_string());
        }
    }

    let mut pulled = 0usize;
    let mut pushed = 0usize;
    let mut conflicts_created = 0usize;
    let mut synced_peer_ids: Vec<PeerId> = Vec::new();

    // 1. LAN mDNS / direct peers sync first (instant on local Wi-Fi/Ethernet)
    for peer_info in p2p.list_peers() {
        if controller.is_shutdown_requested() {
            break;
        }
        let Ok(pid) = peer_info.peer_id.parse::<PeerId>() else {
            continue;
        };
        if server_peer_ids.contains(&pid) {
            continue;
        }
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
        if let Ok(rep) = client.sync_with_peer(p2p, pid, None).await {
            if !synced_peer_ids.contains(&pid) {
                synced_peer_ids.push(pid);
            }
            pulled += rep.files_pulled;
            pushed += rep.files_pushed;
            conflicts_created += rep.conflicts_created;
            if print_logs {
                log_daemon_sync_if_active(&rep);
            }
        }
    }

    // 2. WAN discovery & relayed/direct sync via configured p2psync-server(s)
    for srv in active_servers {
        if controller.is_shutdown_requested() {
            break;
        }
        if let Ok(Ok((srv_pid, _))) = tokio::time::timeout(
            Duration::from_secs(8),
            client.register_and_discover_wan(p2p, srv, true),
        )
        .await
        {
            if !server_peer_ids.contains(&srv_pid) {
                server_peer_ids.push(srv_pid);
            }
            if let Ok(reports) = client.sync_via_coordinator(p2p, srv, None).await {
                for rep in reports {
                    if let Ok(pid) = rep.peer_id.parse::<PeerId>() {
                        if !synced_peer_ids.contains(&pid) {
                            synced_peer_ids.push(pid);
                        }
                    }
                    pulled += rep.files_pulled;
                    pushed += rep.files_pushed;
                    conflicts_created += rep.conflicts_created;
                    debug!(
                        "Synced with {} via {}: pulled={}, pushed={}, conflicts={}",
                        rep.remote_device_name,
                        srv,
                        rep.files_pulled,
                        rep.files_pushed,
                        rep.conflicts_created
                    );
                    if print_logs {
                        log_daemon_sync_if_active(&rep);
                    }
                }
            }
        }
    }

    let connected_peers = p2p
        .list_peers()
        .into_iter()
        .filter(|p| {
            p.state == ConnState::Connected
                && p.peer_id
                    .parse::<PeerId>()
                    .is_ok_and(|pid| !server_peer_ids.contains(&pid))
        })
        .count()
        .max(synced_peer_ids.len());

    let open_conflicts = count_open_conflicts(client);
    let now_str = Local::now().format("%H:%M:%S").to_string();
    let summary = if let Some(err_msg) = &cycle_error {
        format!("{now_str} (error: {err_msg})")
    } else if pulled > 0 || pushed > 0 || conflicts_created > 0 {
        format!("{now_str} (↓{pulled} ↑{pushed} !{conflicts_created})")
    } else {
        format!("{now_str} (up to date)")
    };

    let paused = controller.is_paused();
    controller.update_snapshot(|s| {
        s.folder_count = folder_count;
        s.connected_peers = connected_peers;
        s.open_conflicts = open_conflicts;
        s.last_sync_summary = Some(summary);
        s.phase = if paused {
            SyncPhase::Paused
        } else if let Some(err_msg) = cycle_error {
            SyncPhase::Error(err_msg)
        } else {
            SyncPhase::Idle
        };
    });
}

fn count_open_conflicts(client: &SyncClient) -> usize {
    client
        .list_conflicts(None)
        .map(|list| {
            list.into_iter()
                .filter(|c| c.status == ConflictStatus::Open)
                .count()
        })
        .unwrap_or(0)
}

fn log_daemon_sync_if_active(rep: &SyncReport) {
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
