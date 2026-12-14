//! Android JNI bridge for P2PSync.
//!
//! Exposes `p2psync-core` identity, folder management, WAN coordinator config,
//! conflict resolution, one-shot sync, and a persistent background sync daemon
//! to Kotlin via `com.sinhsac.p2psync.native.P2pSyncNative`.

use anyhow::{anyhow, Context, Result};
use chrono::Local;
use jni::objects::{JClass, JString};
use jni::sys::{jboolean, jint, jstring};
use jni::JNIEnv;
use libp2p::{Multiaddr, PeerId};
use p2psync_core::config::{normalize_host_port, resolve_server_endpoint, ClientConfig};
use p2psync_core::coordinator::CoordResponse;
use p2psync_core::network::{ConnState, NetworkConfig, P2pHandle};
use p2psync_core::sync::SyncClient;
use p2psync_core::{ConflictStatus, FolderId};
use serde::Serialize;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::Notify;
use tracing::{info, warn};

#[derive(Serialize)]
struct JniEnvelope<T: Serialize> {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FolderDto {
    folder_id: String,
    folder_name: String,
    local_path: String,
    file_count: u64,
    enabled: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StatusDto {
    device_id: String,
    device_name: String,
    peer_id: String,
    servers: Vec<String>,
    auto_trust: bool,
    trusted_peers: usize,
    open_conflicts: usize,
    folders: Vec<FolderDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScanDto {
    files: u64,
    directories: u64,
    created: u64,
    updated: u64,
    unchanged: u64,
    deleted: u64,
    errors: u64,
    total_bytes: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SyncSummaryDto {
    peers_synced: usize,
    files_pulled: usize,
    files_pushed: usize,
    tombstones_applied: usize,
    conflicts_created: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConflictDto {
    conflict_id: String,
    folder_id: String,
    relative_path: String,
    status: String,
    created_at: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PeerDto {
    device_id: String,
    device_name: String,
    peer_id: String,
    trusted: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerTestDto {
    server_peer_id: String,
    version: String,
    uptime_secs: u64,
    online_peers: usize,
    active_groups: usize,
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct DaemonStateDto {
    running: bool,
    phase: String,
    connected_peers: usize,
    folder_count: usize,
    open_conflicts: usize,
    last_sync_summary: Option<String>,
    last_error: Option<String>,
}

struct DaemonRuntime {
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    sync_notify: Arc<Notify>,
    state: Arc<Mutex<DaemonStateDto>>,
    thread: Option<JoinHandle<()>>,
}

static DAEMON: OnceLock<Mutex<Option<DaemonRuntime>>> = OnceLock::new();

fn daemon_slot() -> &'static Mutex<Option<DaemonRuntime>> {
    DAEMON.get_or_init(|| Mutex::new(None))
}

fn ok_json<T: Serialize>(data: T) -> String {
    serde_json::to_string(&JniEnvelope {
        ok: true,
        data: Some(data),
        error: None,
    })
    .unwrap_or_else(|e| format!(r#"{{"ok":false,"error":"{e}"}}"#))
}

fn err_json(msg: impl Into<String>) -> String {
    serde_json::to_string(&JniEnvelope::<serde_json::Value> {
        ok: false,
        data: None,
        error: Some(msg.into()),
    })
    .unwrap_or_else(|_| r#"{"ok":false,"error":"serialization failure"}"#.to_string())
}

fn to_jstring(env: &mut JNIEnv, res: Result<String>) -> jstring {
    let payload = match res {
        Ok(s) => s,
        Err(err) => err_json(err.to_string()),
    };
    match env.new_string(&payload) {
        Ok(js) => js.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

fn read_jstring(env: &mut JNIEnv, s: JString, field: &str) -> Result<String> {
    env.get_string(&s)
        .map(Into::into)
        .with_context(|| format!("Failed to read JNI string '{field}'"))
}

fn build_rt() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("Failed to initialize Tokio runtime")
}

async fn start_p2p_with_mdns_fallback(
    client: &SyncClient,
    enable_mdns: bool,
) -> Result<P2pHandle> {
    let listen: Vec<Multiaddr> = vec![
        "/ip4/0.0.0.0/tcp/0".parse()?,
        "/ip4/0.0.0.0/udp/0/quic-v1".parse()?,
    ];
    let cfg = NetworkConfig {
        enable_mdns,
        ..Default::default()
    };
    match client.start_p2p(cfg, listen.clone()).await {
        Ok(handle) => Ok(handle),
        Err(err) if enable_mdns => {
            warn!("mDNS init failed on Android ({err}); falling back to WAN/direct mode");
            let fallback = NetworkConfig {
                enable_mdns: false,
                ..Default::default()
            };
            Ok(client.start_p2p(fallback, listen).await?)
        }
        Err(err) => Err(err.into()),
    }
}

pub fn status_json(data_dir: &Path, device_name: &str) -> Result<String> {
    let cfg = ClientConfig::load(data_dir).unwrap_or_default();
    let client = SyncClient::new(data_dir, device_name)?;
    let st = client.status()?;
    let peer_id = client.libp2p_peer_id()?.to_string();
    let open_conflicts = client
        .list_conflicts(None)?
        .into_iter()
        .filter(|c| c.status == ConflictStatus::Open)
        .count();

    let folders = st
        .folders
        .into_iter()
        .map(|f| FolderDto {
            folder_id: f.folder_id.0,
            folder_name: f.folder_name,
            local_path: f.local_path.to_string_lossy().into_owned(),
            file_count: f.file_count,
            enabled: f.enabled,
        })
        .collect();

    Ok(ok_json(StatusDto {
        device_id: st.device_id.0,
        device_name: st.device_name,
        peer_id,
        servers: cfg.effective_servers(&[]),
        auto_trust: cfg.auto_trust,
        trusted_peers: st.connected_peers,
        open_conflicts,
        folders,
    }))
}

pub fn set_server_json(data_dir: &Path, server: &str) -> Result<String> {
    let normalized = normalize_host_port(server);
    let rt = build_rt()?;
    let resolved = rt.block_on(resolve_server_endpoint(&normalized))?;
    let mut cfg = ClientConfig::load(data_dir).unwrap_or_default();
    cfg.coordinator_servers = vec![normalized.clone()];
    cfg.save(data_dir)?;
    Ok(ok_json(serde_json::json!({
        "server": normalized,
        "multiaddr": resolved.to_string(),
    })))
}

pub fn clear_server_json(data_dir: &Path) -> Result<String> {
    let mut cfg = ClientConfig::load(data_dir).unwrap_or_default();
    cfg.coordinator_servers.clear();
    cfg.save(data_dir)?;
    Ok(ok_json(serde_json::json!({
        "servers": cfg.effective_servers(&[]),
    })))
}

pub fn test_server_json(data_dir: &Path, device_name: &str, server: &str) -> Result<String> {
    let cfg = ClientConfig::load(data_dir).unwrap_or_default();
    let target = if server.trim().is_empty() {
        cfg.effective_servers(&[])
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("No WAN server configured"))?
    } else {
        normalize_host_port(server)
    };
    let client = SyncClient::new(data_dir, device_name)?;
    let rt = build_rt()?;
    rt.block_on(async move {
        let p2p = client
            .start_p2p(
                NetworkConfig {
                    enable_mdns: false,
                    ..Default::default()
                },
                vec![],
            )
            .await?;
        let res = client.probe_coordinator_server(&p2p, &target).await;
        p2p.shutdown().await;
        match res? {
            CoordResponse::ServerStatus {
                server_peer_id,
                version,
                online_peers,
                active_groups,
                uptime_secs,
            } => Ok(ok_json(ServerTestDto {
                server_peer_id,
                version,
                uptime_secs,
                online_peers,
                active_groups,
            })),
            other => Err(anyhow!("Unexpected server response: {other:?}")),
        }
    })
}

pub fn add_folder_json(
    data_dir: &Path,
    device_name: &str,
    name: &str,
    path: &Path,
) -> Result<String> {
    std::fs::create_dir_all(path)?;
    let abs = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let client = SyncClient::new(data_dir, device_name)?;
    let id = client.add_folder(name, &abs)?;
    Ok(ok_json(serde_json::json!({
        "folderId": id.0,
        "folderName": name,
        "localPath": abs.to_string_lossy(),
    })))
}

pub fn join_folder_json(
    data_dir: &Path,
    device_name: &str,
    folder_id: &str,
    name: &str,
    path: &Path,
) -> Result<String> {
    std::fs::create_dir_all(path)?;
    let abs = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let client = SyncClient::new(data_dir, device_name)?;
    let id = client.join_folder(FolderId(folder_id.trim().to_string()), name, &abs)?;
    Ok(ok_json(serde_json::json!({
        "folderId": id.0,
        "folderName": name,
        "localPath": abs.to_string_lossy(),
    })))
}

pub fn remove_folder_json(data_dir: &Path, device_name: &str, folder_id: &str) -> Result<String> {
    let client = SyncClient::new(data_dir, device_name)?;
    client.remove_folder(folder_id)?;
    Ok(ok_json(serde_json::json!({ "removed": folder_id })))
}

pub fn scan_folder_json(data_dir: &Path, device_name: &str, folder_id: &str) -> Result<String> {
    let client = SyncClient::new(data_dir, device_name)?;
    let r = client.scan_folder(folder_id)?;
    Ok(ok_json(ScanDto {
        files: r.files,
        directories: r.directories,
        created: r.created,
        updated: r.updated,
        unchanged: r.unchanged,
        deleted: r.deleted,
        errors: r.errors,
        total_bytes: r.total_bytes,
    }))
}

pub fn sync_now_json(data_dir: &Path, device_name: &str, auto_trust: bool) -> Result<String> {
    let cfg = ClientConfig::load(data_dir).unwrap_or_default();
    let trust = auto_trust || cfg.auto_trust;
    let client = SyncClient::new(data_dir, device_name)?.with_auto_trust(trust);
    let servers = cfg.effective_servers(&[]);

    for f in client.list_folders()?.into_iter().filter(|f| f.enabled) {
        let _ = client.scan_folder(f.folder_id.as_str());
    }

    let rt = build_rt()?;
    rt.block_on(async move {
        let p2p = start_p2p_with_mdns_fallback(&client, false).await?;
        let _ = p2p.wait_for_listen_addrs(Duration::from_secs(2)).await;
        let mut summary = SyncSummaryDto {
            peers_synced: 0,
            files_pulled: 0,
            files_pushed: 0,
            tombstones_applied: 0,
            conflicts_created: 0,
        };

        for srv in &servers {
            if let Ok(reports) = client.sync_via_coordinator(&p2p, srv, None).await {
                for rep in reports {
                    summary.peers_synced += 1;
                    summary.files_pulled += rep.files_pulled;
                    summary.files_pushed += rep.files_pushed;
                    summary.tombstones_applied += rep.tombstones_applied;
                    summary.conflicts_created += rep.conflicts_created;
                }
            }
        }

        p2p.shutdown().await;
        Ok(ok_json(summary))
    })
}

pub fn list_conflicts_json(data_dir: &Path, device_name: &str) -> Result<String> {
    let client = SyncClient::new(data_dir, device_name)?;
    let items: Vec<ConflictDto> = client
        .list_conflicts(None)?
        .into_iter()
        .map(|c| ConflictDto {
            conflict_id: c.conflict_id,
            folder_id: c.folder_id.0,
            relative_path: c.relative_path,
            status: match c.status {
                ConflictStatus::Open => "open".to_string(),
                ConflictStatus::Resolved => "resolved".to_string(),
            },
            created_at: c.created_at,
        })
        .collect();
    Ok(ok_json(items))
}

pub fn resolve_conflict_json(
    data_dir: &Path,
    device_name: &str,
    conflict_id: &str,
) -> Result<String> {
    let client = SyncClient::new(data_dir, device_name)?;
    let resolved = client.resolve_conflict(conflict_id)?;
    Ok(ok_json(serde_json::json!({ "resolved": resolved })))
}

pub fn list_peers_json(data_dir: &Path, device_name: &str) -> Result<String> {
    let client = SyncClient::new(data_dir, device_name)?;
    let peers: Vec<PeerDto> = client
        .list_peers()?
        .into_iter()
        .map(|p| PeerDto {
            device_id: p.device_id.0,
            device_name: p.device_name,
            peer_id: p.peer_id.unwrap_or_default(),
            trusted: p.trusted,
        })
        .collect();
    Ok(ok_json(peers))
}

pub fn set_peer_trusted_json(
    data_dir: &Path,
    device_name: &str,
    target_device_id: &str,
    trusted: bool,
) -> Result<String> {
    let client = SyncClient::new(data_dir, device_name)?;
    let updated = client.trust_peer(target_device_id, trusted)?;
    Ok(ok_json(serde_json::json!({ "updated": updated })))
}

fn start_daemon_impl(
    data_dir: &Path,
    device_name: &str,
    interval_secs: u64,
    auto_trust: bool,
    enable_mdns: bool,
) -> Result<String> {
    let mut slot = daemon_slot()
        .lock()
        .map_err(|_| anyhow!("Daemon lock poisoned"))?;

    if let Some(existing) = slot.as_ref() {
        if !existing.shutdown.load(Ordering::SeqCst) {
            let st = existing.state.lock().map(|s| s.clone()).ok();
            return Ok(ok_json(st));
        }
    }

    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_notify = Arc::new(Notify::new());
    let sync_notify = Arc::new(Notify::new());
    let state = Arc::new(Mutex::new(DaemonStateDto {
        running: true,
        phase: "Starting".to_string(),
        connected_peers: 0,
        folder_count: 0,
        open_conflicts: 0,
        last_sync_summary: None,
        last_error: None,
    }));

    let data_dir_owned = data_dir.to_path_buf();
    let device_name_owned = device_name.to_string();
    let shutdown_bg = shutdown.clone();
    let shutdown_notify_bg = shutdown_notify.clone();
    let sync_notify_bg = sync_notify.clone();
    let state_bg = state.clone();

    let handle = std::thread::Builder::new()
        .name("p2psync-android-daemon".to_string())
        .spawn(move || {
            let res = run_android_daemon(
                &data_dir_owned,
                &device_name_owned,
                interval_secs,
                auto_trust,
                enable_mdns,
                &shutdown_bg,
                &shutdown_notify_bg,
                &sync_notify_bg,
                &state_bg,
            );
            if let Ok(mut guard) = state_bg.lock() {
                guard.running = false;
                if let Err(err) = res {
                    guard.phase = "Error".to_string();
                    guard.last_error = Some(err.to_string());
                } else {
                    guard.phase = "Stopped".to_string();
                }
            }
        })
        .context("Failed to spawn Android daemon thread")?;

    let snapshot = state.lock().map(|s| s.clone()).ok();
    *slot = Some(DaemonRuntime {
        shutdown,
        shutdown_notify,
        sync_notify,
        state,
        thread: Some(handle),
    });

    Ok(ok_json(snapshot))
}

#[allow(clippy::too_many_arguments)]
fn run_android_daemon(
    data_dir: &Path,
    device_name: &str,
    interval_secs: u64,
    auto_trust: bool,
    enable_mdns: bool,
    shutdown: &AtomicBool,
    shutdown_notify: &Notify,
    sync_notify: &Notify,
    state: &Mutex<DaemonStateDto>,
) -> Result<()> {
    let client_cfg = ClientConfig::load(data_dir).unwrap_or_default();
    let trust = auto_trust || client_cfg.auto_trust;
    let client = SyncClient::new(data_dir, device_name)?.with_auto_trust(trust);
    let servers = client_cfg.effective_servers(&[]);

    let rt = build_rt()?;
    rt.block_on(async move {
        let p2p = start_p2p_with_mdns_fallback(&client, enable_mdns).await?;
        let _ = p2p.wait_for_listen_addrs(Duration::from_secs(2)).await;
        info!("Android P2PSync daemon started ({})", p2p.local_peer_id());

        let mut server_peer_ids: Vec<PeerId> = Vec::new();
        for srv in &servers {
            if let Ok(Ok((srv_pid, _))) = tokio::time::timeout(
                Duration::from_secs(6),
                client.register_and_discover_wan(&p2p, srv, true),
            )
            .await
            {
                server_peer_ids.push(srv_pid);
            }
        }

        if let Ok(mut guard) = state.lock() {
            guard.phase = "Idle".to_string();
        }

        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(5)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        while !shutdown.load(Ordering::SeqCst) {
            tokio::select! {
                _ = shutdown_notify.notified() => break,
                _ = sync_notify.notified() => {
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    daemon_sync_cycle(
                        &client,
                        &p2p,
                        &servers,
                        &mut server_peer_ids,
                        state,
                    )
                    .await;
                }
                _ = ticker.tick() => {
                    if !shutdown.load(Ordering::SeqCst) {
                        daemon_sync_cycle(
                            &client,
                            &p2p,
                            &servers,
                            &mut server_peer_ids,
                            state,
                        )
                        .await;
                    }
                }
            }
        }

        p2p.shutdown().await;
        Ok(())
    })
}

async fn daemon_sync_cycle(
    client: &SyncClient,
    p2p: &P2pHandle,
    servers: &[String],
    server_peer_ids: &mut Vec<PeerId>,
    state: &Mutex<DaemonStateDto>,
) {
    if let Ok(mut guard) = state.lock() {
        guard.phase = "Syncing".to_string();
    }

    let mut folder_count = 0usize;
    let mut last_err: Option<String> = None;

    if let Ok(folders) = client.list_folders() {
        folder_count = folders.len();
        for f in folders.iter().filter(|f| f.enabled) {
            if let Err(err) = client.scan_folder(f.folder_id.as_str()) {
                last_err = Some(err.to_string());
            }
        }
    }

    let mut pulled = 0usize;
    let mut pushed = 0usize;
    let mut conflicts_created = 0usize;
    let mut synced_peers = 0usize;

    for peer_info in p2p.list_peers() {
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
            synced_peers += 1;
            pulled += rep.files_pulled;
            pushed += rep.files_pushed;
            conflicts_created += rep.conflicts_created;
        }
    }

    for srv in servers {
        if let Ok(Ok((srv_pid, _))) = tokio::time::timeout(
            Duration::from_secs(8),
            client.register_and_discover_wan(p2p, srv, true),
        )
        .await
        {
            if !server_peer_ids.contains(&srv_pid) {
                server_peer_ids.push(srv_pid);
            }
            match client.sync_via_coordinator(p2p, srv, None).await {
                Ok(reports) => {
                    for rep in reports {
                        synced_peers += 1;
                        pulled += rep.files_pulled;
                        pushed += rep.files_pushed;
                        conflicts_created += rep.conflicts_created;
                    }
                }
                Err(err) => last_err = Some(err.to_string()),
            }
        }
    }

    let open_conflicts = client
        .list_conflicts(None)
        .map(|list| {
            list.into_iter()
                .filter(|c| c.status == ConflictStatus::Open)
                .count()
        })
        .unwrap_or(0);

    let now_str = Local::now().format("%H:%M:%S").to_string();
    let summary = if pulled > 0 || pushed > 0 || conflicts_created > 0 {
        format!("{now_str} (↓{pulled} ↑{pushed} !{conflicts_created})")
    } else if last_err.is_some() {
        format!("{now_str} (offline / retry)")
    } else {
        format!("{now_str} (up to date)")
    };

    if let Ok(mut guard) = state.lock() {
        guard.phase = "Idle".to_string();
        guard.connected_peers = synced_peers;
        guard.folder_count = folder_count;
        guard.open_conflicts = open_conflicts;
        guard.last_sync_summary = Some(summary);
        guard.last_error = last_err;
    }
}

fn daemon_state_impl() -> DaemonStateDto {
    if let Ok(slot) = daemon_slot().lock() {
        if let Some(rt) = slot.as_ref() {
            if let Ok(st) = rt.state.lock() {
                return st.clone();
            }
        }
    }
    DaemonStateDto {
        running: false,
        phase: "Stopped".to_string(),
        connected_peers: 0,
        folder_count: 0,
        open_conflicts: 0,
        last_sync_summary: None,
        last_error: None,
    }
}

fn stop_daemon_impl() -> Result<String> {
    let mut rt_opt = {
        let mut slot = daemon_slot()
            .lock()
            .map_err(|_| anyhow!("Daemon lock poisoned"))?;
        slot.take()
    };
    if let Some(ref mut rt) = rt_opt {
        rt.shutdown.store(true, Ordering::SeqCst);
        rt.shutdown_notify.notify_waiters();
        if let Some(handle) = rt.thread.take() {
            let _ = handle.join();
        }
    }
    Ok(ok_json(daemon_state_impl()))
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeStatus(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let name = read_jstring(&mut env, device_name, "deviceName")?;
        status_json(Path::new(&dir), &name)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeSetServer(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    server: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let srv = read_jstring(&mut env, server, "server")?;
        set_server_json(Path::new(&dir), &srv)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeClearServer(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        clear_server_json(Path::new(&dir))
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeTestServer(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    server: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let name = read_jstring(&mut env, device_name, "deviceName")?;
        let srv = read_jstring(&mut env, server, "server")?;
        test_server_json(Path::new(&dir), &name, &srv)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeAddFolder(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    name: JString,
    path: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let folder_name = read_jstring(&mut env, name, "name")?;
        let local_path = read_jstring(&mut env, path, "path")?;
        add_folder_json(Path::new(&dir), &dev, &folder_name, Path::new(&local_path))
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeJoinFolder(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    folder_id: JString,
    name: JString,
    path: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let fid = read_jstring(&mut env, folder_id, "folderId")?;
        let folder_name = read_jstring(&mut env, name, "name")?;
        let local_path = read_jstring(&mut env, path, "path")?;
        join_folder_json(
            Path::new(&dir),
            &dev,
            &fid,
            &folder_name,
            Path::new(&local_path),
        )
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeRemoveFolder(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    folder_id: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let fid = read_jstring(&mut env, folder_id, "folderId")?;
        remove_folder_json(Path::new(&dir), &dev, &fid)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeScanFolder(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    folder_id: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let fid = read_jstring(&mut env, folder_id, "folderId")?;
        scan_folder_json(Path::new(&dir), &dev, &fid)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeSyncNow(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    auto_trust: jboolean,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        sync_now_json(Path::new(&dir), &dev, auto_trust != 0)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeListConflicts(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        list_conflicts_json(Path::new(&dir), &dev)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeResolveConflict(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    conflict_id: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let cid = read_jstring(&mut env, conflict_id, "conflictId")?;
        resolve_conflict_json(Path::new(&dir), &dev, &cid)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeListPeers(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        list_peers_json(Path::new(&dir), &dev)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeSetPeerTrusted(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    target_device_id: JString,
    trusted: jboolean,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let target = read_jstring(&mut env, target_device_id, "targetDeviceId")?;
        set_peer_trusted_json(Path::new(&dir), &dev, &target, trusted != 0)
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeStartDaemon(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    device_name: JString,
    interval_secs: jint,
    auto_trust: jboolean,
    enable_mdns: jboolean,
) -> jstring {
    let res = (|| {
        let dir = read_jstring(&mut env, data_dir, "dataDir")?;
        let dev = read_jstring(&mut env, device_name, "deviceName")?;
        let secs = u64::try_from(interval_secs.max(5)).unwrap_or(15);
        start_daemon_impl(
            Path::new(&dir),
            &dev,
            secs,
            auto_trust != 0,
            enable_mdns != 0,
        )
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeTriggerDaemonSync(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    let res = (|| {
        let slot = daemon_slot()
            .lock()
            .map_err(|_| anyhow!("Daemon lock poisoned"))?;
        let Some(rt) = slot.as_ref() else {
            return Err(anyhow!("Daemon is not running"));
        };
        rt.sync_notify.notify_one();
        Ok(ok_json(serde_json::json!({ "triggered": true })))
    })();
    to_jstring(&mut env, res)
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeDaemonState(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    let payload = ok_json(daemon_state_impl());
    to_jstring(&mut env, Ok(payload))
}

#[no_mangle]
pub extern "system" fn Java_com_sinhsac_p2psync_native_P2pSyncNative_nativeStopDaemon(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    let res = stop_daemon_impl();
    to_jstring(&mut env, res)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn android_bridge_status_folder_and_server_roundtrip() {
        let tmp = tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        let sync_dir = tmp.path().join("docs");

        let add_res = add_folder_json(&data_dir, "android-phone", "docs", &sync_dir).unwrap();
        let add_val: serde_json::Value = serde_json::from_str(&add_res).unwrap();
        assert_eq!(add_val["ok"], true);
        let fid = add_val["data"]["folderId"].as_str().unwrap();

        std::fs::write(sync_dir.join("hello.txt"), b"hello android").unwrap();
        let scan_res = scan_folder_json(&data_dir, "android-phone", fid).unwrap();
        let scan_val: serde_json::Value = serde_json::from_str(&scan_res).unwrap();
        assert_eq!(scan_val["data"]["files"], 1);

        let st_res = status_json(&data_dir, "android-phone").unwrap();
        let st_val: serde_json::Value = serde_json::from_str(&st_res).unwrap();
        assert_eq!(st_val["data"]["deviceName"], "android-phone");
        assert_eq!(st_val["data"]["folders"][0]["fileCount"], 1);

        let srv_res = set_server_json(&data_dir, "127.0.0.1:4001").unwrap();
        let srv_val: serde_json::Value = serde_json::from_str(&srv_res).unwrap();
        assert_eq!(srv_val["data"]["server"], "127.0.0.1:4001");

        let clr_res = clear_server_json(&data_dir).unwrap();
        let clr_val: serde_json::Value = serde_json::from_str(&clr_res).unwrap();
        assert_eq!(clr_val["ok"], true);
    }
}
