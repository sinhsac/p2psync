//! Cross-platform system tray integration for P2PSync.
//!
//! - Linux / BSD: Pure-Rust StatusNotifierItem (`ksni` + `zbus`) — no GTK/C deps required.
//! - Windows: Native Win32 notification area icon driven by a `tao` message loop.
//! - macOS: Native `NSStatusBar` menu bar item (`ActivationPolicy::Accessory`) driven by `tao`.

use crate::autostart::{self, AutostartOptions};
use crate::daemon::{self, DaemonConfig, DaemonController, DaemonSnapshot, SyncPhase};
use anyhow::{Context, Result};
use std::path::Path;
use std::process::Command;
use tracing::{info, warn};
use tray_icon::menu::{CheckMenuItem, Menu, MenuEvent, MenuId, MenuItem, PredefinedMenuItem};
use tray_icon::{Icon, TrayIcon, TrayIconBuilder};

const ID_STATUS: &str = "p2psync.status";
const ID_DETAIL: &str = "p2psync.detail";
const ID_SYNC_NOW: &str = "p2psync.sync_now";
const ID_PAUSE: &str = "p2psync.pause";
const ID_AUTOSTART: &str = "p2psync.autostart";
const ID_OPEN_DATA: &str = "p2psync.open_data";
const ID_QUIT: &str = "p2psync.quit";

#[derive(Debug)]
enum TrayUserEvent {
    Menu(MenuEvent),
    StateChanged,
    DaemonExited,
}

struct TrayWidgets {
    tray_icon: TrayIcon,
    status_item: MenuItem,
    detail_item: MenuItem,
    pause_item: MenuItem,
    autostart_item: CheckMenuItem,
    last_phase: SyncPhase,
}

impl TrayWidgets {
    fn create(controller: &DaemonController, autostart_opts: &AutostartOptions) -> Result<Self> {
        let snap = controller.snapshot();
        let autostart_enabled = autostart::status(autostart_opts.systemd).is_ok_and(|s| s.enabled);

        let status_item = MenuItem::with_id(
            MenuId::new(ID_STATUS),
            format_status_label(&snap),
            false,
            None,
        );
        let detail_item = MenuItem::with_id(
            MenuId::new(ID_DETAIL),
            format_detail_label(&snap),
            false,
            None,
        );
        let sync_now_item = MenuItem::with_id(MenuId::new(ID_SYNC_NOW), "Sync Now", true, None);
        let pause_item =
            MenuItem::with_id(MenuId::new(ID_PAUSE), pause_label(snap.paused), true, None);
        let autostart_item = CheckMenuItem::with_id(
            MenuId::new(ID_AUTOSTART),
            "Start on Login",
            true,
            autostart_enabled,
            None,
        );
        let open_data_item =
            MenuItem::with_id(MenuId::new(ID_OPEN_DATA), "Open Data Folder", true, None);
        let quit_item = MenuItem::with_id(MenuId::new(ID_QUIT), "Quit P2PSync", true, None);

        let sep1 = PredefinedMenuItem::separator();
        let sep2 = PredefinedMenuItem::separator();
        let sep3 = PredefinedMenuItem::separator();

        let menu = Menu::with_items(&[
            &status_item,
            &detail_item,
            &sep1,
            &sync_now_item,
            &pause_item,
            &sep2,
            &autostart_item,
            &open_data_item,
            &sep3,
            &quit_item,
        ])
        .context("Failed to construct tray menu")?;

        let icon = generate_icon(&snap.phase)?;
        let tray_icon = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip(format_tooltip(&snap))
            .with_icon(icon)
            .build()
            .context("Failed to create system tray icon")?;

        Ok(Self {
            tray_icon,
            status_item,
            detail_item,
            pause_item,
            autostart_item,
            last_phase: snap.phase,
        })
    }

    fn refresh(&mut self, controller: &DaemonController) {
        let snap = controller.snapshot();
        self.status_item.set_text(format_status_label(&snap));
        self.detail_item.set_text(format_detail_label(&snap));
        self.pause_item.set_text(pause_label(snap.paused));
        let _ = self.tray_icon.set_tooltip(Some(format_tooltip(&snap)));

        if snap.phase != self.last_phase {
            if let Ok(icon) = generate_icon(&snap.phase) {
                let _ = self.tray_icon.set_icon(Some(icon));
            }
            self.last_phase = snap.phase;
        }
    }

    /// Returns `true` if the user requested to quit.
    fn handle_menu_event(
        &mut self,
        event: &MenuEvent,
        controller: &DaemonController,
        autostart_opts: &AutostartOptions,
    ) -> bool {
        let id = event.id().as_ref();
        match id {
            ID_SYNC_NOW => {
                info!("Tray action: Sync Now");
                controller.request_sync_now();
            }
            ID_PAUSE => {
                let paused = controller.toggle_paused();
                info!(
                    "Tray action: {}",
                    if paused {
                        "Paused sync"
                    } else {
                        "Resumed sync"
                    }
                );
                self.refresh(controller);
            }
            ID_AUTOSTART => {
                let desired = self.autostart_item.is_checked();
                match autostart::set_enabled(desired, autostart_opts) {
                    Ok(actual) => {
                        self.autostart_item.set_checked(actual);
                        info!(
                            "Tray action: OS auto-start {}",
                            if actual { "enabled" } else { "disabled" }
                        );
                    }
                    Err(err) => {
                        warn!("Failed to update OS auto-start setting: {err}");
                        self.autostart_item.set_checked(!desired);
                    }
                }
            }
            ID_OPEN_DATA => {
                if let Err(err) = open_data_dir(&autostart_opts.data_dir) {
                    warn!("Failed to open data folder: {err}");
                }
            }
            ID_QUIT => {
                info!("Tray action: Quit");
                controller.request_shutdown();
                return true;
            }
            _ => {}
        }
        false
    }
}

fn pause_label(paused: bool) -> &'static str {
    if paused {
        "Resume Sync"
    } else {
        "Pause Sync"
    }
}

fn format_status_label(snap: &DaemonSnapshot) -> String {
    format!(
        "P2PSync · {} ({} peers, {} folders)",
        snap.phase.label(),
        snap.connected_peers,
        snap.folder_count
    )
}

fn format_detail_label(snap: &DaemonSnapshot) -> String {
    let last = snap.last_sync_summary.as_deref().unwrap_or("waiting");
    if snap.open_conflicts > 0 {
        format!(
            "{} · {} conflict(s) · {}",
            snap.device_name, snap.open_conflicts, last
        )
    } else {
        format!("{} · Last: {}", snap.device_name, last)
    }
}

fn format_tooltip(snap: &DaemonSnapshot) -> String {
    let last = snap.last_sync_summary.as_deref().unwrap_or("starting");
    format!(
        "P2PSync ({})\nStatus: {}\nPeers: {} | Folders: {} | Conflicts: {}\nLast sync: {}",
        snap.device_name,
        snap.phase.label(),
        snap.connected_peers,
        snap.folder_count,
        snap.open_conflicts,
        last
    )
}

fn open_data_dir(path: &Path) -> Result<()> {
    let abs = autostart::resolve_abs_data_dir(path)?;
    std::fs::create_dir_all(&abs)?;

    #[cfg(target_os = "windows")]
    let mut cmd = {
        let mut c = Command::new("explorer");
        c.arg(&abs);
        c
    };
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = Command::new("open");
        c.arg(&abs);
        c
    };
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    let mut cmd = {
        let mut c = Command::new("xdg-open");
        c.arg(&abs);
        c
    };

    cmd.spawn()
        .with_context(|| format!("Failed to launch file manager for {}", abs.display()))?;
    Ok(())
}

/// Generate a crisp 32x32 RGBA tray icon colored by the current sync phase.
fn generate_icon(phase: &SyncPhase) -> Result<Icon> {
    const SIZE: u32 = 32;
    let mut rgba = vec![0u8; (SIZE * SIZE * 4) as usize];

    let accent: [u8; 3] = match phase {
        SyncPhase::Idle => [14, 165, 233],    // sky-500
        SyncPhase::Syncing => [16, 185, 129], // emerald-500
        SyncPhase::Paused => [245, 158, 11],  // amber-500
        SyncPhase::Error(_) => [239, 68, 68], // red-500
        SyncPhase::Starting | SyncPhase::Stopped => [148, 163, 184], // slate-400
    };
    let bg: [u8; 3] = [15, 23, 42]; // slate-900

    let center = (SIZE as f32 - 1.0) / 2.0;
    let outer_r = 14.2f32;
    let ring_inner = 11.4f32;
    let arc_outer = 9.0f32;
    let arc_inner = 5.4f32;

    for y in 0..SIZE {
        for x in 0..SIZE {
            let dx = x as f32 - center;
            let dy = y as f32 - center;
            let dist = dx.hypot(dy);

            let idx = ((y * SIZE + x) * 4) as usize;
            if dist > outer_r + 0.8 {
                continue;
            }

            let alpha_edge = ((outer_r + 0.8 - dist).clamp(0.0, 1.0) * 255.0) as u8;
            let angle = dy.atan2(dx);

            // Outer accent ring
            let on_outer_ring = dist >= ring_inner && dist <= outer_r;
            // Two opposing sync arcs inside the badge
            let on_sync_arc = dist >= arc_inner
                && dist <= arc_outer
                && ((angle > -2.5 && angle < -0.35) || (angle > 0.65 && angle < 2.8));
            // Center P2P core dot
            let on_core = dist <= 2.7;

            let rgb = if on_outer_ring || on_sync_arc || on_core {
                accent
            } else {
                bg
            };

            rgba[idx] = rgb[0];
            rgba[idx + 1] = rgb[1];
            rgba[idx + 2] = rgb[2];
            rgba[idx + 3] = alpha_edge;
        }
    }

    Icon::from_rgba(rgba, SIZE, SIZE).context("Failed to build RGBA tray icon")
}

/// Start the background sync daemon together with the OS system tray icon.
pub fn run_tray_app(cfg: DaemonConfig, autostart_opts: AutostartOptions) -> Result<()> {
    run_platform_tray(cfg, autostart_opts)
}

fn spawn_daemon_thread<F>(
    cfg: DaemonConfig,
    controller: DaemonController,
    on_exit: F,
) -> Result<std::thread::JoinHandle<Result<()>>>
where
    F: FnOnce() + Send + 'static,
{
    std::thread::Builder::new()
        .name("p2psync-daemon".to_string())
        .spawn(move || -> Result<()> {
            let rt = tokio::runtime::Runtime::new().context("Failed to build Tokio runtime")?;
            let res = rt.block_on(daemon::run_daemon_loop(cfg, controller));
            on_exit();
            res
        })
        .context("Failed to spawn daemon thread")
}

#[cfg(any(target_os = "windows", target_os = "macos"))]
fn run_platform_tray(cfg: DaemonConfig, autostart_opts: AutostartOptions) -> Result<()> {
    use tao::event::{Event, StartCause};
    use tao::event_loop::{ControlFlow, EventLoopBuilder};
    use tao::platform::run_return::EventLoopExtRunReturn;

    let controller = DaemonController::new(&cfg.device_name);

    #[allow(unused_mut)]
    let mut event_loop = EventLoopBuilder::<TrayUserEvent>::with_user_event().build();

    #[cfg(target_os = "macos")]
    {
        use tao::platform::macos::{ActivationPolicy, EventLoopExtMacOS};
        event_loop.set_activation_policy(ActivationPolicy::Accessory);
    }

    let proxy = event_loop.create_proxy();
    let state_proxy = proxy.clone();
    controller.set_on_state_change(move || {
        let _ = state_proxy.send_event(TrayUserEvent::StateChanged);
    });

    let menu_proxy = proxy.clone();
    MenuEvent::set_event_handler(Some(std::sync::Arc::new(move |ev| {
        let _ = menu_proxy.send_event(TrayUserEvent::Menu(ev));
    })));

    let daemon_handle = spawn_daemon_thread(cfg, controller.clone(), move || {
        let _ = proxy.send_event(TrayUserEvent::DaemonExited);
    })?;

    let mut widgets: Option<TrayWidgets> = None;
    let mut init_error: Option<anyhow::Error> = None;

    event_loop.run_return(|event, _, control_flow| {
        *control_flow = ControlFlow::Wait;

        match event {
            Event::NewEvents(StartCause::Init) => {
                match TrayWidgets::create(&controller, &autostart_opts) {
                    Ok(w) => widgets = Some(w),
                    Err(err) => {
                        tracing::error!("Failed to initialize system tray: {err}");
                        init_error = Some(err);
                        controller.request_shutdown();
                        *control_flow = ControlFlow::Exit;
                    }
                }
            }
            Event::UserEvent(TrayUserEvent::StateChanged) => {
                if let Some(w) = widgets.as_mut() {
                    w.refresh(&controller);
                }
                if controller.is_shutdown_requested() {
                    *control_flow = ControlFlow::Exit;
                }
            }
            Event::UserEvent(TrayUserEvent::Menu(menu_ev)) => {
                if widgets
                    .as_mut()
                    .is_some_and(|w| w.handle_menu_event(&menu_ev, &controller, &autostart_opts))
                {
                    *control_flow = ControlFlow::Exit;
                }
            }
            Event::UserEvent(TrayUserEvent::DaemonExited) => {
                *control_flow = ControlFlow::Exit;
            }
            _ => {}
        }
    });

    drop(widgets);
    let _ = MenuEvent::set_event_handler(None);
    controller.request_shutdown();

    let daemon_res = daemon_handle
        .join()
        .map_err(|_| anyhow::anyhow!("Daemon thread panicked"))?;

    if let Some(err) = init_error {
        return Err(err);
    }
    daemon_res
}

#[cfg(not(any(target_os = "windows", target_os = "macos")))]
fn run_platform_tray(cfg: DaemonConfig, autostart_opts: AutostartOptions) -> Result<()> {
    let controller = DaemonController::new(&cfg.device_name);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<TrayUserEvent>();

    let state_tx = tx.clone();
    controller.set_on_state_change(move || {
        let _ = state_tx.send(TrayUserEvent::StateChanged);
    });

    let menu_tx = tx.clone();
    MenuEvent::set_event_handler(Some(std::sync::Arc::new(move |ev| {
        let _ = menu_tx.send(TrayUserEvent::Menu(ev));
    })));

    let daemon_handle = spawn_daemon_thread(cfg, controller.clone(), move || {
        let _ = tx.send(TrayUserEvent::DaemonExited);
    })?;

    match TrayWidgets::create(&controller, &autostart_opts) {
        Ok(mut widgets) => {
            info!("System tray icon active (StatusNotifierItem)");
            while let Some(ev) = rx.blocking_recv() {
                match ev {
                    TrayUserEvent::StateChanged => {
                        widgets.refresh(&controller);
                        if controller.is_shutdown_requested() {
                            break;
                        }
                    }
                    TrayUserEvent::Menu(menu_ev) => {
                        if widgets.handle_menu_event(&menu_ev, &controller, &autostart_opts) {
                            break;
                        }
                    }
                    TrayUserEvent::DaemonExited => {
                        break;
                    }
                }
            }
            drop(widgets);
        }
        Err(err) => {
            warn!("System tray unavailable ({err}); continuing in headless background daemon mode");
            while let Some(ev) = rx.blocking_recv() {
                if matches!(ev, TrayUserEvent::DaemonExited) {
                    break;
                }
            }
        }
    }

    let _ = MenuEvent::set_event_handler(None);
    controller.request_shutdown();

    daemon_handle
        .join()
        .map_err(|_| anyhow::anyhow!("Daemon thread panicked"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_icon_produces_valid_rgba_for_all_phases() {
        let phases = [
            SyncPhase::Starting,
            SyncPhase::Idle,
            SyncPhase::Syncing,
            SyncPhase::Paused,
            SyncPhase::Error("boom".into()),
            SyncPhase::Stopped,
        ];
        for phase in phases {
            let icon = generate_icon(&phase);
            assert!(icon.is_ok(), "icon failed for {:?}", phase);
        }
    }

    #[test]
    fn format_labels_include_key_metrics() {
        let snap = DaemonSnapshot {
            phase: SyncPhase::Idle,
            device_name: "workstation".into(),
            device_id: "dev-1".into(),
            peer_id: "peer-1".into(),
            folder_count: 3,
            connected_peers: 2,
            open_conflicts: 1,
            last_sync_summary: Some("12:00:00 (up to date)".into()),
            paused: false,
        };
        assert_eq!(
            format_status_label(&snap),
            "P2PSync · Idle (2 peers, 3 folders)"
        );
        assert!(format_detail_label(&snap).contains("1 conflict(s)"));
        assert!(format_tooltip(&snap).contains("workstation"));
    }
}
