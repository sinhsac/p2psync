//! Cross-platform OS auto-start management for P2PSync.
//!
//! Uses `auto-launch` to register or remove P2PSync from user login startup:
//! - Linux: XDG Autostart (`~/.config/autostart/P2PSync.desktop`) or systemd user service
//! - macOS: LaunchAgent (`~/Library/LaunchAgents/P2PSync.plist`)
//! - Windows: Current-user Registry Run key (`HKCU\Software\Microsoft\Windows\CurrentVersion\Run`)

use anyhow::{Context, Result};
use auto_launch::{AutoLaunch, AutoLaunchBuilder};
#[cfg(any(target_os = "linux", target_os = "freebsd"))]
use auto_launch::LinuxLaunchMode;
#[cfg(target_os = "macos")]
use auto_launch::MacOSLaunchMode;
#[cfg(target_os = "windows")]
use auto_launch::WindowsEnableMode;
use std::path::{Path, PathBuf};

pub const APP_NAME: &str = "P2PSync";

/// Configuration passed into the auto-launched `p2psync` process.
#[derive(Debug, Clone)]
pub struct AutostartOptions {
    pub data_dir: PathBuf,
    pub device_name: String,
    pub tray: bool,
    pub systemd: bool,
    pub auto_trust: bool,
    pub servers: Vec<String>,
    pub no_server: bool,
    pub peers: Vec<String>,
    pub listen_addrs: Vec<String>,
    pub interval_secs: u64,
    pub no_mdns: bool,
}

/// Summary of the current OS auto-start registration.
#[derive(Debug, Clone)]
pub struct AutostartStatus {
    pub enabled: bool,
    pub backend: &'static str,
    pub app_path: String,
}

/// Resolve `data_dir` to an absolute path so OS startup launches find the exact same database
/// regardless of working directory.
pub fn resolve_abs_data_dir(data_dir: &Path) -> Result<PathBuf> {
    let joined = if data_dir.is_absolute() {
        data_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .context("Failed to determine current working directory")?
            .join(data_dir)
    };
    Ok(joined.canonicalize().unwrap_or(joined))
}

/// Build the CLI argument list embedded into the OS auto-start entry.
pub fn build_launch_args(opts: &AutostartOptions, abs_data_dir: &Path) -> Vec<String> {
    let mut args = vec![
        "--data-dir".to_string(),
        abs_data_dir.to_string_lossy().into_owned(),
        "--device-name".to_string(),
        opts.device_name.clone(),
    ];

    if opts.tray && !opts.systemd {
        args.push("tray".to_string());
    } else {
        args.push("daemon".to_string());
    }

    if opts.auto_trust {
        args.push("--auto-trust".to_string());
    }
    if opts.no_server {
        args.push("--no-server".to_string());
    }
    if opts.no_mdns {
        args.push("--no-mdns".to_string());
    }
    if opts.interval_secs != 15 {
        args.push("--interval".to_string());
        args.push(opts.interval_secs.to_string());
    }
    for srv in &opts.servers {
        args.push("--server".to_string());
        args.push(srv.clone());
    }
    for peer in &opts.peers {
        args.push("--peer".to_string());
        args.push(peer.clone());
    }
    for addr in &opts.listen_addrs {
        args.push("--listen".to_string());
        args.push(addr.clone());
    }

    args
}

fn current_exe_str() -> Result<String> {
    let exe = std::env::current_exe().context("Failed to resolve current p2psync executable")?;
    Ok(exe.to_string_lossy().into_owned())
}

fn backend_label(systemd: bool) -> &'static str {
    #[cfg(any(target_os = "linux", target_os = "freebsd"))]
    {
        if systemd {
            "systemd user service (~/.config/systemd/user/P2PSync.service)"
        } else {
            "XDG Autostart (~/.config/autostart/P2PSync.desktop)"
        }
    }
    #[cfg(target_os = "macos")]
    {
        let _ = systemd;
        "macOS LaunchAgent (~/Library/LaunchAgents/P2PSync.plist)"
    }
    #[cfg(target_os = "windows")]
    {
        let _ = systemd;
        r"Windows Registry (HKCU\Software\Microsoft\Windows\CurrentVersion\Run)"
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "freebsd",
        target_os = "macos",
        target_os = "windows"
    )))]
    {
        let _ = systemd;
        "Unsupported OS"
    }
}

fn build_auto_launch(app_path: &str, args: &[String], systemd: bool) -> Result<AutoLaunch> {
    let mut builder = AutoLaunchBuilder::new();
    builder.set_app_name(APP_NAME).set_app_path(app_path);

    if !args.is_empty() {
        builder.set_args(args);
    }

    #[cfg(any(target_os = "linux", target_os = "freebsd"))]
    {
        let mode = if systemd {
            LinuxLaunchMode::Systemd
        } else {
            LinuxLaunchMode::XdgAutostart
        };
        builder.set_linux_launch_mode(mode);
    }

    #[cfg(target_os = "macos")]
    {
        let _ = systemd;
        builder.set_macos_launch_mode(MacOSLaunchMode::LaunchAgent);
    }

    #[cfg(target_os = "windows")]
    {
        let _ = systemd;
        builder.set_windows_enable_mode(WindowsEnableMode::CurrentUser);
    }

    #[cfg(not(any(
        target_os = "linux",
        target_os = "freebsd",
        target_os = "macos",
        target_os = "windows"
    )))]
    {
        let _ = systemd;
    }

    builder
        .build()
        .context("Failed to construct OS auto-launch configuration")
}

/// Enable OS auto-start using the provided options.
pub fn enable(opts: &AutostartOptions) -> Result<AutostartStatus> {
    let abs_data_dir = resolve_abs_data_dir(&opts.data_dir)?;
    std::fs::create_dir_all(&abs_data_dir).with_context(|| {
        format!(
            "Failed to create data directory {}",
            abs_data_dir.display()
        )
    })?;
    let app_path = current_exe_str()?;
    let args = build_launch_args(opts, &abs_data_dir);
    let auto = build_auto_launch(&app_path, &args, opts.systemd)?;
    auto.enable().context("Failed to enable OS auto-start")?;

    Ok(AutostartStatus {
        enabled: auto.is_enabled().unwrap_or(true),
        backend: backend_label(opts.systemd),
        app_path,
    })
}

/// Disable OS auto-start.
pub fn disable(systemd: bool) -> Result<AutostartStatus> {
    let app_path = current_exe_str()?;
    let auto = build_auto_launch(&app_path, &[], systemd)?;
    if auto.is_enabled().unwrap_or(false) {
        auto.disable().context("Failed to disable OS auto-start")?;
    }

    Ok(AutostartStatus {
        enabled: auto.is_enabled().unwrap_or(false),
        backend: backend_label(systemd),
        app_path,
    })
}

/// Query current OS auto-start status.
pub fn status(systemd: bool) -> Result<AutostartStatus> {
    let app_path = current_exe_str()?;
    let auto = build_auto_launch(&app_path, &[], systemd)?;
    let enabled = auto.is_enabled().unwrap_or(false);

    Ok(AutostartStatus {
        enabled,
        backend: backend_label(systemd),
        app_path,
    })
}

/// Toggle OS auto-start on or off, returning the resulting enabled state.
pub fn set_enabled(enabled: bool, opts: &AutostartOptions) -> Result<bool> {
    if enabled {
        Ok(enable(opts)?.enabled)
    } else {
        Ok(disable(opts.systemd)?.enabled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_launch_args_includes_tray_and_flags() {
        let opts = AutostartOptions {
            data_dir: PathBuf::from(".p2psync"),
            device_name: "laptop".to_string(),
            tray: true,
            systemd: false,
            auto_trust: true,
            servers: vec!["sync.example.com:4001".to_string()],
            no_server: false,
            peers: vec!["192.168.1.50:4001".to_string()],
            listen_addrs: vec!["/ip4/0.0.0.0/tcp/4001".to_string()],
            interval_secs: 30,
            no_mdns: false,
        };
        let args = build_launch_args(&opts, Path::new("/home/user/.p2psync"));
        assert_eq!(
            args,
            vec![
                "--data-dir",
                "/home/user/.p2psync",
                "--device-name",
                "laptop",
                "tray",
                "--auto-trust",
                "--interval",
                "30",
                "--server",
                "sync.example.com:4001",
                "--peer",
                "192.168.1.50:4001",
                "--listen",
                "/ip4/0.0.0.0/tcp/4001",
            ]
        );
    }

    #[test]
    fn build_launch_args_uses_daemon_for_systemd_or_no_tray() {
        let opts = AutostartOptions {
            data_dir: PathBuf::from("/var/lib/p2psync"),
            device_name: "server".to_string(),
            tray: true,
            systemd: true,
            auto_trust: false,
            servers: vec![],
            no_server: true,
            peers: vec![],
            listen_addrs: vec![],
            interval_secs: 15,
            no_mdns: true,
        };
        let args = build_launch_args(&opts, Path::new("/var/lib/p2psync"));
        assert_eq!(
            args,
            vec![
                "--data-dir",
                "/var/lib/p2psync",
                "--device-name",
                "server",
                "daemon",
                "--no-server",
                "--no-mdns",
            ]
        );
    }

    #[test]
    fn resolve_abs_data_dir_makes_relative_path_absolute() {
        let resolved = resolve_abs_data_dir(Path::new(".p2psync")).unwrap();
        assert!(resolved.is_absolute());
        assert!(resolved.ends_with(".p2psync"));
    }
}
