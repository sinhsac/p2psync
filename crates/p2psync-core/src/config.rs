//! Client configuration and human-friendly VPS server endpoint resolution.
//!
//! End users can point P2PSync at a coordinator/relay VPS using just `IP:PORT`
//! or `DOMAIN:PORT` (e.g. `203.0.113.10:4001` or `sync.example.com`), without
//! needing to know libp2p Multiaddr syntax or the server's `PeerId`.

use crate::error::{Error, Result};
use libp2p::Multiaddr;
use serde::{Deserialize, Serialize};
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;

/// Default TCP/QUIC port used by `p2psync-server`.
pub const DEFAULT_SERVER_PORT: u16 = 4001;

/// Built-in default coordinator/relay VPS endpoints (`"host:port"` or Multiaddr).
///
/// Pre-configured to `sync.hotrogiaiphapso.info:4001` for zero-config WAN sync out of the box;
/// can be overridden at build time via `P2PSYNC_DEFAULT_SERVER` or at runtime via `p2psync config set-server`.
pub const DEFAULT_COORDINATOR_SERVERS: &[&str] = &["sync.hotrogiaiphapso.info:4001"];

/// Persistent client configuration stored at `<data_dir>/config.json`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClientConfig {
    /// Configured coordinator/relay server endpoints (e.g. `["203.0.113.10:4001"]`).
    #[serde(default)]
    pub coordinator_servers: Vec<String>,

    /// Optional persistent auto-trust preference.
    #[serde(default)]
    pub auto_trust: bool,
}

impl ClientConfig {
    /// Load `<data_dir>/config.json`, returning `Default` if the file does not exist yet.
    pub fn load(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("config.json");
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(&path)?;
        let cfg: Self = serde_json::from_str(&raw)?;
        Ok(cfg)
    }

    /// Save configuration to `<data_dir>/config.json`.
    pub fn save(&self, data_dir: &Path) -> Result<()> {
        fs::create_dir_all(data_dir)?;
        let path = data_dir.join("config.json");
        let raw = serde_json::to_string_pretty(self)?;
        fs::write(path, raw)?;
        Ok(())
    }

    /// Resolve the active list of coordinator servers by priority:
    /// 1. Explicit CLI `--server` arguments
    /// 2. Runtime `P2PSYNC_SERVER` environment variable (comma-separated)
    /// 3. User-saved `config.json` (`p2psync config set-server ...`)
    /// 4. Compile-time `P2PSYNC_DEFAULT_SERVER` environment variable
    /// 5. Built-in `DEFAULT_COORDINATOR_SERVERS` constant
    pub fn effective_servers(&self, cli_overrides: &[String]) -> Vec<String> {
        let cleaned_cli: Vec<String> = cli_overrides
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !cleaned_cli.is_empty() {
            return cleaned_cli;
        }

        if let Ok(env_val) = std::env::var("P2PSYNC_SERVER") {
            let from_env: Vec<String> = env_val
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !from_env.is_empty() {
                return from_env;
            }
        }

        if !self.coordinator_servers.is_empty() {
            return self.coordinator_servers.clone();
        }

        if let Some(baked) = option_env!("P2PSYNC_DEFAULT_SERVER") {
            let from_baked: Vec<String> = baked
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !from_baked.is_empty() {
                return from_baked;
            }
        }

        DEFAULT_COORDINATOR_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect()
    }
}

/// Normalize a human-entered server address (`IP`, `IP:PORT`, `DOMAIN`, `DOMAIN:PORT`,
/// `[IPv6]:PORT`, or full `/ip4/...` Multiaddr) into `(host_port_for_lookup, is_multiaddr)`.
pub fn normalize_host_port(input: &str) -> String {
    let trimmed = input.trim();
    if trimmed.starts_with('/') {
        return trimmed.to_string();
    }
    // Strip optional scheme like tcp:// or http:// if a user pasted a URL
    let stripped = trimmed
        .strip_prefix("tcp://")
        .or_else(|| trimmed.strip_prefix("p2p://"))
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("https://"))
        .unwrap_or(trimmed)
        .trim_end_matches('/');

    // IPv6 bracketed with port: [::1]:4001
    if stripped.starts_with('[') {
        if stripped.contains("]:") {
            return stripped.to_string();
        } else {
            return format!("{stripped}:{DEFAULT_SERVER_PORT}");
        }
    }

    // Raw IPv6 without brackets (multiple colons)
    if stripped.matches(':').count() > 1 {
        return format!("[{stripped}]:{DEFAULT_SERVER_PORT}");
    }

    // host:port vs bare host
    if stripped.contains(':') {
        stripped.to_string()
    } else {
        format!("{stripped}:{DEFAULT_SERVER_PORT}")
    }
}

/// Resolve a user-friendly server string (`"203.0.113.10:4001"`, `"203.0.113.10"`,
/// `"sync.example.com:4001"`, or a full `Multiaddr`) into a dialable TCP `Multiaddr`.
pub async fn resolve_server_endpoint(input: &str) -> Result<Multiaddr> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidPath("Empty server address".into()));
    }

    if trimmed.starts_with('/') {
        return trimmed
            .parse::<Multiaddr>()
            .map_err(|e| Error::Network(format!("Invalid Multiaddr '{trimmed}': {e}")));
    }

    let host_port = normalize_host_port(trimmed);

    // Fast path for literal SocketAddr (no DNS lookup needed)
    if let Ok(sock) = host_port.parse::<SocketAddr>() {
        return Ok(socket_addr_to_tcp_multiaddr(sock));
    }

    // Resolve hostname via OS DNS resolver
    let mut addrs = tokio::net::lookup_host(&host_port)
        .await
        .map_err(|e| Error::Network(format!("Failed to resolve server '{host_port}': {e}")))?;

    // Prefer IPv4 first for maximum WAN compatibility, fallback to IPv6
    let all: Vec<SocketAddr> = addrs.by_ref().collect();
    let chosen = all
        .iter()
        .copied()
        .find(|a| a.is_ipv4())
        .or_else(|| all.first().copied())
        .ok_or_else(|| Error::Network(format!("No IP addresses found for '{host_port}'")))?;

    Ok(socket_addr_to_tcp_multiaddr(chosen))
}

fn socket_addr_to_tcp_multiaddr(sock: SocketAddr) -> Multiaddr {
    match sock.ip() {
        IpAddr::V4(ip) => format!("/ip4/{ip}/tcp/{}", sock.port())
            .parse()
            .expect("valid ipv4 multiaddr"),
        IpAddr::V6(ip) => format!("/ip6/{ip}/tcp/{}", sock.port())
            .parse()
            .expect("valid ipv6 multiaddr"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolves_simple_ip_and_port_formats() {
        let a1 = resolve_server_endpoint("127.0.0.1:4001").await.unwrap();
        assert_eq!(a1.to_string(), "/ip4/127.0.0.1/tcp/4001");

        let a2 = resolve_server_endpoint("127.0.0.1").await.unwrap();
        assert_eq!(a2.to_string(), "/ip4/127.0.0.1/tcp/4001");

        let a3 = resolve_server_endpoint("tcp://192.168.1.55:5000")
            .await
            .unwrap();
        assert_eq!(a3.to_string(), "/ip4/192.168.1.55/tcp/5000");

        let a4 = resolve_server_endpoint("/ip4/10.0.0.1/tcp/4001")
            .await
            .unwrap();
        assert_eq!(a4.to_string(), "/ip4/10.0.0.1/tcp/4001");
    }
}
