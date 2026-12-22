//! P2PSync Server – Standalone WAN Discovery Coordinator & Circuit Relay v2 Binary
//!
//! Deploy this tiny single-file binary on any VPS so P2PSync clients behind NAT/CGNAT
//! can automatically discover each other and relay end-to-end encrypted chunks using
//! only `IP:PORT` (or `DOMAIN:PORT`) — zero plaintext access to files or folder names.

use anyhow::{Context, Result};
use clap::Parser;
use libp2p::Multiaddr;
use p2psync_core::config::DEFAULT_SERVER_PORT;
use p2psync_core::coordinator::{spawn_coordinator_server, CoordinatorServerConfig};
use p2psync_core::identity::DeviceIdentity;
use std::path::PathBuf;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "p2psync-server")]
#[command(
    about = "Lightweight WAN peer discovery coordinator & Circuit Relay v2 server for P2PSync",
    long_about = None
)]
#[command(version = p2psync_core::VERSION_WITH_COMMIT)]
struct ServerCli {
    /// Bind IP address
    #[arg(long, default_value = "0.0.0.0", env = "P2PSYNC_SERVER_BIND")]
    bind: String,

    /// TCP & UDP (QUIC) port to listen on
    #[arg(short, long, default_value_t = DEFAULT_SERVER_PORT, env = "P2PSYNC_SERVER_PORT")]
    port: u16,

    /// Optional public IP or domain name of this VPS (e.g. 203.0.113.10 or sync.example.com)
    #[arg(long, env = "P2PSYNC_PUBLIC_HOST")]
    public_host: Option<String>,

    /// Directory to persist server identity keypair (keeps PeerId stable across restarts)
    #[arg(
        long,
        default_value = ".p2psync-server",
        env = "P2PSYNC_SERVER_DATA_DIR"
    )]
    data_dir: PathBuf,

    /// Maximum concurrent registered peers & relay reservations
    #[arg(long, default_value_t = 1024)]
    max_peers: usize,

    /// Maximum MiB transferred per single relayed circuit connection (default 10240 MiB = 10 GiB)
    #[arg(long, default_value_t = 10240)]
    max_circuit_mb: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = ServerCli::parse();
    std::fs::create_dir_all(&cli.data_dir)
        .with_context(|| format!("Failed to create server data dir {:?}", cli.data_dir))?;

    let identity = DeviceIdentity::load_or_create(&cli.data_dir, "p2psync-server")
        .context("Failed to load or generate server identity")?;
    let keypair = identity.libp2p_keypair()?;

    let ip_proto = if cli.bind.contains(':') { "ip6" } else { "ip4" };
    let tcp_addr: Multiaddr = format!("/{ip_proto}/{}/tcp/{}", cli.bind, cli.port)
        .parse()
        .context("Invalid TCP listen address")?;
    let quic_addr: Multiaddr = format!("/{ip_proto}/{}/udp/{}/quic-v1", cli.bind, cli.port)
        .parse()
        .context("Invalid QUIC listen address")?;

    let cfg = CoordinatorServerConfig {
        listen_addrs: vec![tcp_addr, quic_addr],
        public_host: cli.public_host.clone(),
        public_port: cli.port,
        max_peers: cli.max_peers,
        max_circuit_bytes: cli.max_circuit_mb * 1024 * 1024,
        max_circuit_duration_secs: 3600,
    };

    let server = spawn_coordinator_server(keypair, cfg).await?;
    let bound = server.wait_for_listen_addrs(Duration::from_secs(3)).await;

    let display_host = cli
        .public_host
        .as_deref()
        .unwrap_or("<YOUR_VPS_IP_OR_DOMAIN>");

    println!("P2PSync WAN Coordinator & Circuit Relay v2 Server");
    println!("=================================================");
    println!("Server Peer ID : {}", server.peer_id);
    println!("Data Dir       : {}", cli.data_dir.display());
    println!("Port           : {} (TCP + UDP/QUIC)", cli.port);
    println!("Max Peers      : {}", cli.max_peers);
    println!("Max Relay/Conn : {} MiB", cli.max_circuit_mb);
    println!("Bound Sockets  :");
    for a in &bound {
        println!("  {}/p2p/{}", a, server.peer_id);
    }
    println!();
    println!("End-User Client Setup (no PeerId needed!):");
    println!("  p2psync config set-server {}:{}", display_host, cli.port);
    println!();
    println!("Server is ready. Press Ctrl+C to stop.");

    tokio::signal::ctrl_c().await?;
    println!("\nShutting down p2psync-server...");
    server.shutdown().await;
    Ok(())
}
