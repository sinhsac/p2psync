//! Zero-knowledge WAN Coordinator & Circuit Relay v2 Server (`/p2psync/coord/1.0.0`).
//!
//! Allows P2PSync devices anywhere on the Internet (behind NAT/CGNAT/firewalls) to
//! find each other automatically using only the VPS `IP:PORT` and shared `FolderId`s:
//! - Clients hash each `FolderId` with BLAKE3 (`folder_discovery_token`) so the VPS
//!   never learns raw folder IDs, folder names, or file metadata.
//! - The server matches peers sharing any opaque token and returns both direct/observed
//!   addresses (for DCUtR NAT hole-punching) and guaranteed Circuit Relay v2 addresses.

use crate::error::{Error, Result};
use crate::fs::hasher::{hash_bytes, hash_to_hex};
use async_trait::async_trait;
use futures::prelude::*;
use libp2p::core::multiaddr::Protocol;
use libp2p::identity::Keypair;
use libp2p::request_response::{self, ProtocolSupport};
use libp2p::swarm::SwarmEvent;
use libp2p::{
    identify, noise, ping, relay, tcp, yamux, Multiaddr, PeerId, StreamProtocol, SwarmBuilder,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

pub const COORD_PROTOCOL: &str = "/p2psync/coord/1.0.0";
const MAX_COORD_FRAME_SIZE: u64 = 1024 * 1024; // 1 MiB

/// Compute an opaque, zero-knowledge discovery token from a `FolderId`.
///
/// The coordinator server only sees this irreversible BLAKE3 digest.
pub fn folder_discovery_token(folder_id: &str) -> String {
    let input = format!("p2psync-rendezvous-v1:{folder_id}");
    hash_to_hex(&hash_bytes(input.as_bytes()))
}

/// Request sent from a P2PSync client to `p2psync-server`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum CoordRequest {
    /// Register/refresh presence for the given opaque folder tokens and discover matching peers.
    Announce {
        device_id: String,
        device_name: String,
        folder_tokens: Vec<String>,
        direct_addrs: Vec<String>,
        /// The base Multiaddr the client dialed to reach this server (e.g. `/ip4/203.0.113.10/tcp/4001`),
        /// enabling accurate relay circuit synthesis even behind cloud 1:1 NAT (AWS/GCP/Vultr).
        server_addr_hint: Option<String>,
        ttl_secs: u64,
    },
    /// Query online peers matching any of `folder_tokens` without registering long-lived presence.
    Lookup {
        folder_tokens: Vec<String>,
        server_addr_hint: Option<String>,
    },
    /// Health & metrics check (`p2psync config test-server`).
    Status,
}

/// Information about an online peer returned by `p2psync-server`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredPeer {
    pub peer_id: String,
    pub device_id: String,
    pub device_name: String,
    /// Ordered dial candidates: direct/WAN addresses first, Circuit Relay v2 address last.
    pub addresses: Vec<String>,
    pub last_seen: i64,
}

/// Response returned from `p2psync-server` to a P2PSync client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum CoordResponse {
    AnnounceAck {
        server_peer_id: String,
        observed_addr: Option<String>,
        /// Address the client should pass to `listen_on` to reserve a relay slot:
        /// `<server_base>/p2p/<server_peer_id>/p2p-circuit`
        relay_listen_addr: String,
        /// Full circuit address where other peers can reach this client:
        /// `<server_base>/p2p/<server_peer_id>/p2p-circuit/p2p/<client_peer_id>`
        relay_circuit_addr: String,
        peers: Vec<DiscoveredPeer>,
    },
    LookupAck {
        server_peer_id: String,
        peers: Vec<DiscoveredPeer>,
    },
    ServerStatus {
        server_peer_id: String,
        version: String,
        online_peers: usize,
        active_groups: usize,
        uptime_secs: u64,
    },
    Error {
        message: String,
    },
}

/// Codec for `/p2psync/coord/1.0.0`.
#[derive(Clone, Default)]
pub struct CoordCodec;

#[async_trait]
impl request_response::Codec for CoordCodec {
    type Protocol = StreamProtocol;
    type Request = CoordRequest;
    type Response = CoordResponse;

    async fn read_request<T>(&mut self, _: &Self::Protocol, io: &mut T) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        let mut buf = Vec::new();
        io.take(MAX_COORD_FRAME_SIZE).read_to_end(&mut buf).await?;
        serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn read_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        let mut buf = Vec::new();
        io.take(MAX_COORD_FRAME_SIZE).read_to_end(&mut buf).await?;
        serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn write_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        let data =
            serde_json::to_vec(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        io.write_all(&data).await
    }

    async fn write_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        let data =
            serde_json::to_vec(&res).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        io.write_all(&data).await
    }
}

/// Configuration for `p2psync-server`.
#[derive(Debug, Clone)]
pub struct CoordinatorServerConfig {
    pub listen_addrs: Vec<Multiaddr>,
    /// Optional public IP or domain name of the VPS (e.g. `"203.0.113.10"` or `"sync.example.com"`).
    pub public_host: Option<String>,
    pub public_port: u16,
    pub max_peers: usize,
    /// Maximum bytes transferred per single relayed circuit (default 10 GiB).
    pub max_circuit_bytes: u64,
    /// Maximum duration of a single relayed circuit (default 1 hour).
    pub max_circuit_duration_secs: u64,
}

impl Default for CoordinatorServerConfig {
    fn default() -> Self {
        Self {
            listen_addrs: vec![
                "/ip4/0.0.0.0/tcp/4001".parse().unwrap(),
                "/ip4/0.0.0.0/udp/4001/quic-v1".parse().unwrap(),
            ],
            public_host: None,
            public_port: 4001,
            max_peers: 1024,
            max_circuit_bytes: 10 * 1024 * 1024 * 1024, // 10 GiB
            max_circuit_duration_secs: 3600,
        }
    }
}

#[derive(Clone)]
struct RegisteredPeer {
    device_id: String,
    device_name: String,
    folder_tokens: HashSet<String>,
    direct_addrs: Vec<String>,
    server_base_addr: Option<String>,
    last_seen: i64,
    expires_at: Instant,
}

#[allow(unreachable_code)]
mod server_behaviour {
    use super::CoordCodec;
    use libp2p::swarm::NetworkBehaviour;
    use libp2p::{identify, ping, relay, request_response};

    #[derive(NetworkBehaviour)]
    pub struct CoordinatorBehaviour {
        pub relay: relay::Behaviour,
        pub coord: request_response::Behaviour<CoordCodec>,
        pub identify: identify::Behaviour,
        pub ping: ping::Behaviour,
    }
}

use server_behaviour::{CoordinatorBehaviour, CoordinatorBehaviourEvent};

/// Handle to a running `p2psync-server` coordinator + Circuit Relay v2 node.
pub struct CoordinatorHandle {
    pub peer_id: PeerId,
    listen_addrs: Arc<Mutex<Vec<Multiaddr>>>,
    stop_tx: mpsc::Sender<()>,
}

impl CoordinatorHandle {
    pub fn listen_addrs(&self) -> Vec<Multiaddr> {
        self.listen_addrs.lock().unwrap().clone()
    }

    pub async fn wait_for_listen_addrs(&self, timeout: Duration) -> Vec<Multiaddr> {
        let start = tokio::time::Instant::now();
        loop {
            let addrs = self.listen_addrs();
            if !addrs.is_empty() || start.elapsed() >= timeout {
                return addrs;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn shutdown(&self) {
        let _ = self.stop_tx.send(()).await;
    }
}

/// Spawn a combined WAN Coordinator (Rendezvous) + Circuit Relay v2 server.
pub async fn spawn_coordinator_server(
    keypair: Keypair,
    config: CoordinatorServerConfig,
) -> Result<CoordinatorHandle> {
    let local_peer_id = keypair.public().to_peer_id();
    let max_peers = config.max_peers.max(32);
    let max_bytes = config.max_circuit_bytes.max(1024 * 1024);
    let max_dur = Duration::from_secs(config.max_circuit_duration_secs.max(120));

    let mut swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .map_err(|e| Error::Network(format!("Server TCP build error: {e}")))?
        .with_quic()
        .with_behaviour(move |kp| {
            let pid = kp.public().to_peer_id();
            let relay_cfg = relay::Config {
                max_reservations: max_peers,
                max_reservations_per_peer: 8,
                reservation_duration: Duration::from_secs(3600),
                max_circuits: max_peers,
                max_circuits_per_peer: 32,
                max_circuit_duration: max_dur,
                max_circuit_bytes: max_bytes,
                ..relay::Config::default()
            };
            let coord = request_response::Behaviour::<CoordCodec>::new(
                [(StreamProtocol::new(COORD_PROTOCOL), ProtocolSupport::Full)],
                request_response::Config::default().with_request_timeout(Duration::from_secs(30)),
            );
            let identify = identify::Behaviour::new(identify::Config::new(
                "/p2psync/server/1.0.0".to_string(),
                kp.public(),
            ));
            let ping = ping::Behaviour::new(ping::Config::default());

            Ok(CoordinatorBehaviour {
                relay: relay::Behaviour::new(pid, relay_cfg),
                coord,
                identify,
                ping,
            })
        })
        .map_err(|e| Error::Network(format!("Server behaviour build error: {e}")))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(3600)))
        .build();

    for addr in &config.listen_addrs {
        swarm
            .listen_on(addr.clone())
            .map_err(|e| Error::Network(format!("Server failed to listen on {addr}: {e}")))?;
    }

    // Pre-register explicit public host if provided so Circuit Relay v2 reservations advertise it
    if let Some(ref host) = config.public_host {
        if let Ok(ip) = host.parse::<IpAddr>() {
            let ext_str = match ip {
                IpAddr::V4(v4) => format!("/ip4/{v4}/tcp/{}", config.public_port),
                IpAddr::V6(v6) => format!("/ip6/{v6}/tcp/{}", config.public_port),
            };
            if let Ok(ma) = ext_str.parse::<Multiaddr>() {
                swarm.add_external_address(ma);
            }
        } else if let Ok(ma) =
            format!("/dns4/{host}/tcp/{}", config.public_port).parse::<Multiaddr>()
        {
            swarm.add_external_address(ma);
        }
    }

    let listen_addrs = Arc::new(Mutex::new(Vec::<Multiaddr>::new()));
    let addrs_bg = listen_addrs.clone();
    let (stop_tx, mut stop_rx) = mpsc::channel::<()>(1);
    let started_at = Instant::now();
    let public_host = config.public_host.clone();

    tokio::spawn(async move {
        let mut registry: HashMap<PeerId, RegisteredPeer> = HashMap::new();
        let mut observed_endpoints: HashMap<PeerId, Multiaddr> = HashMap::new();
        let mut cleanup_ticker = tokio::time::interval(Duration::from_secs(30));

        loop {
            tokio::select! {
                _ = stop_rx.recv() => {
                    info!("p2psync-server shutting down");
                    break;
                }
                _ = cleanup_ticker.tick() => {
                    let now = Instant::now();
                    registry.retain(|pid, entry| {
                        let alive = entry.expires_at > now;
                        if !alive {
                            debug!("Expired peer registration for {pid} ({})", entry.device_name);
                        }
                        alive
                    });
                }
                event = swarm.select_next_some() => {
                    match event {
                        SwarmEvent::NewListenAddr { address, .. } => {
                            info!("p2psync-server listening on {address}/p2p/{local_peer_id}");
                            addrs_bg.lock().unwrap().push(address.clone());

                            // Ensure relay::Behaviour always has at least one external address
                            let addr_str = address.to_string();
                            if addr_str.starts_with("/ip4/0.0.0.0/") {
                                let suffix = addr_str.trim_start_matches("/ip4/0.0.0.0");
                                if let Some(ref host) = public_host {
                                    let proto = if host.parse::<IpAddr>().is_ok() { "ip4" } else { "dns4" };
                                    if let Ok(ext) = format!("/{proto}/{host}{suffix}").parse::<Multiaddr>() {
                                        swarm.add_external_address(ext);
                                    }
                                } else if let Ok(ext) = format!("/ip4/127.0.0.1{suffix}").parse::<Multiaddr>() {
                                    swarm.add_external_address(ext);
                                }
                            } else if !addr_str.starts_with("/ip6/::/") {
                                swarm.add_external_address(address);
                            }
                        }
                        SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } => {
                            let remote = strip_p2p_suffix(endpoint.get_remote_address());
                            debug!("Client connected: {peer_id} from {remote}");
                            observed_endpoints.insert(peer_id, remote);
                        }
                        SwarmEvent::ConnectionClosed { peer_id, num_established, .. } => {
                            if num_established == 0 {
                                observed_endpoints.remove(&peer_id);
                                if let Some(removed) = registry.remove(&peer_id) {
                                    info!("Peer disconnected: {} ({})", removed.device_name, peer_id);
                                }
                            }
                        }
                        SwarmEvent::Behaviour(CoordinatorBehaviourEvent::Relay(ev)) => {
                            debug!("Relay event: {:?}", ev);
                        }
                        SwarmEvent::Behaviour(CoordinatorBehaviourEvent::Coord(
                            request_response::Event::Message {
                                peer,
                                message: request_response::Message::Request { request, channel, .. },
                                ..
                            }
                        )) => {
                            let now_inst = Instant::now();
                            registry.retain(|_, e| e.expires_at > now_inst);

                            let resp = handle_coord_request(
                                local_peer_id,
                                peer,
                                request,
                                &mut registry,
                                &observed_endpoints,
                                &addrs_bg.lock().unwrap(),
                                public_host.as_deref(),
                                started_at,
                            );

                            // Make sure any client-hinted server address is also registered
                            // as an external address on the relay behaviour.
                            if let CoordResponse::AnnounceAck { ref relay_listen_addr, .. } = resp {
                                if let Some(base) = relay_listen_addr.split("/p2p/").next() {
                                    if let Ok(ma) = base.parse::<Multiaddr>() {
                                        swarm.add_external_address(ma);
                                    }
                                }
                            }

                            if let Err(e) = swarm.behaviour_mut().coord.send_response(channel, resp) {
                                warn!("Failed to send coordinator response to {peer}: {:?}", e);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    });

    Ok(CoordinatorHandle {
        peer_id: local_peer_id,
        listen_addrs,
        stop_tx,
    })
}

#[allow(clippy::too_many_arguments)]
fn handle_coord_request(
    server_peer_id: PeerId,
    caller: PeerId,
    req: CoordRequest,
    registry: &mut HashMap<PeerId, RegisteredPeer>,
    observed_endpoints: &HashMap<PeerId, Multiaddr>,
    bound_addrs: &[Multiaddr],
    public_host: Option<&str>,
    started_at: Instant,
) -> CoordResponse {
    let now = now_secs();

    match req {
        CoordRequest::Status => {
            let mut groups = HashSet::new();
            for p in registry.values() {
                for t in &p.folder_tokens {
                    groups.insert(t.clone());
                }
            }
            CoordResponse::ServerStatus {
                server_peer_id: server_peer_id.to_string(),
                version: crate::VERSION_WITH_COMMIT.to_string(),
                online_peers: registry.len(),
                active_groups: groups.len(),
                uptime_secs: started_at.elapsed().as_secs(),
            }
        }

        CoordRequest::Announce {
            device_id,
            device_name,
            folder_tokens,
            direct_addrs,
            server_addr_hint,
            ttl_secs,
        } => {
            let server_base =
                determine_server_base_addr(server_addr_hint.as_deref(), bound_addrs, public_host);
            let relay_listen_addr = format!("{server_base}/p2p/{server_peer_id}/p2p-circuit");
            let relay_circuit_addr = format!("{relay_listen_addr}/p2p/{caller}");

            let observed_str = observed_endpoints.get(&caller).map(|a| a.to_string());

            // Collect clean direct addresses reported by the peer (with /p2p/<caller> attached)
            let mut clean_direct = Vec::new();
            for a in direct_addrs {
                if a.contains("/ip4/0.0.0.0/")
                    || a.contains("/ip4/127.")
                    || a.contains("/ip6/::/")
                    || a.contains("/ip6/::1/")
                    || a.contains("/p2p-circuit")
                {
                    continue;
                }
                let full = if a.contains("/p2p/") {
                    a
                } else {
                    format!("{a}/p2p/{caller}")
                };
                if !clean_direct.contains(&full) {
                    clean_direct.push(full);
                }
            }

            let token_set: HashSet<String> = folder_tokens.into_iter().collect();
            let ttl = Duration::from_secs(ttl_secs.clamp(30, 600));

            info!(
                "Registered peer '{}' ({}) with {} folder token(s)",
                device_name,
                caller,
                token_set.len()
            );

            registry.insert(
                caller,
                RegisteredPeer {
                    device_id,
                    device_name,
                    folder_tokens: token_set.clone(),
                    direct_addrs: clean_direct,
                    server_base_addr: Some(server_base.clone()),
                    last_seen: now,
                    expires_at: Instant::now() + ttl,
                },
            );

            let peers = match_peers_for_tokens(
                server_peer_id,
                Some(caller),
                &token_set,
                registry,
                &server_base,
            );

            CoordResponse::AnnounceAck {
                server_peer_id: server_peer_id.to_string(),
                observed_addr: observed_str,
                relay_listen_addr,
                relay_circuit_addr,
                peers,
            }
        }

        CoordRequest::Lookup {
            folder_tokens,
            server_addr_hint,
        } => {
            let server_base =
                determine_server_base_addr(server_addr_hint.as_deref(), bound_addrs, public_host);
            let token_set: HashSet<String> = folder_tokens.into_iter().collect();
            let peers = match_peers_for_tokens(
                server_peer_id,
                Some(caller),
                &token_set,
                registry,
                &server_base,
            );
            CoordResponse::LookupAck {
                server_peer_id: server_peer_id.to_string(),
                peers,
            }
        }
    }
}

fn match_peers_for_tokens(
    server_peer_id: PeerId,
    exclude_caller: Option<PeerId>,
    tokens: &HashSet<String>,
    registry: &HashMap<PeerId, RegisteredPeer>,
    caller_server_base: &str,
) -> Vec<DiscoveredPeer> {
    let mut out = Vec::new();
    if tokens.is_empty() {
        return out;
    }

    for (pid, entry) in registry {
        if Some(*pid) == exclude_caller {
            continue;
        }
        if entry.folder_tokens.is_disjoint(tokens) {
            continue;
        }

        let mut addrs = entry.direct_addrs.clone();
        // Synthesize guaranteed Circuit Relay v2 address via the server base the caller can reach!
        let circuit_via_caller_base =
            format!("{caller_server_base}/p2p/{server_peer_id}/p2p-circuit/p2p/{pid}");
        if !addrs.contains(&circuit_via_caller_base) {
            addrs.push(circuit_via_caller_base);
        }
        if let Some(ref peer_base) = entry.server_base_addr {
            let alt = format!("{peer_base}/p2p/{server_peer_id}/p2p-circuit/p2p/{pid}");
            if !addrs.contains(&alt) {
                addrs.push(alt);
            }
        }

        out.push(DiscoveredPeer {
            peer_id: pid.to_string(),
            device_id: entry.device_id.clone(),
            device_name: entry.device_name.clone(),
            addresses: addrs,
            last_seen: entry.last_seen,
        });
    }
    out
}

fn determine_server_base_addr(
    hint: Option<&str>,
    bound_addrs: &[Multiaddr],
    public_host: Option<&str>,
) -> String {
    if let Some(h) = hint {
        let stripped = h.split("/p2p/").next().unwrap_or(h).trim_end_matches('/');
        if !stripped.is_empty() && !stripped.contains("/0.0.0.0/") {
            return stripped.to_string();
        }
    }

    for addr in bound_addrs {
        let s = strip_p2p_suffix(addr).to_string();
        if s.starts_with("/ip4/0.0.0.0/") {
            let suffix = s.trim_start_matches("/ip4/0.0.0.0");
            if let Some(host) = public_host {
                let proto = if host.parse::<IpAddr>().is_ok() {
                    "ip4"
                } else {
                    "dns4"
                };
                return format!("/{proto}/{host}{suffix}");
            }
            return format!("/ip4/127.0.0.1{suffix}");
        }
        if !s.starts_with("/ip6/::/") {
            return s;
        }
    }

    "/ip4/127.0.0.1/tcp/4001".to_string()
}

fn strip_p2p_suffix(addr: &Multiaddr) -> Multiaddr {
    let mut clean = Multiaddr::empty();
    for proto in addr.iter() {
        if matches!(proto, Protocol::P2p(_)) {
            break;
        }
        clean.push(proto);
    }
    clean
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
