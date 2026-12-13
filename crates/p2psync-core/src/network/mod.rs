//! P2P network layer powered by libp2p (Phase 2+).
//!
//! Real implementation uses libp2p with:
//! - Transport: QUIC (preferred) + TCP/Noise/Yamux fallback
//! - Discovery: mDNS (LAN) + explicit multiaddr dial / relay circuits
//! - NAT: AutoNAT + DCUtR hole punching + Circuit Relay v2 client/server
//! - Messaging: request-response JSON (`/p2psync/sync/1.0.0`)

use crate::coordinator::{CoordCodec, CoordRequest, CoordResponse, COORD_PROTOCOL};
use crate::error::{Error, Result};
use crate::protocol::Message;
use crate::types::DeviceId;
use futures::StreamExt;
use libp2p::core::multiaddr::Protocol;
use libp2p::identity::Keypair;
use libp2p::request_response::{self, OutboundRequestId, ProtocolSupport, ResponseChannel};
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::swarm::SwarmEvent;
use libp2p::{
    autonat, dcutr, identify, mdns, noise, ping, relay, tcp, yamux, Multiaddr, PeerId,
    StreamProtocol, SwarmBuilder,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

pub const SYNC_PROTOCOL: &str = "/p2psync/sync/1.0.0";

/// Connection state for a single peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    Disconnected,
    Discovering,
    ConnectingDirect,
    ConnectingRelay,
    Connected,
    Idle,
}

/// Information about a known peer.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub device_id: DeviceId,
    pub peer_id: String,
    pub addresses: Vec<String>,
    pub state: ConnState,
    pub last_seen: i64,
    pub is_relayed: bool,
}

/// Configuration for the connection manager and libp2p node.
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    pub max_connections: usize,
    pub idle_timeout_secs: u64,
    pub connect_timeout_secs: u64,
    pub enable_mdns: bool,
    pub enable_relay: bool,
    pub rendezvous_servers: Vec<String>,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            max_connections: 32,
            idle_timeout_secs: 300,
            connect_timeout_secs: 30,
            enable_mdns: true,
            enable_relay: true,
            rendezvous_servers: vec![],
        }
    }
}

/// Trait that network backends implement.
pub trait NetworkBackend: Send + Sync {
    fn start(&self) -> Result<()>;
    fn stop(&self) -> Result<()>;
    fn connect_peer(&self, peer_id: &str) -> Result<()>;
    fn disconnect_peer(&self, peer_id: &str) -> Result<()>;
    fn send(&self, peer_id: &str, msg: Message) -> Result<()>;
    fn list_peers(&self) -> Vec<PeerInfo>;
}

/// In-process stub useful for offline/unit tests.
pub struct StubNetwork {
    peers: Arc<Mutex<HashMap<String, PeerInfo>>>,
    config: NetworkConfig,
}

impl StubNetwork {
    pub fn new(config: NetworkConfig) -> Self {
        Self {
            peers: Arc::new(Mutex::new(HashMap::new())),
            config,
        }
    }

    pub fn config(&self) -> &NetworkConfig {
        &self.config
    }
}

impl NetworkBackend for StubNetwork {
    fn start(&self) -> Result<()> {
        info!(
            "StubNetwork started (max_connections={})",
            self.config.max_connections
        );
        Ok(())
    }

    fn stop(&self) -> Result<()> {
        info!("StubNetwork stopped");
        Ok(())
    }

    fn connect_peer(&self, peer_id: &str) -> Result<()> {
        info!("StubNetwork: would connect to {}", peer_id);
        Ok(())
    }

    fn disconnect_peer(&self, peer_id: &str) -> Result<()> {
        info!("StubNetwork: would disconnect {}", peer_id);
        Ok(())
    }

    fn send(&self, peer_id: &str, _msg: Message) -> Result<()> {
        info!("StubNetwork: would send message to {}", peer_id);
        Ok(())
    }

    fn list_peers(&self) -> Vec<PeerInfo> {
        self.peers.lock().unwrap().values().cloned().collect()
    }
}

/// High-level connection manager with lazy full-mesh policy.
pub struct ConnectionManager<B: NetworkBackend> {
    backend: B,
    config: NetworkConfig,
}

impl<B: NetworkBackend> ConnectionManager<B> {
    pub fn new(backend: B, config: NetworkConfig) -> Self {
        Self { backend, config }
    }

    pub fn start(&self) -> Result<()> {
        self.backend.start()
    }

    pub fn stop(&self) -> Result<()> {
        self.backend.stop()
    }

    /// Lazy connect: only dial when we actually need to exchange data.
    pub fn ensure_connected(&self, peer_id: &str) -> Result<()> {
        self.backend.connect_peer(peer_id)
    }

    pub fn send(&self, peer_id: &str, msg: Message) -> Result<()> {
        self.ensure_connected(peer_id)?;
        self.backend.send(peer_id, msg)
    }

    pub fn peers(&self) -> Vec<PeerInfo> {
        self.backend.list_peers()
    }

    pub fn max_connections(&self) -> usize {
        self.config.max_connections
    }
}

// ---------------------------------------------------------------------------
// Real libp2p Node & Relay Server
// ---------------------------------------------------------------------------

/// Async handler invoked for each inbound protocol `Message` from a remote peer.
pub type InboundHandler =
    Arc<dyn Fn(PeerId, Message) -> Pin<Box<dyn Future<Output = Message> + Send>> + Send + Sync>;

use behaviour::{P2pBehaviour, P2pBehaviourEvent, RelayServerBehaviour, SyncCodec};

const MAX_FRAME_SIZE: u64 = 16 * 1024 * 1024;

#[allow(unreachable_code)]
mod behaviour {
    use super::MAX_FRAME_SIZE;
    use crate::coordinator::CoordCodec;
    use crate::protocol::Message;
    use async_trait::async_trait;
    use futures::prelude::*;
    use libp2p::swarm::behaviour::toggle::Toggle;
    use libp2p::swarm::NetworkBehaviour;
    use libp2p::{autonat, dcutr, identify, mdns, ping, relay, request_response, StreamProtocol};
    use std::io;

    #[derive(Clone, Default)]
    pub struct SyncCodec;

    #[async_trait]
    impl request_response::Codec for SyncCodec {
        type Protocol = StreamProtocol;
        type Request = Message;
        type Response = Message;

        async fn read_request<T>(&mut self, _: &Self::Protocol, io: &mut T) -> io::Result<Message>
        where
            T: AsyncRead + Unpin + Send,
        {
            let mut vec = Vec::new();
            io.take(MAX_FRAME_SIZE).read_to_end(&mut vec).await?;
            serde_json::from_slice(&vec).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        }

        async fn read_response<T>(&mut self, _: &Self::Protocol, io: &mut T) -> io::Result<Message>
        where
            T: AsyncRead + Unpin + Send,
        {
            let mut vec = Vec::new();
            io.take(MAX_FRAME_SIZE).read_to_end(&mut vec).await?;
            serde_json::from_slice(&vec).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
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
            let data = serde_json::to_vec(&req)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if data.len() as u64 > MAX_FRAME_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Request exceeds max frame size",
                ));
            }
            io.write_all(&data).await?;
            Ok(())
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
            let data = serde_json::to_vec(&res)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if data.len() as u64 > MAX_FRAME_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Response exceeds max frame size",
                ));
            }
            io.write_all(&data).await?;
            Ok(())
        }
    }

    #[derive(NetworkBehaviour)]
    pub struct P2pBehaviour {
        pub request_response: request_response::Behaviour<SyncCodec>,
        pub coord: request_response::Behaviour<CoordCodec>,
        pub mdns: Toggle<mdns::tokio::Behaviour>,
        pub identify: identify::Behaviour,
        pub ping: ping::Behaviour,
        pub relay_client: relay::client::Behaviour,
        pub dcutr: dcutr::Behaviour,
        pub autonat: autonat::Behaviour,
    }

    #[derive(NetworkBehaviour)]
    pub struct RelayServerBehaviour {
        pub relay: relay::Behaviour,
        pub identify: identify::Behaviour,
        pub ping: ping::Behaviour,
    }
}

enum SwarmCommand {
    ListenOn {
        addr: Multiaddr,
        reply: oneshot::Sender<Result<bool>>,
    },
    Dial {
        addr: Multiaddr,
        reply: oneshot::Sender<Result<PeerId>>,
    },
    SendRequest {
        peer_id: PeerId,
        msg: Box<Message>,
        reply: oneshot::Sender<Result<Message>>,
    },
    SendCoordRequest {
        peer_id: PeerId,
        req: Box<CoordRequest>,
        reply: oneshot::Sender<Result<CoordResponse>>,
    },
    Disconnect {
        peer_id: PeerId,
        reply: oneshot::Sender<Result<()>>,
    },
    Shutdown,
}

/// Handle to a running libp2p node on a Tokio runtime.
#[derive(Clone)]
pub struct P2pHandle {
    local_peer_id: PeerId,
    cmd_tx: mpsc::Sender<SwarmCommand>,
    peers: Arc<Mutex<HashMap<PeerId, PeerInfo>>>,
    listen_addrs: Arc<Mutex<Vec<Multiaddr>>>,
    config: NetworkConfig,
}

impl P2pHandle {
    /// Spawn a libp2p Swarm node on the current Tokio runtime.
    pub async fn spawn(
        keypair: Keypair,
        config: NetworkConfig,
        listen_addrs: Vec<Multiaddr>,
        handler: InboundHandler,
    ) -> Result<Self> {
        let local_peer_id = keypair.public().to_peer_id();
        let idle_timeout = Duration::from_secs(config.idle_timeout_secs.max(10));
        let mdns_enabled = config.enable_mdns;

        let mut swarm = SwarmBuilder::with_existing_identity(keypair.clone())
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .map_err(|e| Error::Network(format!("TCP transport error: {e}")))?
            .with_quic()
            .with_relay_client(noise::Config::new, yamux::Config::default)
            .map_err(|e| Error::Network(format!("Relay client error: {e}")))?
            .with_behaviour(move |kp, relay_client| {
                let rr_cfg = request_response::Config::default()
                    .with_request_timeout(Duration::from_secs(60));
                let request_response = request_response::Behaviour::<SyncCodec>::new(
                    [(StreamProtocol::new(SYNC_PROTOCOL), ProtocolSupport::Full)],
                    rr_cfg,
                );
                let coord = request_response::Behaviour::<CoordCodec>::new(
                    [(
                        StreamProtocol::new(COORD_PROTOCOL),
                        ProtocolSupport::Outbound,
                    )],
                    request_response::Config::default()
                        .with_request_timeout(Duration::from_secs(30)),
                );

                let mdns = if mdns_enabled {
                    let b = mdns::tokio::Behaviour::new(
                        mdns::Config::default(),
                        kp.public().to_peer_id(),
                    )?;
                    Toggle::from(Some(b))
                } else {
                    Toggle::from(None)
                };

                let identify = identify::Behaviour::new(identify::Config::new(
                    "/p2psync/id/1.0.0".to_string(),
                    kp.public(),
                ));
                let ping = ping::Behaviour::new(ping::Config::default());
                let dcutr = dcutr::Behaviour::new(kp.public().to_peer_id());
                let autonat =
                    autonat::Behaviour::new(kp.public().to_peer_id(), autonat::Config::default());

                Ok(P2pBehaviour {
                    request_response,
                    coord,
                    mdns,
                    identify,
                    ping,
                    relay_client,
                    dcutr,
                    autonat,
                })
            })
            .map_err(|e| Error::Network(format!("Behaviour build error: {e}")))?
            .with_swarm_config(|c| c.with_idle_connection_timeout(idle_timeout))
            .build();

        let mut registered_listeners: HashSet<Multiaddr> = HashSet::new();
        for addr in listen_addrs {
            swarm
                .listen_on(addr.clone())
                .map_err(|e| Error::Network(format!("Failed to listen on {addr}: {e}")))?;
            registered_listeners.insert(addr);
        }

        let (cmd_tx, mut cmd_rx) = mpsc::channel::<SwarmCommand>(128);
        let (resp_tx, mut resp_rx) = mpsc::channel::<(ResponseChannel<Message>, Message)>(128);
        let peers = Arc::new(Mutex::new(HashMap::<PeerId, PeerInfo>::new()));
        let active_addrs = Arc::new(Mutex::new(Vec::<Multiaddr>::new()));

        let peers_bg = peers.clone();
        let addrs_bg = active_addrs.clone();

        tokio::spawn(async move {
            let mut pending_outbound: HashMap<OutboundRequestId, oneshot::Sender<Result<Message>>> =
                HashMap::new();
            let mut pending_coord: HashMap<
                OutboundRequestId,
                oneshot::Sender<Result<CoordResponse>>,
            > = HashMap::new();
            let mut pending_dials: HashMap<PeerId, Vec<oneshot::Sender<Result<PeerId>>>> =
                HashMap::new();
            let mut pending_addr_dials: Vec<(Option<PeerId>, oneshot::Sender<Result<PeerId>>)> =
                Vec::new();

            loop {
                tokio::select! {
                    Some((channel, response)) = resp_rx.recv() => {
                        if let Err(err) = swarm.behaviour_mut().request_response.send_response(channel, response) {
                            warn!("Failed to send response: {:?}", err);
                        }
                    }
                    Some(cmd) = cmd_rx.recv() => {
                        match cmd {
                            SwarmCommand::ListenOn { addr, reply } => {
                                if registered_listeners.contains(&addr) {
                                    let _ = reply.send(Ok(false));
                                    continue;
                                }
                                match swarm.listen_on(addr.clone()) {
                                    Ok(_) => {
                                        registered_listeners.insert(addr);
                                        let _ = reply.send(Ok(true));
                                    }
                                    Err(e) => {
                                        let _ = reply.send(Err(Error::Network(format!("listen_on({addr}) failed: {e}"))));
                                    }
                                }
                            }
                            SwarmCommand::Dial { addr, reply } => {
                                let target_peer = extract_peer_id(&addr);
                                if let Some(pid) = target_peer {
                                    if swarm.is_connected(&pid) {
                                        let _ = reply.send(Ok(pid));
                                        continue;
                                    }
                                    swarm.add_peer_address(pid, addr.clone());
                                }
                                match swarm.dial(addr.clone()) {
                                    Ok(()) => {
                                        if let Some(pid) = target_peer {
                                            pending_dials.entry(pid).or_default().push(reply);
                                        } else {
                                            pending_addr_dials.push((None, reply));
                                        }
                                    }
                                    Err(e) => {
                                        let _ = reply.send(Err(Error::Network(format!("Dial failed for {addr}: {e}"))));
                                    }
                                }
                            }
                            SwarmCommand::SendRequest { peer_id, msg, reply } => {
                                let req_id = swarm.behaviour_mut().request_response.send_request(&peer_id, *msg);
                                pending_outbound.insert(req_id, reply);
                            }
                            SwarmCommand::SendCoordRequest { peer_id, req, reply } => {
                                let req_id = swarm.behaviour_mut().coord.send_request(&peer_id, *req);
                                pending_coord.insert(req_id, reply);
                            }
                            SwarmCommand::Disconnect { peer_id, reply } => {
                                let res = swarm.disconnect_peer_id(peer_id)
                                    .map_err(|_| Error::Network(format!("Peer {peer_id} not connected")));
                                let _ = reply.send(res);
                            }
                            SwarmCommand::Shutdown => {
                                info!("libp2p swarm shutting down");
                                break;
                            }
                        }
                    }
                    event = swarm.select_next_some() => {
                        match event {
                            SwarmEvent::NewListenAddr { address, .. } => {
                                info!("Listening on {address}/p2p/{local_peer_id}");
                                addrs_bg.lock().unwrap().push(address);
                            }
                            SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } => {
                                let is_relayed = endpoint.get_remote_address().to_string().contains("/p2p-circuit");
                                let mut map = peers_bg.lock().unwrap();
                                let entry = map.entry(peer_id).or_insert_with(|| PeerInfo {
                                    device_id: DeviceId(peer_id.to_string()),
                                    peer_id: peer_id.to_string(),
                                    addresses: vec![],
                                    state: ConnState::Connected,
                                    last_seen: now_secs(),
                                    is_relayed,
                                });
                                entry.state = ConnState::Connected;
                                entry.last_seen = now_secs();
                                entry.is_relayed = is_relayed;
                                let addr_str = endpoint.get_remote_address().to_string();
                                if !entry.addresses.contains(&addr_str) {
                                    entry.addresses.push(addr_str);
                                }
                                drop(map);

                                if let Some(waiters) = pending_dials.remove(&peer_id) {
                                    for w in waiters {
                                        let _ = w.send(Ok(peer_id));
                                    }
                                }
                                for (_, w) in pending_addr_dials.drain(..) {
                                    let _ = w.send(Ok(peer_id));
                                }
                            }
                            SwarmEvent::ConnectionClosed { peer_id, num_established, .. } => {
                                if num_established == 0 {
                                    if let Some(entry) = peers_bg.lock().unwrap().get_mut(&peer_id) {
                                        entry.state = ConnState::Disconnected;
                                        entry.last_seen = now_secs();
                                    }
                                }
                            }
                            SwarmEvent::OutgoingConnectionError {
                                peer_id,
                                error,
                                ..
                            } => {
                                if let Some(pid) = peer_id {
                                    if let Some(waiters) = pending_dials.remove(&pid) {
                                        let msg = format!("Connection error to {pid}: {error}");
                                        for w in waiters {
                                            let _ = w.send(Err(Error::Network(msg.clone())));
                                        }
                                    }
                                } else if !pending_addr_dials.is_empty() {
                                    let msg = format!("Connection error: {error}");
                                    for (_, w) in pending_addr_dials.drain(..) {
                                        let _ = w.send(Err(Error::Network(msg.clone())));
                                    }
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::Mdns(mdns::Event::Discovered(list))) => {
                                let mut map = peers_bg.lock().unwrap();
                                for (peer_id, multiaddr) in list {
                                    debug!("mDNS discovered peer {peer_id} at {multiaddr}");
                                    swarm.add_peer_address(peer_id, multiaddr.clone());
                                    let entry = map.entry(peer_id).or_insert_with(|| PeerInfo {
                                        device_id: DeviceId(peer_id.to_string()),
                                        peer_id: peer_id.to_string(),
                                        addresses: vec![],
                                        state: ConnState::Discovering,
                                        last_seen: now_secs(),
                                        is_relayed: false,
                                    });
                                    entry.last_seen = now_secs();
                                    let addr_str = multiaddr.to_string();
                                    if !entry.addresses.contains(&addr_str) {
                                        entry.addresses.push(addr_str);
                                    }
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::Mdns(mdns::Event::Expired(list))) => {
                                let mut map = peers_bg.lock().unwrap();
                                for (peer_id, multiaddr) in list {
                                    if let Some(entry) = map.get_mut(&peer_id) {
                                        let addr_str = multiaddr.to_string();
                                        entry.addresses.retain(|a| a != &addr_str);
                                    }
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. })) => {
                                debug!("Identified {peer_id}: {}", info.agent_version);
                                for addr in info.listen_addrs {
                                    swarm.add_peer_address(peer_id, addr);
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::RequestResponse(
                                request_response::Event::Message { peer, message, .. }
                            )) => {
                                match message {
                                    request_response::Message::Request { request, channel, .. } => {
                                        let handler = handler.clone();
                                        let resp_tx = resp_tx.clone();
                                        tokio::spawn(async move {
                                            let response = handler(peer, request).await;
                                            let _ = resp_tx.send((channel, response)).await;
                                        });
                                    }
                                    request_response::Message::Response { request_id, response } => {
                                        if let Some(reply) = pending_outbound.remove(&request_id) {
                                            let _ = reply.send(Ok(response));
                                        }
                                    }
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::RequestResponse(
                                request_response::Event::OutboundFailure { request_id, error, .. }
                            )) => {
                                if let Some(reply) = pending_outbound.remove(&request_id) {
                                    let _ = reply.send(Err(Error::Network(format!("Outbound request failed: {error}"))));
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::RequestResponse(
                                request_response::Event::InboundFailure { peer, error, .. }
                            )) => {
                                warn!("Inbound request failure from {peer}: {error}");
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::Coord(
                                request_response::Event::Message {
                                    message: request_response::Message::Response { request_id, response },
                                    ..
                                }
                            )) => {
                                if let Some(reply) = pending_coord.remove(&request_id) {
                                    let _ = reply.send(Ok(response));
                                }
                            }
                            SwarmEvent::Behaviour(P2pBehaviourEvent::Coord(
                                request_response::Event::OutboundFailure { request_id, error, .. }
                            )) => {
                                if let Some(reply) = pending_coord.remove(&request_id) {
                                    let _ = reply.send(Err(Error::Network(format!("Coordinator request failed: {error}"))));
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        Ok(Self {
            local_peer_id,
            cmd_tx,
            peers,
            listen_addrs: active_addrs,
            config,
        })
    }

    pub fn local_peer_id(&self) -> PeerId {
        self.local_peer_id
    }

    pub fn listen_addrs(&self) -> Vec<Multiaddr> {
        self.listen_addrs.lock().unwrap().clone()
    }

    /// Wait until at least one listen address is bound (or timeout).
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

    /// Dynamically add a listen address (e.g., `/ip4/.../p2p/<server>/p2p-circuit` for Relay reservation).
    /// Returns `Ok(true)` if newly added, `Ok(false)` if already listening on `addr`.
    pub async fn listen_on(&self, addr: Multiaddr) -> Result<bool> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(SwarmCommand::ListenOn {
                addr,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::Network("Swarm task closed".into()))?;
        reply_rx
            .await
            .map_err(|_| Error::Network("ListenOn reply dropped".into()))?
    }

    /// Wait until a Circuit Relay v2 `/p2p-circuit` listen address is active (or timeout).
    pub async fn wait_for_relay_listener(&self, timeout: Duration) -> bool {
        let start = tokio::time::Instant::now();
        loop {
            let has_circuit = self
                .listen_addrs()
                .iter()
                .any(|a| a.to_string().contains("/p2p-circuit"));
            if has_circuit {
                return true;
            }
            if start.elapsed() >= timeout {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Send a coordinator request (`/p2psync/coord/1.0.0`) to `p2psync-server`.
    pub async fn send_coord_request(
        &self,
        server_peer_id: PeerId,
        req: CoordRequest,
    ) -> Result<CoordResponse> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(SwarmCommand::SendCoordRequest {
                peer_id: server_peer_id,
                req: Box::new(req),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::Network("Swarm task closed".into()))?;

        tokio::time::timeout(Duration::from_secs(30), reply_rx)
            .await
            .map_err(|_| Error::Network("Coordinator request timed out".into()))?
            .map_err(|_| Error::Network("Coordinator response channel dropped".into()))?
    }

    /// Dial a peer by Multiaddr (e.g. `/ip4/127.0.0.1/tcp/4001/p2p/<peer_id>`).
    pub async fn dial(&self, addr: Multiaddr) -> Result<PeerId> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(SwarmCommand::Dial {
                addr,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::Network("Swarm task closed".into()))?;

        let timeout = Duration::from_secs(self.config.connect_timeout_secs.max(5));
        tokio::time::timeout(timeout, reply_rx)
            .await
            .map_err(|_| Error::Network("Dial timed out".into()))?
            .map_err(|_| Error::Network("Dial reply dropped".into()))?
    }

    /// Send a protocol `Message` to a connected peer and await its response.
    pub async fn send_request(&self, peer_id: PeerId, msg: Message) -> Result<Message> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(SwarmCommand::SendRequest {
                peer_id,
                msg: Box::new(msg),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::Network("Swarm task closed".into()))?;

        tokio::time::timeout(Duration::from_secs(60), reply_rx)
            .await
            .map_err(|_| Error::Network("Request timed out".into()))?
            .map_err(|_| Error::Network("Response channel dropped".into()))?
    }

    pub fn list_peers(&self) -> Vec<PeerInfo> {
        self.peers.lock().unwrap().values().cloned().collect()
    }

    pub async fn disconnect_peer(&self, peer_id: PeerId) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(SwarmCommand::Disconnect {
                peer_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::Network("Swarm task closed".into()))?;
        reply_rx
            .await
            .map_err(|_| Error::Network("Disconnect reply dropped".into()))?
    }

    pub async fn shutdown(&self) {
        let _ = self.cmd_tx.send(SwarmCommand::Shutdown).await;
    }
}

/// Spawn a standalone Circuit Relay v2 server node (for NAT traversal).
pub async fn spawn_relay_server(
    keypair: Keypair,
    listen_addrs: Vec<Multiaddr>,
) -> Result<(PeerId, Arc<Mutex<Vec<Multiaddr>>>, mpsc::Sender<()>)> {
    let local_peer_id = keypair.public().to_peer_id();
    let mut swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .map_err(|e| Error::Network(format!("Relay TCP error: {e}")))?
        .with_quic()
        .with_behaviour(|kp| {
            let pid = kp.public().to_peer_id();
            Ok(RelayServerBehaviour {
                relay: relay::Behaviour::new(pid, relay::Config::default()),
                identify: identify::Behaviour::new(identify::Config::new(
                    "/p2psync/relay/1.0.0".to_string(),
                    kp.public(),
                )),
                ping: ping::Behaviour::new(ping::Config::default()),
            })
        })
        .map_err(|e| Error::Network(format!("Relay behaviour error: {e}")))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(300)))
        .build();

    for addr in listen_addrs {
        swarm
            .listen_on(addr.clone())
            .map_err(|e| Error::Network(format!("Relay listen error on {addr}: {e}")))?;
    }

    let addrs = Arc::new(Mutex::new(Vec::new()));
    let addrs_bg = addrs.clone();
    let (stop_tx, mut stop_rx) = mpsc::channel::<()>(1);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.recv() => {
                    info!("Relay server stopping");
                    break;
                }
                event = swarm.select_next_some() => {
                    if let SwarmEvent::NewListenAddr { address, .. } = event {
                        info!("Relay listening on {address}/p2p/{local_peer_id}");
                        addrs_bg.lock().unwrap().push(address);
                    }
                }
            }
        }
    });

    Ok((local_peer_id, addrs, stop_tx))
}

fn extract_peer_id(addr: &Multiaddr) -> Option<PeerId> {
    addr.iter()
        .filter_map(|p| match p {
            Protocol::P2p(pid) => Some(pid),
            _ => None,
        })
        .last()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
