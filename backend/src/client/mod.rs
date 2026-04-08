pub mod handlers;
pub mod nat_detector;
pub mod stats;

use crate::protocol::*;
use crate::tun_device::TunDevice;
use anyhow::Result;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};

use handlers::*;
use nat_detector::detect_nat_type;
use stats::{LogBuffer, TrafficStats};

#[derive(Debug, Clone)]
pub struct RemotePeer {
    pub nickname: String,
    pub virtual_ip: String,
    pub public_addr: Option<SocketAddr>,
    pub punched: bool,
    pub last_seen: std::time::Instant,
    pub latency_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ConnectionStatus {
    Disconnected,
    Connecting,
    Connected,
    Error(String),
}

impl std::fmt::Display for ConnectionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disconnected => write!(f, "Disconnected"),
            Self::Connecting => write!(f, "Connecting..."),
            Self::Connected => write!(f, "Connected"),
            Self::Error(e) => write!(f, "Error: {}", e),
        }
    }
}

pub struct ClientState {
    pub nickname: String,
    pub server_addr: SocketAddr,
    pub virtual_ip: String,
    pub status: ConnectionStatus,
    pub peers: HashMap<String, RemotePeer>,
    pub logs: LogBuffer,
    pub stats: TrafficStats,
    pub running: bool,
    pub selected_peer_idx: usize,
    pub punch_timestamps: HashMap<String, std::time::Instant>,
    pub tun_enabled: bool,
    pub relay_mode: HashMap<String, bool>,
    pub relay_rate_limited: bool,
    pub relay_dropped_bytes: u64,
    pub nat_type: NatType,
    pub primary_observed_addr: Option<String>,
    pub secondary_observed_addr: Option<String>,
}

impl ClientState {
    pub fn new(nickname: String, server_addr: SocketAddr) -> Self {
        Self {
            nickname,
            server_addr,
            virtual_ip: String::new(),
            status: ConnectionStatus::Disconnected,
            peers: HashMap::new(),
            logs: LogBuffer::new(),
            stats: TrafficStats::new(),
            running: true,
            selected_peer_idx: 0,
            punch_timestamps: HashMap::new(),
            tun_enabled: false,
            relay_mode: HashMap::new(),
            relay_rate_limited: false,
            relay_dropped_bytes: 0,
            nat_type: NatType::Unknown,
            primary_observed_addr: None,
            secondary_observed_addr: None,
        }
    }

    pub fn add_log(&mut self, msg: &str) {
        self.logs.add(msg);
    }

    pub fn sorted_peers(&self) -> Vec<&RemotePeer> {
        let mut peers: Vec<&RemotePeer> = self.peers.values().collect();
        peers.sort_by(|a, b| a.virtual_ip.cmp(&b.virtual_ip));
        peers
    }

    pub fn total_bytes_in(&self) -> u64 {
        self.stats.total_bytes_in
    }

    pub fn total_bytes_out(&self) -> u64 {
        self.stats.total_bytes_out
    }

    pub fn traffic_per_min(&self) -> f64 {
        self.stats.traffic_per_min
    }

    pub fn add_incoming_bytes(&mut self, bytes: usize) {
        self.stats.add_incoming(bytes);
    }

    pub fn add_outgoing_bytes(&mut self, bytes: usize) {
        self.stats.add_outgoing(bytes);
    }
}

pub type SharedClientState = Arc<Mutex<ClientState>>;

pub async fn retry_with_timeout<F, Fut, T, E>(
    max_attempts: u32,
    timeout_ms: u64,
    mut f: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let mut last_error = None;

    for _ in 0..max_attempts {
        match tokio::time::timeout(Duration::from_millis(timeout_ms), f()).await {
            Ok(Ok(result)) => return Ok(result),
            Ok(Err(e)) => last_error = Some(e),
            Err(_) => continue,
        }
    }

    Err(last_error.unwrap())
}

pub async fn retry_with_interval<F, Fut, T>(
    max_attempts: u32,
    interval_ms: u64,
    mut f: F,
) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    for attempt in 0..max_attempts {
        if let Some(result) = f().await {
            return Some(result);
        }
        if attempt < max_attempts - 1 {
            tokio::time::sleep(Duration::from_millis(interval_ms)).await;
        }
    }
    None
}

pub async fn wait_for_condition<F, Fut>(
    timeout_ms: u64,
    poll_interval_ms: u64,
    mut condition: F,
) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = std::time::Instant::now();
    let timeout_duration = Duration::from_millis(timeout_ms);

    loop {
        if condition().await {
            return true;
        }
        if start.elapsed() >= timeout_duration {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(poll_interval_ms)).await;
    }
}

pub async fn run_client(state: SharedClientState) -> Result<()> {
    let socket = Arc::new(UdpSocket::bind("0.0.0.0:0").await?);

    let server_addr = {
        let s = state.lock().await;
        s.server_addr
    };

    {
        let nickname = {
            let s = state.lock().await;
            s.nickname.clone()
        };
        let register_msg = encode_message(
            MsgType::Register,
            &Payload::Register { nickname },
        )?;
        socket.send_to(&register_msg, server_addr).await?;
        let mut s = state.lock().await;
        s.status = ConnectionStatus::Connecting;
        s.add_log(&format!("Connecting to server {}...", server_addr));
    }

    let tun_device = Arc::new(Mutex::new(None::<TunDevice>));

    let socket_nat = socket.clone();
    let state_nat = state.clone();
    tokio::spawn(async move {
        detect_nat_type(&socket_nat, &state_nat).await;
    });

    let socket_hb = socket.clone();
    let state_hb = state.clone();
    tokio::spawn(async move {
        heartbeat_sender(&socket_hb, &state_hb).await;
    });

    let state_tc = state.clone();
    tokio::spawn(async move {
        traffic_calculator(state_tc).await;
    });

    let socket_tun = socket.clone();
    let state_tun = state.clone();
    let tun_device_reader = tun_device.clone();
    tokio::spawn(async move {
        tun_reader(&socket_tun, &state_tun, &tun_device_reader).await;
    });

    let mut buf = [0u8; MAX_PACKET_SIZE];

    loop {
        {
            let s = state.lock().await;
            if !s.running {
                let vip = s.virtual_ip.clone();
                drop(s);
                if !vip.is_empty() {
                    if let Ok(disc_msg) = encode_message(
                        MsgType::Disconnect,
                        &Payload::Disconnect { vip },
                    ) {
                        let _ = socket.send_to(&disc_msg, server_addr).await;
                    }
                }
                break;
            }
        }

        let recv_result = tokio::time::timeout(
            Duration::from_millis(100),
            socket.recv_from(&mut buf),
        )
        .await;

        let (len, addr) = match recv_result {
            Ok(Ok((len, addr))) => (len, addr),
            Ok(Err(e)) => {
                let mut s = state.lock().await;
                s.add_log(&format!("Recv error: {}", e));
                continue;
            }
            Err(_) => continue,
        };

        {
            let mut s = state.lock().await;
            s.add_incoming_bytes(len);
        }

        let packet = buf[..len].to_vec();
        let socket_clone = socket.clone();
        let state_clone = state.clone();
        let tun_clone = tun_device.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_client_packet(&socket_clone, &state_clone, &tun_clone, &packet, addr).await
            {
                let mut s = state_clone.lock().await;
                s.add_log(&format!("Packet error: {}", e));
            }
        });
    }

    Ok(())
}

async fn handle_client_packet(
    socket: &UdpSocket,
    state: &SharedClientState,
    tun_device: &Arc<Mutex<Option<TunDevice>>>,
    packet: &[u8],
    addr: SocketAddr,
) -> Result<()> {
    let (msg_type, payload) = decode_message(packet)?;

    match (msg_type, payload) {
        (MsgType::RegisterAck, Payload::RegisterAck { virtual_ip, success, message }) => {
            handle_register_ack(socket, state, tun_device, virtual_ip, success, message).await
        }
        (MsgType::PeerList, Payload::PeerList { peers }) => {
            handle_peer_list(socket, state, tun_device, peers).await
        }
        (MsgType::PunchNotify, Payload::PunchNotify { peer_nickname, peer_vip, peer_addr }) => {
            handle_punch_notify(socket, state, tun_device, peer_nickname, peer_vip, peer_addr).await
        }
        (MsgType::Punch, Payload::Punch { from_vip }) => {
            handle_punch(socket, state, tun_device, from_vip, addr).await
        }
        (MsgType::PunchAck, Payload::PunchAck { from_vip }) => {
            handle_punch_ack(socket, state, tun_device, from_vip, addr).await
        }
        (MsgType::Data, Payload::Data { from_vip, to_vip, data }) => {
            handle_data(socket, state, tun_device, from_vip, to_vip, data).await
        }
        (MsgType::HeartbeatAck, Payload::HeartbeatAck) => {
            Ok(())
        }
        (MsgType::NatDetectResult, Payload::NatDetectResult { observed_addr }) => {
            handle_nat_detect_result(socket, state, tun_device, observed_addr).await
        }
        _ => {
            handle_unknown_message(socket, state, tun_device, addr).await
        }
    }
}

async fn heartbeat_sender(socket: &UdpSocket, state: &SharedClientState) {
    let mut tick = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
    let mut signaling_limiter = RateLimiter::new_client_signaling();

    loop {
        tick.tick().await;

        let (running, vip, server_addr) = {
            let s = state.lock().await;
            (s.running, s.virtual_ip.clone(), s.server_addr)
        };

        if !running {
            break;
        }

        if vip.is_empty() {
            continue;
        }

        if let Ok(hb) = encode_heartbeat(&vip) {
            if !signaling_limiter.try_consume(hb.len()) {
                let mut s = state.lock().await;
                s.add_log("Heartbeat skipped: signaling rate limit reached");
                continue;
            }
            if let Ok(_) = socket.send_to(&hb, server_addr).await {
                let mut s = state.lock().await;
                s.add_outgoing_bytes(hb.len());
            }
        }
    }
}

async fn traffic_calculator(state: SharedClientState) {
    let mut tick = interval(Duration::from_secs(60));
    let mut last_total: u64 = 0;

    loop {
        tick.tick().await;

        let mut s = state.lock().await;
        if !s.running {
            break;
        }

        let current_total = s.total_bytes_in() + s.total_bytes_out();
        let diff = current_total - last_total;
        s.stats.traffic_per_min = diff as f64 / 1024.0;
        last_total = current_total;
    }
}

async fn tun_reader(
    socket: &UdpSocket,
    state: &SharedClientState,
    tun_device: &Arc<Mutex<Option<TunDevice>>>,
) {
    let mut relay_rate_limiter = RateLimiter::new_relay();

    loop {
        {
            let s = state.lock().await;
            if !s.running {
                break;
            }
        }

        tokio::time::sleep(Duration::from_millis(10)).await;

        let tun_lock = tun_device.lock().await;
        let tun = match tun_lock.as_ref() {
            Some(t) => t,
            None => continue,
        };

        let packet = match tun.read_packet().await {
            Ok(p) => p,
            Err(_) => continue,
        };

        drop(tun_lock);

        let (_src_ip, dst_ip) = match TunDevice::parse_ipv4_packet(&packet) {
            Some(ips) => ips,
            None => continue,
        };

        let dst_vip = dst_ip.to_string();

        let (peer_addr, use_relay, server_addr) = {
            let s = state.lock().await;
            let peer = s.peers.get(&dst_vip);
            let use_relay = s.relay_mode.get(&dst_vip).copied().unwrap_or(false);
            
            if let Some(p) = peer {
                if p.punched && !use_relay {
                    (p.public_addr, false, s.server_addr)
                } else {
                    (None, true, s.server_addr)
                }
            } else {
                (None, false, s.server_addr)
            }
        };

        let my_vip = {
            let s = state.lock().await;
            s.virtual_ip.clone()
        };

        let data_msgs = match encode_data_message(&my_vip, &dst_vip, &packet) {
            Ok(msgs) => msgs,
            Err(_) => continue,
        };

        for data_msg in data_msgs {
            if let Some(addr) = peer_addr {
                if let Ok(_) = socket.send_to(&data_msg, addr).await {
                    let mut s = state.lock().await;
                    s.add_outgoing_bytes(data_msg.len());
                }
            } else if use_relay {
                if !relay_rate_limiter.try_consume(data_msg.len()) {
                    let mut s = state.lock().await;
                    s.relay_rate_limited = true;
                    s.relay_dropped_bytes = relay_rate_limiter.dropped_bytes;
                    continue;
                }
                {
                    let mut s = state.lock().await;
                    s.relay_rate_limited = false;
                }
                if let Ok(_) = socket.send_to(&data_msg, server_addr).await {
                    let mut s = state.lock().await;
                    s.add_outgoing_bytes(data_msg.len());
                }
            }
        }
    }
}
