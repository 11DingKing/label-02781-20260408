use crate::protocol::*;
use crate::tun_device::TunDevice;
use anyhow::Result;
use chrono::Local;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};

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
    pub logs: Vec<String>,
    pub total_bytes_in: u64,
    pub total_bytes_out: u64,
    pub running: bool,
    pub traffic_per_min: f64,
    pub selected_peer_idx: usize,
    pub punch_timestamps: HashMap<String, std::time::Instant>,
    pub tun_enabled: bool,
    pub relay_mode: HashMap<String, bool>,
    pub relay_rate_limited: bool,
    pub relay_dropped_bytes: u64,
    pub nat_type: NatType,
    /// Observed public address from primary socket (set during NAT detection)
    pub primary_observed_addr: Option<String>,
    /// Observed public address from secondary socket (set during NAT detection)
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
            logs: Vec::new(),
            total_bytes_in: 0,
            total_bytes_out: 0,
            running: true,
            traffic_per_min: 0.0,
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
        let ts = Local::now().format("%H:%M:%S").to_string();
        let entry = format!("[{}] {}", ts, msg);
        self.logs.push(entry);
        if self.logs.len() > 200 {
            self.logs.drain(0..self.logs.len() - 200);
        }
    }

    pub fn sorted_peers(&self) -> Vec<&RemotePeer> {
        let mut peers: Vec<&RemotePeer> = self.peers.values().collect();
        peers.sort_by(|a, b| a.virtual_ip.cmp(&b.virtual_ip));
        peers
    }
}

pub type SharedClientState = Arc<Mutex<ClientState>>;

pub async fn run_client(state: SharedClientState) -> Result<()> {
    let socket = Arc::new(UdpSocket::bind("0.0.0.0:0").await?);

    let server_addr = {
        let s = state.lock().await;
        s.server_addr
    };

    // Register with server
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

    // Spawn NAT type detection (runs in background, updates state.nat_type)
    let socket_nat = socket.clone();
    let state_nat = state.clone();
    tokio::spawn(async move {
        detect_nat_type(&socket_nat, &state_nat).await;
    });

    // Spawn heartbeat sender
    let socket_hb = socket.clone();
    let state_hb = state.clone();
    tokio::spawn(async move {
        heartbeat_sender(&socket_hb, &state_hb).await;
    });

    // Spawn traffic calculator
    let state_tc = state.clone();
    tokio::spawn(async move {
        traffic_calculator(state_tc).await;
    });

    // Spawn TUN reader
    let socket_tun = socket.clone();
    let state_tun = state.clone();
    let tun_device_reader = tun_device.clone();
    tokio::spawn(async move {
        tun_reader(&socket_tun, &state_tun, &tun_device_reader).await;
    });

    // Main receive loop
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
            s.total_bytes_in += len as u64;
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
            let mut s = state.lock().await;
            if success {
                s.virtual_ip = virtual_ip.clone();
                s.status = ConnectionStatus::Connected;
                s.add_log(&format!("Registered: {}", message));
                
                drop(s);
                match TunDevice::create(&virtual_ip, "255.255.255.0").await {
                    Ok(tun) => {
                        let mut tun_lock = tun_device.lock().await;
                        *tun_lock = Some(tun);
                        let mut s = state.lock().await;
                        s.tun_enabled = true;
                        s.add_log(&format!("TUN device created: {}/24", virtual_ip));
                    }
                    Err(e) => {
                        let mut s = state.lock().await;
                        s.add_log(&format!("TUN creation failed: {} (need root/admin)", e));
                        s.tun_enabled = false;
                    }
                }
            } else {
                s.status = ConnectionStatus::Error(message.clone());
                s.add_log(&format!("Registration failed: {}", message));
            }
        }
        (MsgType::PeerList, Payload::PeerList { peers }) => {
            let mut s = state.lock().await;
            let my_vip = s.virtual_ip.clone();

            let mut new_peers = HashMap::new();
            for p in peers {
                if p.virtual_ip == my_vip {
                    continue;
                }
                let existing = s.peers.get(&p.virtual_ip);
                let punched = existing.map(|e| e.punched).unwrap_or(false);
                let public_addr = existing.and_then(|e| e.public_addr);
                let latency_ms = existing.and_then(|e| e.latency_ms);

                new_peers.insert(
                    p.virtual_ip.clone(),
                    RemotePeer {
                        nickname: p.nickname,
                        virtual_ip: p.virtual_ip,
                        public_addr,
                        punched,
                        last_seen: std::time::Instant::now(),
                        latency_ms,
                    },
                );
            }
            s.peers = new_peers;
            s.add_log("Peer list updated");
        }
        (MsgType::PunchNotify, Payload::PunchNotify { peer_nickname, peer_vip, peer_addr }) => {
            let peer_socket_addr: SocketAddr = peer_addr.parse()?;

            {
                let mut s = state.lock().await;
                s.add_log(&format!(
                    "Punch notify: {} ({}) at {}",
                    peer_nickname, peer_vip, peer_addr
                ));

                if let Some(peer) = s.peers.get_mut(&peer_vip) {
                    peer.public_addr = Some(peer_socket_addr);
                }
            }

            // Check NAT type before attempting punch
            let nat_type = {
                let s = state.lock().await;
                s.nat_type.clone()
            };

            if nat_type == NatType::Symmetric {
                // Symmetric NAT detected — skip punch, go directly to relay
                let mut s = state.lock().await;
                s.relay_mode.insert(peer_vip.clone(), true);
                s.add_log(&format!(
                    "Symmetric NAT (STUN-detected): {} will use relay mode",
                    peer_nickname
                ));
                return Ok(());
            }

            let my_vip = {
                let s = state.lock().await;
                s.virtual_ip.clone()
            };

            // Attempt punch (NAT is Cone or Unknown — worth trying)
            for i in 0..NAT_PUNCH_ATTEMPTS {
                let punch_msg = encode_message(
                    MsgType::Punch,
                    &Payload::Punch {
                        from_vip: my_vip.clone(),
                    },
                )?;
                socket.send_to(&punch_msg, peer_socket_addr).await?;
                {
                    let mut s = state.lock().await;
                    s.total_bytes_out += punch_msg.len() as u64;
                    if i == 0 {
                        s.punch_timestamps
                            .insert(peer_vip.clone(), std::time::Instant::now());
                    }
                }
                tokio::time::sleep(Duration::from_millis(NAT_PUNCH_INTERVAL_MS)).await;
            }

            tokio::time::sleep(Duration::from_secs(NAT_PUNCH_WAIT_SECS)).await;
            {
                let mut s = state.lock().await;
                if let Some(peer) = s.peers.get(&peer_vip) {
                    if !peer.punched {
                        s.relay_mode.insert(peer_vip.clone(), true);
                        s.add_log(&format!(
                            "Punch timeout for {}, using relay mode",
                            peer_nickname
                        ));
                    }
                }
            }
        }
        (MsgType::Punch, Payload::Punch { from_vip }) => {
            let my_vip = {
                let s = state.lock().await;
                s.virtual_ip.clone()
            };

            let ack = encode_message(
                MsgType::PunchAck,
                &Payload::PunchAck {
                    from_vip: my_vip,
                },
            )?;
            socket.send_to(&ack, addr).await?;

            let mut s = state.lock().await;
            s.total_bytes_out += ack.len() as u64;

            if let Some(peer) = s.peers.get_mut(&from_vip) {
                peer.public_addr = Some(addr);
                if !peer.punched {
                    peer.punched = true;
                    let nick = peer.nickname.clone();
                    s.relay_mode.insert(from_vip.clone(), false);
                    s.add_log(&format!("Punch from {} successful!", nick));
                }
            }
        }
        (MsgType::PunchAck, Payload::PunchAck { from_vip }) => {
            let mut s = state.lock().await;
            let latency = s.punch_timestamps.get(&from_vip).map(|ts| ts.elapsed().as_millis() as u64);
            if let Some(peer) = s.peers.get_mut(&from_vip) {
                peer.public_addr = Some(addr);
                if !peer.punched {
                    peer.punched = true;
                    peer.latency_ms = latency;
                    let nick = peer.nickname.clone();
                    s.relay_mode.insert(from_vip.clone(), false);
                    if let Some(lat) = latency {
                        s.add_log(&format!("Punch to {} successful! Latency: {}ms", nick, lat));
                    } else {
                        s.add_log(&format!("Punch to {} successful!", nick));
                    }
                }
            }
        }
        (MsgType::Data, Payload::Data { from_vip, to_vip, data }) => {
            let my_vip = {
                let s = state.lock().await;
                s.virtual_ip.clone()
            };

            if to_vip == my_vip {
                let tun_lock = tun_device.lock().await;
                if let Some(tun) = tun_lock.as_ref() {
                    if let Err(e) = tun.write_packet(&data).await {
                        let mut s = state.lock().await;
                        s.add_log(&format!("TUN write error: {}", e));
                    }
                } else {
                    let mut s = state.lock().await;
                    s.add_log(&format!(
                        "Data from {}: {} bytes (TUN not available)",
                        from_vip,
                        data.len()
                    ));
                }
            }
        }
        (MsgType::HeartbeatAck, Payload::HeartbeatAck) => {}
        (MsgType::NatDetectResult, Payload::NatDetectResult { observed_addr }) => {
            // This is handled by detect_nat_type directly via its own recv loop,
            // but if it arrives on the main socket, store it for reference
            let mut s = state.lock().await;
            s.add_log(&format!("NAT detect result (main): observed {}", observed_addr));
            if s.primary_observed_addr.is_none() {
                s.primary_observed_addr = Some(observed_addr);
            }
        }
        _ => {
            let mut s = state.lock().await;
            s.add_log(&format!("Unknown message from {}", addr));
        }
    }

    Ok(())
}

/// STUN-like NAT type detection.
///
/// Sends NatDetect from two different local ports to the signaling server.
/// The server echoes back the observed public address for each.
/// If the observed addresses differ (different external port mapping),
/// the NAT is Symmetric. If they match, it's a Cone-type NAT (punchable).
///
/// This is a proper two-phase STUN binding approach:
/// 1. Send NatDetect from the main socket → server reports observed addr A
/// 2. Send NatDetect from a secondary socket → server reports observed addr B
/// 3. Compare A and B: same = Cone NAT, different = Symmetric NAT
async fn detect_nat_type(primary_socket: &UdpSocket, state: &SharedClientState) {
    // Wait for registration to complete (need VIP)
    let (server_addr, vip) = loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let s = state.lock().await;
        if !s.running {
            return;
        }
        if !s.virtual_ip.is_empty() && s.status == ConnectionStatus::Connected {
            break (s.server_addr, s.virtual_ip.clone());
        }
    };

    {
        let mut s = state.lock().await;
        s.add_log("Starting STUN-based NAT type detection...");
    }

    // Phase 1: Send NatDetect from primary socket
    let detect_msg = match encode_message(
        MsgType::NatDetect,
        &Payload::NatDetect { vip: vip.clone() },
    ) {
        Ok(msg) => msg,
        Err(_) => return,
    };

    if primary_socket.send_to(&detect_msg, server_addr).await.is_err() {
        return;
    }

    // Wait for NatDetectResult on primary socket
    // The main recv loop might consume it, so we also check state
    let primary_addr = {
        let mut result = None;

        // Try to receive directly, with timeout
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            // Check if main loop already stored it
            {
                let s = state.lock().await;
                if let Some(ref addr) = s.primary_observed_addr {
                    result = Some(addr.clone());
                    break;
                }
            }
        }

        // If not received via main loop, send again and try harder
        if result.is_none() {
            let _ = primary_socket.send_to(&detect_msg, server_addr).await;
            match tokio::time::timeout(
                Duration::from_millis(NAT_DETECT_TIMEOUT_MS),
                async {
                    loop {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        let s = state.lock().await;
                        if let Some(ref addr) = s.primary_observed_addr {
                            return Some(addr.clone());
                        }
                    }
                },
            )
            .await
            {
                Ok(Some(addr)) => result = Some(addr),
                _ => {}
            }
        }

        result
    };

    let primary_addr = match primary_addr {
        Some(addr) => addr,
        None => {
            let mut s = state.lock().await;
            s.nat_type = NatType::Unknown;
            s.add_log("NAT detection: no response from server (primary), type unknown");
            return;
        }
    };

    // Phase 2: Send NatDetect from a SECONDARY socket (different local port)
    let secondary_socket = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => s,
        Err(_) => {
            let mut s = state.lock().await;
            s.nat_type = NatType::Unknown;
            s.add_log("NAT detection: failed to bind secondary socket");
            return;
        }
    };

    if secondary_socket.send_to(&detect_msg, server_addr).await.is_err() {
        let mut s = state.lock().await;
        s.nat_type = NatType::Unknown;
        s.add_log("NAT detection: failed to send from secondary socket");
        return;
    }

    // Receive NatDetectResult on secondary socket
    let secondary_addr = {
        let mut buf = [0u8; MAX_PACKET_SIZE];
        match tokio::time::timeout(
            Duration::from_millis(NAT_DETECT_TIMEOUT_MS),
            secondary_socket.recv_from(&mut buf),
        )
        .await
        {
            Ok(Ok((len, _))) => {
                if let Ok((MsgType::NatDetectResult, Payload::NatDetectResult { observed_addr })) =
                    decode_message(&buf[..len])
                {
                    Some(observed_addr)
                } else {
                    None
                }
            }
            _ => None,
        }
    };

    let secondary_addr = match secondary_addr {
        Some(addr) => addr,
        None => {
            let mut s = state.lock().await;
            s.nat_type = NatType::Unknown;
            s.add_log("NAT detection: no response from server (secondary), type unknown");
            return;
        }
    };

    // Phase 3: Compare observed addresses
    // Parse to extract IP and port separately
    let primary_parsed: Option<SocketAddr> = primary_addr.parse().ok();
    let secondary_parsed: Option<SocketAddr> = secondary_addr.parse().ok();

    let nat_type = match (primary_parsed, secondary_parsed) {
        (Some(p), Some(s)) => {
            if p.ip() != s.ip() {
                // Different IPs — very unusual, treat as Symmetric
                NatType::Symmetric
            } else if p.port() == s.port() {
                // Same IP, same port mapping → Cone NAT (punchable)
                NatType::Cone
            } else {
                // Same IP, different port mapping → Symmetric NAT
                NatType::Symmetric
            }
        }
        _ => NatType::Unknown,
    };

    {
        let mut s = state.lock().await;
        s.secondary_observed_addr = Some(secondary_addr.clone());
        s.nat_type = nat_type.clone();
        match &nat_type {
            NatType::Cone => {
                s.add_log(&format!(
                    "NAT type: Cone (punchable) — primary={}, secondary={}",
                    primary_addr, secondary_addr
                ));
            }
            NatType::Symmetric => {
                s.add_log(&format!(
                    "NAT type: Symmetric (relay only) — primary={}, secondary={} (port changed!)",
                    primary_addr, secondary_addr
                ));
            }
            NatType::Unknown => {
                s.add_log("NAT type: Unknown (detection inconclusive)");
            }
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
            // Rate-limit outgoing signaling (heartbeat) to 3KB/min
            if !signaling_limiter.try_consume(hb.len()) {
                let mut s = state.lock().await;
                s.add_log("Heartbeat skipped: signaling rate limit reached");
                continue;
            }
            if let Ok(_) = socket.send_to(&hb, server_addr).await {
                let mut s = state.lock().await;
                s.total_bytes_out += hb.len() as u64;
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

        let current_total = s.total_bytes_in + s.total_bytes_out;
        let diff = current_total - last_total;
        s.traffic_per_min = diff as f64 / 1024.0;
        last_total = current_total;
    }
}

async fn tun_reader(
    socket: &UdpSocket,
    state: &SharedClientState,
    tun_device: &Arc<Mutex<Option<TunDevice>>>,
) {
    // Rate limiter only for relay traffic — P2P direct is unlimited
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

        // Use encode_data_message which handles fragmentation for oversized packets
        let data_msgs = match encode_data_message(&my_vip, &dst_vip, &packet) {
            Ok(msgs) => msgs,
            Err(_) => continue,
        };

        for data_msg in data_msgs {
            if let Some(addr) = peer_addr {
                // P2P direct — no rate limit, game data flows freely
                if let Ok(_) = socket.send_to(&data_msg, addr).await {
                    let mut s = state.lock().await;
                    s.total_bytes_out += data_msg.len() as u64;
                }
            } else if use_relay {
                // Relay through server — rate limited per-peer (512KB/min relay budget)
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
                    s.total_bytes_out += data_msg.len() as u64;
                }
            }
        }
    }
}
