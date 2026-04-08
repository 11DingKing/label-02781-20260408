use crate::protocol::*;
use crate::tun_device::TunDevice;
use anyhow::Result;
use chrono::Local;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::time::{interval, timeout, Duration};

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
        match timeout(Duration::from_millis(timeout_ms), f()).await {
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

async fn handle_register_ack(
    _socket: &UdpSocket,
    state: &SharedClientState,
    tun_device: &Arc<Mutex<Option<TunDevice>>>,
    virtual_ip: String,
    success: bool,
    message: String,
) -> Result<()> {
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
    Ok(())
}

async fn handle_peer_list(
    _socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    peers: Vec<PeerInfo>,
) -> Result<()> {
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
    Ok(())
}

async fn handle_punch_notify(
    socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    peer_nickname: String,
    peer_vip: String,
    peer_addr: String,
) -> Result<()> {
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

    let nat_type = {
        let s = state.lock().await;
        s.nat_type.clone()
    };

    if nat_type == NatType::Symmetric {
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

    perform_punch_attempts(socket, state, &my_vip, &peer_vip, peer_socket_addr).await;

    tokio::time::sleep(Duration::from_secs(NAT_PUNCH_WAIT_SECS)).await;
    
    check_punch_success(state, &peer_vip, &peer_nickname).await;

    Ok(())
}

async fn perform_punch_attempts(
    socket: &UdpSocket,
    state: &SharedClientState,
    my_vip: &str,
    peer_vip: &str,
    peer_addr: SocketAddr,
) {
    for i in 0..NAT_PUNCH_ATTEMPTS {
        let punch_msg = match encode_message(
            MsgType::Punch,
            &Payload::Punch {
                from_vip: my_vip.to_string(),
            },
        ) {
            Ok(msg) => msg,
            Err(_) => continue,
        };
        
        if socket.send_to(&punch_msg, peer_addr).await.is_ok() {
            let mut s = state.lock().await;
            s.total_bytes_out += punch_msg.len() as u64;
            if i == 0 {
                s.punch_timestamps
                    .insert(peer_vip.to_string(), std::time::Instant::now());
            }
        }
        
        tokio::time::sleep(Duration::from_millis(NAT_PUNCH_INTERVAL_MS)).await;
    }
}

async fn check_punch_success(
    state: &SharedClientState,
    peer_vip: &str,
    peer_nickname: &str,
) {
    let mut s = state.lock().await;
    if let Some(peer) = s.peers.get(peer_vip) {
        if !peer.punched {
            s.relay_mode.insert(peer_vip.to_string(), true);
            s.add_log(&format!(
                "Punch timeout for {}, using relay mode",
                peer_nickname
            ));
        }
    }
}

async fn handle_punch(
    socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    from_vip: String,
    addr: SocketAddr,
) -> Result<()> {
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

    Ok(())
}

async fn handle_punch_ack(
    _socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    from_vip: String,
    addr: SocketAddr,
) -> Result<()> {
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
    Ok(())
}

async fn handle_data(
    _socket: &UdpSocket,
    state: &SharedClientState,
    tun_device: &Arc<Mutex<Option<TunDevice>>>,
    from_vip: String,
    to_vip: String,
    data: Vec<u8>,
) -> Result<()> {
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
    Ok(())
}

async fn handle_nat_detect_result(
    _socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    observed_addr: String,
) -> Result<()> {
    let mut s = state.lock().await;
    s.add_log(&format!("NAT detect result (main): observed {}", observed_addr));
    if s.primary_observed_addr.is_none() {
        s.primary_observed_addr = Some(observed_addr);
    }
    Ok(())
}

async fn handle_unknown_message(
    _socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    addr: SocketAddr,
) -> Result<()> {
    let mut s = state.lock().await;
    s.add_log(&format!("Unknown message from {}", addr));
    Ok(())
}

pub struct NatDetectionResult {
    pub nat_type: NatType,
    pub primary_observed_addr: String,
    pub secondary_observed_addr: String,
}

async fn detect_nat_type(primary_socket: &UdpSocket, state: &SharedClientState) {
    let (server_addr, vip) = wait_for_registration(state).await;
    if vip.is_empty() {
        return;
    }

    {
        let mut s = state.lock().await;
        s.add_log("Starting STUN-based NAT type detection...");
    }

    let detect_msg = match encode_message(
        MsgType::NatDetect,
        &Payload::NatDetect { vip: vip.clone() },
    ) {
        Ok(msg) => msg,
        Err(_) => return,
    };

    let primary_addr = match detect_primary_address(primary_socket, state, server_addr, &detect_msg).await {
        Some(addr) => addr,
        None => {
            let mut s = state.lock().await;
            s.nat_type = NatType::Unknown;
            s.add_log("NAT detection: no response from server (primary), type unknown");
            return;
        }
    };

    let secondary_addr = match detect_secondary_address(server_addr, &detect_msg).await {
        Some(addr) => addr,
        None => {
            let mut s = state.lock().await;
            s.nat_type = NatType::Unknown;
            s.add_log("NAT detection: no response from server (secondary), type unknown");
            return;
        }
    };

    let result = analyze_nat_type(&primary_addr, &secondary_addr);

    {
        let mut s = state.lock().await;
        s.secondary_observed_addr = Some(secondary_addr.clone());
        s.nat_type = result.nat_type.clone();
        match &result.nat_type {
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

async fn wait_for_registration(state: &SharedClientState) -> (SocketAddr, String) {
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let s = state.lock().await;
        if !s.running {
            return (s.server_addr, String::new());
        }
        if !s.virtual_ip.is_empty() && s.status == ConnectionStatus::Connected {
            return (s.server_addr, s.virtual_ip.clone());
        }
    }
}

async fn detect_primary_address(
    socket: &UdpSocket,
    state: &SharedClientState,
    server_addr: SocketAddr,
    detect_msg: &[u8],
) -> Option<String> {
    if socket.send_to(detect_msg, server_addr).await.is_err() {
        return None;
    }

    let result = wait_for_primary_observed_addr(state).await;
    if result.is_some() {
        return result;
    }

    let _ = socket.send_to(detect_msg, server_addr).await;
    wait_for_primary_observed_addr(state).await
}

async fn wait_for_primary_observed_addr(state: &SharedClientState) -> Option<String> {
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let s = state.lock().await;
        if let Some(ref addr) = s.primary_observed_addr {
            return Some(addr.clone());
        }
    }

    match timeout(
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
        Ok(Some(addr)) => Some(addr),
        _ => None,
    }
}

async fn detect_secondary_address(
    server_addr: SocketAddr,
    detect_msg: &[u8],
) -> Option<String> {
    let secondary_socket = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => Arc::new(s),
        Err(_) => return None,
    };

    if secondary_socket.send_to(detect_msg, server_addr).await.is_err() {
        return None;
    }

    receive_nat_detect_result(&secondary_socket).await
}

async fn receive_nat_detect_result(socket: &UdpSocket) -> Option<String> {
    let mut buf = [0u8; MAX_PACKET_SIZE];
    match timeout(
        Duration::from_millis(NAT_DETECT_TIMEOUT_MS),
        socket.recv_from(&mut buf),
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
}

fn analyze_nat_type(primary_addr: &str, secondary_addr: &str) -> NatDetectionResult {
    let primary_parsed: Option<SocketAddr> = primary_addr.parse().ok();
    let secondary_parsed: Option<SocketAddr> = secondary_addr.parse().ok();

    let nat_type = match (primary_parsed, secondary_parsed) {
        (Some(p), Some(s)) => {
            if p.ip() != s.ip() {
                NatType::Symmetric
            } else if p.port() == s.port() {
                NatType::Cone
            } else {
                NatType::Symmetric
            }
        }
        _ => NatType::Unknown,
    };

    NatDetectionResult {
        nat_type,
        primary_observed_addr: primary_addr.to_string(),
        secondary_observed_addr: secondary_addr.to_string(),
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
                    s.total_bytes_out += data_msg.len() as u64;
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
                    s.total_bytes_out += data_msg.len() as u64;
                }
            }
        }
    }
}
