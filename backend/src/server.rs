use crate::protocol::*;
use anyhow::Result;
use chrono::Local;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};

#[derive(Debug, Clone)]
pub struct ConnectedPeer {
    pub nickname: String,
    pub virtual_ip: String,
    pub public_addr: SocketAddr,
    pub last_heartbeat: std::time::Instant,
}

pub struct ServerState {
    pub peers: HashMap<String, ConnectedPeer>, // key: virtual_ip
    pub addr_to_vip: HashMap<SocketAddr, String>,
    pub next_ip_octet: u8,
    pub logs: Vec<String>,
    pub total_bytes_in: u64,
    pub total_bytes_out: u64,
    pub running: bool,
    pub traffic_per_min: f64,
    pub relay_rate_limited: bool,
    pub relay_dropped_bytes: u64,
}

impl ServerState {
    pub fn new() -> Self {
        Self {
            peers: HashMap::new(),
            addr_to_vip: HashMap::new(),
            next_ip_octet: 2,
            logs: Vec::new(),
            total_bytes_in: 0,
            total_bytes_out: 0,
            running: true,
            traffic_per_min: 0.0,
            relay_rate_limited: false,
            relay_dropped_bytes: 0,
        }
    }

    pub fn add_log(&mut self, msg: &str) {
        let ts = Local::now().format("%H:%M:%S").to_string();
        let entry = format!("[{}] {}", ts, msg);
        log::info!("{}", msg);
        self.logs.push(entry);
        if self.logs.len() > 200 {
            self.logs.drain(0..self.logs.len() - 200);
        }
    }

    pub fn allocate_vip(&mut self) -> Option<String> {
        if self.peers.len() >= MAX_PEERS {
            return None;
        }
        for _ in 0..253 {
            let vip = format!("{}.{}", VLAN_SUBNET, self.next_ip_octet);
            self.next_ip_octet = if self.next_ip_octet >= 254 { 2 } else { self.next_ip_octet + 1 };
            if !self.peers.contains_key(&vip) {
                return Some(vip);
            }
        }
        None
    }

    pub fn remove_peer(&mut self, vip: &str) {
        if let Some(peer) = self.peers.remove(vip) {
            self.addr_to_vip.remove(&peer.public_addr);
            self.add_log(&format!("{} ({}) disconnected", peer.nickname, vip));
        }
    }

    pub fn get_peer_list(&self) -> Vec<PeerInfo> {
        self.peers
            .values()
            .map(|p| PeerInfo {
                nickname: p.nickname.clone(),
                virtual_ip: p.virtual_ip.clone(),
                public_addr: p.public_addr.to_string(),
                online: true,
            })
            .collect()
    }

    /// 添加模拟初始 Peer 数据，用于演示和测试。
    /// 这些 Peer 使用虚构的公网地址，不会实际通信，但会显示在 TUI 和 Peer 列表中。
    pub fn populate_demo_peers(&mut self) {
        let demo_peers = vec![
            ("张伟", "203.0.113.10:9900"),
            ("李娜", "198.51.100.22:9900"),
            ("王强", "192.0.2.55:9900"),
            ("赵敏", "203.0.113.88:9900"),
            ("陈磊", "198.51.100.77:9900"),
        ];

        for (nickname, addr_str) in demo_peers {
            if let Some(vip) = self.allocate_vip() {
                let public_addr: SocketAddr = addr_str.parse().unwrap();
                let peer = ConnectedPeer {
                    nickname: nickname.to_string(),
                    virtual_ip: vip.clone(),
                    public_addr,
                    last_heartbeat: std::time::Instant::now(),
                };
                self.addr_to_vip.insert(public_addr, vip.clone());
                self.peers.insert(vip.clone(), peer);
                self.add_log(&format!("{} ({}) 已上线 [演示数据]", nickname, vip));
            }
        }
        self.add_log(&format!("已加载 {} 个演示用户", self.peers.len()));
    }
}

pub type SharedServerState = Arc<Mutex<ServerState>>;

/// Per-peer relay rate limiters, keyed by source VIP
type RelayLimiters = Arc<Mutex<HashMap<String, RateLimiter>>>;

/// Global signaling rate limiter — safety net to prevent abnormal clients from flooding.
/// Normal 50-peer steady state: ~3.5KB/min total (heartbeat + ack only).
/// Limiter set to 5KB/min with 8KB burst, giving headroom for PeerList broadcasts and punch events.
type GlobalSignalingLimiter = Arc<Mutex<RateLimiter>>;

pub async fn run_server(port: u16, state: SharedServerState) -> Result<()> {
    let bind_addr = format!("0.0.0.0:{}", port);
    let socket = Arc::new(UdpSocket::bind(&bind_addr).await?);

    {
        let mut s = state.lock().await;
        s.add_log(&format!("Server started on {}", bind_addr));
    }

    let state_hb = state.clone();
    tokio::spawn(async move {
        heartbeat_checker(state_hb).await;
    });

    let state_tc = state.clone();
    tokio::spawn(async move {
        traffic_calculator(state_tc).await;
    });

    let mut buf = [0u8; MAX_PACKET_SIZE];
    let relay_limiters: RelayLimiters = Arc::new(Mutex::new(HashMap::new()));
    // Global signaling safety net: 5KB/min refill, 8KB burst capacity
    let signaling_limiters: GlobalSignalingLimiter = Arc::new(Mutex::new(
        RateLimiter::new_server_signaling()
    ));

    loop {
        {
            let s = state.lock().await;
            if !s.running {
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
        let limiters_clone = relay_limiters.clone();
        let sig_limiters_clone = signaling_limiters.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_packet(&socket_clone, &state_clone, &limiters_clone, &sig_limiters_clone, &packet, addr).await {
                let mut s = state_clone.lock().await;
                s.add_log(&format!("Error handling packet from {}: {}", addr, e));
            }
        });
    }

    Ok(())
}

async fn handle_packet(
    socket: &UdpSocket,
    state: &SharedServerState,
    relay_limiters: &RelayLimiters,
    signaling_limiters: &GlobalSignalingLimiter,
    packet: &[u8],
    addr: SocketAddr,
) -> Result<()> {
    let (msg_type, payload) = decode_message(packet)?;

    match (msg_type, payload) {
        (MsgType::Register, Payload::Register { nickname }) => {
            handle_register(socket, state, signaling_limiters, addr, &nickname).await?;
        }
        (MsgType::Heartbeat, Payload::Heartbeat { vip }) => {
            handle_heartbeat(socket, state, signaling_limiters, addr, &vip).await?;
        }
        (MsgType::PunchRequest, Payload::PunchRequest { target_vip }) => {
            handle_punch_request(socket, state, signaling_limiters, addr, &target_vip).await?;
        }
        (MsgType::NatDetect, Payload::NatDetect { vip: _ }) => {
            // STUN-like NAT detection: echo back the observed public address
            handle_nat_detect(socket, state, signaling_limiters, addr).await?;
        }
        (MsgType::Data, Payload::Data { from_vip, to_vip, data }) => {
            // Re-encode for relay (handles size validation)
            let relay_msg = encode_message(
                MsgType::Data,
                &Payload::Data { from_vip: from_vip.clone(), to_vip: to_vip.clone(), data },
            )?;

            // Per-peer rate limiting for relay traffic
            {
                let mut limiters = relay_limiters.lock().await;
                let limiter = limiters
                    .entry(from_vip.clone())
                    .or_insert_with(RateLimiter::new_relay);

                if !limiter.try_consume(relay_msg.len()) {
                    let mut s = state.lock().await;
                    s.relay_rate_limited = true;
                    s.relay_dropped_bytes += relay_msg.len() as u64;
                    s.add_log(&format!(
                        "Relay rate limited: {} -> {} ({} bytes dropped for this peer)",
                        from_vip, to_vip, limiter.dropped_bytes
                    ));
                    return Ok(());
                }
            }

            let target_addr = {
                let mut s = state.lock().await;
                s.relay_rate_limited = false;
                s.add_log(&format!(
                    "Data relay: {} -> {} ({} bytes)",
                    from_vip, to_vip, relay_msg.len()
                ));
                s.peers.get(&to_vip).map(|p| p.public_addr)
            };
            if let Some(target) = target_addr {
                send_to(socket, state, &relay_msg, target).await?;
            }
        }
        (MsgType::Disconnect, Payload::Disconnect { vip }) => {
            // Clean up per-peer relay rate limiters
            {
                let mut limiters = relay_limiters.lock().await;
                limiters.remove(&vip);
            }
            let mut s = state.lock().await;
            s.remove_peer(&vip);
            let peers = s.get_peer_list();
            drop(s);
            broadcast_peer_list(socket, state, signaling_limiters, &peers).await?;
        }
        _ => {
            let mut s = state.lock().await;
            s.add_log(&format!("Unknown message type from {}", addr));
        }
    }

    Ok(())
}

async fn handle_register(
    socket: &UdpSocket,
    state: &SharedServerState,
    signaling_limiter: &GlobalSignalingLimiter,
    addr: SocketAddr,
    nickname: &str,
) -> Result<()> {
    let mut s = state.lock().await;

    if let Some(existing_vip) = s.addr_to_vip.get(&addr) {
        let vip = existing_vip.clone();
        if let Some(peer) = s.peers.get_mut(&vip) {
            peer.last_heartbeat = std::time::Instant::now();
        }
        let reply = encode_message(
            MsgType::RegisterAck,
            &Payload::RegisterAck {
                virtual_ip: vip,
                success: true,
                message: "Already registered, refreshed".to_string(),
            },
        )?;
        drop(s);
        // Rate-limit signaling response (global budget)
        if !check_signaling_limit(signaling_limiter, reply.len()).await {
            return Ok(());
        }
        send_to(socket, state, &reply, addr).await?;
        return Ok(());
    }

    let vip = match s.allocate_vip() {
        Some(vip) => vip,
        None => {
            let reply = encode_message(
                MsgType::RegisterAck,
                &Payload::RegisterAck {
                    virtual_ip: String::new(),
                    success: false,
                    message: "Server full, max peers reached".to_string(),
                },
            )?;
            drop(s);
            send_to(socket, state, &reply, addr).await?;
            return Ok(());
        }
    };

    let nick = if nickname.trim().is_empty() {
        format!("User_{}", &vip[vip.rfind('.').unwrap_or(0) + 1..])
    } else if nickname.len() > 20 {
        nickname[..20].to_string()
    } else {
        nickname.to_string()
    };

    let peer = ConnectedPeer {
        nickname: nick.clone(),
        virtual_ip: vip.clone(),
        public_addr: addr,
        last_heartbeat: std::time::Instant::now(),
    };

    s.peers.insert(vip.clone(), peer);
    s.addr_to_vip.insert(addr, vip.clone());
    s.add_log(&format!("{} ({}) registered from {}", nick, vip, addr));

    let reply = encode_message(
        MsgType::RegisterAck,
        &Payload::RegisterAck {
            virtual_ip: vip,
            success: true,
            message: format!("Welcome, {}!", nick),
        },
    )?;

    let peers = s.get_peer_list();
    drop(s);

    // RegisterAck is always sent (first registration is critical), counted in global budget
    {
        let mut limiter = signaling_limiter.lock().await;
        limiter.try_consume(reply.len());
    }
    send_to(socket, state, &reply, addr).await?;
    broadcast_peer_list(socket, state, signaling_limiter, &peers).await?;

    Ok(())
}

async fn handle_heartbeat(
    socket: &UdpSocket,
    state: &SharedServerState,
    signaling_limiter: &GlobalSignalingLimiter,
    addr: SocketAddr,
    vip: &str,
) -> Result<()> {
    let mut s = state.lock().await;
    if let Some(peer) = s.peers.get_mut(vip) {
        peer.last_heartbeat = std::time::Instant::now();
        peer.public_addr = addr;
    }
    drop(s);

    let reply = encode_heartbeat_ack()?;
    // Rate-limit heartbeat ack against global signaling budget
    if !check_signaling_limit(signaling_limiter, reply.len()).await {
        return Ok(());
    }
    send_to(socket, state, &reply, addr).await?;

    Ok(())
}

async fn handle_punch_request(
    socket: &UdpSocket,
    state: &SharedServerState,
    signaling_limiter: &GlobalSignalingLimiter,
    addr: SocketAddr,
    target_vip: &str,
) -> Result<()> {
    let (requester, requester_vip, target, target_addr) = {
        let mut s = state.lock().await;

        let requester_vip = match s.addr_to_vip.get(&addr) {
            Some(vip) => vip.clone(),
            None => return Ok(()),
        };

        let requester = match s.peers.get(&requester_vip) {
            Some(p) => p.clone(),
            None => return Ok(()),
        };

        let target = match s.peers.get(target_vip) {
            Some(p) => p.clone(),
            None => {
                s.add_log(&format!("Punch request: target {} not found", target_vip));
                return Ok(());
            }
        };

        let target_addr = target.public_addr;

        s.add_log(&format!(
            "Punch: {} ({}) -> {} ({})",
            requester.nickname, requester_vip, target.nickname, target_vip
        ));

        (requester, requester_vip, target, target_addr)
    };

    let notify_to_requester = encode_message(
        MsgType::PunchNotify,
        &Payload::PunchNotify {
            peer_nickname: target.nickname.clone(),
            peer_vip: target_vip.to_string(),
            peer_addr: target_addr.to_string(),
        },
    )?;
    // Rate-limit PunchNotify against global signaling budget
    if check_signaling_limit(signaling_limiter, notify_to_requester.len()).await {
        send_to(socket, state, &notify_to_requester, addr).await?;
    }

    let notify_to_target = encode_message(
        MsgType::PunchNotify,
        &Payload::PunchNotify {
            peer_nickname: requester.nickname.clone(),
            peer_vip: requester_vip,
            peer_addr: addr.to_string(),
        },
    )?;
    if check_signaling_limit(signaling_limiter, notify_to_target.len()).await {
        send_to(socket, state, &notify_to_target, target_addr).await?;
    }

    Ok(())
}

async fn broadcast_peer_list(
    socket: &UdpSocket,
    state: &SharedServerState,
    signaling_limiter: &GlobalSignalingLimiter,
    peers: &[PeerInfo],
) -> Result<()> {
    let msg = encode_message(
        MsgType::PeerList,
        &Payload::PeerList { peers: peers.to_vec() },
    )?;

    let s = state.lock().await;
    let addrs: Vec<SocketAddr> = s.peers.values().map(|p| p.public_addr).collect();
    drop(s);

    for addr in addrs {
        // Rate-limit PeerList broadcast against global signaling budget
        if check_signaling_limit(signaling_limiter, msg.len()).await {
            send_to(socket, state, &msg, addr).await?;
        }
    }

    Ok(())
}

/// STUN-like NAT detection handler: echo back the observed public address
async fn handle_nat_detect(
    socket: &UdpSocket,
    state: &SharedServerState,
    signaling_limiter: &GlobalSignalingLimiter,
    addr: SocketAddr,
) -> Result<()> {
    let reply = encode_message(
        MsgType::NatDetectResult,
        &Payload::NatDetectResult {
            observed_addr: addr.to_string(),
        },
    )?;

    // Count against global signaling budget
    if check_signaling_limit(signaling_limiter, reply.len()).await {
        send_to(socket, state, &reply, addr).await?;
    }

    {
        let mut s = state.lock().await;
        s.add_log(&format!("NAT detect from {}: observed {}", addr, addr));
    }

    Ok(())
}

/// Check global signaling rate limit. Returns true if allowed, false if rate-limited.
async fn check_signaling_limit(
    signaling_limiter: &GlobalSignalingLimiter,
    bytes: usize,
) -> bool {
    let mut limiter = signaling_limiter.lock().await;
    limiter.try_consume(bytes)
}

async fn send_to(
    socket: &UdpSocket,
    state: &SharedServerState,
    data: &[u8],
    addr: SocketAddr,
) -> Result<()> {
    socket.send_to(data, addr).await?;
    let mut s = state.lock().await;
    s.total_bytes_out += data.len() as u64;
    Ok(())
}

async fn heartbeat_checker(state: SharedServerState) {
    let mut tick = interval(Duration::from_secs(10));
    loop {
        tick.tick().await;

        let mut s = state.lock().await;
        if !s.running {
            break;
        }

        let now = std::time::Instant::now();
        let timeout = Duration::from_secs(HEARTBEAT_TIMEOUT_SECS);

        let expired: Vec<String> = s
            .peers
            .iter()
            .filter(|(_, p)| now.duration_since(p.last_heartbeat) > timeout)
            .map(|(vip, _)| vip.clone())
            .collect();

        for vip in expired {
            s.remove_peer(&vip);
        }
    }
}

async fn traffic_calculator(state: SharedServerState) {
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
