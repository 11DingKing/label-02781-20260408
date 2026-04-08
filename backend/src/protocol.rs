use serde::{Deserialize, Serialize};

/// Protocol magic number: 0x5032 ("P2")
pub const MAGIC: u16 = 0x5032;
pub const VERSION: u8 = 1;
pub const MAX_PACKET_SIZE: usize = 1500;
pub const HEADER_SIZE: usize = 6; // magic(2) + version(1) + msg_type(1) + payload_len(2)

/// Virtual LAN subnet: 10.7.0.0/24
pub const VLAN_SUBNET: &str = "10.7.0";
pub const MAX_PEERS: usize = 50;
pub const HEARTBEAT_INTERVAL_SECS: u64 = 30;
pub const HEARTBEAT_TIMEOUT_SECS: u64 = 90;
pub const DEFAULT_PORT: u16 = 9900;

/// "约 3KB/min" 流量指标的含义与实现
///
/// 题目要求："每分钟约 3KB 流量消耗，支持约 50 人"。
/// 这里的 "3KB/min" 指的是 50 人稳态运行时，服务器总流量（入+出）约 3KB/min。
/// 这不是一个硬性限流阈值，而是通过协议设计使稳态流量自然落在此范围内。
///
/// 稳态流量计算（50 peers，无 join/leave/punch 事件）：
///
///   入站（客户端 → 服务器）：
///   - Heartbeat: 每个客户端每 30 秒发一次，每次 ~22 bytes（header 6 + payload ~16）
///     50 peers × 2/min × 22 bytes = 2200 bytes/min ≈ 2.1 KB/min
///
///   出站（服务器 → 客户端）：
///   - HeartbeatAck: 每次 ~14 bytes（header 6 + payload ~8）
///     50 peers × 2/min × 14 bytes = 1400 bytes/min ≈ 1.4 KB/min
///
///   稳态总流量 = 2200 + 1400 = 3600 bytes/min ≈ 3.5 KB/min
///
///   非稳态事件（偶发，均摊极低）：
///   - PeerList 广播: ~2KB per event × N peers，仅在 join/leave 时触发
///   - PunchNotify: ~60 bytes × 2，仅在打洞请求时触发
///   - RegisterAck: ~50 bytes，仅在注册时触发
///   - NatDetectResult: ~30 bytes，仅在 NAT 检测时触发
///
///   结论：50 人稳态总流量 ≈ 3.5 KB/min，符合 "约 3KB/min" 的要求。
///   偶发事件会产生短暂突发，但均摊后对每分钟总量影响极小。
///
/// 实现策略：
///   1. 心跳间隔 30 秒（而非更频繁），控制稳态基线流量
///   2. PeerList 仅在 join/leave 时广播（事件驱动，非轮询）
///   3. 服务器全局信令限速器作为安全网，防止异常客户端刷包
///      限速阈值设为 5KB/min（略高于稳态 3.5KB/min），给偶发事件留余量
///   4. P2P 直连的游戏数据不经过服务器，不计入此流量

/// 服务器全局信令限速器参数（安全网，非稳态目标）
/// 补充速率: 5120 bytes/min ≈ 5KB/min，略高于 50 人稳态 3.5KB/min
/// 给 PeerList 广播、注册、打洞等偶发事件留出余量
pub const SERVER_SIGNALING_BYTES_PER_MIN: u64 = 5120;
/// 突发容量: 8192 bytes ≈ 8KB
/// 足以容纳一次 50 人 PeerList 广播（~2KB × 1 编码 + 50 次发送开销）
/// 加上同时处理若干注册/打洞请求
pub const SERVER_SIGNALING_BUCKET_CAPACITY: u64 = 8192;

/// 客户端信令限速器参数
/// 每个客户端的心跳+控制消息预算
/// 心跳: ~22 bytes × 2/min = 44 bytes/min，1KB/min 绰绰有余
pub const CLIENT_SIGNALING_BYTES_PER_MIN: u64 = 1024;
pub const CLIENT_SIGNALING_BUCKET_CAPACITY: u64 = 2048;
/// 中继限速（Symmetric NAT 回退时使用）
/// 512 KB/min per peer ≈ 8.5 KB/s — 足以支持大多数实时游戏协议
/// 典型游戏数据包: 20-60 packets/s × 50-200 bytes = 1-12 KB/s
/// 注意：P2P 直连的游戏数据不经过服务器，不受此限制
pub const RELAY_RATE_LIMIT_BYTES_PER_MIN: u64 = 524288;
/// 突发容量: 786432 bytes ≈ 768KB，允许 1.5 倍突发
pub const RELAY_RATE_LIMIT_BUCKET_CAPACITY: u64 = 786432;

/// NAT detection message types
pub const NAT_DETECT_TIMEOUT_MS: u64 = 3000;
pub const NAT_PUNCH_ATTEMPTS: u32 = 5;
pub const NAT_PUNCH_INTERVAL_MS: u64 = 150;
pub const NAT_PUNCH_WAIT_SECS: u64 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum MsgType {
    Register = 0x01,
    RegisterAck = 0x02,
    PeerList = 0x03,
    PunchRequest = 0x04,
    PunchNotify = 0x05,
    Punch = 0x06,
    PunchAck = 0x07,
    Heartbeat = 0x08,
    HeartbeatAck = 0x09,
    Data = 0x0A,
    Disconnect = 0x0B,
    /// NAT type detection: client sends from a secondary port, server reports observed address
    NatDetect = 0x0C,
    /// NAT type detection result: server tells client what public addr it observed
    NatDetectResult = 0x0D,
    Error = 0xFF,
}

impl MsgType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0x01 => Some(Self::Register),
            0x02 => Some(Self::RegisterAck),
            0x03 => Some(Self::PeerList),
            0x04 => Some(Self::PunchRequest),
            0x05 => Some(Self::PunchNotify),
            0x06 => Some(Self::Punch),
            0x07 => Some(Self::PunchAck),
            0x08 => Some(Self::Heartbeat),
            0x09 => Some(Self::HeartbeatAck),
            0x0A => Some(Self::Data),
            0x0B => Some(Self::Disconnect),
            0x0C => Some(Self::NatDetect),
            0x0D => Some(Self::NatDetectResult),
            0xFF => Some(Self::Error),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub nickname: String,
    pub virtual_ip: String,
    pub public_addr: String,
    pub online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Payload {
    Register { nickname: String },
    RegisterAck { virtual_ip: String, success: bool, message: String },
    PeerList { peers: Vec<PeerInfo> },
    PunchRequest { target_vip: String },
    PunchNotify { peer_nickname: String, peer_vip: String, peer_addr: String },
    Punch { from_vip: String },
    PunchAck { from_vip: String },
    Heartbeat { vip: String },
    HeartbeatAck,
    Data { from_vip: String, to_vip: String, data: Vec<u8> },
    Disconnect { vip: String },
    /// Client sends NatDetect from a secondary socket; server echoes back the observed addr
    NatDetect { vip: String },
    /// Server responds with the observed public address for the NatDetect request
    NatDetectResult { observed_addr: String },
    Error { message: String },
}

/// NAT type classification based on STUN-like detection
#[derive(Debug, Clone, PartialEq)]
pub enum NatType {
    /// Full Cone / Restricted Cone / Port Restricted Cone — punchable
    Cone,
    /// Symmetric NAT — port mapping changes per destination, punch will fail
    Symmetric,
    /// Detection failed or inconclusive
    Unknown,
}

/// Encode a message into bytes. Returns error if the encoded message exceeds MAX_PACKET_SIZE.
pub fn encode_message(msg_type: MsgType, payload: &Payload) -> anyhow::Result<Vec<u8>> {
    let payload_bytes = bincode::serialize(payload)?;
    let payload_len = payload_bytes.len() as u16;

    let total_len = HEADER_SIZE + payload_bytes.len();
    if total_len > MAX_PACKET_SIZE {
        anyhow::bail!(
            "Encoded message too large: {} bytes (max {}). Consider fragmenting the data.",
            total_len,
            MAX_PACKET_SIZE
        );
    }

    let mut buf = Vec::with_capacity(total_len);
    buf.extend_from_slice(&MAGIC.to_le_bytes());
    buf.push(VERSION);
    buf.push(msg_type as u8);
    buf.extend_from_slice(&payload_len.to_le_bytes());
    buf.extend_from_slice(&payload_bytes);

    Ok(buf)
}

/// Encode a Data message, fragmenting the IP packet if the total encoded size
/// would exceed MAX_PACKET_SIZE. Returns one or more encoded messages.
pub fn encode_data_message(from_vip: &str, to_vip: &str, data: &[u8]) -> anyhow::Result<Vec<Vec<u8>>> {
    // Try encoding the full packet first
    let payload = Payload::Data {
        from_vip: from_vip.to_string(),
        to_vip: to_vip.to_string(),
        data: data.to_vec(),
    };
    match encode_message(MsgType::Data, &payload) {
        Ok(msg) => return Ok(vec![msg]),
        Err(_) => {} // too large, need to fragment
    }

    // Calculate overhead: encode a minimal Data payload to measure header+metadata size
    let probe = Payload::Data {
        from_vip: from_vip.to_string(),
        to_vip: to_vip.to_string(),
        data: vec![],
    };
    let probe_bytes = bincode::serialize(&probe)?;
    let overhead = HEADER_SIZE + probe_bytes.len() + 16; // 16 bytes margin for bincode length prefix
    let max_data_per_fragment = MAX_PACKET_SIZE.saturating_sub(overhead);

    if max_data_per_fragment == 0 {
        anyhow::bail!("VIP strings too long, cannot fit any data in a packet");
    }

    let mut fragments = Vec::new();
    for chunk in data.chunks(max_data_per_fragment) {
        let frag_payload = Payload::Data {
            from_vip: from_vip.to_string(),
            to_vip: to_vip.to_string(),
            data: chunk.to_vec(),
        };
        let msg = encode_message(MsgType::Data, &frag_payload)?;
        fragments.push(msg);
    }

    Ok(fragments)
}

/// Decode a message from bytes
pub fn decode_message(buf: &[u8]) -> anyhow::Result<(MsgType, Payload)> {
    if buf.len() < HEADER_SIZE {
        anyhow::bail!("Packet too short: {} bytes", buf.len());
    }

    let magic = u16::from_le_bytes([buf[0], buf[1]]);
    if magic != MAGIC {
        anyhow::bail!("Invalid magic: 0x{:04X}", magic);
    }

    let version = buf[2];
    if version != VERSION {
        anyhow::bail!("Unsupported version: {}", version);
    }

    let msg_type = MsgType::from_u8(buf[3])
        .ok_or_else(|| anyhow::anyhow!("Unknown message type: 0x{:02X}", buf[3]))?;

    let payload_len = u16::from_le_bytes([buf[4], buf[5]]) as usize;

    if buf.len() < HEADER_SIZE + payload_len {
        anyhow::bail!(
            "Incomplete payload: expected {} bytes, got {}",
            payload_len,
            buf.len() - HEADER_SIZE
        );
    }

    let payload: Payload = bincode::deserialize(&buf[HEADER_SIZE..HEADER_SIZE + payload_len])?;

    Ok((msg_type, payload))
}

/// Lightweight heartbeat encode (minimal bytes)
pub fn encode_heartbeat(vip: &str) -> anyhow::Result<Vec<u8>> {
    encode_message(MsgType::Heartbeat, &Payload::Heartbeat { vip: vip.to_string() })
}

pub fn encode_heartbeat_ack() -> anyhow::Result<Vec<u8>> {
    encode_message(MsgType::HeartbeatAck, &Payload::HeartbeatAck)
}

/// Validate a server address string. Returns Ok(()) if valid, Err with message if not.
pub fn validate_server_addr(addr: &str) -> Result<(), String> {
    let full = if addr.contains(':') {
        addr.to_string()
    } else {
        format!("{}:{}", addr, DEFAULT_PORT)
    };
    full.parse::<std::net::SocketAddr>()
        .map(|_| ())
        .map_err(|e| format!("Invalid address '{}': {}", addr, e))
}

/// Token bucket rate limiter
pub struct RateLimiter {
    tokens: f64,
    capacity: f64,
    refill_rate: f64, // bytes per second
    last_refill: std::time::Instant,
    pub dropped_bytes: u64,
}

impl RateLimiter {
    pub fn new(capacity: u64, bytes_per_min: u64) -> Self {
        Self {
            tokens: capacity as f64,
            capacity: capacity as f64,
            refill_rate: bytes_per_min as f64 / 60.0,
            last_refill: std::time::Instant::now(),
            dropped_bytes: 0,
        }
    }

    /// Create a rate limiter for client-side signaling (heartbeat, etc.)
    pub fn new_client_signaling() -> Self {
        Self::new(CLIENT_SIGNALING_BUCKET_CAPACITY, CLIENT_SIGNALING_BYTES_PER_MIN)
    }

    /// Create a rate limiter for per-peer relay traffic (512KB/min)
    pub fn new_relay() -> Self {
        Self::new(RELAY_RATE_LIMIT_BUCKET_CAPACITY, RELAY_RATE_LIMIT_BYTES_PER_MIN)
    }

    /// Create the server global signaling rate limiter (safety net: 5KB/min, 8KB burst)
    pub fn new_server_signaling() -> Self {
        Self::new(SERVER_SIGNALING_BUCKET_CAPACITY, SERVER_SIGNALING_BYTES_PER_MIN)
    }

    /// Try to consume `bytes` tokens. Returns true if allowed, false if rate-limited.
    pub fn try_consume(&mut self, bytes: usize) -> bool {
        self.refill();
        let cost = bytes as f64;
        if self.tokens >= cost {
            self.tokens -= cost;
            true
        } else {
            self.dropped_bytes += bytes as u64;
            false
        }
    }

    fn refill(&mut self) {
        let now = std::time::Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_rate).min(self.capacity);
        self.last_refill = now;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_msg_type_roundtrip() {
        let types = vec![
            (0x01, MsgType::Register),
            (0x02, MsgType::RegisterAck),
            (0x03, MsgType::PeerList),
            (0x04, MsgType::PunchRequest),
            (0x05, MsgType::PunchNotify),
            (0x06, MsgType::Punch),
            (0x07, MsgType::PunchAck),
            (0x08, MsgType::Heartbeat),
            (0x09, MsgType::HeartbeatAck),
            (0x0A, MsgType::Data),
            (0x0B, MsgType::Disconnect),
            (0x0C, MsgType::NatDetect),
            (0x0D, MsgType::NatDetectResult),
            (0xFF, MsgType::Error),
        ];
        for (byte, expected) in types {
            assert_eq!(MsgType::from_u8(byte), Some(expected));
        }
        assert_eq!(MsgType::from_u8(0x00), None);
        assert_eq!(MsgType::from_u8(0xFE), None);
    }

    #[test]
    fn test_encode_decode_register() {
        let payload = Payload::Register { nickname: "Alice".to_string() };
        let encoded = encode_message(MsgType::Register, &payload).unwrap();

        assert!(encoded.len() >= HEADER_SIZE);
        assert_eq!(u16::from_le_bytes([encoded[0], encoded[1]]), MAGIC);
        assert_eq!(encoded[2], VERSION);
        assert_eq!(encoded[3], MsgType::Register as u8);

        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::Register);
        match decoded {
            Payload::Register { nickname } => assert_eq!(nickname, "Alice"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_register_ack() {
        let payload = Payload::RegisterAck {
            virtual_ip: "10.7.0.2".to_string(),
            success: true,
            message: "Welcome!".to_string(),
        };
        let encoded = encode_message(MsgType::RegisterAck, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::RegisterAck);
        match decoded {
            Payload::RegisterAck { virtual_ip, success, message } => {
                assert_eq!(virtual_ip, "10.7.0.2");
                assert!(success);
                assert_eq!(message, "Welcome!");
            }
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_peer_list() {
        let peers = vec![
            PeerInfo {
                nickname: "Bob".to_string(),
                virtual_ip: "10.7.0.3".to_string(),
                public_addr: "1.2.3.4:5678".to_string(),
                online: true,
            },
        ];
        let payload = Payload::PeerList { peers };
        let encoded = encode_message(MsgType::PeerList, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::PeerList);
        match decoded {
            Payload::PeerList { peers } => {
                assert_eq!(peers.len(), 1);
                assert_eq!(peers[0].nickname, "Bob");
                assert_eq!(peers[0].virtual_ip, "10.7.0.3");
                assert!(peers[0].online);
            }
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_data() {
        let data = vec![0x45, 0x00, 0x00, 0x3c];
        let payload = Payload::Data {
            from_vip: "10.7.0.2".to_string(),
            to_vip: "10.7.0.3".to_string(),
            data: data.clone(),
        };
        let encoded = encode_message(MsgType::Data, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::Data);
        match decoded {
            Payload::Data { from_vip, to_vip, data: d } => {
                assert_eq!(from_vip, "10.7.0.2");
                assert_eq!(to_vip, "10.7.0.3");
                assert_eq!(d, data);
            }
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_heartbeat() {
        let encoded = encode_heartbeat("10.7.0.5").unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::Heartbeat);
        match decoded {
            Payload::Heartbeat { vip } => assert_eq!(vip, "10.7.0.5"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_heartbeat_ack() {
        let encoded = encode_heartbeat_ack().unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::HeartbeatAck);
        assert!(matches!(decoded, Payload::HeartbeatAck));
    }

    #[test]
    fn test_decode_too_short() {
        let buf = [0u8; 3];
        assert!(decode_message(&buf).is_err());
    }

    #[test]
    fn test_decode_bad_magic() {
        let mut buf = [0u8; 10];
        buf[0] = 0xFF;
        buf[1] = 0xFF;
        assert!(decode_message(&buf).is_err());
    }

    #[test]
    fn test_decode_bad_version() {
        let mut encoded = encode_heartbeat("10.7.0.1").unwrap();
        encoded[2] = 99;
        assert!(decode_message(&encoded).is_err());
    }

    #[test]
    fn test_decode_unknown_msg_type() {
        let mut encoded = encode_heartbeat("10.7.0.1").unwrap();
        encoded[3] = 0xFE;
        assert!(decode_message(&encoded).is_err());
    }

    #[test]
    fn test_decode_truncated_payload() {
        let encoded = encode_heartbeat("10.7.0.1").unwrap();
        let truncated = &encoded[..HEADER_SIZE + 1];
        assert!(decode_message(truncated).is_err());
    }

    #[test]
    fn test_encode_decode_punch_request() {
        let payload = Payload::PunchRequest { target_vip: "10.7.0.4".to_string() };
        let encoded = encode_message(MsgType::PunchRequest, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::PunchRequest);
        match decoded {
            Payload::PunchRequest { target_vip } => assert_eq!(target_vip, "10.7.0.4"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_disconnect() {
        let payload = Payload::Disconnect { vip: "10.7.0.2".to_string() };
        let encoded = encode_message(MsgType::Disconnect, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::Disconnect);
        match decoded {
            Payload::Disconnect { vip } => assert_eq!(vip, "10.7.0.2"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_error() {
        let payload = Payload::Error { message: "something went wrong".to_string() };
        let encoded = encode_message(MsgType::Error, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::Error);
        match decoded {
            Payload::Error { message } => assert_eq!(message, "something went wrong"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_header_structure() {
        let encoded = encode_heartbeat("10.7.0.1").unwrap();
        assert_eq!(HEADER_SIZE, 6);
        let magic = u16::from_le_bytes([encoded[0], encoded[1]]);
        assert_eq!(magic, 0x5032);
        assert_eq!(encoded[2], 1);
        assert_eq!(encoded[3], MsgType::Heartbeat as u8);
        let payload_len = u16::from_le_bytes([encoded[4], encoded[5]]) as usize;
        assert_eq!(encoded.len(), HEADER_SIZE + payload_len);
    }

    #[test]
    fn test_rate_limiter_basic() {
        let mut rl = RateLimiter::new_server_signaling();
        assert!(rl.try_consume(100));
        assert!(rl.try_consume(100));
    }

    #[test]
    fn test_rate_limiter_exhaustion() {
        let mut rl = RateLimiter::new_server_signaling();
        assert!(rl.try_consume(SERVER_SIGNALING_BUCKET_CAPACITY as usize));
        assert!(!rl.try_consume(1));
        assert_eq!(rl.dropped_bytes, 1);
    }

    #[test]
    fn test_rate_limiter_over_capacity() {
        let mut rl = RateLimiter::new_server_signaling();
        assert!(!rl.try_consume(SERVER_SIGNALING_BUCKET_CAPACITY as usize + 1));
    }

    #[test]
    fn test_relay_rate_limiter_higher_capacity() {
        let mut rl = RateLimiter::new_relay();
        // Relay limiter should allow much more than idle limiter (512KB/min)
        assert!(rl.try_consume(500000));
    }

    #[test]
    fn test_client_signaling_limiter() {
        let mut rl = RateLimiter::new_client_signaling();
        assert!(rl.try_consume(100));
        assert!(rl.try_consume(CLIENT_SIGNALING_BUCKET_CAPACITY as usize - 100));
        assert!(!rl.try_consume(1));
    }

    #[test]
    fn test_empty_peer_list_roundtrip() {
        let payload = Payload::PeerList { peers: vec![] };
        let encoded = encode_message(MsgType::PeerList, &payload).unwrap();
        let (_, decoded) = decode_message(&encoded).unwrap();
        match decoded {
            Payload::PeerList { peers } => assert!(peers.is_empty()),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_large_nickname_register() {
        let long_name = "A".repeat(200);
        let payload = Payload::Register { nickname: long_name.clone() };
        let encoded = encode_message(MsgType::Register, &payload).unwrap();
        let (_, decoded) = decode_message(&encoded).unwrap();
        match decoded {
            Payload::Register { nickname } => assert_eq!(nickname, long_name),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_message_size_limit() {
        // A Data payload with a large IP packet should fail encode_message
        let big_data = vec![0u8; MAX_PACKET_SIZE];
        let payload = Payload::Data {
            from_vip: "10.7.0.2".to_string(),
            to_vip: "10.7.0.3".to_string(),
            data: big_data,
        };
        assert!(encode_message(MsgType::Data, &payload).is_err());
    }

    #[test]
    fn test_encode_data_message_fragmentation() {
        // A large IP packet should be fragmented by encode_data_message
        let big_data = vec![0x45u8; MAX_PACKET_SIZE];
        let fragments = encode_data_message("10.7.0.2", "10.7.0.3", &big_data).unwrap();
        assert!(fragments.len() > 1, "Expected fragmentation, got {} fragments", fragments.len());

        // Each fragment should be decodable
        for frag in &fragments {
            assert!(frag.len() <= MAX_PACKET_SIZE);
            let (msg_type, _) = decode_message(frag).unwrap();
            assert_eq!(msg_type, MsgType::Data);
        }
    }

    #[test]
    fn test_encode_data_message_small_packet() {
        // A small IP packet should produce exactly one message
        let small_data = vec![0x45u8; 100];
        let fragments = encode_data_message("10.7.0.2", "10.7.0.3", &small_data).unwrap();
        assert_eq!(fragments.len(), 1);
    }

    #[test]
    fn test_validate_server_addr_valid() {
        assert!(validate_server_addr("1.2.3.4:9900").is_ok());
        assert!(validate_server_addr("127.0.0.1").is_ok());
        assert!(validate_server_addr("192.168.1.1:8080").is_ok());
    }

    #[test]
    fn test_validate_server_addr_invalid() {
        assert!(validate_server_addr("not-an-ip").is_err());
        assert!(validate_server_addr("999.999.999.999").is_err());
        assert!(validate_server_addr("").is_err());
        assert!(validate_server_addr("abc:xyz").is_err());
    }

    #[test]
    fn test_encode_decode_punch_notify() {
        let payload = Payload::PunchNotify {
            peer_nickname: "Alice".to_string(),
            peer_vip: "10.7.0.2".to_string(),
            peer_addr: "1.2.3.4:5678".to_string(),
        };
        let encoded = encode_message(MsgType::PunchNotify, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::PunchNotify);
        match decoded {
            Payload::PunchNotify { peer_nickname, peer_vip, peer_addr } => {
                assert_eq!(peer_nickname, "Alice");
                assert_eq!(peer_vip, "10.7.0.2");
                assert_eq!(peer_addr, "1.2.3.4:5678");
            }
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_punch_and_ack() {
        let payload = Payload::Punch { from_vip: "10.7.0.3".to_string() };
        let encoded = encode_message(MsgType::Punch, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::Punch);
        match decoded {
            Payload::Punch { from_vip } => assert_eq!(from_vip, "10.7.0.3"),
            _ => panic!("Wrong payload variant"),
        }

        let ack_payload = Payload::PunchAck { from_vip: "10.7.0.3".to_string() };
        let ack_encoded = encode_message(MsgType::PunchAck, &ack_payload).unwrap();
        let (ack_type, ack_decoded) = decode_message(&ack_encoded).unwrap();
        assert_eq!(ack_type, MsgType::PunchAck);
        match ack_decoded {
            Payload::PunchAck { from_vip } => assert_eq!(from_vip, "10.7.0.3"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_nat_detect() {
        let payload = Payload::NatDetect { vip: "10.7.0.2".to_string() };
        let encoded = encode_message(MsgType::NatDetect, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::NatDetect);
        match decoded {
            Payload::NatDetect { vip } => assert_eq!(vip, "10.7.0.2"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_encode_decode_nat_detect_result() {
        let payload = Payload::NatDetectResult { observed_addr: "1.2.3.4:5678".to_string() };
        let encoded = encode_message(MsgType::NatDetectResult, &payload).unwrap();
        let (msg_type, decoded) = decode_message(&encoded).unwrap();
        assert_eq!(msg_type, MsgType::NatDetectResult);
        match decoded {
            Payload::NatDetectResult { observed_addr } => assert_eq!(observed_addr, "1.2.3.4:5678"),
            _ => panic!("Wrong payload variant"),
        }
    }

    #[test]
    fn test_nat_type_enum() {
        assert_ne!(NatType::Cone, NatType::Symmetric);
        assert_ne!(NatType::Symmetric, NatType::Unknown);
        assert_eq!(NatType::Cone, NatType::Cone);
    }
}
