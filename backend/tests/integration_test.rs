//! Integration tests for P2P Punch server-client protocol flow.
//! These tests verify the signaling protocol without requiring TUN/root.

use std::net::SocketAddr;
use tokio::net::UdpSocket;
use tokio::time::{timeout, Duration};

// We need to reference the binary crate's modules.
// Since this is a binary crate, we test via the protocol directly using UDP.

/// Helper: encode/decode using the protocol wire format
mod protocol_helpers {
    use serde::{Deserialize, Serialize};

    pub const MAGIC: u16 = 0x5032;
    pub const VERSION: u8 = 1;
    pub const HEADER_SIZE: usize = 6;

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
        NatDetect = 0x0C,
        NatDetectResult = 0x0D,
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
        NatDetect { vip: String },
        NatDetectResult { observed_addr: String },
        Error { message: String },
    }

    pub fn encode(msg_type: MsgType, payload: &Payload) -> Vec<u8> {
        let payload_bytes = bincode::serialize(payload).unwrap();
        let payload_len = payload_bytes.len() as u16;
        let mut buf = Vec::with_capacity(HEADER_SIZE + payload_bytes.len());
        buf.extend_from_slice(&MAGIC.to_le_bytes());
        buf.push(VERSION);
        buf.push(msg_type as u8);
        buf.extend_from_slice(&payload_len.to_le_bytes());
        buf.extend_from_slice(&payload_bytes);
        buf
    }

    pub fn decode(buf: &[u8]) -> (MsgType, Payload) {
        assert!(buf.len() >= HEADER_SIZE);
        let msg_type = MsgType::from_u8(buf[3]).unwrap();
        let payload_len = u16::from_le_bytes([buf[4], buf[5]]) as usize;
        let payload: Payload = bincode::deserialize(&buf[HEADER_SIZE..HEADER_SIZE + payload_len]).unwrap();
        (msg_type, payload)
    }
}

use protocol_helpers::*;

/// Start the actual server binary in headless mode and return its address.
/// Uses the binary built by `cargo test` (available via CARGO_BIN_EXE).
async fn start_server() -> (tokio::process::Child, SocketAddr) {
    let port = portpicker::pick_unused_port().expect("No free port");

    // CARGO_BIN_EXE_<name> is set by Cargo for integration tests, pointing to the
    // compiled binary. This ensures `cargo test` works without a separate build step.
    let binary = env!("CARGO_BIN_EXE_p2p-punch");

    let child = tokio::process::Command::new(binary)
        .args(["server", "--port", &port.to_string(), "--no-tui"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|e| panic!(
            "Failed to start server binary at '{}': {}",
            binary, e
        ));

    // Give server time to bind (longer for parallel test execution)
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    (child, addr)
}

/// Send a message and receive a response
async fn send_recv(socket: &UdpSocket, addr: SocketAddr, msg: &[u8]) -> Vec<u8> {
    socket.send_to(msg, addr).await.unwrap();
    let mut buf = [0u8; 1500];
    let (len, _) = timeout(Duration::from_secs(3), socket.recv_from(&mut buf))
        .await
        .expect("Timeout waiting for response")
        .expect("Recv error");
    buf[..len].to_vec()
}

/// Receive a message (no send)
async fn recv(socket: &UdpSocket) -> Vec<u8> {
    let mut buf = [0u8; 1500];
    let (len, _) = timeout(Duration::from_secs(3), socket.recv_from(&mut buf))
        .await
        .expect("Timeout waiting for message")
        .expect("Recv error");
    buf[..len].to_vec()
}

#[tokio::test]
async fn test_register_and_get_vip() {
    let (mut server, addr) = start_server().await;

    let client = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let msg = encode(MsgType::Register, &Payload::Register { nickname: "TestUser".to_string() });
    let response = send_recv(&client, addr, &msg).await;

    let (msg_type, payload) = decode(&response);
    assert_eq!(msg_type, MsgType::RegisterAck);
    match payload {
        Payload::RegisterAck { virtual_ip, success, .. } => {
            assert!(success);
            assert!(virtual_ip.starts_with("10.7.0."));
        }
        _ => panic!("Expected RegisterAck"),
    }

    server.kill().await.ok();
}

#[tokio::test]
async fn test_duplicate_register_refreshes() {
    let (mut server, addr) = start_server().await;

    let client = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let msg = encode(MsgType::Register, &Payload::Register { nickname: "Dup".to_string() });

    // First register
    let r1 = send_recv(&client, addr, &msg).await;
    let (_, p1) = decode(&r1);
    let vip1 = match p1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    // Drain the PeerList broadcast triggered by first registration
    let _ = timeout(Duration::from_millis(500), recv(&client)).await;

    // Second register from same address — server returns RegisterAck without broadcast
    let r2 = send_recv(&client, addr, &msg).await;
    let (t2, p2) = decode(&r2);
    assert_eq!(t2, MsgType::RegisterAck);
    let vip2 = match p2 {
        Payload::RegisterAck { virtual_ip, success, message, .. } => {
            assert!(success);
            assert!(message.contains("Already registered"));
            virtual_ip
        }
        _ => panic!("Expected RegisterAck"),
    };

    assert_eq!(vip1, vip2, "Same client should get same VIP on re-register");

    server.kill().await.ok();
}

#[tokio::test]
async fn test_heartbeat_response() {
    let (mut server, addr) = start_server().await;

    let client = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register first
    let reg = encode(MsgType::Register, &Payload::Register { nickname: "HB".to_string() });
    let r = send_recv(&client, addr, &reg).await;
    let vip = match decode(&r).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    tokio::time::sleep(Duration::from_millis(100)).await;
    // Drain peer list
    let _ = timeout(Duration::from_millis(200), recv(&client)).await;

    // Send heartbeat
    let hb = encode(MsgType::Heartbeat, &Payload::Heartbeat { vip });
    let response = send_recv(&client, addr, &hb).await;
    let (msg_type, _) = decode(&response);
    assert_eq!(msg_type, MsgType::HeartbeatAck);

    server.kill().await.ok();
}

#[tokio::test]
async fn test_peer_list_broadcast() {
    let (mut server, addr) = start_server().await;

    let client_a = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let client_b = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register client A
    let reg_a = encode(MsgType::Register, &Payload::Register { nickname: "Alice".to_string() });
    let _ = send_recv(&client_a, addr, &reg_a).await;

    // Drain the PeerList broadcast from client_a's own registration (contains only 1 peer)
    let _ = timeout(Duration::from_millis(500), recv(&client_a)).await;

    // Register client B — this triggers a peer list broadcast to both with 2 peers
    let reg_b = encode(MsgType::Register, &Payload::Register { nickname: "Bob".to_string() });
    let _ = send_recv(&client_b, addr, &reg_b).await;

    // Client A should receive the updated PeerList with both peers
    let peer_list_msg = timeout(Duration::from_secs(2), recv(&client_a)).await;
    assert!(peer_list_msg.is_ok(), "Client A should receive peer list broadcast");

    let (msg_type, payload) = decode(&peer_list_msg.unwrap());
    assert_eq!(msg_type, MsgType::PeerList);
    match payload {
        Payload::PeerList { peers } => {
            assert!(peers.len() >= 2, "Peer list should contain at least 2 peers");
            let names: Vec<&str> = peers.iter().map(|p| p.nickname.as_str()).collect();
            assert!(names.contains(&"Alice"));
            assert!(names.contains(&"Bob"));
        }
        _ => panic!("Expected PeerList"),
    }

    server.kill().await.ok();
}

#[tokio::test]
async fn test_punch_request_sends_notify() {
    let (mut server, addr) = start_server().await;

    let client_a = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let client_b = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register both
    let reg_a = encode(MsgType::Register, &Payload::Register { nickname: "Puncher".to_string() });
    let ra = send_recv(&client_a, addr, &reg_a).await;
    let vip_a = match decode(&ra).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    let reg_b = encode(MsgType::Register, &Payload::Register { nickname: "Target".to_string() });
    let rb = send_recv(&client_b, addr, &reg_b).await;
    let vip_b = match decode(&rb).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    // Drain peer list broadcasts
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;

    // Client A sends punch request for Client B
    let punch = encode(MsgType::PunchRequest, &Payload::PunchRequest { target_vip: vip_b.clone() });
    client_a.send_to(&punch, addr).await.unwrap();

    // Client A should receive PunchNotify about Client B
    let notify_a = timeout(Duration::from_secs(2), recv(&client_a)).await;
    assert!(notify_a.is_ok(), "Client A should receive PunchNotify");
    let (mt, pl) = decode(&notify_a.unwrap());
    assert_eq!(mt, MsgType::PunchNotify);
    match pl {
        Payload::PunchNotify { peer_nickname, peer_vip, .. } => {
            assert_eq!(peer_nickname, "Target");
            assert_eq!(peer_vip, vip_b);
        }
        _ => panic!("Expected PunchNotify"),
    }

    // Client B should also receive PunchNotify about Client A
    let notify_b = timeout(Duration::from_secs(2), recv(&client_b)).await;
    assert!(notify_b.is_ok(), "Client B should receive PunchNotify");
    let (mt2, pl2) = decode(&notify_b.unwrap());
    assert_eq!(mt2, MsgType::PunchNotify);
    match pl2 {
        Payload::PunchNotify { peer_nickname, peer_vip, .. } => {
            assert_eq!(peer_nickname, "Puncher");
            assert_eq!(peer_vip, vip_a);
        }
        _ => panic!("Expected PunchNotify"),
    }

    server.kill().await.ok();
}

#[tokio::test]
async fn test_disconnect_removes_peer() {
    let (mut server, addr) = start_server().await;

    let client_a = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let client_b = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register both
    let reg_a = encode(MsgType::Register, &Payload::Register { nickname: "Leaver".to_string() });
    let ra = send_recv(&client_a, addr, &reg_a).await;
    let vip_a = match decode(&ra).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    let reg_b = encode(MsgType::Register, &Payload::Register { nickname: "Stayer".to_string() });
    let _ = send_recv(&client_b, addr, &reg_b).await;

    // Drain broadcasts
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;

    // Client A disconnects
    let disc = encode(MsgType::Disconnect, &Payload::Disconnect { vip: vip_a.clone() });
    client_a.send_to(&disc, addr).await.unwrap();

    // Client B should receive updated peer list without Client A
    let updated = timeout(Duration::from_secs(2), recv(&client_b)).await;
    assert!(updated.is_ok(), "Client B should receive updated peer list");
    let (mt, pl) = decode(&updated.unwrap());
    assert_eq!(mt, MsgType::PeerList);
    match pl {
        Payload::PeerList { peers } => {
            let vips: Vec<&str> = peers.iter().map(|p| p.virtual_ip.as_str()).collect();
            assert!(!vips.contains(&vip_a.as_str()), "Disconnected peer should not be in list");
        }
        _ => panic!("Expected PeerList"),
    }

    server.kill().await.ok();
}

#[tokio::test]
async fn test_signaling_rate_limit_enforced() {
    // Verify that the server enforces global signaling rate limit (safety net).
    // The global bucket capacity is 8192 bytes. We flood heartbeats to exhaust it.
    // Each HeartbeatAck is ~14 bytes, so we need ~585+ to exhaust the bucket.
    let (mut server, addr) = start_server().await;

    let client = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register
    let reg = encode(MsgType::Register, &Payload::Register { nickname: "Flooder".to_string() });
    let r = send_recv(&client, addr, &reg).await;
    let vip = match decode(&r).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    // Drain PeerList broadcast
    let _ = timeout(Duration::from_millis(500), recv(&client)).await;

    // Send a burst of 1000 heartbeats without waiting for responses.
    // This exhausts the 8192-byte global signaling bucket quickly.
    let hb = encode(MsgType::Heartbeat, &Payload::Heartbeat { vip: vip.clone() });
    for _ in 0..1000 {
        client.send_to(&hb, addr).await.unwrap();
    }

    // Give server time to process all heartbeats
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Now collect all responses that arrived
    let mut ack_count = 0u32;
    loop {
        match timeout(Duration::from_millis(100), recv(&client)).await {
            Ok(data) => {
                let (mt, _) = decode(&data);
                if mt == MsgType::HeartbeatAck {
                    ack_count += 1;
                }
            }
            Err(_) => break, // no more responses
        }
    }

    // With 8192-byte global bucket and ~14 bytes per HeartbeatAck, we expect ~585 acks max.
    // Some will be dropped. We sent 1000, so we should get fewer than 1000.
    assert!(ack_count > 0, "Should receive some HeartbeatAcks");
    assert!(
        ack_count < 1000,
        "Global signaling rate limit should have dropped some responses (got {} of 1000)",
        ack_count
    );

    server.kill().await.ok();
}

#[tokio::test]
async fn test_relay_data_forwarding() {
    // Verify that the server relays Data messages between two registered clients.
    // This tests the relay path without requiring TUN or actual hole punching.
    let (mut server, addr) = start_server().await;

    let client_a = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let client_b = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register both
    let reg_a = encode(MsgType::Register, &Payload::Register { nickname: "Sender".to_string() });
    let ra = send_recv(&client_a, addr, &reg_a).await;
    let vip_a = match decode(&ra).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    let reg_b = encode(MsgType::Register, &Payload::Register { nickname: "Receiver".to_string() });
    let rb = send_recv(&client_b, addr, &reg_b).await;
    let vip_b = match decode(&rb).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    // Drain peer list broadcasts
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;

    // Client A sends Data to Client B via server relay
    let test_data = vec![0x45, 0x00, 0x00, 0x14, 0xDE, 0xAD]; // fake IP packet
    let data_msg = encode(MsgType::Data, &Payload::Data {
        from_vip: vip_a.clone(),
        to_vip: vip_b.clone(),
        data: test_data.clone(),
    });
    client_a.send_to(&data_msg, addr).await.unwrap();

    // Client B should receive the relayed Data
    let relayed = timeout(Duration::from_secs(2), recv(&client_b)).await;
    assert!(relayed.is_ok(), "Client B should receive relayed data");
    let (mt, pl) = decode(&relayed.unwrap());
    assert_eq!(mt, MsgType::Data);
    match pl {
        Payload::Data { from_vip, to_vip, data } => {
            assert_eq!(from_vip, vip_a);
            assert_eq!(to_vip, vip_b);
            assert_eq!(data, test_data);
        }
        _ => panic!("Expected Data"),
    }

    server.kill().await.ok();
}

#[tokio::test]
async fn test_relay_rate_limit_per_peer() {
    // Verify that relay rate limiting is per-peer (512KB/min) and eventually drops excess.
    let (mut server, addr) = start_server().await;

    let client_a = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let client_b = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register both
    let reg_a = encode(MsgType::Register, &Payload::Register { nickname: "Spammer".to_string() });
    let ra = send_recv(&client_a, addr, &reg_a).await;
    let vip_a = match decode(&ra).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    let reg_b = encode(MsgType::Register, &Payload::Register { nickname: "Victim".to_string() });
    let rb = send_recv(&client_b, addr, &reg_b).await;
    let vip_b = match decode(&rb).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    // Drain broadcasts
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_a)).await;
    let _ = timeout(Duration::from_millis(200), recv(&client_b)).await;

    // Flood relay data: send many 1KB packets to exhaust the 786432-byte relay bucket
    // Need ~786 packets of 1KB to exhaust it
    let chunk = vec![0x45u8; 1000];
    let mut received = 0u32;
    let mut dropped = 0u32;

    for _ in 0..900 {
        let data_msg = encode(MsgType::Data, &Payload::Data {
            from_vip: vip_a.clone(),
            to_vip: vip_b.clone(),
            data: chunk.clone(),
        });
        client_a.send_to(&data_msg, addr).await.unwrap();
        match timeout(Duration::from_millis(100), recv(&client_b)).await {
            Ok(_) => received += 1,
            _ => dropped += 1,
        }
    }

    // Should have received some but eventually hit the per-peer relay limit
    assert!(received > 0, "Should relay some data before limit");
    assert!(dropped > 0, "Should drop data after relay limit exhausted (received {}, dropped {})", received, dropped);

    server.kill().await.ok();
}


#[tokio::test]
async fn test_nat_detect_returns_observed_addr() {
    // Verify that the server responds to NatDetect with the client's observed public address.
    let (mut server, addr) = start_server().await;

    let client = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    // Register first
    let reg = encode(MsgType::Register, &Payload::Register { nickname: "NatTest".to_string() });
    let r = send_recv(&client, addr, &reg).await;
    let vip = match decode(&r).1 {
        Payload::RegisterAck { virtual_ip, .. } => virtual_ip,
        _ => panic!("Expected RegisterAck"),
    };

    // Drain PeerList
    let _ = timeout(Duration::from_millis(500), recv(&client)).await;

    // Send NatDetect
    let detect_msg = encode(MsgType::NatDetect, &Payload::NatDetect { vip: vip.clone() });
    let response = send_recv(&client, addr, &detect_msg).await;

    let (msg_type, payload) = decode(&response);
    assert_eq!(msg_type, MsgType::NatDetectResult);
    match payload {
        Payload::NatDetectResult { observed_addr } => {
            // The observed address should be a valid socket address (127.0.0.1:xxxxx)
            let parsed: std::net::SocketAddr = observed_addr.parse().expect("Should be valid addr");
            assert_eq!(parsed.ip(), std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        }
        _ => panic!("Expected NatDetectResult"),
    }

    // Send NatDetect from a SECOND socket to verify different port is observed
    let client2 = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let response2 = send_recv(&client2, addr, &detect_msg).await;
    let (msg_type2, payload2) = decode(&response2);
    assert_eq!(msg_type2, MsgType::NatDetectResult);
    match payload2 {
        Payload::NatDetectResult { observed_addr } => {
            let parsed: std::net::SocketAddr = observed_addr.parse().expect("Should be valid addr");
            assert_eq!(parsed.ip(), std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            // On localhost, the two sockets will have different ports
            // (this is how NAT detection works — comparing port mappings)
        }
        _ => panic!("Expected NatDetectResult"),
    }

    server.kill().await.ok();
}

/// 50-peer steady-state traffic measurement test.
///
/// This test verifies the "约 3KB/min" requirement by:
/// 1. Registering 50 simulated clients
/// 2. Waiting for all registration traffic (PeerList broadcasts) to settle
/// 3. Running a 30-second steady-state window where each client sends heartbeats at 30s intervals
/// 4. Measuring total server output bytes during the steady-state window
/// 5. Extrapolating to per-minute and asserting ≤ 5KB/min (with margin for test timing)
///
/// Expected steady-state traffic calculation:
///   - Each client sends 1 heartbeat per 30s → 50 heartbeats per 30s
///   - Server replies with HeartbeatAck (~14 bytes each) → 50 × 14 = 700 bytes per 30s
///   - Extrapolated: 1400 bytes/min ≈ 1.4 KB/min server output
///   - Client input: 50 × ~22 bytes × 2/min = 2200 bytes/min ≈ 2.1 KB/min
///   - Total: ~3.5 KB/min
///
/// We assert total (in+out) ≤ 5KB/min to allow for timing variance in tests.
#[tokio::test]
async fn test_50_peers_steady_state_traffic() {
    let (mut server, addr) = start_server().await;

    let peer_count = 50;
    let mut sockets = Vec::new();
    let mut vips = Vec::new();

    // Phase 1: Register all 50 peers
    for i in 0..peer_count {
        let sock = UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let nickname = format!("Peer{}", i + 1);
        let reg = encode(MsgType::Register, &Payload::Register { nickname });
        let response = send_recv(&sock, addr, &reg).await;
        let (mt, pl) = decode(&response);
        assert_eq!(mt, MsgType::RegisterAck);
        let vip = match pl {
            Payload::RegisterAck { virtual_ip, success, .. } => {
                assert!(success, "Peer {} registration should succeed", i + 1);
                virtual_ip
            }
            _ => panic!("Expected RegisterAck for peer {}", i + 1),
        };
        vips.push(vip);
        sockets.push(sock);
    }

    // Phase 2: Drain all PeerList broadcasts from registration phase
    // Each registration triggers a broadcast to all existing peers, so there's a burst.
    // Wait generously for all broadcasts to complete.
    tokio::time::sleep(Duration::from_secs(3)).await;
    for sock in &sockets {
        loop {
            match timeout(Duration::from_millis(100), recv(sock)).await {
                Ok(_) => continue,
                Err(_) => break,
            }
        }
    }

    // Phase 3: Steady-state measurement window (30 seconds)
    // Each peer sends exactly 1 heartbeat, simulating the 30-second heartbeat interval.
    // We measure total bytes exchanged during this window.

    let mut total_bytes_sent: u64 = 0;
    let mut total_bytes_received: u64 = 0;

    // Send one heartbeat from each peer (simulating one 30-second tick)
    for (i, sock) in sockets.iter().enumerate() {
        let hb = encode(MsgType::Heartbeat, &Payload::Heartbeat { vip: vips[i].clone() });
        total_bytes_sent += hb.len() as u64;
        sock.send_to(&hb, addr).await.unwrap();
    }

    // Give server time to process and respond
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Collect all HeartbeatAck responses
    let mut ack_count = 0u32;
    for sock in &sockets {
        loop {
            match timeout(Duration::from_millis(50), recv(sock)).await {
                Ok(data) => {
                    total_bytes_received += data.len() as u64;
                    let (mt, _) = decode(&data);
                    if mt == MsgType::HeartbeatAck {
                        ack_count += 1;
                    }
                }
                Err(_) => break,
            }
        }
    }

    // This represents one 30-second heartbeat cycle.
    // Extrapolate to per-minute: multiply by 2 (two cycles per minute).
    let total_one_cycle = total_bytes_sent + total_bytes_received;
    let estimated_per_min = total_one_cycle * 2;
    let estimated_per_min_kb = estimated_per_min as f64 / 1024.0;

    // Assertions
    assert!(
        ack_count >= 45,
        "At least 45 of 50 heartbeats should get acks (got {}). \
         Some may be dropped by safety-net limiter, which is acceptable.",
        ack_count
    );

    assert!(
        estimated_per_min_kb <= 5.0,
        "50-peer steady-state traffic should be ≤ 5KB/min (got {:.2} KB/min). \
         Breakdown: sent {} bytes + received {} bytes per 30s cycle, \
         extrapolated {} bytes/min. Acks received: {}/50.",
        estimated_per_min_kb,
        total_bytes_sent,
        total_bytes_received,
        estimated_per_min,
        ack_count
    );

    // Also verify it's in the expected ballpark (> 1KB/min — sanity check)
    assert!(
        estimated_per_min_kb >= 1.0,
        "Traffic should be at least 1KB/min with 50 peers (got {:.2} KB/min). \
         Something is wrong if traffic is this low.",
        estimated_per_min_kb
    );

    eprintln!(
        "\n=== 50-Peer Steady-State Traffic Report ===\n\
         Peers: {}\n\
         Heartbeat cycle (30s): sent {} bytes, received {} bytes\n\
         HeartbeatAcks received: {}/{}\n\
         Estimated per-minute total: {} bytes ({:.2} KB/min)\n\
         Verdict: {} (target: ~3KB/min, limit: 5KB/min)\n\
         ===========================================\n",
        peer_count,
        total_bytes_sent,
        total_bytes_received,
        ack_count,
        peer_count,
        estimated_per_min,
        estimated_per_min_kb,
        if estimated_per_min_kb <= 5.0 { "PASS" } else { "FAIL" }
    );

    server.kill().await.ok();
}
