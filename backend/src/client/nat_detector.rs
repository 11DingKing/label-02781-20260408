use crate::protocol::*;
use crate::client::{SharedClientState, ConnectionStatus};
use anyhow::Result;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::time::{timeout, Duration};

pub struct NatDetectionResult {
    pub nat_type: NatType,
    pub primary_observed_addr: String,
    pub secondary_observed_addr: String,
}

pub async fn detect_nat_type(primary_socket: &UdpSocket, state: &SharedClientState) {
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
