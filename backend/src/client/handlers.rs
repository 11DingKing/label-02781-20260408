use crate::protocol::*;
use crate::client::{SharedClientState, RemotePeer, ConnectionStatus};
use crate::tun_device::TunDevice;
use anyhow::Result;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::time::Duration;

pub async fn handle_register_ack(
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

pub async fn handle_peer_list(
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

pub async fn handle_punch_notify(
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

pub async fn perform_punch_attempts(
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
            s.add_outgoing_bytes(punch_msg.len());
            if i == 0 {
                s.punch_timestamps
                    .insert(peer_vip.to_string(), std::time::Instant::now());
            }
        }
        
        tokio::time::sleep(Duration::from_millis(NAT_PUNCH_INTERVAL_MS)).await;
    }
}

pub async fn check_punch_success(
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

pub async fn handle_punch(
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
    s.add_outgoing_bytes(ack.len());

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

pub async fn handle_punch_ack(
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

pub async fn handle_data(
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

pub async fn handle_nat_detect_result(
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

pub async fn handle_unknown_message(
    _socket: &UdpSocket,
    state: &SharedClientState,
    _tun_device: &Arc<Mutex<Option<TunDevice>>>,
    addr: SocketAddr,
) -> Result<()> {
    let mut s = state.lock().await;
    s.add_log(&format!("Unknown message from {}", addr));
    Ok(())
}
