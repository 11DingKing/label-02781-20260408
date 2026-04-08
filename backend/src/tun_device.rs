use anyhow::{Context, Result};
use pnet::packet::ipv4::Ipv4Packet;
use std::io::Write;
use std::net::Ipv4Addr;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct TunDevice {
    device: Arc<Mutex<tun::platform::Device>>,
    pub virtual_ip: Ipv4Addr,
    pub subnet_mask: Ipv4Addr,
}

impl TunDevice {
    pub async fn create(virtual_ip: &str, subnet_mask: &str) -> Result<Self> {
        let vip: Ipv4Addr = virtual_ip.parse().context("Invalid virtual IP")?;
        let mask: Ipv4Addr = subnet_mask.parse().context("Invalid subnet mask")?;

        let mut config = tun::Configuration::default();
        config
            .address(vip)
            .netmask(mask)
            .up();

        #[cfg(target_os = "linux")]
        config.platform(|config| {
            config.packet_information(false);
        });

        #[cfg(target_os = "macos")]
        config.destination(vip);

        let device = tun::create(&config)
            .context("Failed to create TUN device (may need root/admin privileges)")?;

        Ok(Self {
            device: Arc::new(Mutex::new(device)),
            virtual_ip: vip,
            subnet_mask: mask,
        })
    }

    pub async fn read_packet(&self) -> Result<Vec<u8>> {
        let device = self.device.clone();
        tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut dev = device.blocking_lock();
            let mut buf = vec![0u8; 2048];
            let len = dev.read(&mut buf)?;
            buf.truncate(len);
            Ok::<Vec<u8>, anyhow::Error>(buf)
        })
        .await?
    }

    pub async fn write_packet(&self, packet: &[u8]) -> Result<()> {
        let device = self.device.clone();
        let packet = packet.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut dev = device.blocking_lock();
            dev.write_all(&packet)?;
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }

    pub fn parse_ipv4_packet(data: &[u8]) -> Option<(Ipv4Addr, Ipv4Addr)> {
        if let Some(ipv4) = Ipv4Packet::new(data) {
            Some((ipv4.get_source(), ipv4.get_destination()))
        } else {
            None
        }
    }

    pub fn validate_packet(data: &[u8], expected_subnet: &str) -> bool {
        if let Some((src, dst)) = Self::parse_ipv4_packet(data) {
            let subnet_prefix = expected_subnet.split('.').take(3).collect::<Vec<_>>().join(".");
            let src_str = src.to_string();
            let dst_str = dst.to_string();
            src_str.starts_with(&subnet_prefix) || dst_str.starts_with(&subnet_prefix)
        } else {
            false
        }
    }
}
