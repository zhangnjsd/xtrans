use std::net::IpAddr;

use mdns_sd::Receiver;
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use xtrans_core::identity::Identity;
use xtrans_proto::consts::{Caps, MDNS_SERVICE};
use xtrans_proto::msg::Platform;

use crate::error::Result;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiscoveredPeer {
    pub device_id: [u8; 8],
    pub name: String,
    pub platform: Platform,
    pub capabilities: u32,
    pub addresses: Vec<IpAddr>,
    pub port: u16,
}

impl DiscoveredPeer {
    pub fn addresses(&self) -> impl Iterator<Item = std::net::SocketAddr> + '_ {
        self.addresses
            .iter()
            .map(|address| std::net::SocketAddr::new(*address, self.port))
    }
}

pub struct Discovery {
    daemon: ServiceDaemon,
    registration: Option<String>,
    events: Option<Receiver<ServiceEvent>>,
}

impl Discovery {
    pub fn new() -> Result<Self> {
        Ok(Self {
            daemon: ServiceDaemon::new()?,
            registration: None,
            events: None,
        })
    }

    pub fn advertise(
        &mut self,
        identity: &Identity,
        name: &str,
        platform: Platform,
        capabilities: Caps,
        port: u16,
    ) -> Result<()> {
        let id = encode_device_id(&identity.device_id());
        let properties = [
            ("v".to_string(), "1".to_string()),
            ("id".to_string(), id.clone()),
            ("name".to_string(), encode_name(name)),
            ("plat".to_string(), (platform as u8).to_string()),
            ("caps".to_string(), capabilities.bits().to_string()),
            ("port".to_string(), port.to_string()),
        ];
        let info = ServiceInfo::new(
            MDNS_SERVICE,
            &id,
            &format!("{id}.local."),
            "",
            port,
            &properties[..],
        )?
        // Fill the address records from the interfaces mdns-sd joined; an
        // explicit address list would go stale when the network changes.
        .enable_addr_auto();
        self.daemon.register(info.clone())?;
        self.registration = Some(info.get_fullname().to_string());
        Ok(())
    }

    pub fn browse(&mut self) -> Result<()> {
        if self.events.is_none() {
            self.events = Some(self.daemon.browse(MDNS_SERVICE)?);
        }
        Ok(())
    }

    /// Waits for the next resolved peer, skipping the local device.
    /// Waits for the next peer other than `local`. Returns `None` when the
    /// mDNS daemon stops. When discovery never started, this never resolves, so
    /// callers may select on it without spinning.
    pub async fn next_peer(&mut self, local: [u8; 8]) -> Option<DiscoveredPeer> {
        loop {
            let event = self.next().await?;
            if let Some(peer) = peer_from_event(event)
                && peer.device_id != local
            {
                return Some(peer);
            }
        }
    }

    pub async fn next(&mut self) -> Option<ServiceEvent> {
        match self.events.as_mut() {
            Some(events) => events.recv_async().await.ok(),
            None => std::future::pending().await,
        }
    }

    pub fn unregister(&mut self) {
        if let Some(name) = self.registration.take() {
            let _ = self.daemon.unregister(&name);
        }
    }

    pub fn shutdown(self) -> Result<()> {
        self.daemon.shutdown()?;
        Ok(())
    }
}

pub fn peer_from_event(event: ServiceEvent) -> Option<DiscoveredPeer> {
    let ServiceEvent::ServiceResolved(info) = event else {
        return None;
    };
    peer_from_service(info.get_properties(), info.get_addresses(), info.get_port())
}

fn peer_from_service(
    properties: &mdns_sd::TxtProperties,
    addresses: &std::collections::HashSet<mdns_sd::ScopedIp>,
    default_port: u16,
) -> Option<DiscoveredPeer> {
    if properties.get_property_val_str("v")? != "1" {
        return None;
    }
    let device_id = decode_device_id(properties.get_property_val_str("id")?)?;
    let platform = properties
        .get_property_val_str("plat")
        .and_then(|value| value.parse::<u8>().ok())
        .and_then(|value| Platform::try_from(value).ok())?;
    let capabilities = properties.get_property_val_str("caps")?.parse().ok()?;
    let port = properties
        .get_property_val_str("port")
        .and_then(|port| port.parse().ok())
        .unwrap_or(default_port);
    Some(DiscoveredPeer {
        device_id,
        name: decode_name(properties.get_property_val_str("name")?)?,
        platform,
        capabilities,
        addresses: addresses
            .iter()
            .map(mdns_sd::ScopedIp::to_ip_addr)
            .collect(),
        port,
    })
}

/// Formats a device ID as the 16 hexadecimal digits carried in mDNS TXT.
pub fn encode_device_id(id: &[u8; 8]) -> String {
    id.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Parses the 16 hexadecimal digits carried in mDNS TXT.
pub fn decode_device_id(value: &str) -> Option<[u8; 8]> {
    let bytes = value.as_bytes();
    if bytes.len() != 16 || !bytes.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let mut id = [0; 8];
    for (index, slot) in id.iter_mut().enumerate() {
        *slot = (digit(bytes[index * 2])? << 4) | digit(bytes[index * 2 + 1])?;
    }
    Some(id)
}

fn digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Percent-encodes a device name per RFC 3986 (unreserved characters stay as is).
fn encode_name(name: &str) -> String {
    let mut encoded = String::with_capacity(name.len());
    for byte in name.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char)
            }
            other => encoded.push_str(&format!("%{other:02X}")),
        }
    }
    encoded
}

/// Decodes a percent-encoded device name; non-UTF-8 is replaced lossily.
fn decode_name(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                let hi = digit(*bytes.get(index + 1)?)?;
                let lo = digit(*bytes.get(index + 2)?)?;
                decoded.push((hi << 4) | lo);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    Some(String::from_utf8_lossy(&decoded).into_owned())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::*;

    #[test]
    fn name_round_trips_through_percent_encoding() {
        let name = "shizaku's 笔记本 (work) 100%";
        assert_eq!(
            encode_name(name),
            "shizaku%27s%20%E7%AC%94%E8%AE%B0%E6%9C%AC%20%28work%29%20100%25"
        );
        assert_eq!(decode_name(&encode_name(name)).as_deref(), Some(name));
    }

    #[test]
    fn parses_advertisement() {
        let identity = Identity::generate();
        let info = ServiceInfo::new(
            MDNS_SERVICE,
            "device",
            "laptop.local.",
            "192.168.1.2",
            47820,
            HashMap::from([
                ("v".to_string(), "1".to_string()),
                ("id".to_string(), encode_device_id(&identity.device_id())),
                ("name".to_string(), "laptop".to_string()),
                ("plat".to_string(), "1".to_string()),
                ("caps".to_string(), "68".to_string()),
                ("port".to_string(), "47820".to_string()),
            ]),
        )
        .expect("service info");
        let addresses = HashSet::from(["192.168.1.2".parse::<IpAddr>().unwrap().into()]);
        assert_eq!(decode_device_id("not-hex"), None);
        assert_eq!(decode_device_id("0123"), None);
        let found = peer_from_service(info.get_properties(), &addresses, info.get_port())
            .unwrap_or_else(|| {
                panic!("resolved peer: {:?}", info.get_properties());
            });
        assert_eq!(found.device_id, identity.device_id());
        assert_eq!(found.port, 47820);
        assert_eq!(found.capabilities, 68);
    }
}
