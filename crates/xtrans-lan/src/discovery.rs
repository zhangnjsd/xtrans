use std::net::IpAddr;

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use mdns_sd::Receiver;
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
        let id = identity.display_id().to_string();
        let properties = [
            ("v".to_string(), "1".to_string()),
            ("id".to_string(), id.clone()),
            ("name".to_string(), name.to_string()),
            ("plat".to_string(), platform_name(platform).to_string()),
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
        )?;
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

    pub async fn next(&mut self) -> Option<ServiceEvent> {
        self.events.as_mut()?.recv_async().await.ok()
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
    let platform = parse_platform(properties.get_property_val_str("plat")?)?;
    let capabilities = properties.get_property_val_str("caps")?.parse().ok()?;
    let port = properties
        .get_property_val_str("port")
        .and_then(|port| port.parse().ok())
        .unwrap_or(default_port);
    Some(DiscoveredPeer {
        device_id,
        name: properties.get_property_val_str("name")?.to_string(),
        platform,
        capabilities,
        addresses: addresses.iter().map(mdns_sd::ScopedIp::to_ip_addr).collect(),
        port,
    })
}

pub fn decode_device_id(value: &str) -> Option<[u8; 8]> {
    if let Some(hex) = value.strip_prefix("hex:") {
        let bytes = hex.as_bytes();
        if bytes.len() == 16 && bytes.iter().all(u8::is_ascii_hexdigit) {
            let mut id = [0; 8];
            for (index, slot) in id.iter_mut().enumerate() {
                *slot = (digit(bytes[index * 2])? << 4) | digit(bytes[index * 2 + 1])?;
            }
            return Some(id);
        }
        return None;
    }
    let text = value.strip_prefix("XT-").unwrap_or(value).replace('-', "");
    if text.len() != 13 {
        return None;
    }
    let mut bits = 0_u64;
    let mut count = 0_u8;
    let mut output = Vec::with_capacity(8);
    for byte in text.bytes() {
        let index = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"
            .iter()
            .position(|candidate| *candidate == byte.to_ascii_uppercase())? as u64;
        bits = (bits << 5) | u64::from(index);
        count += 5;
        while count >= 8 {
            count -= 8;
            output.push(((bits >> count) & 255) as u8);
        }
    }
    output.try_into().ok()
}

fn digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn platform_name(platform: Platform) -> &'static str {
    match platform {
        Platform::Linux => "linux",
        Platform::Windows => "windows",
        Platform::MacOs => "macos",
        Platform::Android => "android",
    }
}

fn parse_platform(value: &str) -> Option<Platform> {
    match value {
        "linux" => Some(Platform::Linux),
        "windows" => Some(Platform::Windows),
        "macos" => Some(Platform::MacOs),
        "android" => Some(Platform::Android),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};


    use super::*;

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
                ("id".to_string(), identity.display_id().to_string()),
                ("name".to_string(), "laptop".to_string()),
                ("plat".to_string(), "linux".to_string()),
                ("caps".to_string(), "68".to_string()),
                ("port".to_string(), "47820".to_string()),
            ]),
        )
        .expect("service info");
        let addresses = HashSet::from(["192.168.1.2".parse::<IpAddr>().unwrap().into()]);
        let found = peer_from_service(info.get_properties(), &addresses, info.get_port()).unwrap_or_else(|| {
        panic!("resolved peer: {:?}", info.get_properties());
    });
        assert_eq!(found.device_id, identity.device_id());
        assert_eq!(found.port, 47820);
        assert_eq!(found.capabilities, 68);
    }
}
