use crate::capability::PeerInfo;
use crate::fragment::DEFAULT_ATT_MTU;
use crate::link::{Channel, PacketIo};
use crate::transport::{BleLink, Notification};
use crate::{Error, Result};
use async_trait::async_trait;
use btleplug::api::{
    Central, CentralEvent, Characteristic, Manager as _, Peripheral as _, ScanFilter, WriteType,
};
use btleplug::platform::{Adapter, Manager, Peripheral};
use futures_util::StreamExt;
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use uuid::Uuid;
use xtrans_proto::consts::{
    BLE_GATT_CREDIT, BLE_GATT_CTRL, BLE_GATT_DATA, BLE_GATT_INFO, BLE_GATT_SERVICE,
};

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

fn uuid(value: &str) -> Uuid {
    Uuid::parse_str(value).expect("valid xtrans UUID")
}

pub fn service_uuid() -> Uuid {
    uuid(BLE_GATT_SERVICE)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredDevice {
    pub id: String,
    pub name: Option<String>,
    pub rssi: Option<i16>,
}

pub struct BleCentral {
    adapter: Adapter,
}

impl BleCentral {
    pub async fn new() -> Result<Self> {
        let manager = Manager::new().await?;
        let adapter = manager
            .adapters()
            .await?
            .into_iter()
            .next()
            .ok_or(Error::AdapterUnavailable)?;
        Ok(Self { adapter })
    }

    pub fn from_adapter(adapter: Adapter) -> Self {
        Self { adapter }
    }

    pub async fn scan(&self, duration: Duration) -> Result<Vec<DiscoveredDevice>> {
        let before: HashSet<String> = self
            .adapter
            .peripherals()
            .await?
            .into_iter()
            .map(|peripheral| peripheral.id().to_string())
            .collect();
        self.adapter
            .start_scan(ScanFilter {
                services: vec![service_uuid()],
            })
            .await?;
        let mut events = self.adapter.events().await?;
        let mut discovered = HashSet::new();
        let deadline = Instant::now() + duration;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline.into()) => break,
                event = events.next() => match event {
                    Some(CentralEvent::DeviceDiscovered(id)) => {
                        let id = id.to_string();
                        if !before.contains(&id) {
                            discovered.insert(id);
                        }
                    }
                    Some(CentralEvent::DeviceUpdated(id)) => {
                        discovered.insert(id.to_string());
                    }
                    Some(CentralEvent::ServicesAdvertisement { id, services })
                        if services.contains(&service_uuid()) =>
                    {
                        discovered.insert(id.to_string());
                    }
                    Some(CentralEvent::ServiceDataAdvertisement { id, service_data })
                        if service_data.contains_key(&service_uuid()) =>
                    {
                        discovered.insert(id.to_string());
                    }
                    None => break,
                    _ => {}
                }
            }
        }
        self.adapter.stop_scan().await?;
        let mut devices = Vec::new();
        for peripheral in self.adapter.peripherals().await? {
            let id = peripheral.id().to_string();
            let Some(properties) = peripheral.properties().await? else {
                continue;
            };
            if discovered.contains(&id)
                || properties.services.contains(&service_uuid())
                || properties.service_data.contains_key(&service_uuid())
            {
                devices.push(DiscoveredDevice {
                    id,
                    name: properties.local_name,
                    rssi: properties.rssi,
                });
            }
        }
        Ok(devices)
    }

    pub async fn connect(&self, peripheral: Peripheral) -> Result<(PeerInfo, BleLink<GattIo>)> {
        if !peripheral.is_connected().await? {
            tokio::time::timeout(CONNECT_TIMEOUT, peripheral.connect())
                .await
                .map_err(|_| Error::DeviceNotFound(peripheral.id().to_string()))??;
        }
        peripheral.discover_services().await?;
        let service = peripheral
            .services()
            .into_iter()
            .find(|service| service.uuid == service_uuid())
            .ok_or(Error::ServiceNotFound)?;
        let characteristic = |target: Uuid, name| {
            service
                .characteristics
                .iter()
                .find(|characteristic| characteristic.uuid == target)
                .cloned()
                .ok_or(Error::CharacteristicNotFound(name))
        };
        let info = characteristic(uuid(BLE_GATT_INFO), "INFO")?;
        let ctrl = characteristic(uuid(BLE_GATT_CTRL), "CTRL")?;
        let data = characteristic(uuid(BLE_GATT_DATA), "DATA")?;
        let credit = characteristic(uuid(BLE_GATT_CREDIT), "CREDIT")?;
        let info = PeerInfo::decode_cbor(&peripheral.read(&info).await?)?;
        for characteristic in [&ctrl, &data, &credit] {
            peripheral.subscribe(characteristic).await?;
        }
        // btleplug negotiates MTU through the platform connection API.
        let att_mtu = usize::from(peripheral.mtu()).max(DEFAULT_ATT_MTU);
        let mut notifications = peripheral.notifications().await?;
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(notification) = notifications.next().await {
                let channel = if notification.uuid == ctrl.uuid {
                    Channel::Ctrl
                } else if notification.uuid == data.uuid {
                    Channel::Data
                } else if notification.uuid == credit.uuid {
                    Channel::Credit
                } else {
                    continue;
                };
                if tx
                    .send(Notification {
                        channel,
                        value: notification.value,
                    })
                    .is_err()
                {
                    break;
                }
            }
        });
        let io = GattIo {
            peripheral,
            ctrl,
            data,
            credit,
        };
        Ok((info, BleLink::new(io, rx, att_mtu)))
    }

    pub async fn peripherals(&self) -> Result<Vec<Peripheral>> {
        Ok(self.adapter.peripherals().await?)
    }

    /// Disconnects every connected peripheral that runs the xtrans service.
    /// A process that exits without closing its links leaves them up in
    /// BlueZ; the peer still runs the old session and would read a new
    /// handshake as garbage.
    pub async fn disconnect_stale(&self) -> Result<usize> {
        let mut dropped = 0;
        for peripheral in self.adapter.peripherals().await? {
            if peripheral.is_connected().await?
                && peripheral
                    .services()
                    .iter()
                    .any(|service| service.uuid == service_uuid())
            {
                let _ = peripheral.disconnect().await;
                dropped += 1;
            }
        }
        Ok(dropped)
    }
}

pub struct GattIo {
    peripheral: Peripheral,
    ctrl: Characteristic,
    data: Characteristic,
    credit: Characteristic,
}

#[async_trait]
impl PacketIo for GattIo {
    async fn write(&mut self, channel: Channel, packet: &[u8]) -> Result<()> {
        let (characteristic, write_type) = match channel {
            Channel::Ctrl => (&self.ctrl, WriteType::WithResponse),
            Channel::Data => (&self.data, WriteType::WithoutResponse),
            Channel::Credit => (&self.credit, WriteType::WithoutResponse),
        };
        self.peripheral
            .write(characteristic, packet, write_type)
            .await?;
        Ok(())
    }

    async fn replenish(&mut self, credits: u16) -> Result<()> {
        self.peripheral
            .write(
                &self.credit,
                &credits.to_be_bytes(),
                WriteType::WithoutResponse,
            )
            .await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        self.peripheral.disconnect().await?;
        Ok(())
    }
}
