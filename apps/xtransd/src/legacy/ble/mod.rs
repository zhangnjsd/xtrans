//! BLE Clipboard transfer module
//! 
//! This module provides functionality for transferring clipboard data over Bluetooth Low Energy (BLE). It defines the necessary structures, traits, and methods to facilitate the sending and receiving of clipboard content between devices using BLE communication protocols.

use btleplug::api::{bleuuid::uuid_from_u16, Central, Manager as _, Peripheral as _, ScanFilter, WriteType};
use btleplug::platform::{Adapter, Manager, Peripheral};
use rand::{RngExt, rng};
use std::error::Error;
use std::thread;
use std::time::Duration;
use tokio::time;
use uuid::Uuid;

use crate::tray;

pub async fn start_ble_clipboard_sync() -> Result<(), Box<dyn std::error::Error>> {
    let manager = Manager::new().await.unwrap();

    // Get the first available adapter
    let adapters = manager.adapters().await?;
    let central = adapters.into_iter().nth(0).unwrap();

    // Scanning for BLE devices
    central.start_scan(ScanFilter::default()).await?;
    time::sleep(Duration::from_secs(2)).await;

    println!("Scanning Results:");
    let peripherals = central.peripherals().await?;
    tray::inject_device_menu(peripherals).await?;

    println!("BLE Clipboard Transfer Module Initialized.");
    Ok(())
}
