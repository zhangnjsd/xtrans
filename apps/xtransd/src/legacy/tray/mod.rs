pub mod import_image;
pub mod settings;

use btleplug::{api::Peripheral, platform::Peripheral as PeripheralPlatform};
use tray_icon::{TrayIconBuilder, menu::{CheckMenuItem, Menu, MenuEvent, MenuItem, Submenu}};
use crate::tray::{import_image::import_image, settings::AppConfig};
use std::cell::RefCell;

thread_local! {
    static SELECT_DEVICE_MENU: RefCell<Option<Submenu>> = const { RefCell::new(None) };
    static PENDING_DEVICE_NAMES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

pub fn show_tray() {
    let tray_menu = Menu::new();

    // Load config.
    let mut config: AppConfig = confy::load("xtrans", "normal").unwrap();

    let submenu_select_device = Submenu::new("Select device", true);
    SELECT_DEVICE_MENU.with(|menu| {
        *menu.borrow_mut() = Some(submenu_select_device.clone());
    });
    PENDING_DEVICE_NAMES.with(|pending| {
        for name in pending.borrow_mut().drain(..) {
            let item = MenuItem::new(name, true, None);
            submenu_select_device.append_items(&[&item]).unwrap();
        }
    });

    let item_auto_start = CheckMenuItem::new("Auto Start", true, config.auto_start, None);
    let item_exit = MenuItem::new("Exit", true, None);

    tray_menu
        .append_items(&[&submenu_select_device, &item_auto_start, &item_exit])
        .unwrap();

    // Must init GTK before creating the tray icon on Linux.
    #[cfg(target_os = "linux")]
    gtk_init::init();

    let _tray_icon = TrayIconBuilder::new()
        .with_menu(Box::new(tray_menu))
        .with_tooltip("xtrans")
        .with_icon(import_image())
        .build()
        .unwrap();

    // Keep listening for Linux.
    #[cfg(target_os = "linux")]
    {
        std::thread::spawn(move || {
            use crate::tray::settings::set_config;
            while let Ok(event) = MenuEvent::receiver().recv() {
                println!("Menu event: {:?}", event);
                set_config(&mut config, &event);
            }
        });
        gtk::main();
    }

    // Normal condition.
    #[cfg(not(target_os = "linux"))]
    {
        use std::sync::Arc;
        MenuEvent::set_event_handler(Some(Arc::new(move |event| {
            println!("Menu event: {:?}", event);
            set_config(&mut config, &event);
        })));
    }
}

pub async fn inject_device_menu(devices: Vec<PeripheralPlatform>) -> Result<(), Box<dyn std::error::Error>> {
    let submenu_select_device = SELECT_DEVICE_MENU.with(|menu| {
        menu.borrow().clone()
    });

    let mut device_names = Vec::new();

    for peripheral in devices {
        let properties = peripheral.properties().await?;
        if let Some(properties) = properties {
            println!("Peripheral: {:?}", properties.local_name);
            device_names.push(properties.local_name.unwrap_or_else(|| "Unknown".into()));
        }
    }

    if let Some(submenu) = submenu_select_device {
        for name in device_names {
            let item_device = MenuItem::new(name, true, None);
            submenu.append_items(&[&item_device])?;
        }
    } else {
        PENDING_DEVICE_NAMES.with(|pending| {
            pending.borrow_mut().extend(device_names);
        });
    }

    Ok(())
}

#[cfg(target_os = "linux")]
mod gtk_init {
    pub fn init() {
        if gtk::init().is_err() {
            eprintln!("Failed to initialize GTK.");
            return;
        }
    }
}
