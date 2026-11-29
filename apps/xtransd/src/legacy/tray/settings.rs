use serde::{Deserialize, Serialize};
use tray_icon::menu::MenuEvent;

#[derive(Serialize, Deserialize, Default, Debug)]
pub struct AppConfig {
    pub auto_start: bool,
}

pub fn set_config(config: &mut AppConfig, event: &MenuEvent) {
    match event.id.as_ref() {
        "1" => {
            println!("Auto Start toggled: {}", !config.auto_start);
            config.auto_start = !config.auto_start;
            if let Err(e) = confy::store("xtrans", "normal", &config) {
                eprintln!("Failed to store config: {}", e);
            }
        }
        _ => {}
    }
    confy::store("xtrans", "normal", config).unwrap();
}
