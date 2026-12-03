//! Linux StatusNotifierItem/AppIndicator tray without a GTK event loop.

use crate::ipc::{IpcCommand, IpcService, UiSnapshot};
use ksni::{Tray, TrayMethods, menu::*};
use tokio::sync::mpsc;

#[derive(Debug)]
struct XtransTray {
    snapshot: UiSnapshot,
    commands: mpsc::Sender<IpcCommand>,
}

impl XtransTray {
    fn send(&self, command: IpcCommand) {
        if let Err(error) = self.commands.try_send(command) {
            tracing::warn!(%error, "tray command queue is unavailable");
        }
    }

    /// The newest routing decisions, one disabled row each.
    fn recent_routing(&self) -> Vec<MenuItem<Self>> {
        self.snapshot
            .routing_decisions
            .iter()
            .take(5)
            .map(|decision| {
                // Shown as local wall-clock text; the timestamp itself stays in the export.
                let seconds = decision.timestamp_ms / 1000;
                let time = format!(
                    "{:02}:{:02}:{:02}",
                    seconds / 3600 % 24,
                    seconds / 60 % 60,
                    seconds % 60
                );
                StandardItem {
                    label: format!(
                        "{time} {} via {} [{}]",
                        decision.chosen,
                        decision.rule,
                        decision.candidates.join(", ")
                    ),
                    enabled: false,
                    ..Default::default()
                }
                .into()
            })
            .collect()
    }

    fn action(label: impl Into<String>, command: IpcCommand) -> MenuItem<Self> {
        StandardItem {
            label: label.into(),
            activate: Box::new(move |tray: &mut Self| tray.send(command.clone())),
            ..Default::default()
        }
        .into()
    }
}

impl Tray for XtransTray {
    fn id(&self) -> String {
        "org.xtrans.xtrans".into()
    }
    fn title(&self) -> String {
        "xtrans".into()
    }
    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        let icon = include_bytes!("../../../assets/icon.png");
        let pixmap = image::load_from_memory(icon)
            .expect("failed to load icon")
            .to_rgba8();
        let (width, height) = pixmap.dimensions();
        vec![ksni::Icon {
            width: width as i32,
            height: height as i32,
            data: pixmap.into_raw(),
        }]
    }
    fn tool_tip(&self) -> ksni::ToolTip {
        ksni::ToolTip {
            title: "xtrans".into(),
            description: if self.snapshot.daemon_running {
                "Connected to the transfer daemon".into()
            } else {
                "Daemon unavailable".into()
            },
            ..Default::default()
        }
    }

    fn menu(&self) -> Vec<MenuItem<Self>> {
        let mut items = Vec::new();
        if let Some(pairing) = &self.snapshot.pairing {
            let peer_id = pairing.peer_id.clone();
            items.push(
                StandardItem {
                    label: format!(
                        "Pairing request: {} · code {}",
                        if pairing.peer_name.is_empty() {
                            "unknown device"
                        } else {
                            &pairing.peer_name
                        },
                        pairing.sas
                    ),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
            );
            items.push(Self::action(
                "Accept pairing",
                IpcCommand::PairDecision {
                    peer_id: peer_id.clone(),
                    accept: true,
                },
            ));
            items.push(Self::action(
                "Reject pairing",
                IpcCommand::PairDecision {
                    peer_id,
                    accept: false,
                },
            ));
            items.push(MenuItem::Separator);
        }
        if let Some(pending) = &self.snapshot.pending_transfer {
            let transfer_id = pending.tid.clone();
            items.push(
                StandardItem {
                    label: format!(
                        "Incoming file: {} ({})",
                        pending.name,
                        human_size(pending.size)
                    ),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
            );
            items.push(Self::action(
                "Accept file",
                IpcCommand::TransferDecision {
                    transfer_id: transfer_id.clone(),
                    accept: true,
                },
            ));
            items.push(Self::action(
                "Decline file",
                IpcCommand::TransferDecision {
                    transfer_id,
                    accept: false,
                },
            ));
            items.push(MenuItem::Separator);
        }
        let peer_count = self.snapshot.peers.len();
        let mut peers = Vec::with_capacity(peer_count.max(1));
        if self.snapshot.peers.is_empty() {
            peers.push(
                StandardItem {
                    label: "No paired devices".into(),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
            );
        } else {
            peers.extend(self.snapshot.peers.iter().map(|peer| {
                let transport = if peer.online {
                    peer.transport.clone().unwrap_or_else(|| "lan".into())
                } else {
                    "offline".into()
                };
                StandardItem {
                    label: format!("{} · {transport}", peer.name),
                    enabled: false,
                    ..Default::default()
                }
                .into()
            }));
        }
        peers.push(MenuItem::Separator);
        peers.push(Self::action(
            "Pair with a new device…",
            IpcCommand::PairDevice,
        ));
        if self.snapshot.relay_url.is_some() {
            peers.push(Self::action(
                "Pair with a code…",
                IpcCommand::PairWithCode { code: None },
            ));
        }
        if let Some(address) = self.snapshot.listen.first() {
            peers.push(
                StandardItem {
                    label: format!("This device: {address}"),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
            );
        }
        items.push(
            SubMenu {
                label: format!("Devices ({peer_count})"),
                submenu: peers,
                ..Default::default()
            }
            .into(),
        );

        let clipboard = self.snapshot.clipboard_enabled;
        items.push(
            CheckmarkItem {
                label: "Clipboard synchronization".into(),
                checked: clipboard,
                activate: Box::new(move |tray: &mut Self| {
                    tray.send(IpcCommand::UpdateSettings {
                        settings: crate::ipc::SettingsPatch {
                            clipboard_enabled: Some(!clipboard),
                            ..Default::default()
                        },
                    })
                }),
                ..Default::default()
            }
            .into(),
        );
        let file_targets = self
            .snapshot
            .peers
            .iter()
            .filter(|peer| peer.online)
            .map(|peer| {
                Self::action(
                    peer.name.clone(),
                    IpcCommand::PickFiles {
                        peer_id: peer.id.clone(),
                    },
                )
            })
            .collect::<Vec<_>>();
        items.push(
            SubMenu {
                label: "Send files".into(),
                submenu: file_targets,
                enabled: self.snapshot.peers.iter().any(|peer| peer.online),
                ..Default::default()
            }
            .into(),
        );

        let recent = self
            .snapshot
            .transfers
            .iter()
            .take(5)
            .map(|transfer| {
                let percent = transfer
                    .bytes_done
                    .saturating_mul(100)
                    .checked_div(transfer.size)
                    .unwrap_or(0);
                StandardItem {
                    label: match transfer.state.as_str() {
                        "done" | "sent" => format!(
                            "{} {} · {}",
                            if transfer.incoming { "⬇" } else { "⬆" },
                            transfer.name,
                            human_size(transfer.size)
                        ),
                        _ => format!(
                            "{} {} · {percent}%",
                            if transfer.incoming { "⬇" } else { "⬆" },
                            transfer.name
                        ),
                    },
                    enabled: false,
                    ..Default::default()
                }
                .into()
            })
            .collect::<Vec<_>>();
        items.push(
            SubMenu {
                label: "Recent transfers".into(),
                submenu: recent,
                ..Default::default()
            }
            .into(),
        );

        let locks = [
            ("Automatic", "auto"),
            ("LAN only", "lan"),
            ("Direct only", "direct"),
            ("Relay only", "relay"),
            ("BLE only", "ble"),
        ];
        items.push(
            SubMenu {
                label: "Transport".into(),
                submenu: locks
                    .into_iter()
                    .map(|(label, value)| {
                        Self::action(
                            label,
                            IpcCommand::UpdateSettings {
                                settings: crate::ipc::SettingsPatch {
                                    transport_lock: Some(value.into()),
                                    ..Default::default()
                                },
                            },
                        )
                    })
                    .collect(),
                ..Default::default()
            }
            .into(),
        );
        items.push(
            SubMenu {
                label: "Diagnostics".into(),
                submenu: vec![
                    StandardItem {
                        label: if self.snapshot.diagnostics.is_empty() {
                            "No diagnostics recorded".into()
                        } else {
                            self.snapshot.diagnostics.clone()
                        },
                        enabled: false,
                        ..Default::default()
                    }
                    .into(),
                    Self::action("Export diagnostic bundle", IpcCommand::ExportDiagnostics),
                ]
                .into_iter()
                .chain(self.recent_routing())
                .collect(),
                ..Default::default()
            }
            .into(),
        );
        items.push(Self::action(
            "Reload configuration",
            IpcCommand::ReloadConfig,
        ));
        items.push(Self::action(
            "Export diagnostics",
            IpcCommand::ExportDiagnostics,
        ));
        items.push(MenuItem::Separator);
        items.push(Self::action("Quit", IpcCommand::Quit));
        items
    }
}

fn human_size(size: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = size as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{size} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Runs AppIndicator integration on the existing Tokio runtime.
pub async fn run(service: IpcService) -> Result<(), Box<dyn std::error::Error>> {
    let snapshot = service.snapshot().await;
    let tray = XtransTray {
        snapshot,
        commands: service.command_sender(),
    };
    let handle = tray.spawn().await?;
    let mut events = service.subscribe();
    tokio::spawn(async move {
        while events.changed().await.is_ok() {
            let snapshot = events.borrow_and_update().clone();
            handle
                .update(|tray: &mut XtransTray| tray.snapshot = snapshot)
                .await;
        }
    });
    std::future::pending::<()>().await;
    Ok(())
}
