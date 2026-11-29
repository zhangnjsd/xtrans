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
    fn icon_name(&self) -> String {
        "network-transmit-receive".into()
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
                let transport = peer.transport.as_deref().unwrap_or("offline");
                StandardItem {
                    label: format!("{} · {transport}", peer.name),
                    enabled: false,
                    ..Default::default()
                }
                .into()
            }));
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
                    label: format!("{} · {percent}%", transfer.name),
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
                ],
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
