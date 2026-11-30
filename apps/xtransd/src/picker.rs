//! File selection through whatever desktop dialog is installed.
//!
//! The daemon has no GUI toolkit, so it runs `zenity`, `kdialog`, or `yad` as a
//! child process and parses the printed paths. Callers get `None` when no
//! dialog is available and must tell the user instead of failing silently.

use std::path::PathBuf;
use tokio::process::Command;

/// Dialog programs in priority order: (program, fixed arguments, title flag).
/// Each prints the selected paths one per line.
const DIALOGS: &[(&str, &[&str], &str)] = &[
    (
        "zenity",
        &["--file-selection", "--multiple", "--separator=\n"],
        "--title",
    ),
    (
        "kdialog",
        &["--multiple", "--getopenfilename", "/"],
        "--title",
    ),
    (
        "yad",
        &["--file", "--multiple", "--separator=\n"],
        "--title",
    ),
];

/// Opens a file dialog; returns `None` when no dialog program exists or the user
/// cancelled with no selection printed.
pub async fn pick_files(title: &str) -> Option<Vec<PathBuf>> {
    for (program, arguments, title_flag) in DIALOGS {
        let mut command = Command::new(program);
        command
            .args(*arguments)
            .arg(title_flag)
            .arg(title)
            .kill_on_drop(true);
        let output = match command.output().await {
            Ok(output) => output,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                tracing::debug!(%error, program, "file dialog failed to start");
                continue;
            }
        };
        // A non-zero status is a cancel; only a missing program falls through to the next one.
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&output.stdout);
        let paths: Vec<PathBuf> = text
            .split(['\n', '|'])
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(PathBuf::from)
            .collect();
        return (!paths.is_empty()).then_some(paths);
    }
    tracing::warn!("no file dialog found; install zenity, kdialog, or yad");
    None
}

/// Opens a single-line text dialog; `None` when cancelled or no dialog exists.
pub async fn ask_text(title: &str, prompt: &str) -> Option<String> {
    let dialogs: &[(&str, Vec<String>)] = &[
        (
            "zenity",
            vec![
                "--entry".into(),
                format!("--title={title}"),
                format!("--text={prompt}"),
            ],
        ),
        (
            "kdialog",
            vec![
                format!("--title={title}"),
                "--inputbox".into(),
                prompt.into(),
            ],
        ),
    ];
    for (program, arguments) in dialogs {
        let output = Command::new(program)
            .args(arguments)
            .kill_on_drop(true)
            .output()
            .await;
        let output = match output {
            Ok(output) => output,
            Err(_) => continue,
        };
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
        return (!text.is_empty()).then_some(text);
    }
    tracing::warn!("no text dialog found; install zenity or kdialog");
    None
}
