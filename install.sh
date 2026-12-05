#!/usr/bin/env bash
set -euo pipefail

if [[ $EUID -eq 0 ]]; then
    echo "Run this script as your desktop user, not with sudo." >&2
    exit 1
fi

if [[ "$(uname -s)" != "Linux" ]]; then
    echo "This installer supports Linux only." >&2
    exit 1
fi

if ! command -v systemctl >/dev/null 2>&1 || ! systemctl --user show-environment >/dev/null 2>&1; then
    echo "A running systemd user manager is required." >&2
    exit 1
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
binary_source="${XTRANS_BINARY:-}"
if [[ -z "$binary_source" ]]; then
    for candidate in "$script_dir/bin/xtransd" "$script_dir/target/release/xtransd"; do
        if [[ -x "$candidate" ]]; then
            binary_source="$candidate"
            break
        fi
    done
fi

if [[ -z "$binary_source" || ! -x "$binary_source" ]]; then
    echo "Cannot find xtransd. Run 'just release' first or set XTRANS_BINARY." >&2
    exit 1
fi

unit_source="$script_dir/packaging/systemd/xtransd.service"
wrapper_source="$script_dir/packaging/systemd/xtransd-session"
for source in "$unit_source" "$wrapper_source"; do
    if [[ ! -f "$source" ]]; then
        echo "Missing installer file: $source" >&2
        exit 1
    fi
done

bin_dir="$HOME/.local/bin"
libexec_dir="$HOME/.local/libexec"
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

stop_existing() {
    if systemctl --user cat xtransd.service >/dev/null 2>&1; then
        systemctl --user stop xtransd.service >/dev/null 2>&1 || true
    fi

    local pids=()
    local pid executable
    mapfile -t pids < <(pgrep -u "$(id -u)" -x xtransd || true)
    for pid in "${pids[@]}"; do
        executable="$(readlink "/proc/$pid/exe" 2>/dev/null || true)"
        if [[ "$executable" == */xtransd ]]; then
            kill "$pid" 2>/dev/null || true
        fi
    done

    for _ in {1..50}; do
        mapfile -t pids < <(pgrep -u "$(id -u)" -x xtransd || true)
        if [[ ${#pids[@]} -eq 0 ]]; then
            return
        fi
        sleep 0.1
    done

    for pid in "${pids[@]}"; do
        executable="$(readlink "/proc/$pid/exe" 2>/dev/null || true)"
        if [[ "$executable" == */xtransd ]]; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
    done
}

stop_existing

install -Dm755 "$binary_source" "$bin_dir/xtransd"
install -Dm755 "$wrapper_source" "$libexec_dir/xtransd-session"
install -Dm644 "$unit_source" "$unit_dir/xtransd.service"

environment_names=()
for name in WAYLAND_DISPLAY DISPLAY XAUTHORITY DBUS_SESSION_BUS_ADDRESS XDG_RUNTIME_DIR; do
    if [[ -n "${!name:-}" ]]; then
        environment_names+=("$name")
    fi
done
if [[ ${#environment_names[@]} -gt 0 ]]; then
    systemctl --user import-environment "${environment_names[@]}"
fi

systemctl --user daemon-reload

if [[ "${XTRANS_NO_START:-0}" != "1" ]]; then
    systemctl --user enable --now xtransd.service
    if ! systemctl --user is-active --quiet xtransd.service; then
        echo "xtransd.service failed to start. Inspect it with:" >&2
        echo "  journalctl --user -u xtransd.service -n 50 --no-pager" >&2
        exit 1
    fi
fi

printf 'Installed %s\n' "$bin_dir/xtransd"
printf 'Service unit: %s\n' "$unit_dir/xtransd.service"
if [[ "${XTRANS_NO_START:-0}" == "1" ]]; then
    echo "Start it with: systemctl --user start xtransd.service"
else
    echo "The tray is enabled. Check it with: systemctl --user status xtransd.service"
fi
