#!/usr/bin/env bash
set -euo pipefail

fail() {
    echo "$*" >&2
    exit 1
}

if [[ $EUID -eq 0 ]]; then
    fail "Run this script as your desktop user, not with sudo."
fi
if [[ "$(uname -s)" != "Linux" ]]; then
    fail "This installer supports Linux only."
fi
if ! command -v systemctl >/dev/null 2>&1 || ! systemctl --user show-environment >/dev/null 2>&1; then
    fail "A running systemd user manager is required."
fi
if [[ -z "${WAYLAND_DISPLAY:-}" && -z "${DISPLAY:-}" ]]; then
    fail "Run this installer from a graphical Wayland or X11 session."
fi

home="$(getent passwd "$(id -u)" | cut -d: -f6)"
[[ -n "$home" ]] || fail "Could not resolve the current user's home directory."
bin_dir="$home/.local/bin"
libexec_dir="$home/.local/libexec"
unit_dir="$(systemctl --user show -p UnitPath --value | tr ' ' '\n' | awk '/\/systemd\/user$/ { print; exit }')"
[[ -n "$unit_dir" ]] || fail "Could not find the systemd user unit directory."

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
    fail "Cannot find xtransd. Run 'just release' first or set XTRANS_BINARY."
fi

unit_source="$script_dir/packaging/systemd/xtransd.service"
wrapper_source="$script_dir/packaging/systemd/xtransd-session"
for source in "$unit_source" "$wrapper_source"; do
    [[ -f "$source" ]] || fail "Missing installer file: $source"
done

targets=("$bin_dir/xtransd" "$libexec_dir/xtransd-session" "$unit_dir/xtransd.service")
modes=(755 755 644)
stage="$(mktemp -d)"
staged=("$stage/xtransd" "$stage/xtransd-session" "$stage/xtransd.service")
backup="$(mktemp -d)"
installed=(0 0 0)
service_existed=0
service_active=0

cleanup() {
    local status=$?
    if (( status != 0 )); then
        for index in 0 1 2; do
            if [[ -e "$backup/$index" ]]; then
                install -Dm"${modes[$index]}" "$backup/$index" "${targets[$index]}" || true
            elif [[ ${installed[$index]} -eq 1 ]]; then
                rm -f "${targets[$index]}" || true
            fi
        done
        systemctl --user daemon-reload >/dev/null 2>&1 || true
        if (( service_existed )) && (( service_active )); then
            systemctl --user start xtransd.service >/dev/null 2>&1 || true
        fi
    fi
    rm -rf "$stage" "$backup"
}
trap cleanup EXIT

install -Dm755 "$binary_source" "$stage/xtransd"
install -Dm755 "$wrapper_source" "$stage/xtransd-session"
install -Dm644 "$unit_source" "$stage/xtransd.service"

if systemctl --user cat xtransd.service >/dev/null 2>&1; then
    service_existed=1
    if systemctl --user is-active --quiet xtransd.service; then
        service_active=1
    fi
fi

for index in 0 1 2; do
    if [[ -e "${targets[$index]}" ]]; then
        cp -a "${targets[$index]}" "$backup/$index"
    fi
done

stop_existing() {
    if (( service_existed )); then
        systemctl --user stop xtransd.service >/dev/null 2>&1 || true
    fi

    local installed_binary
    installed_binary="$(readlink -m "$bin_dir/xtransd")"
    local -a pids=()
    local -a targeted=()
    local pid executable
    mapfile -t pids < <(pgrep -u "$(id -u)" -x xtransd || true)
    for pid in "${pids[@]}"; do
        executable="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
        if [[ "$executable" == "$installed_binary" ]]; then
            targeted+=("$pid")
            kill "$pid" 2>/dev/null || true
        fi
    done

    for _ in {1..50}; do
        local alive=0
        for pid in "${targeted[@]}"; do
            if kill -0 "$pid" 2>/dev/null; then
                alive=1
                break
            fi
        done
        (( alive == 0 )) && return
        sleep 0.1
    done

    for pid in "${targeted[@]}"; do
        executable="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
        if [[ "$executable" == "$installed_binary" ]]; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    for _ in {1..50}; do
        local alive=0
        for pid in "${targeted[@]}"; do
            if kill -0 "$pid" 2>/dev/null; then
                alive=1
                break
            fi
        done
        (( alive == 0 )) && return
        sleep 0.1
    done
    fail "Could not stop the installed xtransd process."
}

stop_existing

for index in 0 1 2; do
    install -Dm"${modes[$index]}" "${staged[$index]}" "${targets[$index]}"
    installed[$index]=1
done

if [[ -z "${XTRANS_RELAY_TOKEN:-}" ]]; then
    systemctl --user unset-environment XTRANS_RELAY_TOKEN >/dev/null 2>&1 || true
fi
environment_names=()
for name in WAYLAND_DISPLAY DISPLAY XAUTHORITY DBUS_SESSION_BUS_ADDRESS XDG_RUNTIME_DIR XTRANS_RELAY_TOKEN; do
    if [[ -n "${!name:-}" ]]; then
        environment_names+=("$name")
    fi
done
if [[ ${#environment_names[@]} -gt 0 ]]; then
    systemctl --user import-environment "${environment_names[@]}"
fi

systemctl --user daemon-reload
systemctl --user enable xtransd.service >/dev/null

if [[ "${XTRANS_NO_START:-0}" != "1" ]]; then
    systemctl --user start xtransd.service
    sleep 1
    if ! systemctl --user is-active --quiet xtransd.service; then
        echo "xtransd.service failed to start. Inspect it with:" >&2
        echo "  journalctl --user -u xtransd.service -n 50 --no-pager" >&2
        exit 1
    fi
fi

trap - EXIT
rm -rf "$stage" "$backup"

printf 'Installed %s\n' "$bin_dir/xtransd"
printf 'Service unit: %s\n' "$unit_dir/xtransd.service"
if [[ "${XTRANS_NO_START:-0}" == "1" ]]; then
    echo "The service is enabled but not started. Start it with: systemctl --user start xtransd.service"
else
    echo "The tray is enabled. Check it with: systemctl --user status xtransd.service"
fi
