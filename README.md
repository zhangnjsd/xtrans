# xtrans - A clipboard sync & document transferring tool between PC and Android device

## Features

Like Windows Phone but never considered cloning screen.

- Realtime Clipboard sync (Texts & Image) via BLE or LAN
- Local document transferring, one file per transfer

## Build

Tasks run through [just](https://github.com/casey/just); `just` lists them.

| Task | Contents |
|------|----------|
| `just check` | Format, reject every clippy warning, run the test suite |
| `just smoke` | Two-daemon smoke over loopback: pairing, clipboard, files, relay fallback, transport locks |
| `just smoke-migration` | Interrupted transfer continues on a new session after a sender restart |
| `just dist` | Release build of `xtransd`, `xtrans-relay`, and `xtrans-relay-token` under `target/dist` |
| `just android` | UniFFI bindings, native libraries for every ABI, package under `target/dist`, signed when `XTRANS_KEYSTORE` is set (`mode=debug` for a debug build) |
| `just android-key` | Create a release keystore; prints the generated password once |
| `just relay` | Local relay on port 8080; `just relay-token` prints a bearer token for it |
| `just clean` | Remove `target`, including the collected packages |

The Android tasks need the NDK and SDK. Set `ANDROID_NDK_HOME` and `ANDROID_HOME`, or edit the defaults at the top of the `justfile`.

Release signing reads four environment variables; without `XTRANS_KEYSTORE` the release package stays unsigned and lands in `target/dist` as `xtrans-unsigned-release.apk`.

| Variable | Contents |
|---------|----------|
| `XTRANS_KEYSTORE` | Path to the keystore; create one with `just android-key` |
| `XTRANS_KEYSTORE_PASSWORD` | Keystore password |
| `XTRANS_KEY_ALIAS` | Key alias, `xtrans` by default |
| `XTRANS_KEY_PASSWORD` | Key password; defaults to the keystore password |

`just android-key` generates a 4096-bit RSA key valid for 100 years and prints the password once. The script refuses to overwrite an existing keystore. Keep the keystore and the password outside the repository; `.gitignore` excludes `android-native/*.keystore` and `*.jks`.

## Install the desktop daemon

Install directly from the GitHub repository:

```sh
curl -fsSL https://raw.githubusercontent.com/zhangnjsd/xtrans/master/install.sh | bash
```

On x86_64, the remote installer prefers the latest GitHub Release archive and falls back to building the selected ref when no release asset is available. Source builds require Rust, `pkg-config`, and the dbus development files. Set `XTRANS_SOURCE=1` to force a source build, `XTRANS_REF` to select a tag or commit, or `XTRANS_ARCHIVE_URL` to use a specific prebuilt archive.

From a source checkout or extracted package, run `./install.sh` after `just release`. The installer places `xtransd` under `~/.local/bin`, installs a systemd user unit, and starts `xtransd.service`. The service runs without `--headless`, so the desktop tray remains available.

```sh
systemctl --user status xtransd.service
journalctl --user -u xtransd.service -f
```

For a relay that requires authentication, set `XTRANS_RELAY_TOKEN` in the daemon environment. The installer imports it into the user service. Tokens are read from the environment and are never written to the configuration file.

Each GitHub Release also includes a signed Android APK for `arm64-v8a`, `armeabi-v7a`, and `x86_64`. Install it with `adb install -r xtrans-<version>-android.apk`.

See [`RELEASE.md`](./docs/RELEASE.md) for GitHub Release and artifact installation, service commands, Android signing, and the GitHub Actions workflow.

## Documents

| Document | Contents | Status |
|----------|----------|--------|
| [`DESIGN.md`](./docs/DESIGN.md) | Product scope, layered architecture, crate layout, security model, four transports and public-network NAT traversal, routing engine, clipboard and file transfer logic, storage, desktop and Android design, testing strategy, and risks | v0.1 draft, pending review |
| [`PROTOCOL.md`](./docs/PROTOCOL.md) | Wire protocol v1: framing, handshake, Noise sessions, all messages, BLE GATT, fragmentation and flow control, QUIC transport, NAT traversal signaling, transfer state machines and resume, relay HTTP API, compatibility rules, and constants reference | v0.1 draft |
| [`ROADMAP.md`](./docs/ROADMAP.md) | Current state, target directory structure, dependency versions, M0 through M6 milestones and acceptance criteria, initial tasks, and DoD | v0.1 draft |
| [`RELEASE.md`](./docs/RELEASE.md) | GitHub Actions release artifacts, version source, `install.sh`, and the systemd user service | current |

Read `DESIGN.md` sections 3, 4, and 6 first for an overview, then begin implementation with M0 in `ROADMAP.md`. `PROTOCOL.md` is authoritative for protocol details.
