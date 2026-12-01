# xtrans - A clipboard sync & document transferring tool between PC and Android device

## Features

Like Windows Phone but never considered cloning screen.

- Realtime Clipboard sync (Texts & Image) via BLE or LAN
- Local document transferring

## Supply

## Build

Tasks run through [just](https://github.com/casey/just); `just` lists them.

| Task | Contents |
|------|----------|
| `just check` | Format, reject every clippy warning, run the test suite |
| `just smoke` | Two-daemon smoke over loopback: pairing, clipboard, files, relay fallback, transport locks |
| `just smoke-migration` | Interrupted transfer continues on a new session after a sender restart |
| `just dist` | Release build of `xtransd`, `xtrans-relay`, and `xtrans-relay-token` under `target/dist` |
| `just android` | UniFFI bindings, native libraries for every ABI, signed package under `target/dist` (`mode=debug` for a debug build) |
| `just relay` | Local relay on port 8080; `just relay-token` prints a bearer token for it |

The Android tasks need the NDK and SDK. Set `ANDROID_NDK_HOME` and `ANDROID_HOME`, or edit the defaults at the top of the `justfile`. The package is signed with the local debug key.

## Documents

| Document | Contents | Status |
|----------|----------|--------|
| [`DESIGN.md`](./docs/DESIGN.md) | Product scope, layered architecture, crate layout, security model, four transports and public-network NAT traversal, routing engine, clipboard and file transfer logic, storage, desktop and Android design, testing strategy, and risks | v0.1 draft, pending review |
| [`PROTOCOL.md`](./docs/PROTOCOL.md) | Wire protocol v1: framing, handshake, Noise sessions, all messages, BLE GATT, fragmentation and flow control, QUIC transport, NAT traversal signaling, transfer state machines and resume, relay HTTP API, compatibility rules, and constants reference | v0.1 draft |
| [`ROADMAP.md`](./docs/ROADMAP.md) | Current state, target directory structure, dependency versions, M0 through M6 milestones and acceptance criteria, initial tasks, and DoD | v0.1 draft |

Read `DESIGN.md` sections 3, 4, and 6 first for an overview, then begin implementation with M0 in `ROADMAP.md`. `PROTOCOL.md` is authoritative for protocol details.
