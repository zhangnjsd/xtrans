# xtrans - A clipboard sync & document transferring tool between PC and Android device

## Features

Like Windows Phone but never considered cloning screen.

- Realtime Clipboard sync (Texts & Image) via BLE or LAN
- Local document transferring

## Supply

## Documents

| Document | Contents | Status |
|----------|----------|--------|
| [`DESIGN.md`](./docs/DESIGN.md) | Product scope, layered architecture, crate layout, security model, four transports and public-network NAT traversal, routing engine, clipboard and file transfer logic, storage, desktop and Android design, testing strategy, and risks | v0.1 draft, pending review |
| [`PROTOCOL.md`](./docs/PROTOCOL.md) | Wire protocol v1: framing, handshake, Noise sessions, all messages, BLE GATT, fragmentation and flow control, QUIC transport, NAT traversal signaling, transfer state machines and resume, relay HTTP API, compatibility rules, and constants reference | v0.1 draft |
| [`ROADMAP.md`](./docs/ROADMAP.md) | Current state, target directory structure, dependency versions, M0 through M6 milestones and acceptance criteria, initial tasks, and DoD | v0.1 draft |

Read `DESIGN.md` sections 3, 4, and 6 first for an overview, then begin implementation with M0 in `ROADMAP.md`. `PROTOCOL.md` is authoritative for protocol details.
