# xtrans Design Document

> See [`PROTOCOL.md`](./PROTOCOL.md) for wire protocol details and [`ROADMAP.md`](./ROADMAP.md) for implementation steps.
> Platform decisions: Develop for Linux first while keeping Windows compilable; use native Kotlin on mobile and drop the Flutter scaffold; implement the protocol and transport core in Rust, reused on Android through UniFFI.

---

## 1. Goals and Non-Goals

### 1.1 Goals

Build a cross-device transfer tool similar to Windows Phone Link, without platform lock-in and with support for multiple physical links:

| # | Capability | Description |
|---|------------|-------------|
| G1 | BLE clipboard synchronization | Synchronize clipboard text and small images over BLE without a network |
| G2 | BLE file transfer | Transfer small files as an emergency option, subject to bandwidth limits |
| G3 | LAN clipboard and file transfer | High-speed bidirectional synchronization and file transfer on the same LAN |
| G4 | P2P without Bluetooth | Wi-Fi Direct or hotspot connections carrying files and clipboard data with the same protocol |
| G5 | Automatic routing | Select the best transport based on link capabilities, payload size, privacy, and cost, with manual override |
| G6 | Remote relay | Store-and-forward through a self-hosted or public file server when peers are on different networks |
| G7 | Transfer resilience | Chunk verification, resumable transfers, and migration across links, including an in-progress upgrade from BLE to LAN |

### 1.2 Non-Goals

v1 explicitly excludes:

- Screen mirroring, notification mirroring, calls, and SMS. These are core Phone Link features and may later be added as another `Frame` type.
- Cross-account cloud drive synchronization. The relay server stores encrypted blobs temporarily and never parses their contents.
- iOS support. iOS restricts GATT peripheral and background clipboard capabilities. The protocol does not preclude iOS, but v1 makes no investment in it.
- Third-party TURN services. When NAT traversal fails, data uses the self-hosted relay described in §5.4, without purchasing or depending on an external relay pool.

---

## 2. User Stories

1. The user copies text on a phone. A desktop tray notification appears, and the clipboard immediately contains that text, using BLE or LAN according to availability.
2. The user copies a desktop screenshot, and the phone clipboard can paste the image. Images ≤ 1 MiB use BLE; larger images use LAN. If neither is available, display "Image too large; connect both devices to the same network."
3. The user selects 20 files on a phone. The desktop uses the configured receive directory, with progress, rate, and remaining time shown in notifications and the tray menu. Disabling and re-enabling Wi-Fi resumes automatically without retransmitting completed chunks.
4. Two devices in different cities use the same relay server address. They first exchange candidate addresses through the relay and attempt NAT traversal. If successful, they transfer directly; otherwise, the sender uploads an encrypted blob and the receiver downloads it after receiving a push notification. The server cannot read content in either case.
5. The user manually selects "LAN only" in the tray. The engine honors this choice and does not fall back to relay.

---

## 3. Overall Architecture

### 3.1 Layers

```
apps
  xtransd: desktop client
    xtrans-ui: tray using ksni / tray-icon
    Engine control plane: commands and events
  android-native: mobile client implemented in Kotlin
    Compose UI
    Foreground service and notifications
xtrans-core: implemented in Rust and reused on Android through UniFFI
  engine: session orchestration, channel multiplexing, routing decisions
  clip: clipboard item model, loop prevention, sensitivity detection
  transfer: chunking, verification, resume, progress, transport migration
  trust: identity, pairing, trust store
  store: SQLite metadata and content-addressed blob directory
  session: Noise encrypted sessions, independent of the underlying link
xtrans-link-*: unified Link trait responsible only for sending and receiving bytes
  ble; lan over QUIC and mDNS; p2p over Wi-Fi Direct or hotspot; relay over HTTP
xtrans-proto: frame encoding and decoding, message definitions, constants, and capability flags; pure functions without I/O
```

Encryption resides in the `session` layer above links and below the protocol. BLE, QUIC, and relay therefore share the same handshake and messages. Clipboard and file transfer are implemented once, while links only fragment and deliver bytes.

### 3.2 Crate Layout

| crate | Responsibility | Key dependencies |
|-------|----------------|------------------|
| `xtrans-proto` | Frame format, message structures, CBOR encoding and decoding, constants, capability flags, and error codes | `serde`, `ciborium` |
| `xtrans-core` | Engine, sessions, trust, transfers, storage, and clipboard model | `snow`, `blake3`, `rusqlite`, `tokio`, `directories` |
| `xtrans-link-ble` | Desktop BLE Central: scanning, connection, and GATT read/write | `btleplug` |
| `xtrans-link-lan` | mDNS discovery and QUIC transport | `mdns-sd`, `quinn`, `rustls` |
| `xtrans-link-p2p` | Wi-Fi Direct or hotspot setup and address resolution, primarily prompts and NetworkManager detection on desktop | `zbus` on Linux / `windows` on Windows |
| `xtrans-link-relay` | Relay client and self-hostable relay server | `reqwest`, `axum`, `tokio-tungstenite` |
| `xtrans-clip` | Desktop clipboard read/write for text, images, and file lists | `arboard` |
| `xtrans-ui` | Tray menu and notifications | `ksni` on Linux / `tray-icon` on Windows / `notify-rust` |
| `xtrans-mobile` | UniFFI facade exposing a minimal interface to Kotlin | `uniffi` |

Current state: `src/` contains only a hello-world tray and BLE scanner. M0 splits it into the structure above; see ROADMAP for the steps.

### 3.3 Three Core Abstractions

```rust
#[async_trait]
trait Link: Send {
    fn profile(&self) -> &LinkProfile;
    async fn send_frame(&mut self, buf: &[u8]) -> Result<()>;
    async fn recv_frame(&mut self) -> Result<Vec<u8>>;
    async fn close(&mut self);
}

struct Session { link: Box<dyn Link>, transport: Transport, peer: PeerId }

enum Msg { Clip(..), Transfer(..), Ctl(..) }
```

A `Link` frame is the variable-length protocol frame defined in PROTOCOL §2. Each underlying link fragments it to its MTU, as BLE does, or writes it directly to a QUIC stream. Upper layers are unaware of the MTU.

---

## 4. Security Model

### 4.1 Identity

- Generate two long-term key pairs on first run: `x25519` for session negotiation and `ed25519` for signatures and fingerprints.
- `device_id = BLAKE3(ed25519_pub)[0..8]`, displayed as 10-character Crockford base32, for example `XT-7K4Q-M2NX`.
- Store private keys in the configuration directory: `~/.local/share/xtrans/identity.json` with mode 0600 on Linux, and `%APPDATA%\xtrans` on Windows. v1 does not integrate with system keychains but defines a `KeyStore` trait for future Secret Service or DPAPI support.

### 4.2 Pairing and Trust

1. The first connection runs `Noise_XX`, when neither side knows the other's keys. Both derive a 6-digit SAS from the handshake hash and display it. The user confirms on one end that the digits match, completing pairing like Bluetooth SSP numeric comparison.
2. After pairing, store the peer's `ed25519_pub + device_id + name + caps` in the trust store. Subsequent reconnections use the faster two-round `Noise_KK`.
3. QR pairing avoids manually entering the SAS. The QR code contains `xtrans://pair?k=<pubkey>&n=<nonce>`.
4. Revocation deletes the peer from the trust store and sends a `TrustRevoked` notification. Subsequent handshakes from that peer are rejected.

### 4.3 Session Keys

- Use `Noise_XX_25519_ChaChaPoly_BLAKE2s` for first connections and `Noise_KK_25519_ChaChaPoly_BLAKE2s` for reconnections between trusted devices.
- `prologue = "xtrans/1" || transport_tag(1B) || initiator_dev_id || responder_dev_id` binds the protocol version and link type into the handshake, preventing cross-link replay.
- Each direction has independent keys and a 64-bit counter. Rekey after 2^31 frames or 8 GiB using Noise's built-in mechanism.
- Add no mechanisms beyond forward secrecy and no key pinning offset optimizations.

### 4.4 Threat Model

| Threat | Mitigation |
|--------|------------|
| Passive sniffing on the same network | AEAD on every link; LAN uses QUIC with Noise outside TLS 1.3 and exposes no plaintext metadata |
| Active man-in-the-middle on first connection | Manual SAS comparison; never automatically accept data from unpaired devices |
| Malicious device discovering the BLE service and injecting data | GATT exposes capability information only, with read-only `INFO`; data writes require a Noise handshake, and untrusted peers are disconnected |
| Relay operator inspection | End-to-end XChaCha20-Poly1305; the server sees only random blob IDs and lengths, optionally padded into 4 KiB buckets |
| Sensitive clipboard leakage | Sensitivity heuristics for likely passwords, verification codes, and long random strings default to confirmation and are configurable |
| Replay of old clipboard items | Items carry `ts` and `item_id`; automatically discard items whose `ts` is more than 5 minutes older than the latest local application time |

BLE has an additional condition: the Android GATT server does not require bonding. v1 relies on application-layer Noise for confidentiality and identity, not LE Secure Connections. Adding bonding later provides another protection layer.

---

## 5. Transport Layer

### 5.1 BLE Link: `xtrans-link-ble`

- Topology: The phone is the GATT server, or peripheral, and the desktop is the central. `btleplug` has no peripheral API, while Android provides a natural GATT server implementation. Windows also uses the WinRT central role with the same source code.
- Service: One primary service and four characteristics; UUIDs are in PROTOCOL §6. Read-only `INFO` carries capabilities. Writable, notifiable `CTRL` carries control messages. `DATA` uses WriteWithoutResponse and Notify for fragments. Writable, notifiable `CREDIT` carries flow control.
- MTU: Request 517 after connecting; Android calls `requestMtu`. Actual payload after negotiation is approximately MTU-3. Measurements with DLE range from 5 to 20 KiB/s; planning uses 10 KiB/s.
- Capacity policy: BLE carries only three payload classes:
  - Text ≤ 32 KiB.
  - Images ≤ 64 KiB, preferring lower-quality WebP; reject and suggest LAN if still too large.
  - Files ≤ 256 KiB, for emergencies only.

  Above these thresholds, the engine returns `TooLargeForTransport`; routing switches links or prompts the user.
- Reconnection: Exponential backoff at 1 s, 2 s, and 4 s, capped at 60 s. Remember the last peripheral address and restore subscriptions.
- No desktop BLE adapter: Mark the link `Unavailable`, and routing skips it.

### 5.2 LAN: `xtrans-link-lan`

- Discovery: mDNS `_xtrans._udp.local`, with TXT records `v, id, name, plat, caps, port`. Desktop and Android both publish records; Android uses `NsdManager`.
- Transport: QUIC through `quinn`, with self-signed certificates and fingerprints derived from the device `ed25519_pub` hash. Peer verification uses trust on first use (TOFU): before pairing, accept only the handshake and enter SAS pairing; after pairing, require the fingerprint to match.
- Multiplexing: One bidirectional control stream carries frames. Each transfer opens a unidirectional stream for raw chunks so large files do not block small messages such as clipboard updates.
- Port: Default 47820/UDP, configurable; increment if occupied.
- Fallback: mDNS is often unavailable on enterprise networks. Support manually entered `IP:port` and QR codes containing an address.

### 5.3 Direct P2P: `xtrans-link-p2p`

Target scenarios have no shared Wi-Fi and no Bluetooth, or insufficient Bluetooth bandwidth.

- Android: `WifiP2pManager` creates a group. The group owner starts a QUIC server, and the client connects directly using `groupOwnerAddress`. Discovery and negotiation use a WPS-style P2P flow, presented as "Direct mode" in the UI.
- Desktop Linux: Do not implement Wi-Fi Direct because driver and firmware behavior varies widely. Provide two paths instead:
  1. Create a hotspot with NetworkManager using `nmcli device wifi hotspot`; after the phone joins, use LAN behavior.
  2. Create a hotspot on the phone and join it from the desktop, again using LAN behavior.
- Local-network P2P therefore places both devices on the same layer-2 network and reuses LAN QUIC transport, skipping mDNS and using known addresses. This reduces implementation work and makes failure cases easier to define.

#### Public-Network NAT Traversal

v1 also implements public-network NAT traversal for peers on different networks that do not want data to pass through a relay.

- Candidate collection: Send binding requests to configured STUN servers for srflx candidates and enumerate local interfaces for host candidates. Use self-hosted STUN instances by default; multiple servers are configurable.
- Candidate exchange: Paired devices exchange `P2P_CANDIDATES` over an established link or relay mailbox, per PROTOCOL §5.7, with at most 8 candidates.
- Probing: Both sides simultaneously send UDP probes to peer candidates using the same `token`, every 250 ms for 3 s total. The first candidate receiving a peer probe carries QUIC. The side with the smaller `dev_id` acts as server, preventing simultaneous initiation.
- Failure detection: Under symmetric NAT, mapped ports vary by destination and probes cannot succeed. Fail immediately when STUN responses for different destinations report different mapped ports. Otherwise, fail after 3 s.
- Fallback: Switch to §5.4 immediately after failure without repeated attempts in the same session.
- Privacy and abuse: Exchange candidate lists only between paired devices. The server relays signaling only and does not participate in probing.

### 5.4 Remote Relay: `xtrans-link-relay`

- Form: A self-hostable HTTP service using `axum` and a client, with three responsibilities:
  1. Temporary encrypted blob storage: `POST /v1/blob` returns an unguessable 16-byte base32 ID; `GET /v1/blob/{id}` retrieves it; expiry deletes it automatically.
  2. Mailbox and signaling: A persistent WebSocket connection pushes new blob notifications, supports rendezvous for initial pairing, and exchanges NAT traversal candidates.
  3. Data fallback: When NAT traversal fails, files and images transfer through temporary blobs, while text uses the mailbox.
- Encryption: `key = HKDF-SHA256(X25519(a_static, b_static), salt="xtrans-relay-v1", info=from_id||to_id)` with `XChaCha20-Poly1305`; AAD contains `from_id||to_id||expires_at`. The server cannot decrypt or forge content because AAD binds both identities.
- Cost control: Default per-blob limit of 2 GiB, a per-device daily quota, and default TTL of 72 h. `HEAD` reports remaining quota.
- Both sides must already be paired and able to derive the static-static shared secret. Unpaired devices first perform a Noise handshake and SAS pairing over rendezvous.

---

## 6. Transport Selection Engine

Routing determines the product experience. Rules must be explainable, overridable, and stable.

### 6.1 Link Profile: `LinkProfile`

| Link | Availability criterion | Estimated throughput | RTT | Per-object limit | Cost and privacy |
|------|------------------------|----------------------|-----|------------------|------------------|
| BLE | Paired device discovered and GATT connected | 10 KiB/s | 30-60 ms | 256 KiB | Free, no network required, most private |
| LAN | mDNS or direct address reachable and QUIC handshake < 1.5 s | 5-60 MiB/s | 1-20 ms | None | Free, same network |
| P2P | Group formed, hotspot joined, or NAT traversal probe successful | 5-40 MiB/s locally; public-network throughput depends on both uplinks | 2-20 ms locally; 20-80 ms over public networks | None | Free; public-network mode exposes the local public address to the peer |
| Relay | Server configured and both peers online or storage available | Depends on uplink bandwidth | 50-500 ms | 2 GiB | Consumes server bandwidth and quota; weakest privacy, though still E2E encrypted |

### 6.2 Decision Rules

Apply these rules in order with short-circuit evaluation.

```
1. User explicitly locks a link → use it; report an error if unavailable, without silent fallback
2. Hard-constraint filtering:
   - payload > profile.max_object → eliminate
   - privacy level = "local links only" and profile is relay → eliminate
   - power-saving mode and profile = ble and payload > 32 KiB → eliminate
3. Scoring (0-100):
   score = 40*availability_weight + 30*normalized_throughput(log) + 15*(1-normalized_RTT) + 15*preference_weight
   preference_weight: ble=1.0(small objects) / lan=0.9 / p2p=0.8 / relay=0.4
4. Select the highest score; retain the current link when the score difference is < 10, using hysteresis to avoid oscillation
5. If a better link appears during transfer, progress < 80%, and remaining > 1 MiB → mark as "migratable";
   establish a session on the better link and resume; switch atomically and close the old link only after the new link ACKs chunk N
```

NAT traversal does not participate in scoring. It runs after the relay session is established. Success within 3 s adds P2P to the candidate set; otherwise, that link remains unavailable for the current session and is retried in the next session.

### 6.3 Explainability

Each decision produces `RoutingDecision { chosen, candidates: Vec<(Transport, Score, Reason)>, rule_hit }`, writes it to the log, and displays the latest decision in the tray's "Diagnostics" submenu. Users can determine why routing failed from this submenu and the logs.

---

## 7. Clipboard Synchronization

### 7.1 Item Model

```rust
struct ClipItem {
    id: ItemId,            // Random 16B
    kind: ClipKind,        // Text | Image | Files
    mime: String,          // text/plain, image/png, application/x-xtrans-file-list
    sha256: [u8; 32],
    len: u64,
    ts: u64,               // Source device time in milliseconds
    preview: String,       // For list display, ≤ 120 characters
    origin: DeviceId,
}
```

Store content by `sha256` at `blobs/<first 2 characters>/<hash>`. Repeated copies of the same image produce only one copy.

### 7.2 Loop Prevention

1. Record `applied_hash` before writing the local clipboard. Ignore local change events from `set_clipboard` when `hash == applied_hash`.
2. When a peer receives an item with the same `sha256`, return only `ClipAck{status: duplicate}` without pushing it back.
3. Heartbeat window: Treat the same `sha256` appearing repeatedly within 3 seconds as oscillation; log a warning and suppress it.

### 7.3 Direction and Scope

- Three modes: default `bidirectional`, `receive only`, and `send only`.
- Sensitivity heuristics: Text matching a long random string, common password-manager prefix, or 6-digit numeric verification code uses `confirm` or `ignore` according to settings. With confirmation, show a tray notification and apply only after the user clicks it.
- Images: Read RGBA from `arboard::ImageData` on desktop and encode as PNG. If it exceeds 64 KiB and BLE is the only link, try WebP q=70 once; if still too large, reject under the capacity policy in §5.1.

### 7.4 Large Objects

When `kind=Image/Files`, size exceeds the BLE threshold, and no LAN is available, return `TooLargeForTransport`. Show a tray notification such as "Clipboard image is 320 KiB; same LAN or relay required."

---

## 8. File Transfer

### 8.1 Flow

```
Sender                                  Receiver
Sender sends TransferOffer with tid, name, size, sha256, chunk_size, chunk_count,
        and optional chunk_hashes
        ──────────────────────────────▶
                                  Receiver accepts automatically or after user confirmation
        ◀──────────────────────────── Receiver replies TransferAccept with tid, mode, have_bitmap
Sender sends TransferData, using a unidirectional stream on LAN and DATA fragments on BLE
Sender sends TransferEnd with sha_actual ───▶ Receiver verifies → writes to disk → notifies
```

### 8.2 Chunking and Verification

- `chunk_size = clamp(next_pow2(size/1024), 16 KiB, 4 MiB)`; BLE fixes this at 512 B as the protocol chunk, then fragments by MTU.
- Verification: For ≤ 4096 chunks, `Offer` inlines each chunk's `blake3`, using 32B×n and at most 128 KiB of metadata. For more chunks, use only whole-file BLAKE3; during resume, recompute the hash tree for locally available chunks.
- Resume: `have_bitmap` uses one bit per chunk. Create `.xtrans-<tid>/data.part` and `.xtrans-<tid>/resume.xtmeta` before writing to disk, recording tid, sha, chunk_size, and bitmap so recovery survives a process crash. Commit without replacing an existing destination.

### 8.3 Concurrency and Backpressure

- Allow at most one active large transfer per session to avoid bandwidth contention. Clipboard messages use the control stream and do not queue behind transfers.
- The receiver replenishes the `credit` window: LAN uses native QUIC flow-control backpressure; BLE explicitly grants credit through the `CREDIT` characteristic.
- Limit progress events to 4 Hz to avoid tray and database churn.

### 8.4 Receive Directory and Naming

Default to `~/Downloads/xtrans/`. Rename collisions automatically to `name (1).ext`. Optionally separate directories by device. Never overwrite an existing file.

---

## 9. Storage and Data Model

```
~/.local/share/xtrans/            On Windows: %APPDATA%\xtrans
  identity.json        Identity private key, mode 0600
  config.toml          Configuration using the confy format
  trust.json           Trust store, consolidated into SQLite in v1
  xtrans.db            SQLite metadata: peers / items / transfers / routing_log
  blobs/ab/<sha256>    Content-addressed content files
  ~/Downloads/xtrans/.xtrans-<tid>/   Incomplete incoming transfers
```

Tables:

```sql
CREATE TABLE peers(id BLOB PRIMARY KEY, ed_pub BLOB, x_pub BLOB, name TEXT,
                   plat INTEGER, caps INTEGER, added_at INTEGER, last_seen INTEGER);
CREATE TABLE items(id BLOB PRIMARY KEY, kind INTEGER, mime TEXT, sha256 BLOB,
                   len INTEGER, ts INTEGER, preview TEXT, origin BLOB, pinned INTEGER);
CREATE TABLE transfers(tid INTEGER PRIMARY KEY, peer BLOB, name TEXT, size INTEGER,
                   sha256 BLOB, dir INTEGER, state INTEGER, bytes_done INTEGER,
                   updated_at INTEGER, transport TEXT);
CREATE TABLE routing_log(ts INTEGER, action TEXT, chosen TEXT, candidates TEXT, rule TEXT);
```

History retention: Keep 1000 `items` or 30 days by default and remove excess metadata by LRU. Garbage-collect unreferenced blobs after 30 days, except pinned blobs.

---

## 10. Desktop Process and Tray

### 10.1 Process Model

- Single process `xtransd`. With no arguments, start the tray and engine. `--headless` runs only the engine for server deployment and debugging. Also support `--pair`, `--relay <url>`, and `--config`.
- Single instance: Use the `single-instance` crate, D-Bus on Linux, and a named mutex on Windows. A repeated launch activates the existing tray icon without starting another process.
- Autostart: Create `~/.config/autostart/xtrans.desktop` on Linux and an `HKCU\...\Run` entry on Windows.

### 10.2 Thread Model

The current combination of `#[tokio::main]` and `gtk::main()` blocks Tokio's main thread in the GTK event loop and must be fixed. Target structure:

```
main thread   → Tray: ksni on Linux, tray-icon message loop on Windows; no GUI toolkit loaded
worker        → Tokio multi-thread runtime hosting the engine, links, and database
IPC           → Engine ⇄ tray: mpsc(commands) / broadcast(events), including progress, clip, and incoming-offer
```

On Linux, switch to `ksni`, a pure-Rust StatusNotifierItem-over-D-Bus implementation that does not depend on the GTK main thread, eliminating the GTK main loop. Windows continues using `tray-icon`, a Win32 message pump. Both platforms therefore share the structure of an engine worker thread and tray main thread. The cost is rewriting the existing `src/tray` in M0.

### 10.3 Interface Components

The v1 interface consists only of a tray menu and system notifications, without a GUI toolkit or graphical settings window.

- Tray menu: Device list with transport indicators and signal strength; clipboard toggle; send file; recent transfers; transport lock submenu with automatic, LAN only, direct only, relay only, and BLE only; reload configuration; diagnostics submenu; exit.
- Configuration and pairing use the configuration file and CLI, with values in §13. `xtransd --print-config` prints effective values. After editing the file, reload from the tray without restarting the process.
- Notifications through `notify-rust` or Windows Toast: clipboard received, file received, transfer progress, transfer completed or failed, and sensitive clipboard awaiting confirmation.
- Tradeoff: Avoid GUI dependencies and another window event loop. Linux no longer needs GTK, and Windows avoids a second message pump. The cost is no graphical diagnostics page; use the diagnostics submenu and exported diagnostic bundle instead.

---

## 11. Android: Kotlin with a Rust Core

### 11.1 Why Kotlin Instead of Flutter

- GATT server, background clipboard monitoring, foreground services, Wi-Fi Direct, NsdManager, and notification channels are native capabilities. Flutter plugins do not cover them completely and provide worse power efficiency and stability.
- The current `android/` directory is an empty Flutter scaffold. Delete it in M0 and create `android-native/` using Gradle and Compose.

### 11.2 Structure

```
android-native/
  app/                     Compose UI for home and pairing confirmation + foreground service
  core/                    Kotlin wrapper around xtrans-mobile(UniFFI), with simple data structures and callbacks only
  rust/                    Build scripts: cargo-ndk cross-compiles xtrans-mobile → jniLibs
```

Keep only the necessary UI:

- Home: Connection state, paired devices, clipboard toggle, auto-receive toggle, and active transfers with progress.
- Pairing: SAS digits and confirm/cancel actions.
- First-run guide: Request permissions per §11.3 and guide the user to add the app to the battery whitelist.
- No separate settings page. The only adjustable settings are the two home-page toggles; all other parameters use defaults.

The Rust core generates Kotlin bindings through UniFFI. Android implements only three platform adapter interfaces:

```kotlin
interface PlatformClipboard { fun read(): ClipSnapshot?; fun write(s: ClipSnapshot) }
interface PlatformNsd       { fun advertise(port: Int, txt: Map<String,String>); fun browse(): Flow<PeerAddr> }
interface PlatformGattServer{ fun start(service: XtransGatt); fun notify(credits: Int) }
```

### 11.3 Android Requirements

- Permissions: Request `BLUETOOTH_SCAN/CONNECT/ADVERTISE` at runtime from API 31 onward; `ACCESS_FINE_LOCATION` supports BLE scanning on API 30 and below. Also require `INTERNET`, `ACCESS_NETWORK_STATE`, `ACCESS_WIFI_STATE`, `CHANGE_WIFI_STATE`, `NEARBY_WIFI_DEVICES` (API 33+), `POST_NOTIFICATIONS`, and `FOREGROUND_SERVICE`, declaring a dataSync or connectedDevice foreground service type.
- Clipboard: Android 10+ allows clipboard reads only by foreground apps and the default input method. A foreground service does not remove that restriction. Read only while the app is foregrounded, through user-initiated text actions, or through an authorized Shizuku shell identity. Product text must describe this as a platform restriction, not a product defect.
- Foreground service: Persistent notification "xtrans is syncing." The `dataSync` type requires the Android 15 quota explanation.
- Power saving: BLE advertising stops under Doze, so provide "Keep connected" whitelist guidance. Use `REQUEST_IGNORE_BATTERY_OPTIMIZATIONS` cautiously and guide users to manual settings only.

### 11.4 Protocol Consistency with Desktop

The shared `xtrans-proto` guarantees byte-level consistency. CI runs a round-trip test encoded in Rust and decoded in Kotlin. Kotlin calls UniFFI bindings from JVM unit tests, preventing drift from independent handwritten CBOR implementations.

---

## 12. Error Handling, Logging, and Diagnostics

- Unified `XtransError` implemented with `thiserror`: `Transport` is retryable; `Protocol` indicates a peer defect or version mismatch; `Security` indicates an untrusted peer or failed verification; other classes are `Io`, `UserAbort`, `TooLargeForTransport`, and `Busy`.
- Retry policy: Exponential backoff with jitter at the link level. Do not retry protocol errors; report them directly.
- Logging: `tracing` with per-module filtering. Write rolling files under `~/.local/state/xtrans/logs/` and retain them for 7 days. Exclude clipboard content by default, logging only the first 8 bytes of `sha256` and the length.
- Diagnostics: Store routing reasons, per-link RTT and throughput, and the latest 100 transfer events in the database and logs. The tray diagnostics submenu can export a redacted diagnostic bundle.

---

## 13. Configuration Defaults

| Key | Default | Description |
|-----|---------|-------------|
| `clip.mode` | `bidirectional` | `bidirectional` / `recv_only` / `send_only` |
| `clip.sensitive` | `confirm` | `confirm` / `ignore` / `allow` |
| `clip.max_inline_ble` | `65536` | BLE image limit |
| `transfer.dir` | `~/Downloads/xtrans` | Receive directory |
| `transfer.auto_accept` | `false` | Applies only to trusted devices |
| `lan.port` | `47820` | QUIC port |
| `lan.mdns` | `true` | When disabled, addresses must be added manually |
| `ble.enabled` | `true` | |
| `ble.max_object` | `262144` | BLE per-object limit |
| `relay.url` | empty | Empty disables relay |
| `relay.ttl_hours` | `72` | |
| `p2p.stun_servers` | empty | Empty means self-hosted STUN only; separate multiple entries with commas |
| `p2p.candidates_max` | `8` | Candidate address limit |
| `p2p.punch_timeout_ms` | `3000` | Total NAT traversal duration; fall back to relay on timeout |
| `routing.lock` | empty | Forced link; empty means automatic |
| `routing.hysteresis` | `10` | Score-difference threshold for switching |

---

## 14. Testing Strategy

1. Protocol layer: Encoding and decoding round trips, invalid frame rejection, and fuzzing the frame decoder with `cargo-fuzz`.
2. Session layer: Noise handshake, including matching SAS and rejection of incorrect SAS; rekeying and replay rejection.
3. Single-host transport verification: Start two `xtransd --headless` instances with `--config` pointing to different directories. Verify clipboard and file transfer end to end over LAN loopback without a phone; run in CI.
4. Poor networks and switching: Inject delay and packet loss at the QUIC layer and with `tc netem`; terminate links during transfers to verify resume and migration.
5. NAT traversal: Use `nftables` to create port-restricted cone NAT and symmetric NAT on two hosts. The former must connect directly within 3 s without server data traffic; the latter must fail quickly and fall back to relay.
6. BLE: Without physical devices, replay captures through a mock `Link`. With physical devices, test text, a 64 KiB image, and a 256 KiB file, and verify reconnection after disconnection.
7. Code symmetry: Rust/Kotlin encoding and decoding round trips, per §11.4.
8. Ongoing: Run `cargo test` and `cargo clippy -D warnings`, and check Windows cross-compilation with `cargo check --target x86_64-pc-windows-gnu`; include this in CI from M5 onward.

---

## 15. Risks and Open Questions

| Risk | Impact | Mitigation |
|------|--------|------------|
| Unstable `btleplug` GATT notifications and MTU behavior on Linux | BLE throughput far below expectations | Measure with real devices in M3; use BlueZ D-Bus directly through the `bluer` crate if necessary |
| Android background clipboard restrictions | "Automatic background sync" cannot be fully automatic on Android 10+ | Require a foreground service and explicit user opt-in; state this in the UI; desktop-to-phone always remains available |
| Cost of cross-compilation verification without a Windows machine | Windows regressions surface late | CI runs `cargo check` only; avoid GTK and platform-specific APIs in critical paths |
| Desktop without a BLE adapter or Wi-Fi | Only relay remains | Covered by the routing table; tray explains the downgrade |
| mDNS unavailable on enterprise or multicast-disabled networks | Discovery failure | Manual addresses, QR codes, and caching the last successful address |
| Low NAT traversal success under symmetric NAT and CGNAT | Public direct connections often degrade to relay, perceived as slower transfers | Fall back immediately after candidate classification; tray and notifications show the actual transport and reason; self-hosted STUN avoids third-party rate limits |
| Per-chunk BLAKE3 inflating metadata for files with many chunks | Oversized offers for large files | Fall back to whole-file hashing above 4096 chunks; this behavior is decided |

Open questions, none blocking M0:

1. Should the relay server be deployed independently, or should the client come first with local docker compose testing?
2. Is Windows-style interaction needed, such as dragging files or folders onto the tray icon to send them?
3. Must Android v1 support versions below Android 10? Dropping them would remove many compatibility branches.
