# xtrans Wire Protocol Specification v1

> Status: v0.1 draft. All multibyte integers use big-endian order. Strings are UTF-8. Timestamps are u64 Unix milliseconds.
> This specification is the sole contract between Rust `xtrans-proto` and Kotlin. Kotlin reuses the same implementation through UniFFI; any inconsistency is a defect.

---

## 1. Conventions

### 1.1 Layers

```
Link: BLE GATT / QUIC stream / relay WebSocket
  └─ Frame layer (§2)          Variable length: 1B type + 4B len + body
       └─ Session layer Noise (§4)   Encrypts frame bytes, including the header, against traffic analysis
            └─ Message layer Msg (§5) CBOR body
```

Encryption covers the entire frame, including the 4-byte length field in the header, so message types and length distributions are not visible on the link. BLE fragmentation occurs at the link layer outside encryption; see §6.

### 1.2 CBOR Encoding Rules

- Each message body is a CBOR map with unsigned-integer keys, reducing bytes and making ordering deterministic.
- Encoding must be canonical: shortest integer encoding, definite lengths, and map keys in ascending order.
- Ignore unrecognized keys for forward compatibility; handle unrecognized message types per §5.8.
- Do not use floating-point numbers or indefinite lengths.

### 1.3 Identifier Types

| Name | Encoding | Description |
|------|----------|-------------|
| `DeviceId` | `bstr(8)` | `BLAKE3(ed25519_pub)[0..8]` |
| `ItemId` | `bstr(16)` | Random |
| `Tid` | `u64` | Transfer ID, random and monotonically increasing at the sender |
| `Sha256` | `bstr(32)` | Content hash used for metadata and item IDs |
| `Blake3` | `bstr(32)` | Chunk and whole-file verification |

### 1.4 Platform Enum `Plat`

| Value | Platform |
|-------|----------|
| 1 | Linux |
| 2 | Windows |
| 3 | macOS |
| 4 | Android |

### 1.5 Capability Bits `Caps`

`Caps` is a u32 bitmap.

| Bit | Name | Meaning |
|-----|------|---------|
| 0 | `CLIP_TEXT` | Supports text clipboard |
| 1 | `CLIP_IMAGE` | Supports image clipboard |
| 2 | `FILE` | Supports file transfer |
| 3 | `RESUME` | Supports resumable transfer |
| 4 | `MULTI_TRANSPORT` | Supports link migration during transfer |
| 5 | `RELAY` | Relay configured |
| 6 | `LAN_QUIC` | Supports QUIC on LAN |
| 7 | `P2P_DIRECT` | Supports direct connections on the same network |
| 8 | `NOTIFY_PUSH` | Can receive push notifications while relay is online |
| 9 | `HISTORY_SYNC` | Supports pulling historical items |
| 10 | `CHUNK_HASHES` | Supports inline chunk hashes in offers |
| 11 | `NAT_PUNCH` | Supports STUN candidate discovery and public-network NAT traversal |
| 12-31 | Reserved | Must be 0 |

---

## 2. Frame Layer

```
Offset  Length  Field
0       1       type      u8 message type; values in §5
1       4       len       u32 body byte count
5       len     body      CBOR map
```

Limits:

| Constant | Value |
|----------|-------|
| `MAX_FRAME_LAN` | 1 048 576 |
| `MAX_FRAME_BLE` | 262 144 |
| `MAX_FRAME_RELAY` | 1 048 576 |
| Unknown type | Must be skipped by advancing `len`; do not terminate the connection |

If `len` exceeds the limit or fields are incomplete, close the session and log a `Protocol` error.

---

## 3. Handshake

The handshake occurs at the message layer.

It is the first message above the frame layer and inside Noise.

### 3.1 `HELLO`, Type 0x01

| Key | Field | Type | Description |
|-----|-------|------|-------------|
| 1 | `ver` | u16 | `major<<8 \| minor`, highest version supported locally; v1 = `0x0100` |
| 2 | `dev_id` | bstr(8) | |
| 3 | `name` | tstr | ≤ 64 bytes |
| 4 | `plat` | u8 | §1.4 |
| 5 | `caps` | u32 | §1.5 |
| 6 | `max_frame` | u32 | Maximum body accepted locally on this link |
| 7 | `nonce` | bstr(16) | Per-connection random value for replay prevention |
| 8 | `want` | u32 | Optional suggested capability mask; 0 means no suggestion |

### 3.2 `HELLO_ACK`, Type 0x02

| Key | Field | Type |
|-----|-------|------|
| 1 | `ver` | u16 (negotiated result uses the lower major and lower minor) |
| 2 | `dev_id` | bstr(8) |
| 3 | `name` | tstr |
| 4 | `plat` | u8 |
| 5 | `caps` | u32 (echoes the local caps value) |
| 6 | `max_frame` | u32 |
| 7 | `nonce` | bstr(16) |
| 8 | `echo_nonce` | bstr(16), echoing the peer `nonce` |

### 3.3 `ERROR`, Type 0x03

| Key | Field | Type | Description |
|-----|-------|------|-------------|
| 1 | `code` | u16 | §3.4 |
| 2 | `msg` | tstr | Debug information without content |
| 3 | `req_id` | u32 | Optional, associates the request |

### 3.3a `IDENTITY`, Type 0x04

Sent inside an established Noise channel when the handshake ran without a known peer identity (rendezvous pairing, §9.4).

| Key | Field | Type | Description |
|-----|-------|------|-------------|
| 1 | `cert` | bstr | Self-signed X.509 certificate carrying the Ed25519 identity key |
| 2 | `sig` | bstr(64) | Ed25519 signature over `b"xtrans-identity-v1" \|\| handshake_hash \|\| cert` |

The receiver derives `dev_id = BLAKE3(ed25519_pub)[..8]` from the certificate. A signature that does not verify under the embedded key, or a `handshake_hash` that differs from the local one, terminates the session with `ERROR{Untrusted}`.

BLE pairing uses the same message: the `XX` handshake over GATT carries no certificate, so the desktop sends `IDENTITY` right after the handshake and the phone answers with its own (§6.6).

### 3.3b `IDENT_ANNOUNCE`, Type 0x05

Sent in clear as the first link frame on BLE, before any Noise message. The GATT server cannot know which desktop connected, so the initiator names itself; the responder uses the id to choose between `KK` (trusted) and `XX` (unknown). The message is a plain frame on the data channel, fragmented like any other (§6.2).

| Key | Field | Type | Description |
|-----|-------|------|-------------|
| 1 | `dev_id` | bstr(8) | The initiator's device identifier |

The id is a claim, not proof: `KK` authenticates it through the pre-shared keys, and `XX` is followed by `IDENTITY`, whose signed certificate must hash to the announced id. A mismatch terminates the session.

### 3.4 Error Codes

| Code | Name | Session terminated |
|------|------|--------------------|
| 1 | `BadVersion` | Yes |
| 2 | `BadFrame` | Yes |
| 3 | `Untrusted` | Yes |
| 4 | `SasMismatch` | Yes |
| 5 | `TooLarge` | No |
| 6 | `Busy` | No |
| 7 | `Rejected` | No |
| 8 | `NotFound` | No |
| 9 | `HashMismatch` | No |
| 10 | `Aborted` | No |
| 11 | `Unsupported` | No |
| 12 | `QuotaExceeded` | No |

### 3.5 Version Negotiation

- Both sides send `HELLO` symmetrically in either order and reply with `HELLO_ACK` upon receipt.
- If `major` differs, the sender returns `ERROR{BadVersion}` and disconnects.
- If `minor` differs, use the lower value and only capability bits shared by both sides.

---

## 4. Session Layer: Noise

### 4.1 Parameters

| Scenario | Pattern |
|----------|---------|
| First connection | `Noise_XX_25519_ChaChaPoly_BLAKE2s` |
| Trusted peer | `Noise_KK_25519_ChaChaPoly_BLAKE2s` |

- `prologue = b"xtrans/1" || transport_tag || initiator_dev_id || responder_dev_id`. For rendezvous pairing neither side knows the other's `dev_id` in advance, so both write sixteen zero bytes in place of the two identifiers; the identity is then bound by the signed `IDENTITY` message (§3.3a).

| `transport_tag` | Link |
|-----------------|------|
| 0x01 | BLE |
| 0x02 | LAN/QUIC |
| 0x03 | Direct P2P |
| 0x04 | Relay |

- The Noise `s` static public key is the device's `x25519_pub`. `dev_id` in `HELLO` must match the static public key fingerprint, `BLAKE3(ed25519_pub)`. Both are bound in the trust store; otherwise, return `ERROR{Untrusted}`.
- Transport messages are Noise transport messages carrying the complete frame bytes from §2.
- Rekey thresholds: 2^31 messages or 8 GiB per direction, whichever comes first.

### 4.2 Pairing SAS

```
sas = BLAKE3("xtrans-sas-v1" || handshake_hash || initiator_x_pub || responder_x_pub)[0..4]
     → u32 BE → mod 1_000_000 → 6 decimal digits, left-padded with zeros
```

- Both ends display the value simultaneously, and the user confirms on one end that the digits match.
- Disconnect and record `SasMismatch` on mismatch or after 120 seconds without action.
- On match, both sides write `ed25519_pub`, `x25519_pub`, `dev_id`, `name`, and `caps` to the trust store.

---

## 5. Messages

Every request-response message carries `req`, a u32 allocated by the requester and increasing from 1. Responses repeat the same `req`. Messages without `req` are unidirectional pushes.

### 5.1 Keepalive

**`PING` (0x10)**

| Key | Field | Type |
|-----|-------|------|
| 1 | `req` | u32 |
| 2 | `ts` | u64 |

**`PONG` (0x11)**: `{1: req, 2: ts echoed verbatim}`

The sender calculates RTT from `ts` and writes it to `LinkProfile`. Send every 15 s while idle; declare the link failed after 60 s without `PONG`.

### 5.2 BLE Flow Control

**`BLE_CREDIT` (0x12)**: `{1: credits}`, where `credits` is u16 and represents newly sendable fragments.

Initial credit is 8 fragments. Sending one fragment consumes one credit. The receiver tracks the sender's balance (the initial grant plus every grant since, minus every fragment received) and replenishes 8 as soon as that balance falls to 2 or below. Waiting for a fixed batch boundary would deadlock a sender whose balance runs out before the next multiple of 8.

### 5.3 Clipboard

**`CLIP_PUSH` (0x20)**

| Key | Field | Type | Description |
|-----|-------|------|-------------|
| 1 | `item_id` | bstr(16) | |
| 2 | `kind` | u8 | 1=Text, 2=Image, 3=Files |
| 3 | `mime` | tstr | |
| 4 | `len` | u64 | Total content length |
| 5 | `sha256` | bstr(32) | |
| 6 | `inline` | bstr | Optional inline content when `len ≤ 4096` |
| 7 | `ts` | u64 | Source device time |
| 8 | `preview` | tstr | ≤ 120 characters |
| 9 | `req` | u32 | |

When `inline` is absent, meaning `len > 4096`, content uses a file transfer. The sender subsequently sends `TRANSFER_OFFER{kind=ClipBlob, tid bound to item_id}`.

**`CLIP_ACK` (0x21)**: `{1: req, 2: item_id, 3: status}`
`status` values: 0=Applied, 1=Duplicate, 2=TooLarge, 3=RejectedByPolicy, 4=NeedConfirm.

**`CLIP_FETCH` (0x22)**: `{1: req, 2: since_ts, 3: limit(u8)}`
**`CLIP_FETCH_RESP` (0x23)**: `{1: req, 2: items}`, where `items` is an array of `CLIP_PUSH` maps without `inline`; content is fetched on demand.

### 5.4 File Transfer

**`TRANSFER_OFFER` (0x30)**

| Key | Field | Type | Description |
|-----|-------|------|-------------|
| 1 | `tid` | u64 | |
| 2 | `name` | tstr | ≤ 255 bytes, path-sanitized |
| 3 | `size` | u64 | |
| 4 | `kind` | u8 | 1=File, 2=ClipBlob, 3=Folder packed as tar |
| 5 | `sha256` | bstr(32) | Whole file |
| 6 | `chunk_size` | u32 | §8.1 |
| 7 | `chunk_count` | u32 | |
| 8 | `mime` | tstr | Nullable |
| 9 | `chunk_hashes` | bstr | Optional, `chunk_count × 32` consecutive blake3 hashes; omitted when `chunk_count > 4096` |
| 10 | `req` | u32 | |
| 11 | `item_id` | bstr(16) | Optional, binds a clipboard item when `kind=ClipBlob` |
| 12 | `mtime` | u64 | Optional |

**`TRANSFER_ACCEPT` (0x31)**: `{1: req, 2: tid, 3: mode(u8: 0=fresh,1=resume), 4: have(bstr bitset)}`

The bitset length is `ceil(chunk_count/8)`. If chunk i is present, bit `i%8` of byte `i/8` is 1, LSB first.

**`TRANSFER_REJECT` (0x32)**: `{1: req, 2: tid, 3: reason(u8: 1=user,2=no_space,3=policy,4=too_large)}`

**`TRANSFER_DATA` (0x33)**: Used only on BLE or links without independent streams.
`{1: tid, 2: idx(u32), 3: data(bstr ≤ 512)}`

**`TRANSFER_PROGRESS` (0x36)**: `{1: tid, 2: bytes_done(u64), 3: rate(u32 KiB/s)}`, limited to 4 Hz and optional.

**`TRANSFER_END` (0x34)**: `{1: tid, 2: ok(bool), 3: blake3(bstr(32)) actual value, 4: req}`

**`TRANSFER_CANCEL` (0x35)**: `{1: tid, 2: by(u8: 1=sender,2=receiver), 3: reason(u8)}`

### 5.5 Trust and Devices

**`TRUST_LIST` (0x40)**: `{1: req}` → **`TRUST_LIST_RESP` (0x41)** `{1: req, 2: peers:[{1:dev_id,2:name,3:plat,4:caps,5:last_seen}]}`

**`TRUST_REVOKE` (0x42)**: `{1: dev_id}`, unidirectional. On receipt, both sides delete trust and disconnect.

**`DEVICE_NOTE` (0x43)**: `{1: name, 2: plat, 3: caps}`, broadcast on rename or capability changes.

### 5.6 Relay Mailbox

The following messages travel only over the relay channel.

**`RELAY_NOTIFY` (0x50)**: `{1: blob_id(bstr(16)), 2: from(dev_id), 3: kind(u8), 4: size(u64), 5: expires_at(u64)}`

**`RELAY_FETCH_REQ` (0x51)**: `{1: blob_id}` → **`RELAY_FETCH_RESP` (0x52)** `{1: blob_id, 2: ciphertext(bstr)}`

### 5.7 Direct Connection Signaling

Same-network mode uses `P2P_ADDR`; public-network NAT traversal uses `P2P_CANDIDATES`. Neither replaces the other.

**`P2P_ADDR` (0x60)**: `{1: ip(tstr), 2: port(u16), 3: role(u8: 1=owner,2=client)}`

**`P2P_CANDIDATES` (0x61)**: `{1: cands, 2: token(bstr(8)), 3: role(u8: 1=server,2=client)}`

`cands` is an array of candidates, each `{1: kind(u8: 1=host,2=srflx), 2: ip(tstr), 3: port(u16), 4: prio(u16)}`, with at most 8 entries sorted by descending `prio`. This message is unidirectional and expects no response; each side sends one.

NAT traversal procedure:

1. Each side obtains srflx candidates from its configured STUN servers, merges them with host candidates, and sorts the list.
2. Both sides exchange `P2P_CANDIDATES` over an established link or relay mailbox. The initiator generates `token` randomly and includes it in the message; the side with the smaller `dev_id` initiates.
3. Both sides simultaneously send UDP probes to every peer candidate under the same `token`, at 250 ms intervals for 3 s total.
4. The first candidate pair receiving a peer probe establishes the QUIC connection. `role` determines initiation: `server` listens and `client` connects.
5. Fail if no path opens within 3 s or symmetric NAT behavior is observed. Do not retry NAT traversal within the same session; use relay per §9.

### 5.8 Unknown Messages

- Unknown type with `req`: Reply `ERROR{code: Unsupported, req_id}`.
- Unknown type without `req`: Discard silently and log.

### 5.9 Timeouts

| Message | Timeout |
|---------|---------|
| `HELLO/ACK` | 10 s |
| `CLIP_PUSH → ACK` | 30 s; 120 s over BLE |
| `TRANSFER_OFFER → ACCEPT/REJECT` | 60 s unattended; 24 h while waiting for the user |
| No progress on `TRANSFER_DATA` | Retransmit the chunk after 30 s; reconnect with backoff after 3 attempts |
| `PING → PONG` | 15 s |
| NAT traversal after `P2P_CANDIDATES` | 3 s, then fall back to relay |

---

## 6. BLE Transport

### 6.1 GATT Structure

The phone is the GATT server.

| Purpose | UUID | Properties |
|---------|------|------------|
| Service | `8f1e0001-3f8a-4b2c-9d31-6c5e7b0a1d11` | primary |
| `INFO` | `8f1e0004-3f8a-4b2c-9d31-6c5e7b0a1d11` | Read (static CBOR: `{1:dev_id, 2:name, 3:plat, 4:ver, 5:caps, 6:max_frame}`) |
| `CTRL` | `8f1e0002-3f8a-4b2c-9d31-6c5e7b0a1d11` | Write with response + Notify + CCCD |
| `DATA` | `8f1e0003-3f8a-4b2c-9d31-6c5e7b0a1d11` | WriteWithoutResponse + Notify + CCCD |
| `CREDIT` | `8f1e0005-3f8a-4b2c-9d31-6c5e7b0a1d11` | WriteWithoutResponse + Notify + CCCD |

Direction: The desktop is the central and writes to `CTRL` and `DATA`; the phone returns data through notify. Phone writes use the same pair of characteristics. Both ends jointly implement GATT bidirectionality.

### 6.2 Fragment Format

Every BLE ATT value contains a 2-byte fragment header followed by payload:

```
bit15      first; 1 marks the first fragment of the frame
bit14      last; 1 marks the last fragment of the frame
bit13..0   seq, fragment sequence within the frame, starting at 0, maximum 16383
```

- Maximum payload is `att_mtu - 3 - 2`. It is 18 bytes at the default MTU of 23 and usually 512 bytes after requesting 517.
- Maximum frame length is `MAX_FRAME_BLE`, 262144.
- The receiver concatenates fragments by `seq`. `first` starts a new reassembly buffer; `last` verifies that the complete length matches the frame header `len`.
- Reassembly timeout is 10 seconds. Only one reassembly buffer is allowed at a time because BLE is serial and concurrent frames must queue.
- Do not interleave other frames while transmitting one fragmented frame. The sender must serialize.

### 6.3 Flow Control

- `DATA` uses WriteWithoutResponse and may drop data silently. A fragment may be sent only with `BLE_CREDIT` authorization.
- Initial credit is 8 fragments. When the sender's balance (initial grant plus every grant since, minus every fragment received) falls to 2, the receiver replenishes 8 through the `CREDIT` characteristic or sends a `BLE_CREDIT` message on `CTRL`.
- If credit is exhausted and not replenished for 5 seconds, declare the link stalled, disconnect and reconnect, and increment a counter.

### 6.4 MTU and Recommended Parameters

| Item | Value |
|------|-------|
| Requested MTU | 517 |
| Expected payload | 512 |
| Connection Interval | Request 15 ms (`connectionPriority high`) |
| Planned throughput | 10 KiB/s |
| Per-object limit | 256 KiB; report `TooLarge` above this limit |

### 6.5 Service Advertising

- The phone carries `dev_id` in `INFO`. Desktop scans filter by Service UUID using `ScanFilter::services`, avoiding unrelated devices.
- Before connecting, the desktop reads `caps` in `INFO` to determine whether requirements can be met. For example, do not push images to a peer supporting text only.

### 6.6 Session Establishment

The desktop is always the Noise initiator; the phone is the responder. The phone cannot tell which desktop connected before encryption starts, so the handshake is preceded by one clear frame:

1. The desktop sends `IDENT_ANNOUNCE` (§3.3b) with its `dev_id` on the data channel.
2. The phone looks the id up in its trust store:
   - Trusted: it answers the desktop's `Noise_KK` with the stored `x25519` key, exactly as a LAN reconnect.
   - Unknown: it answers `Noise_XX`, and after the handshake the desktop sends `IDENTITY` (§3.3a) first, then the phone sends its own. Both show the SAS for the user to compare.
3. Either side continues with `HELLO` on the same channel; from here the session is transport-independent.

`transport_tag` in the prologue (§4.1) is `0x01` for BLE. A trusted desktop whose `KK` attempt fails (the phone no longer holds its keys) disconnects; its next connection announces again and falls into the `XX` path, which produces a pairing request on both sides.

---

## 7. QUIC Transport: LAN and P2P

### 7.1 Parameters

| Item | Value |
|------|-------|
| ALPN | `xtrans/1` |
| Port | 47820/UDP, configurable; if occupied, increment and retry at most 8 times |
| Certificate | Self-signed X.509, SPKI = device `ed25519_pub` |
| Verification | Peer certificate SPKI hash must equal the public key for that `dev_id` in the trust store; before pairing, accept the connection but force SAS pairing |
| Idle timeout | 30 s, maintained by keepalive `PING` every 15 s |
| Concurrent streams | One bidirectional control stream; one unidirectional data stream per transfer |

### 7.2 Control Stream

- The initiator opens the first bidirectional stream; both ends exchange §2 frames over it.
- Keepalive, clipboard, transfer control, and errors all use this stream. Do not open another control stream.

### 7.3 Data Streams

Each file transfer uses one unidirectional stream with this format:

```
[ CBOR header: {1: tid, 2: chunk_size, 3: chunk_count, 4: first_idx} ]
Repeat chunk_count-first_idx times:
  [ u32 len ][ len bytes of data ]
[ FIN ]
```

- The receiver places data at `first_idx + sequence`. `len` must equal `chunk_size`, except for the final chunk.
- If link loss resets the stream, resume using `.xtrans-<tid>/data.part` and the bitmap already written to disk.
- After the receiver verifies `TRANSFER_END` (both hashes pass), it echoes the same `TRANSFER_END` back on the control stream. The sender keeps the transfer unfinished until this confirmation arrives, so a link loss before it triggers the resume flow in §8.2.

### 7.4 Discovery

mDNS service type is `_xtrans._udp.local`; instance name is the device name. TXT:

| Key | Value |
|-----|-------|
| `v` | `1` |
| `id` | 16 hexadecimal digits of `dev_id` |
| `name` | URL-encoded device name |
| `plat` | `1` through `4` |
| `caps` | Decimal u32 |
| `port` | Decimal |

Ignore records that fail to parse or lack required TXT keys.

---

## 8. Transfer State Machines and Resume

### 8.1 Chunking Rules

```
chunk_size = clamp(next_pow2(size / 1024), 16 KiB, 4 MiB)
BLE: chunk_size fixed at 512 (protocol chunks), then fragmented by MTU per §6.2
chunk_count = ceil(size / chunk_size)    # Round up
```

### 8.2 State Machines

Sender:

```
Idle → Offering → (Accept? ) → Transferring → Ending → Done
                 ↘ Rejected/Cancelled
Transferring → (link lost) → WaitingReconnect → Resuming(based on ACCEPT.have) → Transferring
```

Receiver:

```
Idle → (Offer) → WaitingUser → Accepted → Receiving → Verifying → Done
                            ↘ Rejected
Receiving → (link lost) → Persisted(.xtrans-<tid>/) → (reconnected) → Receiving
```

### 8.3 Resume Metadata `.xtrans-<tid>/resume.xtmeta`

Metadata uses CBOR encoding.

| Key | Field |
|-----|-------|
| 1 | `tid` |
| 2 | `sha256` |
| 3 | `size` |
| 4 | `chunk_size` |
| 5 | `chunk_count` |
| 6 | `have` bitset |
| 7 | `peer` dev_id |
| 8 | `name` |

After both whole-file `blake3` and `sha256` pass, commit `data.part` to the final name without replacing an existing file, then delete `resume.xtmeta` and the transfer directory.

### 8.4 Link Migration

1. After the engine discovers a better link, establish a new session over it. `PeerId` remains unchanged, while `Session` is new.
2. The new session sends `TRANSFER_ACCEPT{mode: resume, have: <chunks already available on the new link>}`. The receiver sends this message; during migration, roles are reassigned according to transfer direction.
3. The receiver returns `have`, and the sender resumes at the first missing chunk.
4. Close the old link only after the new link has stably sent ≥ 1 MiB, avoiding total connection loss if switching fails.

---

## 9. Relay Protocol: HTTP

Base: `https://<relay>/v1`. Authentication: `Authorization: Bearer <device_token>`; self-hosted deployments may disable it.

### 9.1 Upload

```
POST /v1/blob
X-Xt-From: <dev_id hex16>
X-Xt-To:   <dev_id hex16>
X-Xt-Ttl:  <seconds, optional, maximum 604800>
Content-Type: application/octet-stream
<ciphertext>
→ 201 {"id":"<base32 26 characters>","expires_at":1234567890,"size":1234}
```

Ciphertext is `XChaCha20-Poly1305(key, nonce24 || ct)`, with `nonce` prepended to the ciphertext.
`key = HKDF-SHA256(ikm = X25519(a_priv, b_pub), salt = "xtrans-relay-v1", info = from_id || to_id)`, length 32.
`AAD = from_id || to_id || expires_at`, where `expires_at` is big-endian u64.
Plaintext is a §2 frame, which may be `CLIP_PUSH`, `TRANSFER_OFFER`, or a container frame for data chunks.

### 9.2 Download and Delete

```
GET    /v1/blob/{id}        → 200 ciphertext | 404 | 410 expired
DELETE /v1/blob/{id}        → 204
HEAD   /v1/quota            → 200 {"used":n,"limit":n,"ttl_max":n}
```

### 9.3 Mailbox

The mailbox carries online pushes.

```
GET /v1/ws   WebSocket, same Authorization
← {"t":"notify","id":"...","from":"...","size":n,"kind":1}
→ {"t":"ack","id":"..."}
← {"t":"ping"}   /  → {"t":"pong"}
```

Messages queue while offline with the same TTL as blobs and are delivered in order after reconnection.

### 9.4 Pairing Rendezvous

Unpaired devices use this channel for their first cross-network communication.

```
POST /v1/rendezvous         {"code":"A7K2Q9"}   → 201 {"role":"wait"|"joined","slot":"<b32>"}
PUT  /v1/rendezvous/{slot}  Raw bytes, maximum 4 KiB → 204, delivers one handshake message
GET  /v1/rendezvous/{slot}?since=<n> → 200 {"msgs":["<b64>",...],"next":n}
```

- `code`: Six-character Crockford base32, spoken by the user or scanned; valid for 5 minutes and single-use.
- The channel carries `Noise_XX` handshake messages from §4.1, followed by SAS pairing.
- The slot stores every message and replays all of them to both readers; it does not track who wrote what. Each client keeps the digests of the messages it wrote and skips those when reading. A slot holds at most 64 messages, which is enough for the full handshake, `IDENTITY`, and `HELLO` exchange.
- After the handshake each side sends `IDENTITY` (§3.3a), the initiator first, so that the certificate is bound to the handshake instead of being presented in clear.
- The server cannot decrypt channel content because it is already Noise ciphertext, but it must still apply rate limits to prevent abuse.

### 9.5 Server Requirements

- Storage backend: A local directory is sufficient, with paths `blob/<first 2 characters>/<id>` and metadata in SQLite.
- Periodically remove expired blobs. Per-blob limits and per-device daily quotas are configurable.
- Log no metadata except client IP. By default, retain only ID prefixes and lengths.

---

## 10. Compatibility and Evolution

1. Reject differing `major` versions.
2. For differing `minor` versions, use the lower value and enable only features whose `caps` are declared by both sides.
3. New message types: Older peers return `Unsupported` per §5.8. Senders must have a fallback path, such as using only `CLIP_PUSH` when `CLIP_FETCH` is unsupported.
4. New CBOR keys: Older peers ignore them.
5. Do not change the semantics or type of an existing key without incrementing `major`.

---

## 11. Constants Reference

| Name | Value |
|------|-------|
| Protocol version | `1.0` (`ver = 0x0100`) |
| ALPN | `xtrans/1` |
| mDNS service | `_xtrans._udp.local` |
| Default QUIC port | 47820 |
| BLE session prologue announce | `IDENT_ANNOUNCE` (0x05) before Noise |
| `MAX_FRAME_BLE` | 262144 |
| `MAX_FRAME_LAN` | 1048576 |
| BLE requested MTU | 517 |
| BLE initial credit | 8 fragments |
| BLE per-object limit | 262144 |
| BLE protocol chunk | 512 |
| Inline clipboard threshold | 4096 |
| Chunk size range | 16 KiB to 4 MiB, powers of two |
| Inline chunk hash limit in offer | 4096 chunks |
| SAS length | 6 decimal digits |
| Pairing window | 120 s |
| PING interval and failure threshold | 15 s / 60 s |
| Relay default and maximum TTL | 72 h / 168 h |
| Rendezvous code | 6 characters, 5 minutes, single-use |
| P2P candidate limit | 8 |
| NAT traversal probe interval | 250 ms |
| Total NAT traversal duration | 3 s |
