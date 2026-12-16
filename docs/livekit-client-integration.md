# Client Integration Guide: LiveKit Cloud 1:1 Calling on Echo Server

> **Audience:** an AI agent (or developer) implementing call support in the
> Echo Matrix client apps (desktop + mobile, separate repositories).
> The **server side is already implemented, deployed, and verified live**.
> This document is the complete contract you code against.

---

## 1. Architecture (read this first)

```
┌──────────────┐   m.call.invite/answer/hangup (to-device, E2EE via Olm)
│  Client A    │◄──────────────────────────────────────────────►┌──────────────┐
│ (desktop/    │                                                │  Client B    │
│  mobile)     │   POST /livekit/token  → LiveKit JWT           │              │
│              │◄───────────┐                       ┌───────────►│              │
└──────┬───────┘            │                       │           └──────┬───────┘
       │                    ▼                       ▼                  │
       │            ┌─────────────────────────────────────┐            │
       │            │        Echo Server (Render)         │            │
       │            │  • mints LiveKit tokens             │            │
       │            │  • receives LiveKit webhooks        │            │
       │            │  • stores AES-256-GCM call history  │            │
       │            └─────────────────────────────────────┘            │
       │                                                               │
       └──────────► wss://echo-6n67ludd.livekit.cloud ◄────────────────┘
                    (LiveKit Cloud relays all audio/video/data;
                     media E2EE off by default in Echo builds — see §4)
```

**Key principles:**

- `m.call.*` signaling (invite / answer / hangup / candidates) is **unchanged**
  — it rides the existing E2EE to-device event relay. The server never touches it.
- The server only does three things: mint LiveKit tokens, receive signed
  LiveKit webhooks, serve encrypted call history.
- **Media E2EE is OFF by default**: both Echo clients patch Element Call to
  force `E2eeType.NONE`. Per-participant E2EE keys are bound to MSC4195
  base64 identities, but this server mints 32-hex LiveKit identities, so keys
  never match and every frame fails to decrypt (MissingKey) — see §4.
  Call *signaling* still travels over the E2EE to-device channel.
- Server/hostname: `https://echo-server-jfgi.onrender.com`
- LiveKit Cloud WS URL: `wss://echo-6n67ludd.livekit.cloud`

---

## 2. Endpoint: mint a LiveKit token

```
POST /_matrix/client/unstable/org.echoserver.livekit/token
Authorization: Bearer <matrix_access_token>
Content-Type: application/json
```

**Request:**

```json
{
  "room_id": "!roomid:echo-server-jfgi.onrender.com",
  "call_id": "the-call-id-from-m.call.invite"
}
```

| Field | Type | Notes |
|---|---|---|
| `room_id` | string | The Matrix room the call happens in. Caller must be **joined** to it (else `403 M_FORBIDDEN`). |
| `call_id` | string (optional) | The `call_id` from the `m.call.invite` content. **Both participants must send the same value** — it deterministically maps both to the same LiveKit room. If omitted, the room id is used (allows only one concurrent call per room). Rate-limited like a join. |

**Response `200`:**

```json
{
  "access_token": "<LiveKit JWT>",
  "url": "wss://echo-6n67ludd.livekit.cloud",
  "room": "call_d4eb5992de79f90b59acc0bfb672a90f",
  "identity": "fef7a74db33afdf6a5bd7761434f3deb",
  "expires_at": 1796741402
}
```

| Field | Meaning |
|---|---|
| `access_token` | HS256 JWT, valid **10 minutes**, grants `roomJoin`, `canPublish`, `canSubscribe`, `canPublishData`. Use it directly with `livekit-client`. |
| `url` | LiveKit Cloud websocket URL to connect to. |
| `room` | **Opaque** LiveKit room name (SHA-256-derived, PII-safe). Use as-is; never parse it. |
| `identity` | **Opaque** participant identity (derived per-user). Use as-is. |
| `expires_at` | Unix **seconds** when the token expires. Re-mint if the call outlives it (reconnects after 10 min need a fresh token). |

**Errors:** `401 M_UNAUTHORIZED` (bad/missing token), `403` (not joined to room),
`400 M_BAD_JSON`, `429` (rate limited).

**When to call it:** on **both** sides when the call is being set up —
caller after sending `m.call.invite`, callee after receiving it (before/while
answering). Creating the routing entry at token-mint time is how direction is
determined: **the first user to mint a token for a `call_id` is recorded as the
caller (`outgoing` for them, `incoming` for the peer).**

---

## 3. Connect to the call (LiveKit client)

Using [`livekit-client`](https://github.com/livekit/client-sdk-js) (JS example;
the native SDKs — Swift/Kotlin — have the same shape):

```ts
import { Room, RoomEvent } from 'livekit-client';

const res = await fetch('https://echo-server-jfgi.onrender.com/_matrix/client/unstable/org.echoserver.livekit/token', {
  method: 'POST',
  headers: {
    'Authorization': `Bearer ${matrixAccessToken}`,
    'Content-Type': 'application/json',
  },
  body: JSON.stringify({ room_id, call_id }),
});
const { access_token, url, room, identity } = await res.json();

const lkRoom = new Room({
  // no E2EE config — media encryption is off by default (see section 4)
});
await lkRoom.connect(url, access_token);
await lkRoom.localParticipant.setMicrophoneEnabled(true);
```

Notes:

- `identity` from the response is what LiveKit will report for this user; you
  don't set it manually (it's baked into the JWT).
- Both participants MUST pass the same `call_id` or they land in different
  LiveKit rooms and never see each other.
- Reconnect logic: if the WS drops and `expires_at` has passed, re-mint a
  token before reconnecting.

---

## 4. E2EE media (off by default; SHARED_KEY password path)

**Why off:** Element Call's per-participant E2EE keys are looked up by the
participant's *backend identity*. matrix-js-sdk computes that as
`unpadded-base64(sha256(JSON.stringify([user_id, member_id])))` (MSC4195),
while this server mints `32 lowercase hex` identities (see §2). The keys are
therefore installed under identities that no LiveKit participant ever has,
every frame fails to decrypt (`MissingKey`), and the call carries no
audio/video. Both Echo clients therefore patch Element Call's
`useRoomEncryptionSystem` gate to a constant `E2eeType.NONE`, so
`encryptMedia` is false and no key exchange happens at all.

Media is sent unencrypted between LiveKit Cloud and the clients; call
*signaling* (`m.call.*`) is unaffected and still rides the E2EE to-device
relay.

**If you ever need E2EE back**, fix the identity mismatch instead of
re-enabling the gate blindly: either mint identities as
`unpadded-base64(sha256(JSON.stringify([user_id, member_id])))` (reading
`member_id` from the caller's `m.rtc.member` state event), or use the
SHARED_KEY password flow below — `ExternalE2EEKeyProvider.setKey()` stores
the key under a fixed `shared` slot with no identity binding, so it works
regardless of identity format.

### SHARED_KEY (room password) flow

The room key is generated **client-side** and must never touch the server.

**Recommended flow (fits the existing `m.call.*` channel):**

1. **Caller** generates a random 32-byte key when placing the call.
2. Key is delivered to the callee inside the `m.call.invite` to-device content
   (it's already Olm-encrypted in transit — same as the rest of the call
   signaling). Alternatively use a dedicated `m.call.key` to-device event after
   the invite is accepted.
3. Both sides pass it to LiveKit's E2EE module:

```ts
import { Room, RoomEvent, ExternalE2EEKeyProvider } from 'livekit-client';

const keyProvider = new ExternalE2EEKeyProvider();
const lkRoom = new Room({
  e2ee: {
    keyProvider,
    flags: { encryption: true },   // check current SDK enum name
  },
});

// before connect, or upon receiving the key:
await keyProvider.setKey(base64Decode(roomKey));   // 32-byte key

await lkRoom.connect(url, access_token);
```

4. **Key rotation / call end:** discard the key when the call ends; generate a
   fresh one per call. Never reuse across calls.

**Rules:**
- The Echo Server and LiveKit Cloud must never receive the raw key.
- Key delivery must go through an already-E2EE Matrix channel (to-device via
  Olm), never unencrypted.

---

## 5. Call history endpoint

```
GET /_matrix/client/unstable/org.echoserver.livekit/call_history?limit=50
Authorization: Bearer <matrix_access_token>
```

- `limit`: optional, default 50, max 200. Newest first.
- Server decrypts (AES-256-GCM at rest) and returns plaintext JSON to the
  authenticated user only.

**Response `200`:**

```json
{
  "calls": [
    {
      "room_id": "!roomid:echo-server-jfgi.onrender.com",
      "call_id": "call-id-from-signaling",
      "livekit_room": "call_d4eb5992...",
      "direction": "outgoing",
      "started_at": 1796740797000,
      "ended_at": 1796740857000,
      "duration_ms": 60000,
      "state": "ended",
      "disconnect_reason": null,
      "participants": ["@alice:example.com", "@bob:example.com"],
      "events": [
        { "event": "room_started", "at": 1796740797000 },
        { "event": "participant_joined", "at": 1796740798000, "identity": "fef7a7..." },
        { "event": "room_finished", "at": 1796740857000 }
      ]
    }
  ]
}
```

| Field | Type | Notes |
|---|---|---|
| `direction` | `"outgoing"` \| `"incoming"` | Computed vs. the requesting user. |
| `started_at` / `ended_at` | ms since epoch | `ended_at` omitted while active. |
| `duration_ms` | int \| absent | Present once ended. |
| `state` | `"active"` \| `"ended"` | |
| `disconnect_reason` | string \| absent | e.g. `connection_aborted` from LiveKit. |
| `participants` | string[] | Matrix user IDs. |
| `events` | array | Lifecycle log: `room_started`, `participant_joined`, `participant_left`, `participant_connection_aborted`, `room_finished`. `identity` is the opaque LiveKit identity (not a user ID). |

**Important:** history rows are created **only from LiveKit webhooks**, i.e.
only when a call actually goes live (LiveKit room created). Minting a token
alone never creates history — no phantom calls.

---

## 6. End-to-end call flow (putting it together)

```
Caller                                  Callee
  │                                       │
  │ 1. (media E2EE off — see §4)          │
  │ 2. POST /livekit/token {room_id,call_id}
  │    → {access_token,url,room,identity} │
  │ 3. send m.call.invite (to-device)     │
  │    content: call_id, sdp/offer,       │
  │    minimal call metadata              │
  │ ─────────────────────────────────────►│
  │                                       │ 4. POST /livekit/token (same call_id!)
  │                                       │    → own {access_token,url,room,...}
  │                                       │    (same `room` value as caller)
  │ 5. both connect to LiveKit Cloud with│
  │    their tokens                       │
  │ 6. m.call.answer / candidates via     │
  │    to-device as before (or skipped if │
  │    using LiveKit's own SDP negotiation
  │    — see note below)                  │
  │ 7. media flows LiveKit↔LiveKit, plain │
  │ 8. hangup → m.call.hangup;            │
  │    LiveKit disconnect → webhook       │
  │    room_finished → history row ends   │
```

**Signaling choice — decide one:**

- **(a) Keep full `m.call.*` SDP exchange** (spec-compliant, works with other
  Matrix clients): use `m.call.*` for offer/answer/ICE as today, and use LiveKit
  only as the media transport. More work to reconcile SDP with LiveKit's
  connections.
- **(b) Hybrid (simpler, recommended for a two-app ecosystem):** keep
  `m.call.invite` / `m.call.answer` / `m.call.hangup` as the *presence &
  lifecycle* signaling (so call state syncs across devices via the existing
  relay), but let LiveKit handle media negotiation internally. The invite/answer
  content still carries minimal metadata (media E2EE is off by default — see
  §4; only re-add a key once the identity mismatch is fixed).

Either way the server contract (§2–§5) is identical.

---

## 7. Server-side facts (context only — no client work)

- Webhook receiver: `POST /_matrix/client/unstable/org.echoserver.livekit/webhook`
  — signature-verified JWT (HS256, `sha256` claim over raw body, ±10 s skew).
  Only metadata is stored; raw payloads are discarded.
- Handled webhook events: `room_started` (creates history rows for both
  participants), `participant_joined` / `participant_left` /
  `participant_connection_aborted`, `room_finished` (closes rows, fills
  `duration_ms`).
- Webhook delivery is at-least-once; the server dedups on `(event, at,
  identity)`.
- Call records at rest: AES-256-GCM, key derived from a master key via
  HKDF-SHA256; plaintext routing kept separately to map webhooks back to
  Matrix rooms.
- LiveKit room names and identities are one-way hashes of room/user IDs so
  LiveKit's logs never contain Matrix identifiers.
- Unknown LiveKit rooms in webhooks → `200` and ignored (e.g. dashboard test
  events).

## 8. Verified live checks (as of 2026-12-08)

- `POST /webhook` unsigned → `401 Invalid signature` ✅
- Signed LiveKit test event → `200`, no errors ✅
- `POST /token` with real access token → `200`, valid JWT, correct grants ✅
- `GET /call_history` unauthenticated → `401` ✅
- Server build: `main` @ Render, commit `753fa0c`+ ✅

## 9. Known pitfalls

1. **Same `call_id` on both sides** — mismatch = two separate LiveKit rooms.
2. **Token expiry is 10 min** — re-mint for long calls / reconnects.
3. **First minter = caller** for history direction — mint the token *before*
   or *as* you send the invite if you want `outgoing` on the caller's side.
4. **`createdAt` from LiveKit may be a string or number** — already handled
   server-side; irrelevant to clients.
5. **Rate limit on `/token`** is the join rate limit — don't call it in a loop.
6. Test events from the LiveKit dashboard never produce history rows (room
   name won't match) — that's expected, not a bug.
