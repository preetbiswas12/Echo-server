# Client Integration Guide: Sticker Packs on Echo Server

> **Audience:** an AI agent (or developer) implementing sticker support in the
> Echo Matrix client apps (desktop + mobile, separate repositories).
> The **server side is already implemented, tested, and pushed** (commit
> `c408cf1`). This document is the complete contract you code against.

---

## 1. Architecture (read this first)

```
┌──────────────┐  1. POST /media/v3/upload (existing)      ┌──────────────┐
│  Client A    │ ─────────────────────────────────────────►│              │
│ (importer /  │  2. POST .../stickers/packs (create)      │ Echo Server  │
│  picker UI)  │  3. POST .../packs/{id}/stickers (add)    │  (Render)    │
│              │ ◄────────────────────────────────────────►│              │
│              │  4. GET  .../packs  /  .../packs/{id}     │  catalog:    │
│              │     (list / fetch for the picker)         │  KV store    │
└──────┬───────┘                                           └──────────────┘
       │  5. PUT /rooms/{roomId}/send/m.sticker/{txnId}   (standard Matrix)
       ▼
┌──────────────┐        6. /sync → m.sticker events       ┌──────────────┐
│  Client B    │ ◄────────────────────────────────────────│  any member  │
│ (receiver)   │  7. GET /media/v3/download/... → bytes   │  of the room │
└──────────────┘                                          └──────────────┘
```

**Key principles:**

- **Three separate pieces:**
  1. **Catalog** — new unstable endpoints below (pack metadata + sticker list).
  2. **Images** — normal Matrix media upload/download (already implemented).
  3. **Sending** — standard `m.sticker` room events (already implemented;
     `send_message_event` accepts any event type).
- The server stores pack metadata only (pack id, name, owner, sticker mxc
  URIs, names, keywords). No image bytes in the catalog.
- The catalog is **global**: every logged-in user can list and fetch every
  pack. Only the **owner** can modify or delete a pack.
- Server/hostname: `https://echo-server-a4ae.onrender.com`

---

## 2. Import flow (WhatsApp pack → Echo) — do this once per pack

```
for each sticker file (webp/png, ≤512×512, ideally <100 KB):
    POST /_matrix/media/v3/upload  →  mxc://...

POST .../org.echoserver.stickers/packs {name}  →  pack_id      (once)

for each uploaded mxc:
    POST .../packs/{pack_id}/stickers {mxc_url, name?, keywords?}
```

⚠️ **Pace this — see §7.** All three calls share one rate-limit budget.
Run it as a background queue that handles `429` by sleeping `retry_after_ms`.

---

## 3. Endpoint: upload a sticker image (existing, unchanged)

```
POST /_matrix/media/v3/upload?filename=cat.png
Authorization: Bearer <matrix_access_token>
Content-Type: image/webp          (must be image/*)
<body: raw image bytes>
```

**Response `200`:**

```json
{ "content_uri": "mxc://echo-server-a4ae.onrender.com/3Qh8aK2n..." }
```

Notes:

- Use this `content_uri` as `mxc_url` when adding the sticker.
- Size limits: per-user upload budget ≈ 10 MB/min (burst ≈ 100 MB) — small
  stickers are fine; just don't upload 2 MB PNGs if you can avoid it.
- Thumbnails are generated server-side for common image types; use the
  thumbnail endpoint (§6) for picker grids.

---

## 4. Catalog endpoints

All paths are under `https://echo-server-a4ae.onrender.com`, require
`Authorization: Bearer <matrix_access_token>`, and return standard Matrix
error JSON (`{"errcode": "...", "error": "..."}`).

### 4.1 Create a pack

```
POST /_matrix/client/unstable/org.echoserver.stickers/packs
Content-Type: application/json
```

**Request:**

```json
{ "name": "WhatsApp Cats", "description": "Exported from WA (optional)" }
```

| Field | Type | Rules |
|---|---|---|
| `name` | string | **Required.** Trimmed, 1–100 chars. Empty/whitespace/too long → `400 M_INVALID_PARAM`. |
| `description` | string \| absent | Optional, ≤500 chars. Empty/whitespace → treated as omitted. |

**Response `200`:**

```json
{ "pack_id": "kR7m2Qx9pLs4Tn1a" }
```

`pack_id` is a random 16-char string — treat as opaque. Rate-limited
(`MediaCreate`, see §7).

### 4.2 List all packs

```
GET /_matrix/client/unstable/org.echoserver.stickers/packs
```

**Response `200`** (newest first):

```json
{
  "packs": [
    {
      "id": "kR7m2Qx9pLs4Tn1a",
      "name": "WhatsApp Cats",
      "description": "Exported from WA",
      "owner": "@alice:echo-server-a4ae.onrender.com",
      "created_at": 1796832000000,
      "sticker_count": 30
    }
  ]
}
```

`created_at` = ms since epoch. `description` omitted when absent.

### 4.3 Get one pack (with stickers)

```
GET /_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}
```

**Response `200`:**

```json
{
  "pack": {
    "id": "kR7m2Qx9pLs4Tn1a",
    "name": "WhatsApp Cats",
    "description": "Exported from WA",
    "owner": "@alice:echo-server-a4ae.onrender.com",
    "created_at": 1796832000000,
    "stickers": [
      {
        "id": "wP2v8Nc5Rj1Yb6Ze",
        "mxc_url": "mxc://echo-server-a4ae.onrender.com/3Qh8aK2n...",
        "name": "Party cat",
        "keywords": ["cat", "party", "celebrate"],
        "created_at": 1796832100000,
        "created_by": "@alice:echo-server-a4ae.onrender.com"
      }
    ]
  }
}
```

Unknown pack → `404 M_NOT_FOUND`.

### 4.4 Add a sticker to a pack (owner only)

```
POST /_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}/stickers
Content-Type: application/json
```

**Request:**

```json
{
  "mxc_url": "mxc://echo-server-a4ae.onrender.com/3Qh8aK2n...",
  "name": "Party cat",
  "keywords": ["cat", "party"]
}
```

| Field | Type | Rules |
|---|---|---|
| `mxc_url` | string | **Required.** Must be a valid mxc URI, **on this server**, already uploaded, and have an `image/*` content type. Otherwise `400` / `404`. |
| `name` | string \| absent | Optional. Trimmed; empty → `"Sticker"`; ≤100 chars. |
| `keywords` | string[] \| absent | Optional. ≤20 items, each ≤50 chars, trimmed (empty dropped, duplicates removed). Over limit → `400 M_INVALID_PARAM`. |

**Response `200`:**

```json
{ "sticker_id": "wP2v8Nc5Rj1Yb6Ze" }
```

Errors: `403 M_FORBIDDEN` if you're not the pack owner; `404` if the pack
or the media doesn't exist; `400` for invalid/non-image/foreign mxc.
Rate-limited (`MediaCreate`, see §7).

### 4.5 Delete a pack (owner only)

```
DELETE /_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}
```

**Response `200`:** `{}` (empty object).

`403` if not owner, `404` if unknown. Note: the uploaded image files are
**not** deleted from the media store (other events may still reference them).

---

## 5. Send a sticker into a room (standard Matrix, no server specifics)

```
PUT /_matrix/client/v3/rooms/{roomId}/send/m.sticker/{txnId}
Authorization: Bearer <matrix_access_token>
Content-Type: application/json
```

**Event content:**

```json
{
  "body": "Party cat",
  "url": "mxc://echo-server-a4ae.onrender.com/3Qh8aK2n...",
  "info": { "w": 512, "h": 512, "mimetype": "image/webp", "size": 14320 }
}
```

| Field | Required | Notes |
|---|---|---|
| `body` | **yes** | Alt text / sticker name — the spec requires it; use the sticker's `name`. |
| `url` | **yes** | The sticker's `mxc_url`. |
| `info` | no | `w`, `h`, `mimetype`, `size` — fill from the local file; helps receivers. |

- There is **no `msgtype`** on `m.sticker` (unlike `m.image`).
- In encrypted rooms the SDK wraps this in `m.room.encrypted` like any other
  event — nothing special to do.
- Sent with the normal event rate limit (`SendEvent`, ≈15/min per user).

---

## 6. Receive & render stickers

1. **Incoming:** `m.sticker` events arrive in `/sync` timelines like any room
   event (your SDK decrypts them in E2EE rooms). Handle `type === "m.sticker"`
   in the timeline renderer: render `content.url` as an image, tooltip =
   `content.body`.
2. **Full image:**

   ```
   GET /_matrix/media/v3/download/{serverName}/{mediaId}?access_token=<token>
   ```

   (or `Authorization: Bearer` header — both work; `{serverName}/{mediaId}`
   comes from splitting the mxc URI.)

3. **Picker grid thumbnail (96×96):**

   ```
   GET /_matrix/media/v3/thumbnail/{serverName}/{mediaId}?width=96&height=96&method=scale&access_token=<token>
   ```

   If a thumbnail isn't available the endpoint falls back to the original
   (stickers are small anyway).

4. **Sticker picker UI:**
   `GET .../packs` → pick a pack → `GET .../packs/{id}` → render
   `stickers[].mxc_url` as thumbnails → tap → send §5 event.

5. **Search:** the server has **no search endpoint**. `keywords` are returned
   in §4.3 — filter client-side (case-insensitive substring match is fine).

6. **Favorites / recents:** not stored server-side. Use Matrix account data
   (`/_matrix/client/v3/user/{userId}/account_data/...`) if you want them
   synced across devices.

---

## 7. Rate limits — READ BEFORE BULK IMPORTS

Pack creation, sticker addition, **and media upload** all consume the same
per-user **`MediaCreate`** budget:

| Phase | Default limit (private-server preset) |
|---|---|
| Burst | ~20 requests instantly |
| Sustained | ~4 per minute per user |

So a 30-sticker WhatsApp import ≈ 30 uploads + 1 create + 30 adds = **61
calls ≈ 10–12 minutes** of wall time. This is expected.

**Required client behavior:**

```ts
async function withRetry(fn: () => Promise<Response>) {
  for (;;) {
    const res = await fn();
    if (res.status !== 429) return res;
    const body = await res.json().catch(() => ({}));
    const waitMs = body.retry_after_ms ?? 15_000;   // server sends retry_after_ms
    await new Promise(r => setTimeout(r, waitMs));
  }
}
```

- Run the import as a **serial queue** (one call at a time) with this retry —
  never fire 30 requests in parallel.
- Sending stickers afterwards uses the separate `SendEvent` budget
  (≈15/min) — no issue for normal chat use.

---

## 8. Permissions & error reference

| Condition | HTTP | errcode |
|---|---|---|
| Missing/invalid access token | 401 | `M_UNKNOWN_TOKEN` / `M_MISSING_TOKEN` |
| Pack name invalid (empty, >100) | 400 | `M_INVALID_PARAM` |
| Description >500 / keywords over limits / invalid or non-image mxc | 400 | `M_INVALID_PARAM` |
| mxc not uploaded yet / pack doesn't exist | 404 | `M_NOT_FOUND` |
| Sticker media blocked | 403 | `M_FORBIDDEN` |
| Adding/deleting a pack you don't own | 403 | `M_FORBIDDEN` |
| Rate limited | 429 | `M_LIMIT_EXCEEDED` (+ `retry_after_ms`) |

Who can do what:

| Action | Who |
|---|---|
| Create pack, upload image, add sticker to own pack, delete own pack | any registered user (subject to rate limits) |
| List packs, fetch pack, download media, send `m.sticker` | any registered user (incl. room members receiving events) |
| Add sticker / delete pack | **owner only** |

---

## 9. Server-side facts (context only — no client work)

- Catalog storage: one plaintext KV tree (`sticker_packs`), pack id → pack
  JSON. Images stay in the normal media store (same encrypted-at-rest
  pipeline as all other media on this server).
- Validation happens at add time: mxc must be local, exist, be unblocked,
  and declare an `image/*` content type. Re-validate nothing client-side
  beyond showing errors.
- Keywords are deduplicated/truncated server-side as stated in §4.4.
- Deleting a pack does not touch uploaded media files.
- Unstable namespace `org.echoserver.stickers` — paths are not versioned;
  if they ever change, this document is the source of truth.
- Server build: `main` @ Render, commit `c408cf1`+ (auto-deploys on push;
  no env vars required for stickers).

## 10. Known pitfalls

1. **One rate-limit bucket for upload + create + add** (§7) — the #1 cause
   of failed imports. Serialize + retry on 429.
2. **`m.sticker` needs `body` and `url`, and must NOT have `msgtype`.**
3. **Owner-only writes** — hide add/delete UI for packs you don't own;
   otherwise users hit 403.
4. **Catalog is global** — there are no private packs; don't put anything
   sensitive in pack names/descriptions.
5. **`mxc_url` must be on this server** — foreign mxc URIs are rejected
   (400) when adding a sticker.
6. **Search is client-side** — the server only stores keywords.
7. Use the exact unstable paths from §4; there is no `/r0/` or `/v3/`
   variant of them.
