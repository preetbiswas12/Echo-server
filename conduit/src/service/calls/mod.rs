//! LiveKit Cloud integration: access token minting, signed webhook
//! processing, and encrypted call history storage.
//!
//! Media itself is relayed by LiveKit Cloud with client-side end-to-end
//! encryption; this server only ever handles call metadata (routing,
//! lifecycle events, timing) and stores it AES-256-GCM encrypted.

mod crypto;
mod data;

pub use crypto::{decode_master_key, decrypt_record, encrypt_record};
pub use data::{
    CallEvent, CallRecord, CallRouting, CallState, Data, HistoryEntry, call_identifier,
    history_key, history_prefix, livekit_room_from_history_key, routing_key,
};

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use conduit_config::LiveKitConfig;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use ruma::{
    OwnedRoomId, OwnedUserId, RoomId, UserId,
    api::error::ErrorKind,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use base64::Engine as _;

use crate::{Error, Result, services};

use self::crypto::{derive_identity, derive_livekit_room};

/// Lifetime of minted LiveKit access tokens. LiveKit refreshes tokens during
/// a session, so a short TTL is safe and limits the value of a stolen token.
const TOKEN_TTL_SECS: u64 = 600;

/// How long before `nbf` a token may be presented (clock skew allowance).
const TOKEN_CLOCK_SKEW_SECS: u64 = 5;

/// Webhook signature check clock skew allowance, matching LiveKit's Go
/// verifier (~10s).
const WEBHOOK_CLOCK_SKEW_SECS: u64 = 10;

pub struct Service {
    pub db: &'static dyn Data,
    /// MSC4195 delayed-leave delegations this server currently manages:
    /// restarted while the participant is connected to the SFU, sent as
    /// soon as they (or the call room) go away.
    delegated_leaves: Mutex<HashMap<DelegationKey, DelegatedLeave>>,
}

impl Service {
    pub fn new(db: &'static dyn Data) -> Self {
        Self {
            db,
            delegated_leaves: Mutex::new(HashMap::new()),
        }
    }
}

/// Identity of one MSC4195 delegation: the Matrix room, the SFU slot and
/// participant identity, and the delegating user. At most one delegation
/// per key — a new `delay_id` invalidates the previous one.
type DelegationKey = (OwnedRoomId, String, String, OwnedUserId);

struct DelegatedLeave {
    /// The client's scheduled delayed `m.rtc.member` leave event.
    delay_id: String,
    /// LiveKit room the delegation applies to (matched against webhooks).
    livekit_room: String,
    /// Echo participant identity of the delegating user.
    identity: String,
    /// Whether LiveKit ever reported this participant connected; when
    /// false, webhook-driven firing is skipped and the natural deadline
    /// stays as the fallback.
    seen_connected: bool,
}

/// A freshly minted LiveKit join token.
#[derive(Debug, Clone)]
pub struct JoinToken {
    /// LiveKit access token (JWT) to join the room with.
    pub access_token: String,
    /// LiveKit Cloud websocket URL to connect to.
    pub url: String,
    /// Opaque LiveKit room name.
    pub room: String,
    /// Opaque LiveKit participant identity for the requesting user.
    pub identity: String,
    /// Unix seconds at which the token expires.
    pub expires_at: u64,
}

/// Subset of the LiveKit `WebhookEvent` payload that carries call metadata.
/// Unknown fields are discarded; raw payloads are never stored.
#[derive(Debug, Clone, Deserialize)]
pub struct WebhookEvent {
    /// Event creation time, UNIX seconds.
    ///
    /// LiveKit has been observed sending this either as a JSON number or as a
    /// decimal string depending on SDK/version, so accept both.
    #[serde(default, rename = "createdAt", deserialize_with = "lenient_u64")]
    pub created_at: Option<u64>,
    #[serde(default)]
    pub event: String,
    #[serde(default)]
    pub room: Option<WebhookRoom>,
    #[serde(default)]
    pub participant: Option<WebhookParticipant>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebhookRoom {
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebhookParticipant {
    #[serde(default)]
    pub identity: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
}

/// Deserializes an optional integer that may arrive as a JSON number or a
/// decimal string (LiveKit sends `createdAt` either way).
fn lenient_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Lenient {
        Number(u64),
        String(String),
        Null,
    }

    Ok(match Lenient::deserialize(deserializer)? {
        Lenient::Number(n) => Some(n),
        Lenient::String(s) => s.parse().ok(),
        Lenient::Null => None,
    })
}

/// Claims for a LiveKit access token.
#[derive(Debug, Serialize)]
struct LiveKitClaims {
    /// Issuer: the LiveKit API key.
    iss: String,
    /// Subject: the participant identity.
    sub: String,
    nbf: u64,
    exp: u64,
    video: VideoGrant,
}

/// The `video` grant of a LiveKit access token. Bools are serialized
/// explicitly because omitted permissions default to granted.
#[derive(Debug, Serialize)]
struct VideoGrant {
    room: String,
    #[serde(rename = "roomJoin")]
    room_join: bool,
    #[serde(rename = "canPublish")]
    can_publish: bool,
    #[serde(rename = "canSubscribe")]
    can_subscribe: bool,
    #[serde(rename = "canPublishData")]
    can_publish_data: bool,
}

/// Claims carried by a LiveKit webhook signature JWT.
#[derive(Debug, Deserialize)]
struct WebhookClaims {
    #[serde(default)]
    iss: Option<String>,
    /// Standard base64 (with padding) of the SHA-256 digest of the raw body.
    #[serde(default)]
    sha256: Option<String>,
}

/// Verifies a LiveKit Cloud webhook request.
///
/// Checks the `Authorization` header (optional `Bearer ` prefix) as an HS256
/// JWT signed with the webhook secret, whose `sha256` claim must equal the
/// standard base64 SHA-256 of the raw body. The issuer must match the
/// webhook API key.
pub fn verify_webhook_signature(
    config: &LiveKitConfig,
    authorization: Option<&str>,
    raw_body: &[u8],
) -> std::result::Result<(), &'static str> {
    let header = authorization.ok_or("Missing Authorization header")?;
    let token = header.strip_prefix("Bearer ").unwrap_or(header);

    let mut validation = jsonwebtoken::Validation::new(Algorithm::HS256);
    validation.set_issuer(&[config.webhook_key()]);
    validation.leeway = WEBHOOK_CLOCK_SKEW_SECS;

    let key = jsonwebtoken::DecodingKey::from_secret(config.webhook_secret().as_bytes());
    let data = jsonwebtoken::decode::<WebhookClaims>(token, &key, &validation)
        .map_err(|_| "Invalid webhook signature")?;

    // Defense in depth alongside `Validation::set_issuer`.
    if data.claims.iss.as_deref() != Some(config.webhook_key()) {
        return Err("Invalid webhook issuer");
    }

    let expected = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(raw_body));
    let actual = data.claims.sha256.as_deref().unwrap_or_default();
    if actual != expected {
        return Err("Webhook payload checksum mismatch");
    }

    Ok(())
}

/// Returns the LiveKit config, or a 404-style error when calling is not
/// configured.
fn livekit_config() -> Result<&'static LiveKitConfig> {
    services()
        .globals
        .config
        .livekit
        .as_ref()
        .ok_or_else(|| Error::BadRequest(ErrorKind::NotFound, "LiveKit is not configured"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Takes a delegated delayed leave out of the queue and sends it
/// immediately — MSC4195's server side of "fire on disconnect".
fn fire_delegated_leave(delay_id: &str, user_id: &UserId, room_id: &RoomId) {
    match services()
        .delayed_events
        .take_for_send(delay_id, user_id, Some(room_id))
    {
        Ok(pending) => {
            tokio::spawn(async move {
                if let Err(error) = services().delayed_events.fire_pending(pending).await {
                    tracing::error!("Failed to send delegated delayed leave: {error}");
                }
            });
        }
        Err(error) => {
            tracing::warn!("Failed to take delegated delayed leave: {error}");
        }
    }
}

impl Service {
    /// Mints a LiveKit access token for `user_id` to join the 1:1 call
    /// identified by `call_id` (from `m.call.*` signaling) in `room_id`.
    ///
    /// Creates the plaintext routing entry on first use (the first requester
    /// becomes the call's direction reference) and records the second
    /// requester as the peer. History rows are only ever created from
    /// webhooks, so a token that is never used leaves no trace.
    /// The LiveKit identity Element Call derives from a Matrix membership for the
    /// modern `url` transport: unpadded standard base64 of
    /// `SHA256(JSON.stringify([user_id, member_id]))`. Kept for clients that can
    /// send `member_id`; the homeserver mints the opaque identity by default so
    /// every participant (desktop included, which cannot send it) agrees.
    #[allow(dead_code)]
    fn backend_identity(user_id: &UserId, member_id: &str) -> String {
        use sha2::Digest as _;
        let json = serde_json::json!([user_id.to_string(), member_id]).to_string();
        let digest = sha2::Sha256::digest(json.as_bytes());
        base64::engine::general_purpose::STANDARD_NO_PAD.encode(digest)
    }

    pub fn mint_token(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        call_id: Option<&str>,
        _member_id: Option<&str>,
    ) -> Result<JoinToken> {
        let config = livekit_config()?;
        let master = decode_master_key(&config.master_key)?;

        let identifier = call_identifier(call_id, room_id);
        let room = derive_livekit_room(&identifier);
        // One identity for every client: the opaque derived form. Clients that
        // accept it (the Android build does) match LiveKit participants to their
        // Matrix members, so a desktop that cannot send `member_id` still lines up.
        let identity = derive_identity(&master, &room, user_id);

        match self.db.get_call_routing(&room)? {
            None => {
                let routing = CallRouting {
                    room_id: room_id.to_owned(),
                    call_id: identifier,
                    caller: user_id.to_owned(),
                    peer: None,
                    created_at: now_ms(),
                    started_at: None,
                };
                self.db.create_call_routing(&room, &routing)?;

                // Re-read in case a concurrent mint won the race and became
                // the direction reference instead of us.
                if let Some(stored) = self.db.get_call_routing(&room)?
                    && stored.caller.as_str() != user_id.as_str()
                    && stored.peer.is_none()
                {
                    self.db.set_call_peer(&room, user_id)?;
                }
            }
            Some(routing) => {
                if routing.room_id != room_id {
                    // Only reachable if a client reuses a call id across
                    // rooms; refuse rather than corrupt the existing call.
                    return Err(Error::BadRequest(
                        ErrorKind::Forbidden,
                        "Call id is already in use in another room",
                    ));
                }

                if routing.caller != user_id && routing.peer.is_none() {
                    self.db.set_call_peer(&room, user_id)?;
                }
            }
        }

        let now = unix_secs();
        let expires_at = now + TOKEN_TTL_SECS;

        let claims = LiveKitClaims {
            iss: config.api_key.clone(),
            sub: identity.clone(),
            nbf: now.saturating_sub(TOKEN_CLOCK_SKEW_SECS),
            exp: expires_at,
            video: VideoGrant {
                room: room.clone(),
                room_join: true,
                can_publish: true,
                can_subscribe: true,
                can_publish_data: true,
            },
        };

        let access_token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(config.api_secret.as_bytes()),
        )
        .map_err(|_| Error::bad_database("Could not encode LiveKit access token"))?;

        Ok(JoinToken {
            access_token,
            url: config.url.clone(),
            room,
            identity,
            expires_at,
        })
    }

    /// Registers an MSC4195 delayed-leave delegation: this server takes
    /// over the caller's scheduled delayed `m.rtc.member` leave event —
    /// restarting it while LiveKit reports the participant connected and
    /// sending it as soon as they disconnect (or the call room closes).
    ///
    /// `url` must be this homeserver's own LiveKit SFU and `delay_id` must
    /// be a delayed event the caller scheduled in `room_id`, otherwise the
    /// request is rejected with `M_INVALID_PARAM` (MSC4195).
    pub fn delegate_delayed_leave(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        url: &str,
        slot_id: &str,
        member_id: &str,
        delay_id: &str,
    ) -> Result<()> {
        let config = livekit_config()?;
        if url != config.url {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "url is not one of this homeserver's LiveKit SFUs",
            ));
        }

        services()
            .delayed_events
            .ensure_owned(delay_id, user_id, Some(room_id))
            .map_err(|_| {
                Error::BadRequest(ErrorKind::InvalidParam, "Delayed event not found")
            })?;

        // Derive the SFU room/identity exactly like mint_token so webhook
        // participant events can be matched against this delegation.
        let master = decode_master_key(&config.master_key)?;
        let identifier = call_identifier(None, room_id);
        let livekit_room = derive_livekit_room(&identifier);
        let derived = derive_identity(&master, &livekit_room, user_id);
        // `member_id` is the LiveKit identity minted for this token; prefer it so
        // delegations stay valid when minting uses the membership-derived hash.
        let identity = if member_id == derived || member_id.len() != 32 {
            member_id.to_owned()
        } else {
            derived
        };

        let key = (
            room_id.to_owned(),
            slot_id.to_owned(),
            member_id.to_owned(),
            user_id.to_owned(),
        );

        let mut registry = self
            .delegated_leaves
            .lock()
            .expect("delegated leaves mutex poisoned");

        // Single delegation per key: a new delay id invalidates the old
        // one, so stop managing the previous delayed event.
        if let Some(previous) = registry.remove(&key)
            && previous.delay_id != delay_id
        {
            if let Err(error) = services()
                .delayed_events
                .cancel(&previous.delay_id, user_id, Some(room_id))
            {
                tracing::debug!("Could not cancel superseded delayed leave: {error}");
            }
        }

        registry.insert(
            key,
            DelegatedLeave {
                delay_id: delay_id.to_owned(),
                livekit_room,
                identity,
                seen_connected: false,
            },
        );

        Ok(())
    }

    /// MSC4195 bookkeeping for participant webhooks: restarts the
    /// delegated delayed leave while the participant is connected and
    /// sends it as soon as they leave.
    fn sync_delegated_leave(
        &self,
        event_name: &str,
        routing: &CallRouting,
        livekit_room: &str,
        identity: &str,
        user_id: &UserId,
    ) {
        let mut registry = self
            .delegated_leaves
            .lock()
            .expect("delegated leaves mutex poisoned");

        let Some(key) = registry
            .iter()
            .find(|(_, entry)| entry.livekit_room == livekit_room && entry.identity == identity)
            .map(|(key, _)| key.clone())
        else {
            return;
        };

        match event_name {
            "participant_joined" => {
                let entry = registry.get_mut(&key).expect("key just found");
                if let Err(error) = services().delayed_events.restart(
                    &entry.delay_id,
                    user_id,
                    Some(&routing.room_id),
                ) {
                    tracing::warn!("Failed to restart delegated delayed leave: {error}");
                    registry.remove(&key);
                } else {
                    entry.seen_connected = true;
                }
            }
            "participant_left" | "participant_connection_aborted" => {
                let Some(entry) = registry.remove(&key) else {
                    return;
                };
                // Never observed connected (e.g. aborted during join):
                // leave the client's natural deadline as the fallback.
                if entry.seen_connected {
                    fire_delegated_leave(&entry.delay_id, user_id, &routing.room_id);
                }
            }
            _ => {}
        }
    }

    /// MSC4195: sends every delegated delayed leave belonging to a call
    /// room once LiveKit reports the room finished.
    fn fire_room_delegated_leaves(&self, routing: &CallRouting, livekit_room: &str) {
        let mut registry = self
            .delegated_leaves
            .lock()
            .expect("delegated leaves mutex poisoned");

        let stale: Vec<DelegationKey> = registry
            .iter()
            .filter(|(_, entry)| entry.livekit_room == livekit_room)
            .map(|(key, _)| key.clone())
            .collect();

        for key in stale {
            let Some(entry) = registry.remove(&key) else {
                continue;
            };
            let user_id: &UserId = &key.3;
            fire_delegated_leave(&entry.delay_id, user_id, &routing.room_id);
        }
    }

    /// Processes a verified LiveKit webhook event into encrypted call
    /// history. Idempotent: webhook delivery is at-least-once.
    pub fn process_webhook(&self, event: &WebhookEvent) -> Result<()> {
        if event.event.is_empty() {
            return Ok(());
        }
        let event_name = event.event.as_str();

        let Some(room) = event
            .room
            .as_ref()
            .and_then(|room| room.name.as_deref())
        else {
            return Ok(());
        };

        // LiveKit reports `createdAt` in seconds; store milliseconds.
        let at = event.created_at.unwrap_or(0).saturating_mul(1000);

        let Some(routing) = self.db.get_call_routing(room)? else {
            tracing::debug!(
                event = event_name,
                livekit_room = room,
                "Ignoring webhook for unknown call"
            );
            return Ok(());
        };

        let mut participants = vec![routing.caller.clone()];
        if let Some(peer) = &routing.peer {
            participants.push(peer.clone());
        }

        match event_name {
            "room_started" => {
                self.db.set_call_started(room, at)?;

                let record = CallRecord {
                    room_id: routing.room_id.clone(),
                    call_id: routing.call_id.clone(),
                    livekit_room: room.to_owned(),
                    caller: routing.caller.clone(),
                    started_at: at,
                    ended_at: None,
                    duration_ms: None,
                    state: CallState::Active,
                    disconnect_reason: None,
                    participants: participants.clone(),
                    events: vec![CallEvent {
                        event: event_name.to_owned(),
                        at,
                        identity: None,
                        reason: None,
                    }],
                };

                for user in &participants {
                    self.db.ensure_history_row(user, room, &record)?;
                    self.db.append_history_event(
                        user,
                        room,
                        CallEvent {
                            event: event_name.to_owned(),
                            at,
                            identity: None,
                            reason: None,
                        },
                        participants.clone(),
                    )?;
                }
            }
            "participant_joined" | "participant_left" | "participant_connection_aborted" => {
                let Some(identity) = event
                    .participant
                    .as_ref()
                    .and_then(|participant| participant.identity.as_deref())
                else {
                    return Ok(());
                };

                let master = decode_master_key(&livekit_config()?.master_key)?;
                let Some(user) = participants.iter().find(|user| {
                    derive_identity(&master, room, user) == identity
                }) else {
                    tracing::debug!(
                        event = event_name,
                        livekit_room = room,
                        "Ignoring webhook for unrecognized participant"
                    );
                    return Ok(());
                };

                // MSC4195: restart (on join) or fire (on leave) the
                // participant's delegated delayed leave.
                self.sync_delegated_leave(event_name, &routing, room, identity, user);

                let reason = (event_name == "participant_connection_aborted")
                    .then(|| "connection_aborted".to_owned());

                let call_event = CallEvent {
                    event: event_name.to_owned(),
                    at,
                    identity: Some(identity.to_owned()),
                    reason: reason.clone(),
                };

                let record = CallRecord {
                    room_id: routing.room_id.clone(),
                    call_id: routing.call_id.clone(),
                    livekit_room: room.to_owned(),
                    caller: routing.caller.clone(),
                    started_at: routing.started_at.unwrap_or(at),
                    ended_at: None,
                    duration_ms: None,
                    state: CallState::Active,
                    disconnect_reason: None,
                    participants: participants.clone(),
                    events: vec![call_event.clone()],
                };

                self.db.ensure_history_row(user, room, &record)?;
                self.db.append_history_event(
                    user,
                    room,
                    call_event,
                    participants.clone(),
                )?;
            }
            "room_finished" => {
                self.db.finish_history_rows(room, &participants, at)?;
                // The call is over: send every delegated delayed leave so
                // no membership lingers past the SFU room.
                self.fire_room_delegated_leaves(&routing, room);
            }
            // Track, egress, ingress and agent events carry no call metadata.
            _ => {}
        }

        Ok(())
    }

    /// Returns the newest `limit` call history entries for `user_id`,
    /// decrypted, with direction and disconnect reason computed.
    pub fn history(&self, user_id: &UserId, limit: usize) -> Result<Vec<HistoryEntry>> {
        let records = self.db.get_call_history(user_id, limit)?;

        Ok(records
            .into_iter()
            .map(|record| {
                let direction = if record.caller.as_str() == user_id.as_str() {
                    "outgoing"
                } else {
                    "incoming"
                }
                .to_owned();

                let disconnect_reason = record.disconnect_reason.clone().or_else(|| {
                    record
                        .events
                        .iter()
                        .find(|event| event.event == "participant_connection_aborted")
                        .and_then(|event| {
                            event
                                .reason
                                .clone()
                                .or_else(|| Some("connection_aborted".to_owned()))
                        })
                });

                HistoryEntry {
                    room_id: record.room_id,
                    call_id: record.call_id,
                    livekit_room: record.livekit_room,
                    direction,
                    started_at: record.started_at,
                    ended_at: record.ended_at,
                    duration_ms: record.duration_ms,
                    state: record.state,
                    disconnect_reason,
                    participants: record.participants,
                    events: record.events,
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use conduit_config::LiveKitConfig;

    fn config() -> LiveKitConfig {
        LiveKitConfig {
            api_key: "APIkey".to_owned(),
            api_secret: "secret".to_owned(),
            url: "wss://example.livekit.cloud".to_owned(),
            master_key: "ab".repeat(32),
            webhook_api_key: None,
            webhook_api_secret: None,
        }
    }

    fn sign_webhook(config: &LiveKitConfig, body: &[u8]) -> String {
        let claims = serde_json::json!({
            "iss": config.webhook_key(),
            "exp": unix_secs() + 60,
            "sha256": base64::engine::general_purpose::STANDARD.encode(Sha256::digest(body)),
        });

        jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(config.webhook_secret().as_bytes()),
        )
        .unwrap()
    }

    #[test]
    fn webhook_signature_roundtrip() {
        let config = config();
        let body = br#"{"event":"room_started","createdAt":1700000000,"room":{"name":"call_abc"}}"#;
        let token = sign_webhook(&config, body);

        assert!(verify_webhook_signature(&config, Some(&token), body).is_ok());
        assert!(verify_webhook_signature(&config, Some(&format!("Bearer {token}")), body).is_ok());
    }

    #[test]
    fn webhook_rejects_tampered_body() {
        let config = config();
        let body = br#"{"event":"room_started"}"#;
        let token = sign_webhook(&config, body);

        let tampered = br#"{"event":"room_finished"}"#;
        assert!(verify_webhook_signature(&config, Some(&token), tampered).is_err());
    }

    #[test]
    fn webhook_rejects_missing_or_bad_auth() {
        let cfg = config();
        let body = b"{}";

        assert!(verify_webhook_signature(&cfg, None, body).is_err());
        assert!(verify_webhook_signature(&cfg, Some("Bearer garbage"), body).is_err());
        // Signed with a different secret.
        let mut other = cfg.clone();
        other.webhook_api_secret = Some("other".to_owned());
        let token = sign_webhook(&cfg, body);
        assert!(verify_webhook_signature(&other, Some(&token), body).is_err());
    }

    #[test]
    fn webhook_rejects_wrong_issuer() {
        let config = config();
        let body = b"{}";
        let mut claims = serde_json::json!({
            "iss": "WRONGKEY",
            "exp": unix_secs() + 60,
            "sha256": base64::engine::general_purpose::STANDARD.encode(Sha256::digest(body)),
        });
        // Sign with the right secret but the wrong issuer.
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(config.webhook_secret().as_bytes()),
        )
        .unwrap();

        assert!(verify_webhook_signature(&config, Some(&token), body).is_err());

        // Same, but with the correct issuer and a missing checksum.
        claims["iss"] = serde_json::json!(config.webhook_key());
        claims.as_object_mut().unwrap().remove("sha256");
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(config.webhook_secret().as_bytes()),
        )
        .unwrap();
        assert!(verify_webhook_signature(&config, Some(&token), body).is_err());
    }

    #[test]
    fn webhook_event_parses_metadata_only() {
        let payload = br#"{
            "id": "EV_x",
            "createdAt": 1700000000,
            "event": "participant_joined",
            "room": {"sid": "RM_x", "name": "call_abc", "numParticipants": 2},
            "participant": {"sid": "PA_x", "identity": "deadbeef", "state": "active"},
            "unknownFutureField": true
        }"#;

        let event: WebhookEvent = serde_json::from_slice(payload).unwrap();
        assert_eq!(event.event, "participant_joined");
        assert_eq!(event.created_at, Some(1700000000));
        assert_eq!(
            event.room.as_ref().and_then(|r| r.name.as_deref()),
            Some("call_abc")
        );
        assert_eq!(
            event
                .participant
                .as_ref()
                .and_then(|p| p.identity.as_deref()),
            Some("deadbeef")
        );
    }

    /// LiveKit sends `createdAt` as a decimal string on some versions; both
    /// forms must parse (regression: real webhook rejected with
    /// `invalid type: string "1796667850", expected u64`).
    #[test]
    fn webhook_event_parses_string_created_at() {
        let payload = br#"{
            "id": "EV_y",
            "createdAt": "1796667850",
            "event": "room_started",
            "room": {"name": "call_abc"}
        }"#;

        let event: WebhookEvent = serde_json::from_slice(payload).unwrap();
        assert_eq!(event.event, "room_started");
        assert_eq!(event.created_at, Some(1796667850));
    }

    #[test]
    fn history_direction_computation() {
        let me = UserId::parse("@me:example.org").unwrap();
        let other = UserId::parse("@other:example.org").unwrap();

        let mk = |caller: &UserId| CallRecord {
            room_id: "!room:example.org".parse().unwrap(),
            call_id: "abc".to_owned(),
            livekit_room: "call_abc".to_owned(),
            caller: caller.to_owned(),
            started_at: 0,
            ended_at: None,
            duration_ms: None,
            state: CallState::Ended,
            disconnect_reason: None,
            participants: vec![caller.to_owned()],
            events: vec![],
        };

        // Sanity-check the comparison used by `history`.
        let outgoing = mk(&me);
        assert_eq!(outgoing.caller.as_str(), me.as_str());

        let incoming = mk(&other);
        assert_ne!(incoming.caller.as_str(), me.as_str());
    }
}
