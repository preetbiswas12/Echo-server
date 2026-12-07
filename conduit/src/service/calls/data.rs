use ruma::{OwnedRoomId, OwnedUserId, RoomId, UserId};
use serde::{Deserialize, Serialize};

use crate::Result;

/// Routing info for a live call, stored in plaintext so webhooks can find it
/// by LiveKit room name.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallRouting {
    /// The Matrix room the call belongs to.
    pub room_id: OwnedRoomId,
    /// The identifier the LiveKit room name was derived from (the Matrix
    /// call id, or the room id when none was supplied).
    pub call_id: String,
    /// The user who first requested a token for this call (direction
    /// reference for history entries).
    pub caller: OwnedUserId,
    /// The other participant, once they have requested a token.
    #[serde(default)]
    pub peer: Option<OwnedUserId>,
    /// When the call routing was created (ms since epoch).
    pub created_at: u64,
    /// When LiveKit reported the room started (ms since epoch), once known.
    #[serde(default)]
    pub started_at: Option<u64>,
}

/// A single lifecycle event appended to an encrypted call record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallEvent {
    /// LiveKit webhook event name (e.g. `participant_joined`).
    pub event: String,
    /// When the event occurred (ms since epoch).
    pub at: u64,
    /// Opaque LiveKit participant identity, if the event was participant-scoped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<String>,
    /// Disconnect/abort reason, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Call state stored in history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallState {
    Active,
    Ended,
}

/// One call as seen by one participant; the encrypted payload of a
/// `call_history` entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallRecord {
    /// The Matrix room the call belongs to.
    pub room_id: OwnedRoomId,
    /// Original Matrix call id (or the room id when none was supplied).
    pub call_id: String,
    /// Opaque LiveKit room name this record is stored under.
    pub livekit_room: String,
    /// The user who initiated the call; used to compute direction on read.
    pub caller: OwnedUserId,
    /// When the call started (ms since epoch).
    pub started_at: u64,
    /// When the call ended, if it has.
    #[serde(default)]
    pub ended_at: Option<u64>,
    /// Duration in milliseconds, once ended.
    #[serde(default)]
    pub duration_ms: Option<u64>,
    pub state: CallState,
    /// Why the call ended, if known (e.g. `connection_aborted`).
    #[serde(default)]
    pub disconnect_reason: Option<String>,
    /// Participants known at the time this record was last written.
    pub participants: Vec<OwnedUserId>,
    /// Lifecycle events, in arrival order.
    pub events: Vec<CallEvent>,
}

/// A decrypted history entry returned to clients.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub room_id: OwnedRoomId,
    pub call_id: String,
    pub livekit_room: String,
    /// `outgoing` when the requesting user is the caller, else `incoming`.
    pub direction: String,
    pub started_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    pub state: CallState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disconnect_reason: Option<String>,
    pub participants: Vec<OwnedUserId>,
    pub events: Vec<CallEvent>,
}

/// Data trait for the calls service: KV access plus encryption, implemented
/// by the database backend.
pub trait Data: Send + Sync {
    /// Looks up routing for an opaque LiveKit room name.
    fn get_call_routing(&self, livekit_room: &str) -> Result<Option<CallRouting>>;

    /// Creates routing for a new call. Fails if the room already has routing.
    fn create_call_routing(&self, livekit_room: &str, routing: &CallRouting) -> Result<()>;

    /// Records the callee (the second token requester) on an existing call.
    fn set_call_peer(&self, livekit_room: &str, peer: &UserId) -> Result<()>;

    /// Records when LiveKit reported the room started.
    fn set_call_started(&self, livekit_room: &str, started_at: u64) -> Result<()>;

    /// Ensures an active encrypted history row exists for `user_id` in this
    /// call; creates it (including `record.events`) if missing.
    fn ensure_history_row(
        &self,
        user_id: &UserId,
        livekit_room: &str,
        record: &CallRecord,
    ) -> Result<()>;

    /// Appends an event to an existing history row for `user_id`, refreshing
    /// the participant list. Skipped if an identical event is already
    /// recorded (webhook delivery is at-least-once). No-op if the row does
    /// not exist.
    fn append_history_event(
        &self,
        user_id: &UserId,
        livekit_room: &str,
        event: CallEvent,
        participants: Vec<OwnedUserId>,
    ) -> Result<()>;

    /// Marks the active history rows of the given users for this call as
    /// ended, filling in duration.
    fn finish_history_rows(
        &self,
        livekit_room: &str,
        users: &[OwnedUserId],
        ended_at: u64,
    ) -> Result<()>;

    /// Returns the newest `limit` decrypted history entries for a user.
    fn get_call_history(&self, user_id: &UserId, limit: usize) -> Result<Vec<CallRecord>>;
}

/// Helper shared by implementations: the plaintext key for a history row.
pub fn history_key(user_id: &UserId, started_at: u64, livekit_room: &str) -> Vec<u8> {
    let mut key = user_id.as_bytes().to_vec();
    key.push(0xff);
    // Negated timestamp so a plain forward scan returns newest first.
    key.extend_from_slice(&(!started_at).to_be_bytes());
    key.push(0xff);
    key.extend_from_slice(livekit_room.as_bytes());
    key
}

/// Helper shared by implementations: the scan prefix for a user's history.
pub fn history_prefix(user_id: &UserId) -> Vec<u8> {
    let mut prefix = user_id.as_bytes().to_vec();
    prefix.push(0xff);
    prefix
}

/// Helper shared by implementations: extract the livekit_room suffix from a
/// history key (returns None if the key is malformed).
pub fn livekit_room_from_history_key(key: &[u8]) -> Option<String> {
    // user_id || 0xff || !started_at (8 bytes) || 0xff || livekit_room
    let after_user = key.iter().position(|&b| b == 0xff)?;
    let rest = &key[after_user + 1..];
    if rest.len() < 8 + 1 {
        return None;
    }
    let after_ts = 8;
    if rest[after_ts] != 0xff {
        return None;
    }
    String::from_utf8(rest[after_ts + 1..].to_vec()).ok()
}

/// Helper shared by implementations: key for a routing entry.
pub fn routing_key(livekit_room: &str) -> Vec<u8> {
    livekit_room.as_bytes().to_vec()
}

/// Convenience for callers that only have an optional room id handy.
pub fn call_identifier(call_id: Option<&str>, room_id: &RoomId) -> String {
    call_id
        .filter(|id| !id.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| room_id.to_string())
}
