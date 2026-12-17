//! LiveKit Cloud endpoints: access token minting, call history queries,
//! and the signed webhook receiver.
//!
//! Media is relayed by LiveKit Cloud with client-side E2EE; these endpoints
//! only exchange call metadata and encrypted history.

use crate::{Error, Result, Ruma, services};
use ruma::api::error::ErrorKind;

pub mod token {
    use ruma::{
        OwnedRoomId,
        api::{auth_scheme::AccessToken, metadata, request, response},
    };

    metadata! {
        method: POST,
        rate_limited: true,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.livekit/token",
        }
    }

    /// Request a LiveKit Cloud access token to join a 1:1 call.
    #[request]
    pub struct Request {
        /// The Matrix room the call takes place in.
        pub room_id: OwnedRoomId,
        /// The `call_id` from `m.call.*` signaling. Both participants must
        /// pass the same value. Falls back to the room id when omitted
        /// (one concurrent call per room).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub call_id: Option<String>,
        /// The Matrix membership id of the calling participant, when the
        /// client knows it. When present the homeserver mints the same
        /// identity Element Call derives from the membership (the backend
        /// identity its member view models match LiveKit participants
        /// against), so media can be matched instead of failing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub member_id: Option<String>,
    }

    /// The LiveKit join details.
    #[response]
    pub struct Response {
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
}

pub mod call_history {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    use crate::service::calls::HistoryEntry;

    metadata! {
        method: GET,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.livekit/call_history",
        }
    }

    /// Query decrypted call history for the authenticated user.
    #[request]
    #[derive(Default)]
    pub struct Request {
        /// Maximum number of entries to return (default 50, max 200).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ruma_api(query)]
        pub limit: Option<u64>,
    }

    #[response]
    pub struct Response {
        /// Call history, newest first.
        pub calls: Vec<HistoryEntry>,
    }
}

/// # `POST /_matrix/client/unstable/org.echoserver.livekit/token`
///
/// Mints a LiveKit Cloud access token for the authenticated user to join a
/// 1:1 call. Requires membership in the room.
#[conduit_macros::rate_limiting(ClientRestriction::Join)]
pub async fn livekit_token_route(
    body: Ruma<token::Request>,
) -> Result<token::Response> {
    let user_id = &body.sender.user_id;
    let room_id = &body.room_id;

    if !services().rooms.state_cache.is_joined(user_id, room_id)? {
        return Err(Error::BadRequest(
            ErrorKind::Forbidden,
            "You are not joined to this room",
        ));
    }

    let join = services()
        .calls
        .mint_token(user_id, room_id, body.call_id.as_deref(), body.member_id.as_deref())?;

    Ok(token::Response {
        access_token: join.access_token,
        url: join.url,
        room: join.room,
        identity: join.identity,
        expires_at: join.expires_at,
    })
}

pub mod delegate_delayed_leave {
    use ruma::{
        OwnedRoomId,
        api::{auth_scheme::AccessToken, metadata, request, response},
    };

    metadata! {
        method: POST,
        rate_limited: true,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/io.element.msc4195/rtc/livekit/delegate_delayed_leave",
        }
    }

    /// Delegate management of the caller's delayed `m.rtc.member` leave
    /// event to the homeserver (MSC4195).
    #[request]
    pub struct Request {
        /// LiveKit websocket URL of the SFU the caller joined.
        pub url: String,
        /// The Matrix room the call takes place in.
        pub room_id: OwnedRoomId,
        /// The LiveKit slot (connection) id.
        pub slot_id: String,
        /// The LiveKit participant identity (opaque to the server).
        pub member_id: String,
        /// The `delay_id` of the caller's delayed leave event.
        pub delay_id: String,
    }

    #[response]
    pub struct Response {}
}

/// # `POST /_matrix/client/unstable/io.element.msc4195/rtc/livekit/delegate_delayed_leave`
///
/// Takes over restart/firing of the authenticated user's delayed leave
/// event for an SFU connection (MSC4195): the server restarts the timer
/// while LiveKit reports the participant connected and sends the leave
/// event as soon as they disconnect (or the call room closes). Requires
/// the delayed event to already be scheduled by the caller in the room.
#[conduit_macros::rate_limiting(ClientRestriction::SendEvent)]
pub async fn delegate_delayed_leave_route(
    body: Ruma<delegate_delayed_leave::Request>,
) -> Result<delegate_delayed_leave::Response> {
    services().calls.delegate_delayed_leave(
        &body.sender.user_id,
        &body.room_id,
        &body.url,
        &body.slot_id,
        &body.member_id,
        &body.delay_id,
    )?;

    Ok(delegate_delayed_leave::Response {})
}

/// # `GET /_matrix/client/unstable/org.echoserver.livekit/call_history`
///
/// Returns the authenticated user's call history (decrypted server-side),
/// newest first, with direction computed against the caller.
pub async fn call_history_route(
    body: Ruma<call_history::Request>,
) -> Result<call_history::Response> {
    let limit = body.limit.unwrap_or(50).clamp(1, 200) as usize;
    let calls = services().calls.history(&body.sender.user_id, limit)?;

    Ok(call_history::Response { calls })
}

/// # `POST /_matrix/client/unstable/org.echoserver.livekit/webhook`
///
/// Receives signed LiveKit Cloud webhooks. No Matrix authentication: the
/// request is authenticated by verifying the `Authorization` JWT against the
/// webhook secret and the `sha256` claim against the raw body. Only extracted
/// call metadata is stored, never the raw payload.
#[cfg(feature = "conduit_bin")]
use axum::http::{HeaderMap, StatusCode};

#[cfg(feature = "conduit_bin")]
pub async fn livekit_webhook_route(headers: HeaderMap, body: axum::body::Bytes) -> (StatusCode, &'static str) {
    use axum::http::header;

    let Some(config) = services().globals.config.livekit.as_ref() else {
        return (StatusCode::NOT_FOUND, "LiveKit not configured");
    };

    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());

    if let Err(error) =
        crate::service::calls::verify_webhook_signature(config, authorization, &body)
    {
        tracing::warn!("Rejected LiveKit webhook: {error}");
        return (StatusCode::UNAUTHORIZED, "Invalid signature");
    }

    let event: crate::service::calls::WebhookEvent = match serde_json::from_slice(&body) {
        Ok(event) => event,
        Err(error) => {
            tracing::warn!("Failed to parse LiveKit webhook payload: {error}");
            return (StatusCode::BAD_REQUEST, "Invalid webhook payload");
        }
    };

    match services().calls.process_webhook(&event) {
        Ok(()) => (StatusCode::OK, "OK"),
        Err(error) => {
            tracing::error!("Failed to process LiveKit webhook: {error}");
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal error")
        }
    }
}
