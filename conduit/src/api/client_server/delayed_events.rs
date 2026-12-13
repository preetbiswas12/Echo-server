use ruma::{RoomId, UserId, api::error::ErrorKind};

use crate::{Error, Result, Ruma, services};

/// Response of the send endpoints: either the event was sent immediately
/// (`event_id`) or scheduled as a delayed event (`delay_id`, MSC4147).
pub mod delayed_send_response {
    use ruma::{
        OwnedEventId,
        api::{auth_scheme::AccessToken, metadata, request, response},
    };

    metadata! {
        method: PUT,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.delayed_send_response",
        }
    }

    #[request]
    pub struct Request {}

    #[response]
    pub struct Response {
        #[serde(skip_serializing_if = "Option::is_none")]
        pub event_id: Option<OwnedEventId>,

        #[serde(skip_serializing_if = "Option::is_none")]
        pub delay_id: Option<String>,
    }

    impl Response {
        pub fn new_event_id(event_id: OwnedEventId) -> Self {
            Self {
                event_id: Some(event_id),
                delay_id: None,
            }
        }

        pub fn new_delay_id(delay_id: String) -> Self {
            Self {
                event_id: None,
                delay_id: Some(delay_id),
            }
        }
    }
}

pub mod update_delayed_event {
    use ruma::{
        OwnedRoomId,
        api::{auth_scheme::AccessToken, metadata, request, response},
    };

    metadata! {
        method: POST,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.delayed_events/rooms/{room_id}/delayed_events/{delay_id}",
            1.0 => "/_matrix/client/r0/rooms/{room_id}/delayed_events/{delay_id}",
            1.1 => "/_matrix/client/v3/rooms/{room_id}/delayed_events/{delay_id}",
        }
    }

    #[request]
    pub struct Request {
        #[ruma_api(path)]
        pub room_id: OwnedRoomId,

        #[ruma_api(path)]
        pub delay_id: String,

        #[ruma_api(body)]
        pub action: String,
    }

    #[response]
    pub struct Response {}
}

pub mod update_delayed_event_msc4140 {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    metadata! {
        method: POST,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.matrix.msc4140/delayed_events/{delay_id}",
        }
    }

    #[request]
    pub struct Request {
        #[ruma_api(path)]
        pub delay_id: String,

        #[ruma_api(body)]
        pub action: String,
    }

    #[response]
    pub struct Response {}
}

/// Extracts the `delay` query parameter (milliseconds) from a raw query string.
pub(crate) fn parse_delay_ms(query: Option<&str>) -> Option<u64> {
    query?.split('&').find_map(|pair| {
        pair.strip_prefix("delay=")?
            .parse::<u64>()
            .ok()
            .filter(|delay| *delay > 0)
    })
}

async fn apply_action(
    delay_id: &str,
    room_id: Option<&RoomId>,
    sender: &UserId,
    action: &str,
) -> Result<()> {
    let delayed_events = &services().delayed_events;
    match action {
        "cancel" => delayed_events.cancel(delay_id, sender, room_id),
        "restart" => delayed_events.restart(delay_id, sender, room_id),
        "send" => {
            let pending = delayed_events.take_for_send(delay_id, sender, room_id)?;
            delayed_events.fire_pending(pending).await
        }
        _ => Err(Error::BadRequest(ErrorKind::InvalidParam, "Invalid action")),
    }
}

pub async fn update_delayed_event_route(
    body: Ruma<update_delayed_event::Request>,
) -> Result<update_delayed_event::Response> {
    apply_action(
        &body.delay_id,
        Some(&body.room_id),
        &body.sender.user_id,
        &body.action,
    )
    .await?;
    Ok(update_delayed_event::Response {})
}

pub async fn update_delayed_event_msc4140_route(
    body: Ruma<update_delayed_event_msc4140::Request>,
) -> Result<update_delayed_event_msc4140::Response> {
    apply_action(&body.delay_id, None, &body.sender.user_id, &body.action).await?;
    Ok(update_delayed_event_msc4140::Response {})
}
