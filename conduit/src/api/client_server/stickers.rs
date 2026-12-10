//! Sticker pack endpoints (`org.echoserver.stickers`).
//!
//! The catalog stores pack metadata only; sticker images are normal local
//! media uploads (mxc URIs), and sending a sticker into a room uses the
//! standard `m.sticker` event.

use crate::{Result, Ruma, services};

/// # Create a sticker pack
pub mod create_pack {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    metadata! {
        method: POST,
        rate_limited: true,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.stickers/packs",
        }
    }

    #[request]
    pub struct Request {
        /// Display name for the pack (1–100 characters).
        pub name: String,
        /// Optional description (at most 500 characters).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub description: Option<String>,
    }

    #[response]
    pub struct Response {
        /// The generated pack id.
        pub pack_id: String,
    }
}

/// # List all sticker packs
pub mod list_packs {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    use crate::service::stickers::PackSummary;

    metadata! {
        method: GET,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.stickers/packs",
        }
    }

    #[request]
    #[derive(Default)]
    pub struct Request {}

    #[response]
    pub struct Response {
        /// All known packs, newest first.
        pub packs: Vec<PackSummary>,
    }
}

/// # Get a sticker pack
pub mod get_pack {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    use crate::service::stickers::StickerPack;

    metadata! {
        method: GET,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}",
        }
    }

    #[request]
    #[derive(Default)]
    pub struct Request {
        #[ruma_api(path)]
        pub pack_id: String,
    }

    #[response]
    pub struct Response {
        /// The pack including all of its stickers.
        pub pack: StickerPack,
    }
}

/// # Add a sticker to a pack
pub mod add_sticker {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    metadata! {
        method: POST,
        rate_limited: true,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}/stickers",
        }
    }

    #[request]
    pub struct Request {
        #[ruma_api(path)]
        pub pack_id: String,
        /// mxc URI of an image already uploaded to this server.
        pub mxc_url: String,
        /// Sticker display name (defaults to "Sticker" when omitted).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub name: Option<String>,
        /// Search keywords (at most 20, each at most 50 characters).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pub keywords: Vec<String>,
    }

    #[response]
    pub struct Response {
        /// The generated sticker id (unique within the pack).
        pub sticker_id: String,
    }
}

/// # Delete a sticker pack
pub mod delete_pack {
    use ruma::api::{auth_scheme::AccessToken, metadata, request, response};

    metadata! {
        method: DELETE,
        rate_limited: false,
        authentication: AccessToken,
        history: {
            unstable => "/_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}",
        }
    }

    #[request]
    #[derive(Default)]
    pub struct Request {
        #[ruma_api(path)]
        pub pack_id: String,
    }

    #[response]
    pub struct Response {}
}

/// # METHOD POST /_matrix/client/unstable/org.echoserver.stickers/packs
#[conduit_macros::rate_limiting(ClientRestriction::MediaCreate)]
pub async fn create_sticker_pack_route(
    body: Ruma<create_pack::Request>,
) -> Result<create_pack::Response> {
    let pack = services().stickers.create_pack(
        &body.sender.user_id,
        &body.name,
        body.description.as_deref(),
    )?;
    Ok(create_pack::Response { pack_id: pack.id })
}

/// # METHOD GET /_matrix/client/unstable/org.echoserver.stickers/packs
pub async fn list_sticker_packs_route(
    _body: Ruma<list_packs::Request>,
) -> Result<list_packs::Response> {
    let packs = services().stickers.list_packs()?;
    Ok(list_packs::Response { packs })
}

/// # METHOD GET /_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}
pub async fn get_sticker_pack_route(body: Ruma<get_pack::Request>) -> Result<get_pack::Response> {
    let pack = services().stickers.get_pack(&body.pack_id)?;
    Ok(get_pack::Response { pack })
}

/// # METHOD POST /_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}/stickers
#[conduit_macros::rate_limiting(ClientRestriction::MediaCreate)]
pub async fn add_sticker_route(body: Ruma<add_sticker::Request>) -> Result<add_sticker::Response> {
    let sticker = services().stickers.add_sticker(
        &body.sender.user_id,
        &body.pack_id,
        &body.mxc_url,
        body.name.as_deref().unwrap_or(""),
        &body.keywords,
    )?;
    Ok(add_sticker::Response {
        sticker_id: sticker.id,
    })
}

/// # METHOD DELETE /_matrix/client/unstable/org.echoserver.stickers/packs/{pack_id}
pub async fn delete_sticker_pack_route(
    body: Ruma<delete_pack::Request>,
) -> Result<delete_pack::Response> {
    services().stickers.delete_pack(&body.sender.user_id, &body.pack_id)?;
    Ok(delete_pack::Response {})
}
