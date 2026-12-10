//! Server-side sticker pack catalog.
//!
//! Packs store metadata only: images live in the normal media repository as
//! mxc URIs (`POST /_matrix/media/v3/upload`), and sending a sticker to a
//! room is a standard `m.sticker` event — no server changes needed for that.
//! Anyone registered may create packs; only the pack owner may add stickers
//! to or delete a pack.

mod data;

pub use data::{Data, PackSummary, Sticker, StickerPack, pack_key};

use ruma::{OwnedMxcUri, UserId, api::error::ErrorKind};

use crate::{Error, Result, services, utils};

/// Length of generated pack ids.
const PACK_ID_LENGTH: usize = 16;
/// Length of generated sticker ids.
const STICKER_ID_LENGTH: usize = 16;

const MAX_NAME_LENGTH: usize = 100;
const MAX_DESCRIPTION_LENGTH: usize = 500;
const MAX_KEYWORDS: usize = 20;
const MAX_KEYWORD_LENGTH: usize = 50;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Catalog operations over the sticker pack KV store.
pub struct Service {
    pub db: &'static dyn Data,
}

impl Service {
    /// Create a new, empty pack owned by `owner`.
    pub fn create_pack(
        &self,
        owner: &UserId,
        name: &str,
        description: Option<&str>,
    ) -> Result<StickerPack> {
        let name = validate_name(name)?;
        let description = description
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(validate_description)
            .transpose()?;

        let pack = StickerPack {
            id: utils::random_string(PACK_ID_LENGTH),
            name,
            description,
            owner: owner.to_owned(),
            created_at: now_ms(),
            stickers: Vec::new(),
        };
        self.db.create_pack(&pack)?;
        Ok(pack)
    }

    /// All packs, newest first.
    pub fn list_packs(&self) -> Result<Vec<PackSummary>> {
        let mut packs: Vec<PackSummary> =
            self.db.list_packs()?.iter().map(StickerPack::summary).collect();
        packs.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        Ok(packs)
    }

    /// Fetch one pack including its stickers.
    pub fn get_pack(&self, pack_id: &str) -> Result<StickerPack> {
        self.db
            .get_pack(pack_id)?
            .ok_or_else(|| Error::BadRequest(ErrorKind::NotFound, "Sticker pack not found"))
    }

    /// Add a sticker to a pack. Only the pack owner may do this.
    pub fn add_sticker(
        &self,
        user_id: &UserId,
        pack_id: &str,
        mxc_url: &str,
        name: &str,
        keywords: &[String],
    ) -> Result<Sticker> {
        let pack = self.get_pack(pack_id)?;
        if pack.owner.as_str() != user_id.as_str() {
            return Err(Error::BadRequest(
                ErrorKind::Forbidden,
                "Only the pack owner can add stickers",
            ));
        }

        let sticker = Sticker {
            id: utils::random_string(STICKER_ID_LENGTH),
            mxc_url: validate_image(mxc_url)?,
            name: normalize_sticker_name(name)?,
            keywords: normalize_keywords(keywords)?,
            created_at: now_ms(),
            created_by: user_id.to_owned(),
        };

        if !self.db.add_sticker(pack_id, sticker.clone())? {
            return Err(Error::BadRequest(
                ErrorKind::NotFound,
                "Sticker pack not found",
            ));
        }
        Ok(sticker)
    }

    /// Delete a pack. Only the pack owner may do this.
    pub fn delete_pack(&self, user_id: &UserId, pack_id: &str) -> Result<()> {
        let pack = self.get_pack(pack_id)?;
        if pack.owner.as_str() != user_id.as_str() {
            return Err(Error::BadRequest(
                ErrorKind::Forbidden,
                "Only the pack owner can delete this pack",
            ));
        }
        self.db.delete_pack(pack_id)?;
        Ok(())
    }
}

fn validate_name(name: &str) -> Result<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > MAX_NAME_LENGTH {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Pack name must be between 1 and 100 characters",
        ));
    }
    Ok(name.to_owned())
}

fn validate_description(description: &str) -> Result<String> {
    let description = description.trim();
    if description.chars().count() > MAX_DESCRIPTION_LENGTH {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Pack description must be at most 500 characters",
        ));
    }
    Ok(description.to_owned())
}

fn normalize_sticker_name(name: &str) -> Result<String> {
    let name = name.trim();
    if name.is_empty() {
        return Ok("Sticker".to_owned());
    }
    if name.chars().count() > MAX_NAME_LENGTH {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Sticker name must be at most 100 characters",
        ));
    }
    Ok(name.to_owned())
}

fn normalize_keywords(keywords: &[String]) -> Result<Vec<String>> {
    if keywords.len() > MAX_KEYWORDS {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "A sticker can have at most 20 keywords",
        ));
    }
    let mut normalized = Vec::new();
    for keyword in keywords {
        let keyword = keyword.trim();
        if keyword.is_empty() {
            continue;
        }
        if keyword.chars().count() > MAX_KEYWORD_LENGTH {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "Keywords must be at most 50 characters",
            ));
        }
        if !normalized.iter().any(|k: &String| k == keyword) {
            normalized.push(keyword.to_owned());
        }
    }
    Ok(normalized)
}

/// Validate that the mxc URI points at existing, unblocked image media on
/// this server, returning the normalized URI string.
fn validate_image(mxc_url: &str) -> Result<String> {
    let mxc = <OwnedMxcUri>::from(mxc_url);
    let (server_name, media_id) = mxc
        .parts()
        .map_err(|_| Error::BadRequest(ErrorKind::InvalidParam, "Invalid mxc URI"))?;

    if server_name != services().globals.server_name() {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Sticker images must be uploaded to this server",
        ));
    }

    let query = services().media.query(server_name, media_id)?;
    if query.is_blocked {
        return Err(Error::BadRequest(
            ErrorKind::Forbidden,
            "Sticker media is blocked",
        ));
    }
    let Some(file) = query.source_file else {
        return Err(Error::BadRequest(
            ErrorKind::NotFound,
            "Sticker media not found; upload it first",
        ));
    };
    if !file
        .content_type
        .as_deref()
        .is_some_and(|ct| ct.starts_with("image/"))
    {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Sticker media must be an image",
        ));
    }
    Ok(mxc.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_summary_counts_stickers() {
        let pack = StickerPack {
            id: "p1".to_owned(),
            name: "Cats".to_owned(),
            description: None,
            owner: "@a:example.com".try_into().unwrap(),
            created_at: 1,
            stickers: vec![
                Sticker {
                    id: "s1".to_owned(),
                    mxc_url: "mxc://example.com/one".to_owned(),
                    name: "One".to_owned(),
                    keywords: vec![],
                    created_at: 1,
                    created_by: "@a:example.com".try_into().unwrap(),
                },
                Sticker {
                    id: "s2".to_owned(),
                    mxc_url: "mxc://example.com/two".to_owned(),
                    name: "Two".to_owned(),
                    keywords: vec!["cat".to_owned()],
                    created_at: 2,
                    created_by: "@a:example.com".try_into().unwrap(),
                },
            ],
        };
        let summary = pack.summary();
        assert_eq!(summary.sticker_count, 2);
        assert_eq!(summary.id, "p1");
        assert_eq!(summary.name, "Cats");
        assert_eq!(summary.description, None);
    }

    #[test]
    fn pack_serde_roundtrip() {
        let pack = StickerPack {
            id: "pack123".to_owned(),
            name: "Dogs".to_owned(),
            description: Some("Good dogs".to_owned()),
            owner: "@a:example.com".try_into().unwrap(),
            created_at: 1700000000000,
            stickers: Vec::new(),
        };
        let bytes = serde_json::to_vec(&pack).unwrap();
        let parsed: StickerPack = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed, pack);

        // Missing optional fields deserialize fine (forward compatibility).
        let minimal = br#"{"id":"x","name":"y","owner":"@a:example.com","created_at":1}"#;
        let parsed: StickerPack = serde_json::from_slice(minimal).unwrap();
        assert!(parsed.description.is_none());
        assert!(parsed.stickers.is_empty());
    }

    #[test]
    fn pack_name_validation() {
        assert_eq!(validate_name("  Cats  ").unwrap(), "Cats");
        assert_eq!(validate_name(&"a".repeat(100)).unwrap().len(), 100);
        assert!(validate_name("").is_err());
        assert!(validate_name("   ").is_err());
        assert!(validate_name(&"a".repeat(101)).is_err());
    }

    #[test]
    fn description_validation() {
        assert_eq!(validate_description(" hi ").unwrap(), "hi");
        assert!(validate_description(&"d".repeat(501)).is_err());
        assert_eq!(validate_description(&"d".repeat(500)).unwrap().len(), 500);
    }

    #[test]
    fn sticker_name_defaults_when_empty() {
        assert_eq!(normalize_sticker_name("  ").unwrap(), "Sticker");
        assert_eq!(normalize_sticker_name(" Party cat ").unwrap(), "Party cat");
        assert!(normalize_sticker_name(&"a".repeat(101)).is_err());
    }

    #[test]
    fn keyword_normalization() {
        let input = vec![
            " cat ".to_owned(),
            "".to_owned(),
            "   ".to_owned(),
            "cat".to_owned(),
            "hat".to_owned(),
        ];
        assert_eq!(normalize_keywords(&input).unwrap(), vec!["cat", "hat"]);
        assert!(normalize_keywords(&[]).unwrap().is_empty());
    }

    #[test]
    fn keyword_limits() {
        let too_many: Vec<String> = (0..21).map(|i| format!("kw{i}")).collect();
        assert!(normalize_keywords(&too_many).is_err());

        let too_long = vec!["k".repeat(51)];
        assert!(normalize_keywords(&too_long).is_err());

        let ok = vec!["k".repeat(50)];
        assert_eq!(normalize_keywords(&ok).unwrap().len(), 1);
    }

    #[test]
    fn validate_image_rejects_invalid_mxc() {
        // Fails at parts() before touching services(), so safe in unit tests.
        assert!(validate_image("not-an-mxc").is_err());
        assert!(validate_image("").is_err());
        assert!(validate_image("mxc://").is_err());
    }
}
