use ruma::OwnedUserId;
use serde::{Deserialize, Serialize};

use crate::Result;

/// A single sticker inside a pack.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sticker {
    /// Unique within its pack.
    pub id: String,
    /// mxc URI pointing at the uploaded image (local media only).
    pub mxc_url: String,
    pub name: String,
    #[serde(default)]
    pub keywords: Vec<String>,
    /// Milliseconds since the Unix epoch.
    pub created_at: u64,
    pub created_by: OwnedUserId,
}

/// A named collection of stickers owned by a single user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StickerPack {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Only the owner may add stickers to or delete this pack.
    pub owner: OwnedUserId,
    /// Milliseconds since the Unix epoch.
    pub created_at: u64,
    #[serde(default)]
    pub stickers: Vec<Sticker>,
}

/// Lightweight view of a pack for list responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackSummary {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub owner: OwnedUserId,
    pub created_at: u64,
    pub sticker_count: usize,
}

impl StickerPack {
    pub fn summary(&self) -> PackSummary {
        PackSummary {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            owner: self.owner.clone(),
            created_at: self.created_at,
            sticker_count: self.stickers.len(),
        }
    }
}

/// Storage contract for the sticker pack catalog.
pub trait Data: Send + Sync {
    /// Persist a new pack; errors if the id already exists.
    fn create_pack(&self, pack: &StickerPack) -> Result<()>;
    fn get_pack(&self, pack_id: &str) -> Result<Option<StickerPack>>;
    fn list_packs(&self) -> Result<Vec<StickerPack>>;
    /// Append a sticker to the pack; returns `false` if the pack does not exist.
    fn add_sticker(&self, pack_id: &str, sticker: Sticker) -> Result<bool>;
    /// Remove the pack; returns `false` if it does not exist.
    fn delete_pack(&self, pack_id: &str) -> Result<bool>;
}

pub fn pack_key(pack_id: &str) -> Vec<u8> {
    pack_id.as_bytes().to_vec()
}
