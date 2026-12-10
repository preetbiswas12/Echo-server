use crate::{
    Error, Result,
    database::KeyValueDatabase,
    service::stickers::{Data, Sticker, StickerPack, pack_key},
};

fn parse_pack(value: &[u8]) -> Result<StickerPack> {
    serde_json::from_slice(value).map_err(|_| Error::bad_database("Failed to parse sticker pack"))
}

fn serialize_pack(pack: &StickerPack) -> Result<Vec<u8>> {
    serde_json::to_vec(pack)
        .map_err(|_| Error::bad_database("Failed to serialize sticker pack"))
}

impl Data for KeyValueDatabase {
    fn create_pack(&self, pack: &StickerPack) -> Result<()> {
        let key = pack_key(&pack.id);
        if self.sticker_packs.get(&key)?.is_some() {
            return Err(Error::bad_database("Sticker pack already exists"));
        }
        let value = serialize_pack(pack)?;
        self.sticker_packs.insert(&key, &value)?;
        Ok(())
    }

    fn get_pack(&self, pack_id: &str) -> Result<Option<StickerPack>> {
        let key = pack_key(pack_id);
        match self.sticker_packs.get(&key)? {
            Some(value) => Ok(Some(parse_pack(&value)?)),
            None => Ok(None),
        }
    }

    fn list_packs(&self) -> Result<Vec<StickerPack>> {
        let mut packs = Vec::new();
        for (_, value) in self.sticker_packs.iter() {
            packs.push(parse_pack(&value)?);
        }
        Ok(packs)
    }

    fn add_sticker(&self, pack_id: &str, sticker: Sticker) -> Result<bool> {
        let key = pack_key(pack_id);
        let Some(value) = self.sticker_packs.get(&key)? else {
            return Ok(false);
        };
        let mut pack = parse_pack(&value)?;
        pack.stickers.push(sticker);
        let value = serialize_pack(&pack)?;
        self.sticker_packs.insert(&key, &value)?;
        Ok(true)
    }

    fn delete_pack(&self, pack_id: &str) -> Result<bool> {
        let key = pack_key(pack_id);
        if self.sticker_packs.get(&key)?.is_none() {
            return Ok(false);
        }
        self.sticker_packs.remove(&key)?;
        Ok(true)
    }
}
