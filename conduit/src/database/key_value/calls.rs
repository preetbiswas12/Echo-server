use ruma::{OwnedUserId, UserId};

use crate::{
    Error, Result, database::KeyValueDatabase,
    service::calls::{
        CallEvent, CallRecord, CallRouting, CallState, Data, decode_master_key, decrypt_record,
        encrypt_record, history_key, history_prefix, livekit_room_from_history_key, routing_key,
    },
    services,
};

/// Looks up the storage key of a user's history row for a given call, by
/// scanning the user's rows for the livekit_room suffix.
fn find_history_key(
    db: &KeyValueDatabase,
    user_id: &UserId,
    livekit_room: &str,
) -> Result<Option<Vec<u8>>> {
    let prefix = history_prefix(user_id);

    for (key, _) in db.call_history.scan_prefix(prefix) {
        if livekit_room_from_history_key(&key).as_deref() == Some(livekit_room) {
            return Ok(Some(key));
        }
    }

    Ok(None)
}

/// The encryption master key from the LiveKit config.
fn master_key() -> Result<[u8; 32]> {
    let config = services()
        .globals
        .config
        .livekit
        .as_ref()
        .ok_or_else(|| Error::BadRequest(ruma::api::error::ErrorKind::NotFound, "LiveKit is not configured"))?;

    decode_master_key(&config.master_key)
}

fn parse_routing(value: &[u8]) -> Result<CallRouting> {
    serde_json::from_slice(value)
        .map_err(|_| Error::bad_database("Failed to parse call routing"))
}

fn serialize_routing(routing: &CallRouting) -> Result<Vec<u8>> {
    serde_json::to_vec(routing)
        .map_err(|_| Error::bad_database("Failed to serialize call routing"))
}

impl Data for KeyValueDatabase {
    fn get_call_routing(&self, livekit_room: &str) -> Result<Option<CallRouting>> {
        let key = routing_key(livekit_room);

        match self.call_rooms.get(&key)? {
            Some(value) => Ok(Some(parse_routing(&value)?)),
            None => Ok(None),
        }
    }

    fn create_call_routing(&self, livekit_room: &str, routing: &CallRouting) -> Result<()> {
        let key = routing_key(livekit_room);
        let value = serialize_routing(routing)?;

        self.call_rooms.insert(&key, &value)
    }

    fn set_call_peer(&self, livekit_room: &str, peer: &UserId) -> Result<()> {
        let key = routing_key(livekit_room);
        let Some(value) = self.call_rooms.get(&key)? else {
            return Ok(());
        };

        let mut routing = parse_routing(&value)?;
        if routing.caller.as_str() != peer.as_str() && routing.peer.is_none() {
            routing.peer = Some(peer.to_owned());
            self.call_rooms.insert(&key, &serialize_routing(&routing)?)?;
        }

        Ok(())
    }

    fn set_call_started(&self, livekit_room: &str, started_at: u64) -> Result<()> {
        let key = routing_key(livekit_room);
        let Some(value) = self.call_rooms.get(&key)? else {
            return Ok(());
        };

        let mut routing = parse_routing(&value)?;
        if routing.started_at.is_none() {
            routing.started_at = Some(started_at);
            self.call_rooms.insert(&key, &serialize_routing(&routing)?)?;
        }

        Ok(())
    }

    fn ensure_history_row(
        &self,
        user_id: &UserId,
        livekit_room: &str,
        record: &CallRecord,
    ) -> Result<()> {
        if find_history_key(self, user_id, livekit_room)?.is_some() {
            return Ok(());
        }

        let master = master_key()?;
        let value = encrypt_record(&master, record)?;
        let key = history_key(user_id, record.started_at, livekit_room);

        self.call_history.insert(&key, &value)
    }

    fn append_history_event(
        &self,
        user_id: &UserId,
        livekit_room: &str,
        event: CallEvent,
        participants: Vec<OwnedUserId>,
    ) -> Result<()> {
        let Some(key) = find_history_key(self, user_id, livekit_room)? else {
            return Ok(());
        };
        let Some(value) = self.call_history.get(&key)? else {
            return Ok(());
        };

        let master = master_key()?;
        let mut record: CallRecord = decrypt_record(&master, &value)?;

        // Webhook delivery is at-least-once: skip events already recorded.
        let duplicate = record.events.iter().any(|existing| {
            existing.event == event.event
                && existing.at == event.at
                && existing.identity == event.identity
        });
        if duplicate {
            return Ok(());
        }

        record.events.push(event);
        record.participants = participants;

        let value = encrypt_record(&master, &record)?;
        self.call_history.insert(&key, &value)
    }

    fn finish_history_rows(
        &self,
        livekit_room: &str,
        users: &[OwnedUserId],
        ended_at: u64,
    ) -> Result<()> {
        let master = master_key()?;

        for user in users {
            let Some(key) = find_history_key(self, user, livekit_room)? else {
                continue;
            };
            let Some(value) = self.call_history.get(&key)? else {
                continue;
            };

            let mut record: CallRecord = decrypt_record(&master, &value)?;
            if record.state == CallState::Ended {
                continue;
            }

            record.state = CallState::Ended;
            record.ended_at = Some(ended_at);
            record.duration_ms = Some(ended_at.saturating_sub(record.started_at));

            let value = encrypt_record(&master, &record)?;
            self.call_history.insert(&key, &value)?;
        }

        Ok(())
    }

    fn get_call_history(&self, user_id: &UserId, limit: usize) -> Result<Vec<CallRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let master = master_key()?;
        let prefix = history_prefix(user_id);
        let mut records = Vec::new();

        // Keys embed a negated timestamp, so a forward scan is newest first.
        for (_, value) in self.call_history.scan_prefix(prefix) {
            if records.len() >= limit {
                break;
            }

            let record: CallRecord = decrypt_record(&master, &value)?;
            records.push(record);
        }

        Ok(records)
    }
}
