use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

static DELAY_ID_COUNTER: AtomicU64 = AtomicU64::new(0);

use ruma::{
    OwnedDeviceId, OwnedRoomId, OwnedTransactionId, OwnedUserId, RoomId, UserId,
    api::error::ErrorKind,
};
use serde_json::{Value, value::RawValue};

use crate::{Error, Result, service::pdu::PduBuilder};

/// A scheduled event waiting to be sent at `fire_at` (MSC4147).
pub struct Pending {
    fire_at: Instant,
    delay_ms: u64,
    room_id: OwnedRoomId,
    sender: OwnedUserId,
    device_id: Option<OwnedDeviceId>,
    txn_id: Option<OwnedTransactionId>,
    event_type: String,
    state_key: Option<String>,
    content: Box<RawValue>,
}

pub struct Service {
    pending: Mutex<HashMap<String, Pending>>,
}

impl Service {
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn schedule(
        &self,
        delay_ms: u64,
        room_id: OwnedRoomId,
        sender: OwnedUserId,
        device_id: Option<OwnedDeviceId>,
        txn_id: Option<OwnedTransactionId>,
        event_type: String,
        state_key: Option<String>,
        content: Box<RawValue>,
    ) -> String {
        let delay_id = format!(
            "{:x}{:x}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0),
            DELAY_ID_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        self.pending.lock().unwrap().insert(
            delay_id.clone(),
            Pending {
                fire_at: Instant::now() + Duration::from_millis(delay_ms),
                delay_ms,
                room_id,
                sender,
                device_id,
                txn_id,
                event_type,
                state_key,
                content,
            },
        );
        delay_id
    }

    fn check_owned(
        pending: &HashMap<String, Pending>,
        delay_id: &str,
        sender: &UserId,
        room_id: Option<&RoomId>,
    ) -> Result<()> {
        match pending.get(delay_id) {
            Some(p) if &*p.sender == sender && room_id.is_none_or(|room| &*p.room_id == room) => {
                Ok(())
            }
            _ => Err(Error::BadRequest(
                ErrorKind::NotFound,
                "Delayed event not found",
            )),
        }
    }

    /// Checks that `delay_id` exists and was scheduled by `sender` (and,
    /// when given, in `room_id`) without consuming or restarting it.
    pub fn ensure_owned(
        &self,
        delay_id: &str,
        sender: &UserId,
        room_id: Option<&RoomId>,
    ) -> Result<()> {
        let pending = self.pending.lock().unwrap();
        Self::check_owned(&pending, delay_id, sender, room_id)
    }

    pub fn cancel(&self, delay_id: &str, sender: &UserId, room_id: Option<&RoomId>) -> Result<()> {
        let mut pending = self.pending.lock().unwrap();
        Self::check_owned(&pending, delay_id, sender, room_id)?;
        pending.remove(delay_id);
        Ok(())
    }

    pub fn restart(&self, delay_id: &str, sender: &UserId, room_id: Option<&RoomId>) -> Result<()> {
        let mut pending = self.pending.lock().unwrap();
        Self::check_owned(&pending, delay_id, sender, room_id)?;
        let p = pending.get_mut(delay_id).expect("checked owned above");
        p.fire_at = Instant::now() + Duration::from_millis(p.delay_ms);
        Ok(())
    }

    pub fn take_for_send(
        &self,
        delay_id: &str,
        sender: &UserId,
        room_id: Option<&RoomId>,
    ) -> Result<Pending> {
        let mut pending = self.pending.lock().unwrap();
        Self::check_owned(&pending, delay_id, sender, room_id)?;
        Ok(pending.remove(delay_id).expect("checked owned above"))
    }

    pub async fn fire_due(&self) {
        let due: Vec<Pending> = {
            let now = Instant::now();
            let mut pending = self.pending.lock().unwrap();
            let delay_ids: Vec<String> = pending
                .iter()
                .filter(|(_, p)| p.fire_at <= now)
                .map(|(delay_id, _)| delay_id.clone())
                .collect();
            delay_ids
                .iter()
                .filter_map(|delay_id| pending.remove(delay_id))
                .collect()
        };
        for pending in due {
            if let Err(error) = self.fire_pending(pending).await {
                tracing::error!("Failed to send delayed event: {error}");
            }
        }
    }

    pub async fn fire_pending(&self, p: Pending) -> Result<()> {
        let services = crate::services();
        let mutex_state = Arc::clone(
            services
                .globals
                .roomid_mutex_state
                .write()
                .await
                .entry(p.room_id.clone())
                .or_default(),
        );
        let state_lock = mutex_state.lock().await;
        let unsigned = p.txn_id.as_ref().map(|txn_id| {
            BTreeMap::from([(
                "transaction_id".to_owned(),
                Value::String(txn_id.to_string()),
            )])
        });
        let event_id = services
            .rooms
            .timeline
            .build_and_append_pdu(
                PduBuilder {
                    event_type: p.event_type.clone().into(),
                    content: p.content.clone(),
                    unsigned,
                    state_key: p.state_key.clone(),
                    redacts: None,
                    timestamp: None,
                },
                &p.sender,
                &p.room_id,
                &state_lock,
            )
            .await?;
        drop(state_lock);
        if let Some(txn_id) = &p.txn_id {
            services.transaction_ids.add_txnid(
                &p.sender,
                p.device_id.as_deref(),
                txn_id,
                event_id.as_bytes(),
            )?;
        }
        Ok(())
    }
}
