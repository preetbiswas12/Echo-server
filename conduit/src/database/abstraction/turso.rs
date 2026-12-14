use super::{KeyValueDatabaseEngine, KvTree, watchers::Watchers};
use crate::{Result, utils::error::Error};
use conduit_config::Config;
use libsql::Builder;
use std::{
    fmt::Write as _,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tracing::{debug, error, warn};

type TupleOfBytes = (Vec<u8>, Vec<u8>);

/// How long a pooled connection may sit idle before it is considered stale.
///
/// Turso closes the Hrana stream of connections that sit idle for too long;
/// the next statement on such a connection then fails with `stream not found`.
/// Discarding connections that have been idle past this window trades an
/// occasional fresh connect for not failing user requests with that error.
const MAX_IDLE: Duration = Duration::from_secs(30);

/// Upper bound on connections kept in the pool.
const MAX_POOLED: usize = 16;

/// A pool of long-lived remote connections.
///
/// libsql builds a brand-new HTTP client (and therefore a brand-new, empty
/// connection pool) inside every `Database::connect()` call, so opening a
/// connection per statement pays a fresh DNS lookup, TCP connect, and TLS
/// handshake to the remote database each time. Checking a small set of
/// persistent connections out per operation instead amortizes that setup:
/// every statement a pooled connection runs reuses its warm HTTPS connection.
///
/// Pooled connections carry the time they were returned (`idle_since`) so
/// [`ConnPool::acquire`] can discard ones that sat idle long enough for
/// Turso to have closed their stream server-side (see [`MAX_IDLE`]).
pub(crate) struct ConnPool {
    db: Arc<libsql::Database>,
    conns: Mutex<Vec<(Instant, libsql::Connection)>>,
}

impl ConnPool {
    pub(crate) fn new(db: Arc<libsql::Database>) -> Self {
        Self {
            db,
            conns: Mutex::new(Vec::new()),
        }
    }

    /// Checks a connection out of the pool, creating one if the pool is empty
    /// or every pooled connection has been idle too long.
    ///
    /// Callers must hand the connection back with [`ConnPool::release`] when
    /// the operation succeeded. On error the connection is simply dropped, so
    /// a session the server may have killed is never reused.
    pub(crate) fn acquire(&self) -> Result<libsql::Connection> {
        {
            let mut conns = self.conns.lock().unwrap();
            while let Some((idle_since, conn)) = conns.pop() {
                if idle_since.elapsed() <= MAX_IDLE {
                    return Ok(conn);
                }
                // Idle too long: Turso has likely closed this connection's
                // Hrana stream server-side. Drop it and keep looking; entries
                // below it in the stack have been idle even longer.
            }
        }
        self.db.connect().map_err(|e| Error::LibSql(e.to_string()))
    }

    /// Returns a healthy connection to the pool. Excess connections beyond
    /// [`MAX_POOLED`] are dropped instead of being kept around.
    pub(crate) fn release(&self, conn: libsql::Connection) {
        let mut conns = self.conns.lock().unwrap();
        if conns.len() < MAX_POOLED {
            conns.push((Instant::now(), conn));
        }
    }

    /// Drops every pooled connection. Used when Turso reports a dead stream:
    /// connections that sat idle side by side in the pool are almost
    /// certainly all stale, so keeping any of them would just fail again.
    pub(crate) fn discard_all(&self) {
        self.conns.lock().unwrap().clear();
    }
}

pub struct Engine {
    /// Persistent connections reused across statements and operations.
    pub pool: Arc<ConnPool>,
}

impl KeyValueDatabaseEngine for Arc<Engine> {
    fn open(config: &Config) -> Result<Self> {
        let turso = config.turso.as_ref().ok_or_else(|| {
            Error::Initialization(
                "Turso backend selected but no [global.turso] config section found",
            )
        })?;

        let db = block_on(async {
            Builder::new_remote(turso.url.clone(), token_str(&turso.auth_token))
                .build()
                .await
                .map_err(|e| Error::LibSql(e.to_string()))
        })?;

        let engine = Engine {
            pool: Arc::new(ConnPool::new(Arc::new(db))),
        };

        // Validate connectivity and ensure auxiliary tables exist (e.g. media chunk storage).
        engine.ensure_aux_tables()?;

        Ok(Arc::new(engine))
    }

    fn open_tree(&self, name: &'static str) -> Result<Arc<dyn KvTree>> {
        ensure_kv_table(&self.pool, name)?;
        Ok(Arc::new(TursoTable {
            name: name.to_owned(),
            pool: self.pool.clone(),
            watchers: Watchers::default(),
        }))
    }

    fn flush(&self) -> Result<()> {
        Ok(())
    }

    fn cleanup(&self) -> Result<()> {
        Ok(())
    }
}

/// Run an async libsql operation from synchronous Conduit DB traits.
///
/// When called inside an existing Tokio runtime (normal startup/request path),
/// use `block_in_place` + the current handle to avoid "runtime within runtime"
/// panics. Otherwise (e.g. isolated contexts), create a temporary runtime.
pub(crate) fn block_on<F, T>(f: F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| handle.block_on(f))
    } else {
        let rt = tokio::runtime::Runtime::new()
            .map_err(|_| Error::Initialization("failed to create tokio runtime"))?;
        let result = rt.block_on(f);
        drop(rt);
        result
    }
}

fn token_str(auth_token: &Option<String>) -> String {
    auth_token.as_deref().unwrap_or("").to_string()
}

fn is_safe_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_busy_error(e: &Error) -> bool {
    let s = e.to_string();
    s.contains("SQLITE_BUSY") || s.contains("database is locked")
}

/// Matches connection-level failures of pooled remote connections, e.g. when
/// Turso closes the underlying Hrana stream of a connection that sat idle in
/// the pool (`stream not found`) or the shared transport dies mid-request
/// (`channel closed`, `connection closed before message completed`). These are
/// worth retrying on a brand-new connection instead of failing the statement.
///
/// Busy/lock contention and compare-and-swap exhaustion ride on the same
/// [`Error::LibSql`] wrapper but are not transport failures: a fresh connection
/// cannot fix them, so they are excluded and left to [`with_busy_retry`] (or
/// returned as-is).
pub(crate) fn is_connection_error(e: &Error) -> bool {
    let s = e.to_string().to_lowercase();
    if s.contains("busy") || s.contains("locked") || s.contains("compare-and-swap") {
        return false;
    }
    is_dead_channel(e) || s.contains("problem with the connection")
}

/// Matches failures that mean the transport underneath a pooled connection
/// (its Hrana stream, the shared WebSocket channel, or the TCP connection)
/// is gone. When one pooled connection dies this way, every other connection
/// that sat idle beside it shares the same fate, so the whole pool is dropped
/// instead of being handed out to fail one operation after another.
fn is_dead_channel(e: &Error) -> bool {
    let s = e.to_string().to_lowercase();
    s.contains("stream not found")
        || s.contains("channel closed")
        || s.contains("connection closed")
        || s.contains("connection reset")
        || s.contains("broken pipe")
        || s.contains("connection refused")
        || s.contains("error sending request")
        || s.contains("operation was canceled")
        || s.contains("unexpected eof")
}

/// How many times a database statement is retried while the remote database
/// reports its write lock as busy.
const BUSY_RETRIES: usize = 6;

/// How many times a compare-and-swap increment retries after losing the race
/// to a concurrent writer.
const CAS_ATTEMPTS: usize = 12;

/// Runs an operation, retrying with exponential backoff while the remote
/// database reports a busy/locked write lock.
///
/// Turso holds the write lock for the entire transaction of each concurrent
/// writer, and this backend issues several statements per logical operation,
/// so two overlapping write-heavy requests used to make one of them fail
/// immediately with `SQLITE_BUSY`. Waiting a little and retrying instead turns
/// that contention into latency rather than errors.
pub(crate) async fn with_busy_retry<F, Fut, T>(mut f: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut delay = Duration::from_millis(250);
    let mut last_err = None;

    for attempt in 0..BUSY_RETRIES {
        match f().await {
            Ok(value) => return Ok(value),
            Err(e) if is_busy_error(&e) => {
                last_err = Some(e);
                if attempt + 1 < BUSY_RETRIES {
                    tokio::time::sleep(delay).await;
                    delay = delay.mul_f32(2.0).min(Duration::from_secs(2));
                }
            }
            Err(e) => return Err(e),
        }
    }

    Err(last_err.expect("busy loop always records the last error"))
}

/// How many times an operation is retried on a fresh connection after a
/// connection-level failure.
const CONN_RETRIES: usize = 5;

/// Backoff before retry `attempt` (zero-based) of [`with_fresh_conn_retry`]:
/// 100ms, 200ms, 400ms, 800ms (capped). Long enough to ride out a transient
/// network blip between the app and the remote database, short enough that a
/// total outage still fails the request quickly.
fn conn_retry_delay(attempt: usize) -> Duration {
    Duration::from_millis(100_u64 << attempt.min(3))
}

/// Whether a shutdown has been requested.
///
/// Reads [`crate::SERVICES`] defensively instead of calling `services()`:
/// during database initialization the global services do not exist yet and
/// `services()` would panic. An unavailable (or poisoned) lock means nothing
/// can be shutting down yet, so `false` is returned.
///
/// Used to skip retry sleeps during teardown: a retry timer created while the
/// runtime is shutting down panics with "A Tokio 1.x context was found, but
/// it is being shutdown".
fn shutdown_requested() -> bool {
    crate::SERVICES
        .read()
        .map(|guard| {
            guard.as_ref().is_some_and(|services| {
                services
                    .globals
                    .shutdown
                    .load(std::sync::atomic::Ordering::Relaxed)
            })
        })
        .unwrap_or(false)
}

/// Runs `f` with a pooled connection, retrying on a fresh connection when the
/// operation fails with a connection-level error (e.g. Turso closed the Hrana
/// stream of a connection that sat idle in the pool, or the shared transport
/// channel was closed mid-request).
///
/// A connection that fails this way is dropped, never returned to the pool;
/// when the failure shows the transport itself is dead, every other pooled
/// connection is discarded too since they share the same fate and would just
/// fail one operation after another. Non-connection errors are returned
/// immediately (and likewise drop the connection, matching the previous
/// behaviour of the call sites).
pub(crate) async fn with_fresh_conn_retry<F, Fut, T>(pool: &ConnPool, mut f: F) -> Result<T>
where
    F: FnMut(libsql::Connection) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut last_err = None;

    for attempt in 0..CONN_RETRIES {
        let conn = match pool.acquire() {
            Ok(conn) => conn,
            // Could not even open a connection: the transport to the remote
            // database is down, so anything pooled alongside it is useless too.
            Err(e) if is_connection_error(&e) => {
                pool.discard_all();
                last_err = Some(e);
                if attempt + 1 < CONN_RETRIES {
                    if shutdown_requested() {
                        debug!("turso: shutdown requested; returning without retrying");
                        break;
                    }
                    let e = last_err.as_ref().expect("recorded above");
                    warn!(
                        "turso: could not open a connection ({e}); retrying (attempt {}/{})",
                        attempt + 2,
                        CONN_RETRIES
                    );
                    tokio::time::sleep(conn_retry_delay(attempt)).await;
                }
                continue;
            }
            Err(e) => return Err(e),
        };
        match f(conn.clone()).await {
            Ok(value) => {
                pool.release(conn);
                return Ok(value);
            }
            Err(e) if is_connection_error(&e) => {
                if is_dead_channel(&e) {
                    pool.discard_all();
                }
                last_err = Some(e);
                if attempt + 1 < CONN_RETRIES {
                    if shutdown_requested() {
                        debug!("turso: shutdown requested; returning without retrying");
                        break;
                    }
                    let e = last_err.as_ref().expect("recorded above");
                    warn!(
                        "turso: connection failed ({e}); retrying on a fresh connection (attempt {}/{})",
                        attempt + 2,
                        CONN_RETRIES
                    );
                    tokio::time::sleep(conn_retry_delay(attempt)).await;
                } else {
                    let e = last_err.as_ref().expect("recorded above");
                    error!(
                        "turso: connection failed ({e}); giving up after {CONN_RETRIES} attempts"
                    );
                }
            }
            Err(e) => return Err(e),
        }
    }

    Err(last_err.expect("connection retry loop always records the last error"))
}

/// Executes a single statement, waiting out remote write-lock contention.
async fn exec_with_retry(
    conn: &libsql::Connection,
    sql: &str,
    params: Vec<libsql::Value>,
) -> Result<()> {
    exec_changed_with_retry(conn, sql, params).await.map(|_| ())
}

/// Executes a single statement and returns its affected row count, waiting out
/// remote write-lock contention.
async fn exec_changed_with_retry(
    conn: &libsql::Connection,
    sql: &str,
    params: Vec<libsql::Value>,
) -> Result<u64> {
    with_busy_retry(|| {
        let conn = conn.clone();
        let sql = sql.to_owned();
        let params = params.clone();
        async move {
            conn.execute(&sql, params)
                .await
                .map_err(|e| Error::LibSql(e.to_string()))
        }
    })
    .await
}

/// Runs a read that buffers every row into memory, retrying on a fresh
/// connection if the pooled connection turned out to be dead (e.g. Turso
/// closed the Hrana stream of a connection that sat idle in the pool).
///
/// Without the retry, a stale connection turned a transient failure into an
/// empty result, which callers misread as missing data (rooms suddenly
/// "without" a create event, admin notices panicking, and so on).
async fn buffered_select_with_retry<F, Fut>(pool: &ConnPool, run: F) -> Result<Vec<TupleOfBytes>>
where
    F: FnMut(libsql::Connection) -> Fut,
    Fut: Future<Output = Result<Vec<TupleOfBytes>>>,
{
    with_fresh_conn_retry(pool, run).await
}

/// Builds a SQLite blob literal (`X'ABCD..'`) for inlining raw bytes into
/// batched SQL statements.
pub(crate) fn blob_literal(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2 + 3);
    out.push_str("X'");
    for byte in bytes {
        let _ = write!(out, "{byte:02X}");
    }
    out.push('\'');
    out
}

/// Builds a quoted SQL text literal.
pub(crate) fn text_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Splits generated SQL statements into groups whose combined size stays under
/// `max_bytes`, so each pipeline request stays within remote size limits.
pub(crate) fn inline_sql_groups(
    statements: impl Iterator<Item = String>,
    max_bytes: usize,
) -> Vec<String> {
    let mut groups = Vec::new();
    let mut current = String::new();
    for statement in statements {
        if !current.is_empty() && current.len() + statement.len() > max_bytes {
            groups.push(std::mem::take(&mut current));
        }
        current.push_str(&statement);
        current.push('\n');
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}

/// Runs a transactional batch (BEGIN and COMMIT are injected by the client and
/// the whole batch travels as one pipeline request), waiting out remote
/// write-lock contention. Each attempt checks out a pooled connection; a failed
/// attempt drops its connection, so a stream that was left holding an open,
/// but lock-free, transaction after a failed attempt is never reused.
///
/// On top of the busy-wait, a transport-level failure (dead channel, closed
/// connection) retries the whole batch on a fresh connection, mirroring
/// [`with_fresh_conn_retry`] — without it, one stale pooled connection turned
/// every sync write into a client-visible error.
pub(crate) async fn transactional_batch_with_retry(pool: Arc<ConnPool>, sql: String) -> Result<()> {
    let mut attempt = 0;
    loop {
        let result = with_busy_retry(|| {
            let pool = pool.clone();
            let sql = sql.clone();
            async move {
                let conn = pool.acquire()?;
                let result = conn
                    .execute_transactional_batch(&sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| Error::LibSql(e.to_string()));
                if result.is_ok() {
                    pool.release(conn);
                }
                result
            }
        })
        .await;

        match result {
            Ok(()) => return Ok(()),
            Err(e) if is_connection_error(&e) && attempt + 1 < CONN_RETRIES => {
                if is_dead_channel(&e) {
                    pool.discard_all();
                }
                attempt += 1;
                if shutdown_requested() {
                    debug!("turso: shutdown requested; returning the batch error without retrying");
                    return Err(e);
                }
                warn!(
                    "turso: batch failed ({e}); retrying on a fresh connection (attempt {}/{})",
                    attempt + 1,
                    CONN_RETRIES
                );
                tokio::time::sleep(conn_retry_delay(attempt - 1)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

fn ensure_kv_table(pool: &Arc<ConnPool>, name: &str) -> Result<()> {
    if !is_safe_identifier(name) {
        return Err(Error::Initialization("invalid Turso table name"));
    }
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS \"{name}\" (\"key\" BLOB PRIMARY KEY, \"value\" BLOB NOT NULL)"
    );
    block_on(async move {
        // Retried on a fresh connection like every other statement: a stale
        // pooled connection at startup used to fail table creation outright.
        with_fresh_conn_retry(pool, |conn| {
            let sql = sql.clone();
            async move { exec_with_retry(&conn, &sql, Vec::new()).await }
        })
        .await
    })
}

impl Engine {
    fn ensure_aux_tables(&self) -> Result<()> {
        block_on(async move {
            // Retried on a fresh connection like every other statement: a stale
            // pooled connection at startup used to fail initialization outright.
            with_fresh_conn_retry(&self.pool, |conn| async move {
                exec_with_retry(
                    &conn,
                    "CREATE TABLE IF NOT EXISTS media_chunks (file_id TEXT NOT NULL, chunk_index INTEGER NOT NULL, chunk_data BLOB NOT NULL, chunk_hash BLOB, created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')), PRIMARY KEY (file_id, chunk_index))",
                    Vec::new(),
                )
                .await?;
                exec_with_retry(
                    &conn,
                    "CREATE INDEX IF NOT EXISTS idx_media_chunks_created_at ON media_chunks(created_at)",
                    Vec::new(),
                )
                .await?;

                // Databases created before the chunked media backend existed have a
                // media_chunks table without the chunk_hash column; add it if missing.
                let mut cursor = conn
                    .query("PRAGMA table_info(media_chunks)", libsql::params![])
                    .await
                    .map_err(|e| Error::LibSql(e.to_string()))?;
                let mut has_chunk_hash = false;
                while let Some(row) = cursor
                    .next()
                    .await
                    .map_err(|e| Error::LibSql(e.to_string()))?
                {
                    let name: String = row.get(1).map_err(|e| Error::LibSql(e.to_string()))?;
                    if name == "chunk_hash" {
                        has_chunk_hash = true;
                    }
                }
                drop(cursor);

                if !has_chunk_hash {
                    exec_with_retry(
                        &conn,
                        "ALTER TABLE media_chunks ADD COLUMN chunk_hash BLOB",
                        Vec::new(),
                    )
                    .await?;
                }

                Ok(())
            })
            .await
        })
    }
}

pub struct TursoTable {
    pub name: String,
    pool: Arc<ConnPool>,
    watchers: Watchers,
}

impl KvTree for TursoTable {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let name = self.name.clone();
        let pool = self.pool.clone();
        let key = key.to_vec();

        block_on(async move {
            with_fresh_conn_retry(&pool, |conn| {
                let name = name.clone();
                let key = key.clone();
                async move {
                    let mut cursor = conn
                        .query(
                            &format!("SELECT value FROM {} WHERE key = ?1", name),
                            libsql::params![key],
                        )
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?;
                    match cursor
                        .next()
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?
                    {
                        Some(row) => {
                            let value: Vec<u8> =
                                row.get(0).map_err(|e| Error::LibSql(e.to_string()))?;
                            Ok(Some(value))
                        }
                        None => Ok(None),
                    }
                }
            })
            .await
        })
    }

    fn insert(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let name = self.name.clone();
        let pool = self.pool.clone();
        let key = key.to_vec();
        let value = value.to_vec();
        let wake_key = key.clone();

        block_on(async move {
            with_fresh_conn_retry(&pool, |conn| {
                let name = name.clone();
                let key = key.clone();
                let value = value.clone();
                async move {
                    let sql = format!(
                        "INSERT OR REPLACE INTO {} (key, value) VALUES (?1, ?2)",
                        name
                    );
                    exec_with_retry(&conn, &sql, vec![key.into(), value.into()]).await
                }
            })
            .await
        })?;

        self.watchers.wake(&wake_key);
        Ok(())
    }

    fn insert_batch<'a>(&self, iter: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> Result<()> {
        let name = self.name.clone();
        let pool = self.pool.clone();
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = iter.collect();

        if pairs.is_empty() {
            return Ok(());
        }

        // The rows are written as one or more transactional batches, each sent
        // as a single pipeline request, so the remote write lock is held for
        // fast server-side execution instead of one round-trip per row.
        block_on(async move {
            let groups = inline_sql_groups(
                pairs.iter().map(|(key, value)| {
                    format!(
                        "INSERT OR REPLACE INTO {name} (key, value) VALUES ({}, {});",
                        blob_literal(key),
                        blob_literal(value)
                    )
                }),
                2 * 1024 * 1024,
            );

            for sql in groups {
                transactional_batch_with_retry(pool.clone(), sql).await?;
            }

            // Wake sync watchers for every key that changed.
            for (key, _) in &pairs {
                self.watchers.wake(key);
            }

            Ok(())
        })
    }

    fn remove(&self, key: &[u8]) -> Result<()> {
        let name = self.name.clone();
        let pool = self.pool.clone();
        let key = key.to_vec();

        block_on(async move {
            with_fresh_conn_retry(&pool, |conn| {
                let name = name.clone();
                let key = key.clone();
                async move {
                    let sql = format!("DELETE FROM {} WHERE key = ?1", name);
                    exec_with_retry(&conn, &sql, vec![key.into()]).await
                }
            })
            .await
        })
    }

    fn iter<'a>(&'a self) -> Box<dyn Iterator<Item = TupleOfBytes> + 'a> {
        // Fetch all rows upfront into a Vec, then return a standard iterator.
        let name = self.name.clone();
        let pool = self.pool.clone();

        let rows = block_on(async move {
            buffered_select_with_retry(&pool, |conn| {
                let name = name.clone();
                async move {
                    let mut cursor = conn
                        .query(
                            &format!("SELECT key, value FROM {name} ORDER BY key ASC"),
                            libsql::params![],
                        )
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?;
                    let mut rows = Vec::new();
                    while let Some(row) = cursor
                        .next()
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?
                    {
                        let key: Vec<u8> = row.get(0).map_err(|e| Error::LibSql(e.to_string()))?;
                        let value: Vec<u8> =
                            row.get(1).map_err(|e| Error::LibSql(e.to_string()))?;
                        rows.push((key, value));
                    }
                    Ok(rows)
                }
            })
            .await
        });

        match rows {
            Ok(rows) => Box::new(rows.into_iter()),
            Err(e) => {
                // The KvTree trait cannot propagate errors from an iterator,
                // but silently pretending the table is empty turns a failing
                // read into missing data; scream instead so the cause is seen.
                error!("turso iter error: {e}");
                Box::new(Vec::<TupleOfBytes>::new().into_iter())
            }
        }
    }

    fn iter_from<'a>(
        &'a self,
        from: &[u8],
        backwards: bool,
    ) -> Box<dyn Iterator<Item = TupleOfBytes> + 'a> {
        let name = self.name.clone();
        let pool = self.pool.clone();
        let from = from.to_vec();

        let rows = block_on(async move {
            let sql = if backwards {
                format!("SELECT key, value FROM {name} WHERE key <= ?1 ORDER BY key DESC",)
            } else {
                format!("SELECT key, value FROM {name} WHERE key >= ?1 ORDER BY key ASC",)
            };

            buffered_select_with_retry(&pool, |conn| {
                let sql = sql.clone();
                let from = from.clone();
                async move {
                    let mut cursor = conn
                        .query(&sql, libsql::params![from])
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?;
                    let mut rows = Vec::new();
                    while let Some(row) = cursor
                        .next()
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?
                    {
                        let key: Vec<u8> = row.get(0).map_err(|e| Error::LibSql(e.to_string()))?;
                        let value: Vec<u8> =
                            row.get(1).map_err(|e| Error::LibSql(e.to_string()))?;
                        rows.push((key, value));
                    }
                    Ok(rows)
                }
            })
            .await
        });

        match rows {
            Ok(rows) => Box::new(rows.into_iter()),
            Err(e) => {
                error!("turso iter_from error: {e}");
                Box::new(Vec::<TupleOfBytes>::new().into_iter())
            }
        }
    }

    fn increment(&self, key: &[u8]) -> Result<Vec<u8>> {
        let name = self.name.clone();
        let pool = self.pool.clone();
        let key = key.to_vec();
        let wake_key = key.clone();

        let new = block_on(async move {
            with_fresh_conn_retry(&pool, |conn| {
                let name = name.clone();
                let key = key.clone();
                async move {
                    let sql_select = format!("SELECT value FROM {} WHERE key = ?1", name);
                    let sql_cas = format!(
                        "INSERT INTO {} (key, value) VALUES (?1, ?2) \
                         ON CONFLICT(key) DO UPDATE SET value = ?2 WHERE value = ?3",
                        name
                    );

                    // Compare-and-swap increment: read the old value, then write the
                    // incremented value only if the stored value still equals the old
                    // one. No transaction is held open across the two round-trips, so
                    // the remote write lock is never kept while waiting on the
                    // network, and a lost race simply retries with a fresh read.
                    for attempt in 0..CAS_ATTEMPTS {
                        let old: Option<Vec<u8>> = with_busy_retry(|| {
                            let conn = conn.clone();
                            let sql = sql_select.clone();
                            let key = key.clone();
                            async move {
                                let mut cursor = conn
                                    .query(&sql, libsql::params![key])
                                    .await
                                    .map_err(|e| Error::LibSql(e.to_string()))?;
                                match cursor
                                    .next()
                                    .await
                                    .map_err(|e| Error::LibSql(e.to_string()))?
                                {
                                    Some(row) => {
                                        let value: Vec<u8> =
                                            row.get(0).map_err(|e| Error::LibSql(e.to_string()))?;
                                        Ok(Some(value))
                                    }
                                    None => Ok(None),
                                }
                            }
                        })
                        .await?;

                        let new = crate::utils::increment(old.as_deref())
                            .expect("utils::increment always returns Some");

                        // An absent old value is guarded with an empty blob, which no
                        // increment ever stores, so a row that appears concurrently is
                        // detected as a lost race instead of being clobbered.
                        let changed = exec_changed_with_retry(
                            &conn,
                            &sql_cas,
                            vec![
                                key.clone().into(),
                                new.clone().into(),
                                old.clone().unwrap_or_default().into(),
                            ],
                        )
                        .await?;

                        if changed > 0 {
                            return Ok(new);
                        }

                        // A concurrent writer incremented this counter between our
                        // read and our write. Back off briefly, then re-read and try
                        // again.
                        tokio::time::sleep(Duration::from_millis(50 + 50 * attempt as u64)).await;
                    }

                    Err(Error::LibSql(
                        "increment lost the compare-and-swap race too many times".to_owned(),
                    ))
                }
            })
            .await
        })?;

        self.watchers.wake(&wake_key);
        Ok(new)
    }

    fn increment_batch<'a>(&self, iter: &mut dyn Iterator<Item = Vec<u8>>) -> Result<()> {
        let name = self.name.clone();
        let pool = self.pool.clone();

        // Deduplicate while collecting: a repeated key would increment twice.
        let mut keys: Vec<Vec<u8>> = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for key in iter {
            if seen.insert(key.clone()) {
                keys.push(key);
            }
        }

        if keys.is_empty() {
            return Ok(());
        }

        block_on(async move {
            // Read every counter's old value in a single request.
            let placeholders = (1..=keys.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql_select = format!(
                "SELECT key, value FROM {} WHERE key IN ({placeholders})",
                name
            );
            let select_params: Vec<libsql::Value> =
                keys.iter().map(|key| key.clone().into()).collect();

            let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = with_fresh_conn_retry(&pool, |conn| {
                let sql = sql_select.clone();
                let params = select_params.clone();
                async move {
                    let mut cursor = with_busy_retry(|| {
                        let conn = conn.clone();
                        let sql = sql.clone();
                        let params = params.clone();
                        async move {
                            conn.query(&sql, params)
                                .await
                                .map_err(|e| Error::LibSql(e.to_string()))
                        }
                    })
                    .await?;
                    let mut rows = Vec::new();
                    while let Some(row) = cursor
                        .next()
                        .await
                        .map_err(|e| Error::LibSql(e.to_string()))?
                    {
                        let key: Vec<u8> = row.get(0).map_err(|e| Error::LibSql(e.to_string()))?;
                        let value: Option<Vec<u8>> =
                            row.get(1).map_err(|e| Error::LibSql(e.to_string()))?;
                        rows.push((key, value));
                    }
                    Ok(rows)
                }
            })
            .await?;

            let mut old_by_key: std::collections::BTreeMap<Vec<u8>, Option<Vec<u8>>> =
                keys.iter().map(|key| (key.clone(), None)).collect();
            for (key, value) in rows {
                if old_by_key.contains_key(&key) {
                    old_by_key.insert(key, value);
                }
            }

            // One transactional batch of compare-and-swap increments, sent as
            // a single pipeline request: the remote write lock is held for one
            // fast server-side execution instead of one round-trip per
            // counter. A counter changed between the read and the batch keeps
            // its stored value (the compare fails), which is benign for the
            // notification counts this powers.
            let sql = keys
                .iter()
                .map(|key| {
                    let old = old_by_key.get(key).cloned().flatten();
                    let new = crate::utils::increment(old.as_deref())
                        .expect("utils::increment always returns Some");
                    format!(
                        "INSERT INTO {name} (key, value) VALUES ({}, {}) \
                         ON CONFLICT(key) DO UPDATE SET value = {} WHERE value = {};",
                        blob_literal(key),
                        blob_literal(&new),
                        blob_literal(&new),
                        blob_literal(old.as_deref().unwrap_or(&[])),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");

            let result = transactional_batch_with_retry(pool, sql).await;
            if result.is_ok() {
                for key in &keys {
                    self.watchers.wake(key);
                }
            }
            result
        })
    }

    fn scan_prefix<'a>(&'a self, prefix: Vec<u8>) -> Box<dyn Iterator<Item = TupleOfBytes> + 'a> {
        Box::new(
            self.iter_from(&prefix, false)
                .take_while(move |(key, _)| key.starts_with(&prefix)),
        )
    }

    fn watch_prefix<'a>(&'a self, prefix: &[u8]) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        // Long-poll sync waits on this: it resolves when a write touches a key
        // under the prefix (see the wake calls in the mutation paths).
        self.watchers.watch(prefix)
    }

    fn clear(&self) -> Result<()> {
        let name = self.name.clone();
        let pool = self.pool.clone();

        block_on(async move {
            with_fresh_conn_retry(&pool, |conn| {
                let name = name.clone();
                async move {
                    let sql = format!("DELETE FROM {}", name);
                    exec_with_retry(&conn, &sql, Vec::new()).await
                }
            })
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::shutdown_requested;

    #[test]
    fn no_shutdown_before_services_are_initialized() {
        // The global services are unset both in tests and during database
        // init; shutdown_requested must not panic (it must not call
        // services(), which expects them) and must report "no shutdown".
        assert!(!shutdown_requested());
    }
}
