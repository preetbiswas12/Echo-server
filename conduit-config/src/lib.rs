use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{IpAddr, Ipv4Addr},
    num::NonZeroU8,
    path::PathBuf,
    time::{Duration, SystemTime},
};

use bytesize::ByteSize;
pub use error::Error;
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedKeyId, OwnedServerName, RoomVersionId, ServerName,
    ServerSigningKeyVersion, SigningKeyAlgorithm,
    api::federation::discovery::{OldVerifyKey, VerifyKey},
    serde::Base64,
};
use serde::{
    Deserialize,
    de::{Error as _, IgnoredAny},
};
use url::Url;

pub mod error;
mod proxy;
pub mod rate_limiting;

use self::{proxy::ProxyConfig, rate_limiting::Config as RateLimitingConfig};

const SHA256_HEX_LENGTH: u8 = 64;

#[derive(Deserialize)]
pub struct IncompleteConfig {
    #[serde(default = "default_address")]
    pub address: IpAddr,
    #[serde(default = "default_port")]
    pub port: u16,
    pub tls: Option<TlsConfig>,

    pub server_name: OwnedServerName,
    #[serde(default = "default_database_backend")]
    pub database_backend: DatabaseBackend,
    #[serde(default = "default_database_path")]
    pub database_path: String,
    #[serde(default = "default_db_cache_capacity_mb")]
    pub db_cache_capacity_mb: f64,
    #[serde(default = "true_fn")]
    pub enable_lightning_bolt: bool,
    #[serde(default = "true_fn")]
    pub allow_check_for_updates: bool,
    #[serde(default = "default_conduit_cache_capacity_modifier")]
    pub conduit_cache_capacity_modifier: f64,
    #[serde(default = "default_rocksdb_max_open_files")]
    pub rocksdb_max_open_files: i32,
    #[serde(default = "default_pdu_cache_capacity")]
    pub pdu_cache_capacity: u32,
    #[serde(default = "default_cleanup_second_interval")]
    pub cleanup_second_interval: u32,
    #[serde(default = "default_max_request_size")]
    pub max_request_size: u32,
    #[serde(default = "default_max_concurrent_requests")]
    pub max_concurrent_requests: u16,
    #[serde(default = "default_max_fetch_prev_events")]
    pub max_fetch_prev_events: u16,
    /// Delete (redact) non-state timeline events older than this duration
    /// (e.g. "60days") from all rooms.
    #[serde(default, with = "humantime_serde::option")]
    pub message_retention: Option<Duration>,
    #[serde(default = "false_fn")]
    pub allow_registration: bool,
    #[serde(default, deserialize_with = "forbid_empty_registration_token")]
    pub registration_token: Option<String>,
    #[serde(default = "default_openid_token_ttl")]
    pub openid_token_ttl: u64,
    #[serde(default = "true_fn")]
    pub allow_encryption: bool,
    #[serde(default = "false_fn")]
    pub allow_federation: bool,
    #[serde(default = "true_fn")]
    pub allow_room_creation: bool,
    #[serde(default = "true_fn")]
    pub allow_unstable_room_versions: bool,
    #[serde(default = "default_default_room_version")]
    pub default_room_version: RoomVersionId,
    #[serde(default)]
    pub well_known: IncompleteWellKnownConfig,
    #[serde(default = "false_fn")]
    pub allow_jaeger: bool,
    #[serde(default = "false_fn")]
    pub tracing_flame: bool,
    #[serde(default)]
    pub proxy: ProxyConfig,
    pub jwt_secret: Option<String>,
    #[serde(default = "default_trusted_servers")]
    pub trusted_servers: Vec<TrustedServer>,
    #[serde(default = "default_log")]
    pub log: String,
    #[serde(default)]
    pub ip_address_detection: IpAddrDetection,
    pub turn_username: Option<String>,
    pub turn_password: Option<String>,
    pub turn_uris: Option<Vec<String>>,
    pub turn_secret: Option<String>,
    #[serde(default = "default_turn_ttl")]
    pub turn_ttl: u64,

    pub turn: Option<TurnConfig>,

    #[serde(default)]
    pub turso: Option<TursoConfig>,

    #[serde(default)]
    pub livekit: Option<LiveKitConfig>,

    #[serde(default)]
    pub old_verify_keys:
        BTreeMap<OwnedKeyId<SigningKeyAlgorithm, ServerSigningKeyVersion>, OldVerifyKeyTimestamp>,
    #[serde(default = "default_ignored_keys")]
    pub ignored_keys: Vec<VerifyKey>,

    #[serde(default)]
    pub media: IncompleteMediaConfig,

    #[serde(default)]
    pub rate_limiting: RateLimitingConfig,

    pub emergency_password: Option<String>,

    #[serde(flatten)]
    pub catchall: BTreeMap<String, IgnoredAny>,
}

#[derive(Deserialize, Clone, Debug)]
#[serde(try_from = "IncompleteConfig")]
pub struct Config {
    pub address: IpAddr,
    pub port: u16,
    pub tls: Option<TlsConfig>,

    pub server_name: OwnedServerName,
    pub database_backend: DatabaseBackend,
    pub database_path: String,
    pub db_cache_capacity_mb: f64,
    pub enable_lightning_bolt: bool,
    pub allow_check_for_updates: bool,
    pub conduit_cache_capacity_modifier: f64,
    pub rocksdb_max_open_files: i32,
    pub pdu_cache_capacity: u32,
    pub cleanup_second_interval: u32,
    pub max_request_size: u32,
    pub max_concurrent_requests: u16,
    pub max_fetch_prev_events: u16,
    pub message_retention: Option<Duration>,
    pub allow_registration: bool,
    pub registration_token: Option<String>,
    pub openid_token_ttl: u64,
    pub allow_encryption: bool,
    pub allow_federation: bool,
    pub allow_room_creation: bool,
    pub allow_unstable_room_versions: bool,
    pub default_room_version: RoomVersionId,
    pub well_known: WellKnownConfig,
    pub allow_jaeger: bool,
    pub tracing_flame: bool,
    pub proxy: ProxyConfig,
    pub jwt_secret: Option<String>,
    pub trusted_servers: Vec<TrustedServer>,
    pub log: String,
    pub ip_address_detection: IpAddrDetection,

    pub turn: Option<TurnConfig>,

    pub turso: Option<TursoConfig>,

    pub livekit: Option<LiveKitConfig>,

    pub old_verify_keys:
        BTreeMap<OwnedKeyId<SigningKeyAlgorithm, ServerSigningKeyVersion>, OldVerifyKey>,
    pub ignored_keys: Vec<Base64>,

    pub media: MediaConfig,

    pub rate_limiting: RateLimitingConfig,

    pub emergency_password: Option<String>,

    pub catchall: BTreeMap<String, IgnoredAny>,
}

impl TryFrom<IncompleteConfig> for Config {
    type Error = &'static str;

    fn try_from(val: IncompleteConfig) -> Result<Self, Self::Error> {
        let IncompleteConfig {
            address,
            port,
            tls,
            server_name,
            database_backend,
            database_path,
            db_cache_capacity_mb,
            enable_lightning_bolt,
            allow_check_for_updates,
            conduit_cache_capacity_modifier,
            rocksdb_max_open_files,
            pdu_cache_capacity,
            cleanup_second_interval,
            max_request_size,
            max_concurrent_requests,
            max_fetch_prev_events,
            message_retention,
            allow_registration,
            registration_token,
            openid_token_ttl,
            allow_encryption,
            allow_federation,
            allow_room_creation,
            allow_unstable_room_versions,
            default_room_version,
            well_known,
            allow_jaeger,
            tracing_flame,
            proxy,
            jwt_secret,
            trusted_servers,
            log,
            ip_address_detection,
            turn_username,
            turn_password,
            turn_uris,
            turn_secret,
            turn_ttl,
            turn,
            turso,
            livekit,
            media,
            rate_limiting,
            emergency_password,
            catchall,
            old_verify_keys,
            ignored_keys,
        } = val;

        let turn = turn.or_else(|| {
            let auth = if let Some(secret) = turn_secret {
                TurnAuth::Secret { secret }
            } else if let (Some(username), Some(password)) = (turn_username, turn_password) {
                TurnAuth::UserPass { username, password }
            } else {
                return None;
            };

            if let (Some(uris), ttl) = (turn_uris, turn_ttl) {
                Some(TurnConfig { uris, ttl, auth })
            } else {
                None
            }
        });

        let ignored_keys = ignored_keys.into_iter().map(|key| key.key).collect();

        let well_known_client = well_known
            .client
            .map(String::from)
            .unwrap_or_else(|| format!("https://{server_name}"));

        let well_known_server = well_known.server.unwrap_or_else(|| {
            if server_name.port().is_some() {
                server_name.clone()
            } else {
                format!("{}:443", server_name.host())
                    .try_into()
                    .expect("Host from valid hostname + :443 must be valid")
            }
        });

        let well_known = WellKnownConfig {
            client: well_known_client,
            server: well_known_server,
        };

        let media = MediaConfig {
            max_thumbnail_cache_bytes: media
                .max_thumbnail_cache_bytes
                .unwrap_or(DEFAULT_MAX_THUMBNAIL_CACHE_BYTES),
            backend: match media.backend {
                IncompleteMediaBackendConfig::FileSystem {
                    path,
                    directory_structure,
                } => MediaBackendConfig::FileSystem {
                    path: path.unwrap_or_else(|| {
                        // We do this as we don't know if the path has a trailing slash, or even if the
                        // path separator is a forward or backward slash
                        [&database_path, "media"]
                            .iter()
                            .collect::<PathBuf>()
                            .into_os_string()
                            .into_string()
                            .expect("Both inputs are valid UTF-8")
                    }),
                    directory_structure,
                },
                IncompleteMediaBackendConfig::S3(value) => MediaBackendConfig::S3(value),
                #[cfg(feature = "turso")]
                IncompleteMediaBackendConfig::Turso(turso_media) => {
                    // Media chunks are stored in the main Turso database, so
                    // its connection settings must be configured as well.
                    turso_media.validate(turso.as_ref())?;

                    MediaBackendConfig::Turso(turso_media)
                }
            },
            retention: media.retention.into(),
        };

        if let Some(livekit) = livekit.as_ref() {
            livekit.validate()?;
        }

        let old_verify_keys = old_verify_keys
            .into_iter()
            .map(|(key_id, old_verify_key)| Ok((key_id, old_verify_key.try_into()?)))
            .collect::<Result<_, Self::Error>>()?;

        Ok(Config {
            address,
            port,
            tls,
            server_name,
            database_backend,
            database_path,
            db_cache_capacity_mb,
            enable_lightning_bolt,
            allow_check_for_updates,
            conduit_cache_capacity_modifier,
            rocksdb_max_open_files,
            pdu_cache_capacity,
            cleanup_second_interval,
            max_request_size,
            max_concurrent_requests,
            max_fetch_prev_events,
            message_retention,
            allow_registration,
            registration_token,
            openid_token_ttl,
            allow_encryption,
            allow_federation,
            allow_room_creation,
            allow_unstable_room_versions,
            default_room_version,
            well_known,
            allow_jaeger,
            tracing_flame,
            proxy,
            jwt_secret,
            trusted_servers,
            log,
            ip_address_detection,
            turn,
            turso,
            livekit,
            media,
            rate_limiting,
            emergency_password,
            catchall,
            old_verify_keys,
            ignored_keys,
        })
    }
}

fn forbid_empty_registration_token<'de, D>(de: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(de)?;
    if opt
        .as_ref()
        .map(|token| token.is_empty())
        .unwrap_or_default()
    {
        return Err(D::Error::custom(Error::EmptyRegistrationToken));
    }

    Ok(opt)
}
#[derive(Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DatabaseBackend {
    #[cfg(feature = "sqlite")]
    SQLite,
    #[cfg(feature = "rocksdb")]
    RocksDB,
    #[cfg(feature = "turso")]
    Turso,
}

#[cfg(any(feature = "sqlite", feature = "rocksdb", feature = "turso"))]
impl std::fmt::Display for DatabaseBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let string = match self {
            #[cfg(feature = "rocksdb")]
            DatabaseBackend::RocksDB => "RocksDB",
            #[cfg(feature = "sqlite")]
            DatabaseBackend::SQLite => "SQLite",
            #[cfg(feature = "turso")]
            DatabaseBackend::Turso => "Turso",
        };
        write!(f, "{string}")
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct TlsConfig {
    pub certs: String,
    pub key: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct TurnConfig {
    pub uris: Vec<String>,
    #[serde(default = "default_turn_ttl")]
    pub ttl: u64,
    #[serde(flatten)]
    pub auth: TurnAuth,
}

#[derive(Clone, Debug, Deserialize)]
pub struct TursoConfig {
    pub url: String,
    #[serde(default)]
    pub auth_token: Option<String>,
}

/// LiveKit Cloud settings for 1:1 calling.
///
/// When this section is present, Echo mints LiveKit access tokens, receives
/// signed LiveKit Cloud webhooks, and stores encrypted call metadata/history
/// in the database. Media itself is relayed by LiveKit Cloud with
/// end-to-end encryption; this server never sees media keys or packets.
///
/// Secrets (api_secret, master_key) prefer the environment:
/// `CONDUIT_LIVEKIT_API_SECRET`, `CONDUIT_LIVEKIT_MASTER_KEY`.
#[derive(Clone, Debug, Deserialize)]
pub struct LiveKitConfig {
    /// LiveKit project API key (used as the JWT `iss` for access tokens).
    pub api_key: String,
    /// LiveKit project API secret (HS256 signing key for access tokens).
    pub api_secret: String,
    /// LiveKit Cloud websocket URL, e.g. `wss://<project>.livekit.cloud`.
    pub url: String,
    /// 32-byte master key, hex-encoded as a 64-character string, used to
    /// derive the AES-256-GCM keys that encrypt stored call history.
    #[serde(default = "default_livekit_master_key")]
    pub master_key: String,
    /// Webhook signing API key. Falls back to `api_key` when unset.
    #[serde(default)]
    pub webhook_api_key: Option<String>,
    /// Webhook signing API secret. Falls back to `api_secret` when unset.
    #[serde(default)]
    pub webhook_api_secret: Option<String>,
}

fn default_livekit_master_key() -> String {
    // Like the media master key, this is a secret allowed to be provided
    // exclusively via the environment. An empty value fails validation.
    std::env::var("CONDUIT_LIVEKIT_MASTER_KEY").unwrap_or_default()
}

impl LiveKitConfig {
    /// Validates the LiveKit settings. The error type matches
    /// `TryFrom<IncompleteConfig> for Config`.
    fn validate(&self) -> Result<(), &'static str> {
        if self.api_key.is_empty() {
            return Err("The LiveKit config requires an API key: set the CONDUIT_LIVEKIT_API_KEY environment variable (or the `api_key` config key)");
        }

        if self.api_secret.is_empty() {
            return Err("The LiveKit config requires an API secret: set the CONDUIT_LIVEKIT_API_SECRET environment variable (or the `api_secret` config key)");
        }

        if !(self.url.starts_with("ws://") || self.url.starts_with("wss://")) {
            return Err(
                "The LiveKit config url must be a ws:// or wss:// websocket URL (e.g. wss://<project>.livekit.cloud)",
            );
        }

        if self.master_key.is_empty() {
            return Err("The LiveKit config requires a master key: set the CONDUIT_LIVEKIT_MASTER_KEY environment variable (or the `master_key` config key) to a 64-character hex string encoding a 32-byte key");
        }

        match hex::decode(&self.master_key) {
            Ok(bytes) if bytes.len() == 32 => {}
            _ => {
                return Err(
                    "The LiveKit config master key must be a 64-character hex string encoding a 32-byte key",
                );
            }
        }

        Ok(())
    }

    /// Effective webhook signing key (falls back to the project API key).
    pub fn webhook_key(&self) -> &str {
        self.webhook_api_key.as_deref().unwrap_or(&self.api_key)
    }

    /// Effective webhook signing secret (falls back to the project API secret).
    pub fn webhook_secret(&self) -> &str {
        self.webhook_api_secret
            .as_deref()
            .unwrap_or(&self.api_secret)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum TurnAuth {
    UserPass { username: String, password: String },
    Secret { secret: String },
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct IncompleteWellKnownConfig {
    // We use URL here so that the user gets an error if the config isn't a valid url
    pub client: Option<Url>,
    pub server: Option<OwnedServerName>,
}

#[derive(Clone, Debug)]
pub struct WellKnownConfig {
    // We use String here as there is no point converting our manually constructed String into a
    // URL, just for it to be converted back into a &str
    pub client: String,
    pub server: OwnedServerName,
}

#[derive(Deserialize, Default)]
pub struct IncompleteMediaConfig {
    #[serde(flatten, default)]
    pub backend: IncompleteMediaBackendConfig,
    pub retention: IncompleteMediaRetentionConfig,
    /// Upper bound for the in-memory thumbnail cache, in bytes. `None` uses
    /// [`DEFAULT_MAX_THUMBNAIL_CACHE_BYTES`].
    #[serde(default)]
    pub max_thumbnail_cache_bytes: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct MediaConfig {
    pub backend: MediaBackendConfig,
    pub retention: MediaRetentionConfig,
    /// Upper bound for the in-memory thumbnail cache, in bytes.
    pub max_thumbnail_cache_bytes: u64,
}

/// Default upper bound for the in-memory thumbnail cache: 64 MiB.
pub const DEFAULT_MAX_THUMBNAIL_CACHE_BYTES: u64 = 64 * 1024 * 1024;

type IncompleteMediaRetentionConfig = Option<HashSet<IncompleteScopedMediaRetentionConfig>>;

#[derive(Clone, Debug)]
pub struct MediaRetentionConfig {
    pub scoped: HashMap<MediaRetentionScope, ScopedMediaRetentionConfig>,
    pub global_space: Option<ByteSize>,
}

impl MediaRetentionConfig {
    /// Interval for the duration-based retention policies to be checked & enforced
    pub fn cleanup_interval(&self) -> Option<Duration> {
        self.scoped
            .values()
            .filter_map(|scoped| match (scoped.created, scoped.accessed) {
                (None, accessed) => accessed,
                (created, None) => created,
                (created, accessed) => created.min(accessed),
            })
            .map(|dur| {
                dur.mul_f32(0.1)
                    .max(Duration::from_secs(60).min(Duration::from_secs(60 * 60 * 24)))
            })
            .min()
    }
}

#[derive(Deserialize)]
pub struct IncompleteScopedMediaRetentionConfig {
    pub scope: Option<MediaRetentionScope>,
    #[serde(default, with = "humantime_serde::option")]
    pub accessed: Option<Duration>,
    #[serde(default, with = "humantime_serde::option")]
    pub created: Option<Duration>,
    pub space: Option<ByteSize>,
}

impl From<IncompleteMediaRetentionConfig> for MediaRetentionConfig {
    fn from(value: IncompleteMediaRetentionConfig) -> Self {
        {
            let mut scoped = HashMap::from([
                (
                    MediaRetentionScope::Remote,
                    ScopedMediaRetentionConfig::default(),
                ),
                (
                    MediaRetentionScope::Thumbnail,
                    ScopedMediaRetentionConfig::default(),
                ),
            ]);
            let mut fallback = None;

            if let Some(retention) = value {
                for IncompleteScopedMediaRetentionConfig {
                    scope,
                    accessed,
                    space,
                    created,
                } in retention
                {
                    if let Some(scope) = scope {
                        scoped.insert(
                            scope,
                            ScopedMediaRetentionConfig {
                                accessed,
                                space,
                                created,
                            },
                        );
                    } else {
                        fallback = Some(ScopedMediaRetentionConfig {
                            accessed,
                            space,
                            created,
                        })
                    }
                }
            }

            if let Some(fallback) = fallback.clone() {
                for scope in [
                    MediaRetentionScope::Remote,
                    MediaRetentionScope::Local,
                    MediaRetentionScope::Thumbnail,
                ] {
                    scoped.entry(scope).or_insert_with(|| fallback.clone());
                }
            }

            Self {
                global_space: fallback.and_then(|global| global.space),
                scoped,
            }
        }
    }
}

impl std::hash::Hash for IncompleteScopedMediaRetentionConfig {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.scope.hash(state);
    }
}

impl PartialEq for IncompleteScopedMediaRetentionConfig {
    fn eq(&self, other: &Self) -> bool {
        self.scope == other.scope
    }
}

impl Eq for IncompleteScopedMediaRetentionConfig {}

#[derive(Debug, Clone)]
pub struct ScopedMediaRetentionConfig {
    pub accessed: Option<Duration>,
    pub created: Option<Duration>,
    pub space: Option<ByteSize>,
}

impl Default for ScopedMediaRetentionConfig {
    fn default() -> Self {
        Self {
            // 30 days
            accessed: Some(Duration::from_secs(60 * 60 * 24 * 30)),
            created: None,
            space: None,
        }
    }
}

#[derive(Deserialize, Clone, Debug, Hash, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MediaRetentionScope {
    Remote,
    Local,
    Thumbnail,
}

#[derive(Deserialize)]
#[serde(tag = "backend", rename_all = "lowercase")]
pub enum IncompleteMediaBackendConfig {
    FileSystem {
        path: Option<String>,
        #[serde(default)]
        directory_structure: DirectoryStructure,
    },
    S3(S3MediaBackend),
    #[cfg(feature = "turso")]
    Turso(TursoMediaBackend),
}

impl Default for IncompleteMediaBackendConfig {
    fn default() -> Self {
        Self::FileSystem {
            path: None,
            directory_structure: DirectoryStructure::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum MediaBackendConfig {
    FileSystem {
        path: String,
        directory_structure: DirectoryStructure,
    },
    S3(S3MediaBackend),
    #[cfg(feature = "turso")]
    Turso(TursoMediaBackend),
}

#[derive(Debug, Clone, Deserialize)]
// See https://github.com/serde-rs/serde/issues/642#issuecomment-525432907
#[serde(try_from = "ShadowDirectoryStructure", untagged)]
pub enum DirectoryStructure {
    // We do this enum instead of Option<DirectoryStructure>, so that we can have the structure be
    // deep by default, while still providing a away for it to be flat (by creating an empty table)
    //
    // e.g.:
    // ```toml
    // [global.media.directory_structure]
    // ```
    Flat,
    Deep { length: NonZeroU8, depth: NonZeroU8 },
}

impl Default for DirectoryStructure {
    fn default() -> Self {
        Self::Deep {
            length: NonZeroU8::new(2).expect("2 is not 0"),
            depth: NonZeroU8::new(2).expect("2 is not 0"),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ShadowDirectoryStructure {
    Deep { length: NonZeroU8, depth: NonZeroU8 },
    Flat {},
}

impl TryFrom<ShadowDirectoryStructure> for DirectoryStructure {
    type Error = Error;

    fn try_from(value: ShadowDirectoryStructure) -> Result<Self, Self::Error> {
        match value {
            ShadowDirectoryStructure::Flat {} => Ok(Self::Flat),
            ShadowDirectoryStructure::Deep { length, depth } => {
                if length
                    .get()
                    .checked_mul(depth.get())
                    .map(|product| product < SHA256_HEX_LENGTH)
                    // If an overflow occurs, it definitely isn't less than SHA256_HEX_LENGTH
                    .unwrap_or(false)
                {
                    Ok(Self::Deep { length, depth })
                } else {
                    Err(Error::DirectoryStructureLengthDepthTooLarge)
                }
            }
        }
    }
}

#[derive(Deserialize)]
struct ShadowS3MediaBackend {
    endpoint: Url,
    bucket: String,
    region: String,
    path: Option<String>,

    key: String,
    secret: String,

    #[serde(default = "default_s3_duration")]
    duration: u64,
    #[serde(default = "false_fn")]
    bucket_use_path: bool,
    #[serde(default)]
    directory_structure: DirectoryStructure,
}

impl TryFrom<ShadowS3MediaBackend> for S3MediaBackend {
    type Error = Error;

    fn try_from(value: ShadowS3MediaBackend) -> Result<Self, Self::Error> {
        let path_style = if value.bucket_use_path {
            rusty_s3::UrlStyle::Path
        } else {
            rusty_s3::UrlStyle::VirtualHost
        };
        let credentials = rusty_s3::Credentials::new(value.key, value.secret);

        match rusty_s3::Bucket::new(value.endpoint, path_style, value.bucket, value.region) {
            Ok(bucket) => Ok(S3MediaBackend {
                bucket: Box::new(bucket),
                credentials: Box::new(credentials),
                duration: Duration::from_secs(value.duration),
                path: value.path,
                directory_structure: value.directory_structure,
            }),
            Err(_) => Err(Error::S3),
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
#[serde(try_from = "ShadowS3MediaBackend")]
pub struct S3MediaBackend {
    pub bucket: Box<rusty_s3::Bucket>,
    pub credentials: Box<rusty_s3::Credentials>,
    pub duration: Duration,
    pub path: Option<String>,
    pub directory_structure: DirectoryStructure,
}

/// Server-side at-rest encryption settings for the chunked Turso media backend.
///
/// Each media file is split into chunks of at most `chunk_size`, every chunk is
/// encrypted with AES-256-GCM using a per-file key derived (HKDF-SHA256, bound
/// to the file's content hash) from `master_key`, and the ciphertext chunks are
/// stored in the `media_chunks` table of the main Turso database, alongside
/// per-chunk SHA-256 hashes that can be retrieved without transferring the
/// chunk contents.
///
/// The master key is a secret: prefer providing it exclusively through the
/// `CONDUIT_MEDIA_MASTER_KEY` environment variable instead of a config file.
#[cfg(feature = "turso")]
#[derive(Clone, Debug, Deserialize)]
pub struct TursoMediaBackend {
    /// 32-byte master key, hex-encoded as a 64-character string.
    #[serde(default = "default_turso_media_master_key")]
    pub master_key: String,
    /// Maximum plaintext size of each stored chunk.
    #[serde(default = "default_turso_media_chunk_size")]
    pub chunk_size: ByteSize,
}

#[cfg(feature = "turso")]
fn default_turso_media_master_key() -> String {
    // The master key is a secret, so it is allowed to be provided exclusively
    // via the environment, in which case it is never present in any config
    // file. An empty value fails validation in `TryFrom<IncompleteConfig>`.
    std::env::var("CONDUIT_MEDIA_MASTER_KEY").unwrap_or_default()
}

#[cfg(feature = "turso")]
fn default_turso_media_chunk_size() -> ByteSize {
    ByteSize::kib(512)
}

#[cfg(feature = "turso")]
impl TursoMediaBackend {
    /// Validates the backend settings, including the presence of the main
    /// database's Turso connection settings which the media chunks are stored
    /// in. The error type matches `TryFrom<IncompleteConfig> for Config`.
    fn validate(&self, database: Option<&TursoConfig>) -> Result<(), &'static str> {
        if self.master_key.is_empty() {
            return Err("The Turso media backend requires a master key: set the CONDUIT_MEDIA_MASTER_KEY environment variable (or the `master_key` config key) to a 64-character hex string encoding a 32-byte key");
        }

        match hex::decode(&self.master_key) {
            Ok(bytes) if bytes.len() == 32 => {}
            _ => {
                return Err(
                    "The Turso media backend master key must be a 64-character hex string encoding a 32-byte key",
                );
            }
        }

        if self.chunk_size.0 == 0 {
            return Err("The Turso media backend chunk size must be greater than zero");
        }

        if database.is_none() {
            return Err(
                "The Turso media backend requires the [global.turso] database config (CONDUIT_TURSO_URL)",
            );
        }

        Ok(())
    }
}

#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "snake_case")]
pub enum IpAddrDetection {
    SocketAddress,
    Header(String),
}

impl Default for IpAddrDetection {
    fn default() -> Self {
        Self::Header("X-Forwarded-For".to_owned())
    }
}

#[derive(Deserialize, Debug, Clone)]
#[serde(from = "ShadowTrustedServer")]
pub enum TrustedServer {
    Server(OwnedServerName),
    ServerWithKeys {
        server: OwnedServerName,
        keys: BTreeMap<String, VerifyKey>,
    },
}

impl TrustedServer {
    /// Returns the `server` this config part is for
    pub fn server(&self) -> &ServerName {
        match self {
            Self::Server(server) => server,
            Self::ServerWithKeys { server, keys: _ } => server,
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum ShadowTrustedServer {
    Server(OwnedServerName),
    ServerWithKey {
        server: OwnedServerName,
        keys: BTreeMap<String, Base64>,
    },
}

impl From<ShadowTrustedServer> for TrustedServer {
    fn from(value: ShadowTrustedServer) -> Self {
        match value {
            ShadowTrustedServer::Server(server) => Self::Server(server),
            ShadowTrustedServer::ServerWithKey { server, keys } => Self::ServerWithKeys {
                server,
                keys: keys
                    .into_iter()
                    .map(|(id, key)| (id, VerifyKey::new(key)))
                    .collect(),
            },
        }
    }
}

/// `OldVerifyKeys`, but using `humantime::Timestamp` instead of `MilliSecondsSinceUnixEpoch` for
/// `valid_until_ts`
#[derive(Deserialize, Debug, Clone)]
pub struct OldVerifyKeyTimestamp {
    #[serde(with = "humantime_serde")]
    pub expired_ts: SystemTime,
    pub key: Base64,
}

impl TryFrom<OldVerifyKeyTimestamp> for OldVerifyKey {
    type Error = &'static str;

    fn try_from(value: OldVerifyKeyTimestamp) -> Result<Self, Self::Error> {
        let OldVerifyKeyTimestamp { expired_ts, key } = value;

        Ok(Self {
            expired_ts: MilliSecondsSinceUnixEpoch::from_system_time(expired_ts).ok_or(
                "Timestamp is out of bounds (either before UNIX epoch or too far in the future)",
            )?,
            key,
        })
    }
}

#[cfg(any(feature = "sqlite", feature = "rocksdb", feature = "turso"))]
impl std::fmt::Display for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Prepare a list of config values to show
        // TODO: Replace this with something more fit-for-purpose, especially with tables in mind.
        let lines = [
            ("Server name", self.server_name.host()),
            ("Database backend", &self.database_backend.to_string()),
            ("Database path", &self.database_path),
            (
                "Database cache capacity (MB)",
                &self.db_cache_capacity_mb.to_string(),
            ),
            (
                "Cache capacity modifier",
                &self.conduit_cache_capacity_modifier.to_string(),
            ),
            #[cfg(feature = "rocksdb")]
            (
                "Maximum open files for RocksDB",
                &self.rocksdb_max_open_files.to_string(),
            ),
            ("PDU cache capacity", &self.pdu_cache_capacity.to_string()),
            (
                "Cleanup interval in seconds",
                &self.cleanup_second_interval.to_string(),
            ),
            ("Maximum request size", &self.max_request_size.to_string()),
            (
                "Maximum concurrent requests",
                &self.max_concurrent_requests.to_string(),
            ),
            ("Allow registration", &self.allow_registration.to_string()),
            (
                "Enabled lightning bolt",
                &self.enable_lightning_bolt.to_string(),
            ),
            ("Allow encryption", &self.allow_encryption.to_string()),
            ("Allow federation", &self.allow_federation.to_string()),
            ("Allow room creation", &self.allow_room_creation.to_string()),
            (
                "JWT secret",
                match self.jwt_secret {
                    Some(_) => "set",
                    None => "not set",
                },
            ),
            ("Trusted servers", {
                let mut lst = vec![];
                for server in &self.trusted_servers {
                    match server {
                        TrustedServer::Server(server) => lst.push(server.host().to_owned()),
                        TrustedServer::ServerWithKeys { server, keys } => {
                            lst.push(format!(
                                "{} (with {} set trusted keys)",
                                server.host(),
                                keys.len()
                            ));
                        }
                    }
                }
                &lst.join(", ")
            }),
            ("TURN URIs", {
                if let Some(turn) = &self.turn {
                    let mut lst = vec![];
                    for item in turn.uris.iter().cloned().enumerate() {
                        let (_, uri): (usize, String) = item;
                        lst.push(uri);
                    }
                    &lst.join(", ")
                } else {
                    "unset"
                }
            }),
            ("Well-known server name", self.well_known.server.as_str()),
            ("Well-known client URL", &self.well_known.client),
        ];

        let mut msg: String = "Active config values:\n\n".to_owned();

        for line in lines.into_iter().enumerate() {
            msg += &format!("{}: {}\n", line.1.0, line.1.1);
        }

        write!(f, "{msg}")
    }
}

fn false_fn() -> bool {
    false
}

fn true_fn() -> bool {
    true
}

fn default_address() -> IpAddr {
    Ipv4Addr::LOCALHOST.into()
}

fn default_port() -> u16 {
    8000
}

fn default_db_cache_capacity_mb() -> f64 {
    300.0
}

fn default_conduit_cache_capacity_modifier() -> f64 {
    1.0
}

fn default_rocksdb_max_open_files() -> i32 {
    1000
}

fn default_pdu_cache_capacity() -> u32 {
    150_000
}

fn default_cleanup_second_interval() -> u32 {
    60 // every minute
}

fn default_max_request_size() -> u32 {
    20 * 1024 * 1024 // Default to 20 MB
}

fn default_max_concurrent_requests() -> u16 {
    100
}

fn default_max_fetch_prev_events() -> u16 {
    100_u16
}

fn default_trusted_servers() -> Vec<TrustedServer> {
    vec![TrustedServer::Server(
        OwnedServerName::try_from("matrix.org").unwrap(),
    )]
}

fn default_log() -> String {
    "warn,state_res=warn,_=off".to_owned()
}

fn default_database_backend() -> DatabaseBackend {
    #[cfg(feature = "turso")]
    {
        DatabaseBackend::Turso
    }
    #[cfg(all(not(feature = "turso"), feature = "rocksdb"))]
    {
        DatabaseBackend::RocksDB
    }
    #[cfg(all(
        not(feature = "turso"),
        not(feature = "rocksdb"),
        feature = "sqlite"
    ))]
    {
        DatabaseBackend::SQLite
    }
    #[cfg(all(
        not(feature = "turso"),
        not(feature = "rocksdb"),
        not(feature = "sqlite")
    ))]
    {
        DatabaseBackend::RocksDB
    }
}

fn default_database_path() -> String {
    "/var/lib/matrix-conduit".to_owned()
}

fn default_turn_ttl() -> u64 {
    60 * 60 * 24
}

fn default_openid_token_ttl() -> u64 {
    60 * 60
}

// I know, it's a great name
pub fn default_default_room_version() -> RoomVersionId {
    RoomVersionId::V12
}

fn default_s3_duration() -> u64 {
    30
}

fn default_ignored_keys() -> Vec<VerifyKey> {
    vec![VerifyKey::new(Base64::new(
        // Compromised Element Server Suite (ESS) signing key:
        //
        // https://github.com/element-hq/ess-helm/security/advisories/GHSA-qwcj-h6m8-vp6q
        b"l/O9hxMVKB6Lg+3Hqf0FQQZhVESQcMzbPN1Cz2nM3og".to_vec(),
    ))]
}
