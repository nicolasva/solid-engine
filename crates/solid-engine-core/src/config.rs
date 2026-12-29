use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
#[derive(Default)]
pub struct Config {
    pub engine: EngineConfig,
    pub jobs: JobsConfig,
    pub limits: LimitsConfig,
    pub server: ServerConfig,
    pub storage: StorageConfig,
}

/// The three modes are never equivalent:
/// - `strict`: fsync before every acknowledgement (group commit per shard);
/// - `balanced`: claims are durable before the answer; the other operations are acknowledged before they are written, then
///   synchronized every `sync_interval_ms`. A crash of the process alone loses what the WAL writer had not written yet:
///   the loss has no guaranteed bound, and `sync_interval_ms` is not one;
/// - `memory`: no persistence.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Durability {
    Strict,
    Balanced,
    Memory,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub durability: Durability,
    pub data_dir: Option<String>,
    pub sync_interval_ms: u64,
    /// Number of WAL records of a shard that triggers a snapshot (0 = never).
    pub snapshot_every_records: u64,
    /// A single in-flight snapshot per shard (`balanced` mode): the shard does not encode a new one until
    /// the writer has finished the previous one. Disabled by default; `SOLID_ENGINE_SNAPSHOT_SINGLE_FLIGHT=1|0` takes precedence.
    pub snapshot_single_flight: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            durability: Durability::Memory,
            data_dir: None,
            sync_interval_ms: 10,
            snapshot_every_records: 100_000,
            snapshot_single_flight: false,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct EngineConfig {
    pub shards: usize,
    pub mailbox_capacity: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BackoffStrategy {
    Immediate,
    Fixed,
    Exponential,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct RetryConfig {
    pub strategy: BackoffStrategy,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
    /// Fraction (0.0..=1.0) of the delay randomly subtracted.
    pub jitter: f64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct JobsConfig {
    pub default_lease_ms: u32,
    pub max_lease_ms: u32,
    pub default_max_attempts: u32,
    pub completed_retention_ms: u64,
    pub dead_retention_ms: u64,
    pub retry: RetryConfig,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct LimitsConfig {
    pub max_payload_bytes: usize,
    /// Maximum body size of a `ClaimBatch` response or a `Dispatch` frame (header and CRC excluded).
    pub claim_response_max_bytes: usize,
    pub max_jobs_per_shard: usize,
    pub max_connections: usize,
    pub idle_timeout_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub tcp_addr: Option<String>,
    pub unix_socket: Option<String>,
    /// Permissions (octal) applied to the Unix socket, e.g. 0o600.
    pub unix_socket_mode: Option<u32>,
    /// Token required on TCP connections (AUTH). The SOLID_ENGINE_AUTH_TOKEN variable takes precedence.
    pub auth_token: Option<String>,
    /// File containing the token (first line), takes precedence over `auth_token`.
    pub auth_token_file: Option<String>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            shards: 4,
            mailbox_capacity: 4096,
        }
    }
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            strategy: BackoffStrategy::Exponential,
            base_delay_ms: 1_000,
            max_delay_ms: 3_600_000,
            jitter: 0.1,
        }
    }
}

impl Default for JobsConfig {
    fn default() -> Self {
        Self {
            default_lease_ms: 30_000,
            max_lease_ms: 3_600_000,
            default_max_attempts: 5,
            completed_retention_ms: 60_000,
            dead_retention_ms: 7 * 24 * 3_600_000,
            retry: RetryConfig::default(),
        }
    }
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_payload_bytes: 1 << 20,
            claim_response_max_bytes: DEFAULT_CLAIM_RESPONSE_MAX_BYTES,
            max_jobs_per_shard: 1_000_000,
            max_connections: 1024,
            idle_timeout_ms: 300_000,
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            tcp_addr: Some("127.0.0.1:7777".into()),
            unix_socket: None,
            unix_socket_mode: None,
            auth_token: None,
            auth_token_file: None,
        }
    }
}

pub const DEFAULT_CLAIM_RESPONSE_MAX_BYTES: usize = 8 << 20;
pub const MAX_CLAIM_RESPONSE_MAX_BYTES: usize = 32 << 20;

/// Sections that exist, and that this server cannot serve.
#[derive(Deserialize)]
struct Unserved {
    outbox: Option<serde::de::IgnoredAny>,
}

impl Config {
    pub fn from_toml(s: &str) -> Result<Self, String> {
        let unserved: Unserved = toml::from_str(s).map_err(|e| e.to_string())?;
        // Any other unknown section is ignored. This one must not be: the jobs of its sources would wait, and nobody would know why.
        if unserved.outbox.is_some() {
            return Err("[outbox]: this server cannot read any source".into());
        }
        Self::from_toml_with_sources(s)
    }

    /// Like `from_toml`, for a server that reads the section `[outbox]` itself.
    #[doc(hidden)]
    pub fn from_toml_with_sources(s: &str) -> Result<Self, String> {
        let cfg: Config = toml::from_str(s).map_err(|e| e.to_string())?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.engine.shards == 0 || self.engine.shards > u16::MAX as usize {
            return Err("engine.shards must be in 1..=65535".into());
        }
        if self.engine.mailbox_capacity == 0 {
            return Err("engine.mailbox_capacity must be > 0".into());
        }
        if self.jobs.default_lease_ms == 0 || self.jobs.default_lease_ms > self.jobs.max_lease_ms {
            return Err("jobs.default_lease_ms must be in 1..=max_lease_ms".into());
        }
        if !(0.0..=1.0).contains(&self.jobs.retry.jitter) {
            return Err("jobs.retry.jitter must be in 0.0..=1.0".into());
        }
        if self.storage.durability != Durability::Memory && self.storage.data_dir.is_none() {
            return Err("storage.data_dir is required unless durability = \"memory\"".into());
        }
        if self.storage.sync_interval_ms == 0 {
            return Err("storage.sync_interval_ms must be > 0".into());
        }
        let cap = self.limits.claim_response_max_bytes;
        if cap > MAX_CLAIM_RESPONSE_MAX_BYTES {
            return Err("limits.claim_response_max_bytes must be <= 32 MiB".into());
        }
        // A job of maximum size must always fit alone in a ClaimBatch (4 + 48 + payload).
        let single = crate::CLAIM_BODY_HEADER_BYTES
            .checked_add(crate::CLAIMED_JOB_FIXED_BYTES)
            .and_then(|h| h.checked_add(self.limits.max_payload_bytes));
        if !single.is_some_and(|n| n <= cap) {
            return Err(
                "limits.max_payload_bytes + 52 must be <= limits.claim_response_max_bytes".into(),
            );
        }
        Ok(())
    }
}
