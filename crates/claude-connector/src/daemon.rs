//! The claude-connector's configuration document and its serve verb. One typed
//! CultCache record owns every bound and path the backend and the serve loop
//! run with; nothing in the connector's environment, flags or JSON can change
//! them. Validation errors name a field and never echo a value.

use std::collections::BTreeSet;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cultcache_rs::{CultCache, DatabaseEntry, SingleFileMessagePackBackingStore};
use model_connector::{
    CallerAdmission, CallerConfig, LeaseScope, MIN_PAYLOAD_BYTES, ProviderBackend, ProviderRoutes,
    ServeError, ServeLimits, ServiceError, TransportService, load_admissions, serve_service,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::backend::readiness;
#[cfg(target_os = "linux")]
use crate::lease::{LeaseHolder, LeaseLimits, serve_leases, user_uid};
#[cfg(target_os = "linux")]
use crate::unit::SystemdUnits;
#[cfg(unix)]
use crate::meter;
use crate::{
    ClaudeAuth, ClaudeCodeBackend, ClaudeCodeConfig, ClaudeCodeLimits, CredentialTokenSource,
    MessagesBackend, MessagesConfig, StderrSink,
};

const CONFIG_KEY: &str = "runtime";
const MODEL_PREFIX: &str = "claude-";

/// A unix account that may lease the subscription token, the provider and full
/// systemd unit its process must run in, its exclusivity scope, and the
/// configured caller whose name its leases carry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseHolderConfig {
    pub unix_user: String,
    pub caller_id: String,
    pub provider: String,
    pub unit: String,
    /// Exclusivity scope of this holder's leases: one per caller or one per
    /// unit invocation.
    pub scope: LeaseScope,
}

#[derive(Clone, Debug, PartialEq, Eq, DatabaseEntry)]
#[cultcache(type = "gamecult.model_connector.claude_connector_config.v2")]
pub struct ClaudeConnectorConfig {
    /// A loopback socket address.
    #[cultcache(key = 0)]
    pub listen: String,
    #[cultcache(key = 1)]
    pub replay_store: PathBuf,
    #[cultcache(key = 2)]
    pub claude_binary: PathBuf,
    #[cultcache(key = 3)]
    pub claude_binary_sha256: [u8; 32],
    #[cultcache(key = 4)]
    pub work_dir: PathBuf,
    #[cultcache(key = 5)]
    pub config_dir: PathBuf,
    /// Where each call's system prompt is staged: a directory the connector
    /// owns, mode 0700.
    #[cultcache(key = 6)]
    pub prompt_dir: PathBuf,
    #[cultcache(key = 7)]
    pub instance: String,
    /// The name of the systemd credential that holds the child's token.
    #[cultcache(key = 8)]
    pub token_credential: String,
    #[cultcache(key = 9)]
    pub deadline_ms: u64,
    #[cultcache(key = 10)]
    pub max_line_bytes: usize,
    #[cultcache(key = 11)]
    pub max_total_bytes: usize,
    #[cultcache(key = 12)]
    pub stderr_tail_bytes: usize,
    #[cultcache(key = 13)]
    pub max_frame_bytes: usize,
    #[cultcache(key = 14)]
    pub max_connections: usize,
    #[cultcache(key = 15)]
    pub socket_timeout_ms: u64,
    #[cultcache(key = 16)]
    pub max_expiry_skew_ms: u64,
    /// Every caller of this connector: its own connection key and epoch, models,
    /// concurrency, payload and output bounds.
    /// Ids are unique. Handles are bound to the caller that was given them.
    #[cultcache(key = 17)]
    pub callers: Vec<CallerConfig>,
    /// Where the credential lease socket is bound (a systemd RuntimeDirectory),
    /// or none when this connector lends no token.
    #[cultcache(key = 19)]
    pub lease_socket: Option<PathBuf>,
    /// The accounts allowed to lease, each bound to a configured caller.
    /// Empty exactly when `lease_socket` is none.
    #[cultcache(key = 20)]
    pub lease_holders: Vec<LeaseHolderConfig>,
    /// The furthest a lease's expiry may lie from now.
    #[cultcache(key = 21)]
    pub lease_max_ms: u64,
    /// The name of the systemd credential that holds the handle secret (at
    /// least 32 bytes), the key every handle is authenticated with.
    #[cultcache(key = 22)]
    pub handle_secret_credential: String,
    /// Which credential `token_credential` holds: the subscription token, or an
    /// Anthropic API key. A document written before this field existed is refused at
    /// load (the canonical-form check): the installer authors the document again.
    #[cultcache(key = 23)]
    pub auth: ClaudeAuth,
}

/// A refusal. It names the field or stage that failed and nothing the
/// operator or the file typed.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid configuration field {0}")]
    Invalid(&'static str),
    #[error("the configuration store could not be read as a claude connector document")]
    Store,
    #[error("the prompt directory is not a directory owned by this process with mode 0700")]
    PromptDir,
    #[error("the listener could not be bound")]
    Listen,
    /// Something the document names exists but cannot be used now.
    #[error("the configured {0} cannot be used")]
    Unusable(&'static str),
    /// The serve loop failed after it started.
    #[error("the serve loop failed at {0}")]
    Serving(&'static str),
}

/// The kit's serve errors carry stored paths, ids and numbers; none of that
/// text is shown. Each maps to the configuration field or stage it names.
impl From<ServeError> for ConfigError {
    fn from(error: ServeError) -> Self {
        match error {
            ServeError::InvalidConfig(field) | ServeError::BackendUnready(field) => {
                Self::Unusable(field)
            }
            ServeError::FrameBound { .. } => Self::Invalid("max_frame_bytes"),
            ServeError::ConnectionKey(_) => Self::Unusable("connection_key_file"),
            ServeError::Service(error) => match error {
                ServiceError::ReplayStore(_) => Self::Unusable("replay_store"),
                ServiceError::InvalidAdmission
                | ServiceError::DuplicateCaller
                | ServiceError::SharedCallerKey => Self::Invalid("callers"),
                _ => Self::Serving("service"),
            },
            ServeError::ServicePoisoned => Self::Serving("service"),
            ServeError::Listen(_) => Self::Serving("listener"),
            ServeError::Thread(_) | ServeError::Connection(_) => Self::Serving("connection"),
            ServeError::FrameSize | ServeError::FrameEncoding => Self::Serving("frame"),
            ServeError::Clock => Self::Serving("clock"),
        }
    }
}

impl ClaudeConnectorConfig {
    /// The one validation: `config init`, `config check` and `serve` all pass
    /// through it. Returns the listen address.
    pub fn validate(&self) -> Result<SocketAddr, ConfigError> {
        let listen = self
            .listen
            .parse::<SocketAddr>()
            .ok()
            .filter(|address| address.ip().is_loopback())
            .ok_or(ConfigError::Invalid("listen"))?;
        let paths = [
            ("replay_store", &self.replay_store),
            ("claude_binary", &self.claude_binary),
            ("work_dir", &self.work_dir),
            ("config_dir", &self.config_dir),
            ("prompt_dir", &self.prompt_dir),
        ];
        for (field, path) in paths {
            if !path.is_absolute() {
                return Err(ConfigError::Invalid(field));
            }
        }
        if self.claude_binary_sha256 == [0; 32] {
            return Err(ConfigError::Invalid("claude_binary_sha256"));
        }
        if !is_trimmed_nonempty(&self.instance) {
            return Err(ConfigError::Invalid("instance"));
        }
        if !is_credential_name(&self.token_credential) {
            return Err(ConfigError::Invalid("token_credential"));
        }
        if !is_credential_name(&self.handle_secret_credential)
            || self.handle_secret_credential == self.token_credential
        {
            return Err(ConfigError::Invalid("handle_secret_credential"));
        }
        if self.deadline_ms == 0
            || self.max_line_bytes == 0
            || self.max_total_bytes < self.max_line_bytes
            || self.stderr_tail_bytes == 0
        {
            return Err(ConfigError::Invalid("child limits"));
        }
        if self.max_frame_bytes == 0
            || self.max_connections == 0
            || self.socket_timeout_ms == 0
            || self.max_expiry_skew_ms == 0
        {
            return Err(ConfigError::Invalid("serve limits"));
        }
        if self.callers.is_empty() {
            return Err(ConfigError::Invalid("callers"));
        }
        let mut ids = BTreeSet::new();
        for caller in &self.callers {
            if !is_trimmed_nonempty(&caller.caller_runtime_id) {
                return Err(ConfigError::Invalid("caller_runtime_id"));
            }
            if !ids.insert(caller.caller_runtime_id.as_str()) {
                return Err(ConfigError::Invalid("callers"));
            }
            if !caller.connection_key_file.is_absolute() {
                return Err(ConfigError::Invalid("connection_key_file"));
            }
            if caller.connection_key_epoch == 0 {
                return Err(ConfigError::Invalid("connection_key_epoch"));
            }
            if caller.max_concurrent_requests == 0
                || caller.max_payload_bytes < MIN_PAYLOAD_BYTES
                || caller.max_output_tokens == 0
            {
                return Err(ConfigError::Invalid("caller bounds"));
            }
            if caller.allowed_models.is_empty() {
                return Err(ConfigError::Invalid("allowed_models"));
            }
            let mut seen = BTreeSet::new();
            for model in &caller.allowed_models {
                if !has_model_id_form(model) || !seen.insert(model.as_str()) {
                    return Err(ConfigError::Invalid("allowed_models"));
                }
            }
        }
        self.validate_leases()?;
        Ok(listen)
    }

    fn validate_leases(&self) -> Result<(), ConfigError> {
        // A key has no plan and is never lent: no lease socket, no lease row, whatever else the
        // document says. Callers use their own connection keys and need neither.
        if self.auth == ClaudeAuth::ApiKey
            && (self.lease_socket.is_some() || !self.lease_holders.is_empty())
        {
            return Err(ConfigError::Invalid("auth"));
        }
        let Some(socket) = &self.lease_socket else {
            return if self.lease_holders.is_empty() {
                Ok(())
            } else {
                Err(ConfigError::Invalid("lease_holders"))
            };
        };
        if !socket.is_absolute() {
            return Err(ConfigError::Invalid("lease_socket"));
        }
        if self.lease_max_ms == 0 {
            return Err(ConfigError::Invalid("lease_max_ms"));
        }
        let mut users = BTreeSet::new();
        if self.lease_holders.is_empty()
            || !self.lease_holders.iter().all(|lease| {
                is_trimmed_nonempty(&lease.unix_user)
                    && self
                        .callers
                        .iter()
                        .any(|caller| caller.caller_runtime_id == lease.caller_id)
                    && lease.provider == crate::config::PROVIDER
                    && is_systemd_unit_name(&lease.unit)
                    && users.insert(lease.unix_user.as_str())
            })
        {
            return Err(ConfigError::Invalid("lease_holders"));
        }
        Ok(())
    }

    fn backend_config(&self) -> ClaudeCodeConfig {
        ClaudeCodeConfig {
            claude_binary: self.claude_binary.clone(),
            claude_binary_sha256: self.claude_binary_sha256,
            work_dir: self.work_dir.clone(),
            config_dir: self.config_dir.clone(),
            prompt_dir: self.prompt_dir.clone(),
            token_credential: self.token_credential.clone(),
            handle_secret_credential: self.handle_secret_credential.clone(),
            instance: self.instance.clone(),
            limits: ClaudeCodeLimits {
                deadline: Duration::from_millis(self.deadline_ms),
                max_line_bytes: self.max_line_bytes,
                max_total_bytes: self.max_total_bytes,
                stderr_tail_bytes: self.stderr_tail_bytes,
            },
        }
    }

    fn messages_config(&self) -> MessagesConfig {
        MessagesConfig {
            key_credential: self.token_credential.clone(),
            deadline: Duration::from_millis(self.deadline_ms),
            max_response_bytes: self.max_total_bytes,
        }
    }

    fn serve_limits(&self) -> ServeLimits {
        ServeLimits {
            max_frame_bytes: self.max_frame_bytes,
            max_connections: self.max_connections,
            socket_timeout_ms: self.socket_timeout_ms,
            max_expiry_skew_ms: self.max_expiry_skew_ms,
        }
    }
}

/// A systemd service unit name: `name.service` or `name@instance.service`.
fn is_systemd_unit_name(text: &str) -> bool {
    if text.len() > 256 {
        return false;
    }
    let Some(stem) = text.strip_suffix(".service") else {
        return false;
    };
    let valid_part = |part: &str| {
        !part.is_empty()
            && !part.starts_with('.')
            && !part.ends_with('.')
            && !part.contains("..")
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    };
    match stem.split_once('@') {
        Some((name, instance)) => {
            !instance.contains('@') && valid_part(name) && valid_part(instance)
        }
        None => valid_part(stem),
    }
}

fn is_trimmed_nonempty(text: &str) -> bool {
    !text.is_empty() && text.trim() == text
}

/// The loose shape of a model id, only to catch typos:
/// `claude-<family>-<major>`, then an optional `-<minor>` and an optional
/// `-YYYYMMDD`, the family lowercase letters. No shape can tell an alias from
/// a canonical id, so the known list is `allowed_models` itself; an alias that slips in fails its first
/// call, when the stream's `init.model` differs from the request.
fn has_model_id_form(model: &str) -> bool {
    let Some(rest) = model.strip_prefix(MODEL_PREFIX) else {
        return false;
    };
    let digits = |part: &str, most: usize| {
        (1..=most).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_digit())
    };
    let date = |part: &str| part.len() == 8 && digits(part, 8);
    let mut parts = rest.split('-');
    let family = parts.next().unwrap_or("");
    let tail: Vec<&str> = parts.collect();
    let Some((major, after)) = tail.split_first() else {
        return false;
    };
    let after_ok = match after {
        [] => true,
        [one] => digits(one, 2) || date(one),
        [minor, last] => digits(minor, 2) && date(last),
        _ => false,
    };
    !family.is_empty()
        && family.bytes().all(|byte| byte.is_ascii_lowercase())
        && digits(major, 2)
        && after_ok
}

/// One file name under `$CREDENTIALS_DIRECTORY`, never a path.
fn is_credential_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))
}

/// Reads the document without writing: a shared snapshot of exactly one
/// record, with the exact key, type and schema id, in canonical positional
/// MessagePack, then validated.
pub fn load_config(path: &Path) -> Result<ClaudeConnectorConfig, ConfigError> {
    let store = SingleFileMessagePackBackingStore::new(path);
    let config = store
        .with_read_only_shared_snapshot(|entries| {
            let [envelope] = entries.as_slice() else {
                anyhow::bail!("not exactly one record");
            };
            if envelope.key != CONFIG_KEY
                || envelope.r#type != ClaudeConnectorConfig::TYPE
                || envelope.schema_id.as_deref() != Some(ClaudeConnectorConfig::TYPE)
            {
                anyhow::bail!("wrong typed envelope");
            }
            let config: ClaudeConnectorConfig = rmp_serde::from_slice(&envelope.payload)?;
            if rmp_serde::to_vec(&config)? != envelope.payload {
                anyhow::bail!("not canonical positional MessagePack");
            }
            Ok(config)
        })
        .map_err(|_| ConfigError::Store)?;
    config.validate()?;
    Ok(config)
}

/// Validates, then writes the document as the store's only record.
pub fn write_config(path: &Path, config: &ClaudeConnectorConfig) -> Result<(), ConfigError> {
    config.validate()?;
    let mut cache = CultCache::new();
    cache
        .register_entry_type::<ClaudeConnectorConfig>()
        .map_err(|_| ConfigError::Store)?;
    cache
        .add_generic_backing_store(SingleFileMessagePackBackingStore::new(path))
        .map_err(|_| ConfigError::Store)?;
    cache
        .pull_all_backing_stores()
        .map_err(|_| ConfigError::Store)?;
    cache
        .put(CONFIG_KEY, config)
        .map_err(|_| ConfigError::Store)?;
    Ok(())
}

/// The prompt directory holds every system prompt in flight: it must be a
/// real directory (not a link) that this process owns and nobody else can
/// enter.
#[cfg(unix)]
pub fn check_prompt_dir(dir: &Path) -> Result<(), ConfigError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let metadata = std::fs::symlink_metadata(dir).map_err(|_| ConfigError::PromptDir)?;
    // SAFETY: geteuid has no preconditions and cannot fail.
    let uid = unsafe { libc::geteuid() };
    if !metadata.is_dir()
        || metadata.uid() != uid
        || metadata.permissions().mode() & 0o7777 != 0o700
    {
        return Err(ConfigError::PromptDir);
    }
    Ok(())
}

/// The child's stderr is the log's business by size only: its bytes are never
/// written anywhere the connector controls.
struct LogSink<W>(std::sync::Mutex<W>);

impl<W: std::io::Write + Send> StderrSink for LogSink<W> {
    fn stderr_tail(&self, tail: &[u8]) {
        if let Ok(mut log) = self.0.lock() {
            let _ = writeln!(log, "claude-connector: child stderr, {} bytes", tail.len());
        }
    }
}

/// Everything `serve` needs true before it binds, in one place so that
/// `config check` passes exactly what `serve` will start: the prompt
/// directory, the other directories, the credential, the pin, the connection
/// key and the frame and connection bounds. Returns the admitted callers.
fn readiness_of(config: &ClaudeConnectorConfig) -> Result<Vec<CallerAdmission>, ConfigError> {
    config.validate()?;
    let admissions = load_admissions(&config.callers)?;
    config.serve_limits().validate(&admissions)?;
    match config.auth {
        // The CLI is never spawned on a key: its binary, directories and
        // handle secret are not this backend's, only the key is.
        ClaudeAuth::ApiKey => MessagesBackend::new(config.messages_config())
            .ready()
            .map_err(ConfigError::Unusable)?,
        ClaudeAuth::OAuthToken => {
            #[cfg(unix)]
            check_prompt_dir(&config.prompt_dir)?;
            let backend = config.backend_config();
            readiness(
                &backend,
                &CredentialTokenSource::from_environment(backend.token_credential.clone()),
                &CredentialTokenSource::from_environment(backend.handle_secret_credential.clone())
                    .for_field("handle_secret_credential"),
            )
            .map_err(ConfigError::Unusable)?;
        }
    }
    if config.lease_socket.is_some() {
        lease_holders_of(config)?;
    }
    Ok(admissions)
}

/// The accounts allowed to lease, resolved to the uids the kernel will report
/// for their connections. An account the system does not have is not ready.
#[cfg(target_os = "linux")]
fn lease_holders_of(config: &ClaudeConnectorConfig) -> Result<Vec<LeaseHolder>, ConfigError> {
    config
        .lease_holders
        .iter()
        .map(|lease| {
            user_uid(&lease.unix_user)
                .map(|uid| LeaseHolder {
                    uid,
                    caller_id: lease.caller_id.clone(),
                    provider: lease.provider.clone(),
                    unit: lease.unit.clone(),
                    scope: lease.scope,
                })
                .ok_or(ConfigError::Unusable("lease_holders"))
        })
        .collect()
}

/// Peer credentials identify a lease holder only on Linux.
#[cfg(not(target_os = "linux"))]
fn lease_holders_of(_: &ClaudeConnectorConfig) -> Result<(), ConfigError> {
    Err(ConfigError::Unusable("lease_socket"))
}

/// Binds the lease socket (mode 0660; the unit's RuntimeDirectory and group
/// decide who can reach it, and the kernel's peer uid decides who may lease)
/// and serves it beside the RUDP loop. The lease listener is half of the
/// connector: if it stops, so does the process.
#[cfg(target_os = "linux")]
fn start_leases(
    config: &ClaudeConnectorConfig,
    socket: &Path,
    service: Arc<Mutex<TransportService>>,
    quota: Arc<crate::QuotaCell>,
) -> Result<(), ConfigError> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use std::os::unix::net::UnixListener;

    let holders = lease_holders_of(config)?;
    // A socket a previous run left is replaced; anything else at the path is not ours.
    if std::fs::symlink_metadata(socket).is_ok_and(|found| found.file_type().is_socket()) {
        let _ = std::fs::remove_file(socket);
    }
    let listener = UnixListener::bind(socket).map_err(|_| ConfigError::Listen)?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o660))
        .map_err(|_| ConfigError::Listen)?;
    let limits = LeaseLimits {
        socket_timeout: Duration::from_millis(config.socket_timeout_ms),
        max_lease_ms: config.lease_max_ms,
        max_connections: config.max_connections,
    };
    let tokens = Arc::new(CredentialTokenSource::from_environment(
        config.token_credential.clone(),
    ));
    std::thread::Builder::new()
        .name("claude-lease-listener".to_string())
        .spawn(move || {
            let _ = serve_leases(
                &listener,
                holders,
                limits,
                service,
                quota,
                tokens,
                Arc::new(SystemdUnits::system()),
            );
            eprintln!("claude-connector: the lease listener stopped");
            std::process::exit(1);
        })
        .map_err(|_| ConfigError::Serving("lease listener"))?;
    Ok(())
}

/// Whether `serve` would start with this document and this environment.
pub fn check_ready(config: &ClaudeConnectorConfig) -> Result<(), ConfigError> {
    readiness_of(config).map(drop)
}

/// Loads the document and serves until the listener fails.
#[cfg(unix)]
pub fn serve_config(path: &Path) -> Result<(), ConfigError> {
    serve_config_with(path, |_| ())
}

/// Maps every caller's allowed model to the provider tag selected by
/// `config.auth`. Cut 2 replaces this with the v3 `providers` and `models` tables.
#[cfg(any(unix, test))]
fn routes_for(config: &ClaudeConnectorConfig) -> Result<ProviderRoutes, ConfigError> {
    let provider = match config.auth {
        ClaudeAuth::OAuthToken => crate::config::PROVIDER,
        ClaudeAuth::ApiKey => crate::messages::PROVIDER,
    };
    ProviderRoutes::new(
        config
            .callers
            .iter()
            .flat_map(|caller| caller.allowed_models.iter())
            .map(|model| (model.clone(), provider.to_string())),
    )
    .map_err(|error| ConfigError::from(ServeError::Service(error)))
}

/// [`serve_config`] handing the quota cell to `started` once the meter runs:
/// a test stands in for lease requests only through here.
#[cfg(unix)]
fn serve_config_with(
    path: &Path,
    started: impl FnOnce(&Arc<crate::QuotaCell>),
) -> Result<(), ConfigError> {
    let config = load_config(path)?;
    let admissions = readiness_of(&config)?;
    let listen = config.validate()?;
    let routes = routes_for(&config)?;
    // The CLI backend on a subscription token, the Messages backend on a key.
    let claude = (config.auth == ClaudeAuth::OAuthToken).then(|| {
        Arc::new(ClaudeCodeBackend::new(
            config.backend_config(),
            Box::new(LogSink(std::sync::Mutex::new(std::io::stderr()))),
        ))
    });
    let backend: Arc<dyn ProviderBackend> = match &claude {
        Some(claude) => claude.clone(),
        None => Arc::new(MessagesBackend::new(config.messages_config())),
    };
    let listener = TcpListener::bind(listen).map_err(|_| ConfigError::Listen)?;
    let service = Arc::new(Mutex::new(
        TransportService::open(
            &config.replay_store,
            routes,
            admissions,
            config.max_expiry_skew_ms,
        )
        .map_err(|error| ConfigError::from(ServeError::Service(error)))?,
    ));
    // The meter is running before the first lease can ask, so that lease can
    // wait for its first read. An API key has no subscription plan to read:
    // no meter runs, the cell stays empty, and no lease waits for it.
    let quota = claude
        .as_ref()
        .map_or_else(|| Arc::new(crate::QuotaCell::new()), |claude| claude.quota());
    if let Some(claude) = &claude {
        meter::start(quota.clone(), Box::new(claude.clone()))
            .map_err(|_| ConfigError::Serving("meter"))?;
    }
    started(&quota);
    #[cfg(target_os = "linux")]
    if let Some(socket) = &config.lease_socket {
        start_leases(&config, socket, service.clone(), quota.clone())?;
    }
    serve_service(listener, config.serve_limits(), service, backend)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use sha2::Digest;

    use super::*;

    /// A log that a test can read back.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// `serve` starts the meter beside the listener, wired to the backend's own
    /// cell: it makes no call while nobody asks, and once a lease is asked for
    /// it runs the claude binary and serve stays up. The binary is a script
    /// that replays a real captured call.
    #[cfg(unix)]
    #[test]
    fn serve_config_starts_the_meter_and_stays_up() {
        use std::os::unix::fs::PermissionsExt;

        const CALL: &str = include_str!("../tests/fixtures/claude-2.1.312-meter-call.jsonl");
        let dir =
            std::env::temp_dir().join(format!("claude-connector-serve-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let at = |name: &str| dir.join(name);
        for sub in ["work", "home", "prompts", "credentials"] {
            std::fs::create_dir_all(at(sub)).unwrap();
        }
        std::fs::set_permissions(at("prompts"), std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(at("call.jsonl"), CALL).unwrap();
        let script = format!(
            "#!/bin/sh\ncat > /dev/null\necho spawned >> '{}'\ncat '{}'\n",
            at("spawned").display(),
            at("call.jsonl").display()
        );
        std::fs::write(at("claude"), &script).unwrap();
        std::fs::set_permissions(at("claude"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(at("caller.key"), "k".repeat(48)).unwrap();
        std::fs::write(at("credentials/claude-token"), "sk-ant-oat01-fake-token").unwrap();
        std::fs::write(at("credentials/claude-handle-secret"), "s".repeat(48)).unwrap();
        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: at("replay.cc"),
            claude_binary: at("claude"),
            claude_binary_sha256: sha2::Sha256::digest(script.as_bytes()).into(),
            work_dir: at("work"),
            config_dir: at("home"),
            prompt_dir: at("prompts"),
            instance: "persona-a".to_string(),
            token_credential: "claude-token".to_string(),
            handle_secret_credential: "claude-handle-secret".to_string(),
            auth: ClaudeAuth::OAuthToken,
            deadline_ms: 600_000,
            max_line_bytes: 4 << 20,
            max_total_bytes: 64 << 20,
            stderr_tail_bytes: 8192,
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            callers: vec![CallerConfig {
                caller_runtime_id: "persona-a-caller".to_string(),
                connection_key_file: at("caller.key"),
                connection_key_epoch: 1,
                allowed_models: vec!["claude-haiku-5-5".to_string()],
                max_concurrent_requests: 4,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 32_768,
            }],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };
        write_config(&at("connector.cc"), &config).unwrap();
        // SAFETY: set once, to a directory only this test reads, before the
        // serve thread it starts.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", at("credentials")) };

        let path = at("connector.cc");
        let lease = std::sync::Arc::new(std::sync::Mutex::new(None));
        let held_quota = lease.clone();
        let served = std::thread::spawn(move || {
            serve_config_with(&path, |cell| {
                *held_quota.lock().unwrap() = Some(cell.clone());
            })
        });

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let cell = loop {
            if let Some(cell) = lease.lock().unwrap().clone() {
                break cell;
            }
            assert!(std::time::Instant::now() < deadline, "serve never started");
            std::thread::sleep(Duration::from_millis(20));
        };
        std::thread::sleep(Duration::from_millis(500));
        assert!(!at("spawned").exists(), "an idle deployment spends nothing");
        let _lease = cell.asking();

        while !at("spawned").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the meter never ran the claude binary"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(!served.is_finished(), "serve returned after starting the meter");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn serve_errors_name_a_field_or_stage_and_never_a_stored_value() {
        const CANARY: &str = "canary-path-8e2a";
        let io = || std::io::Error::other(CANARY);
        let cases: Vec<(ServeError, &str)> = vec![
            (ServeError::InvalidConfig("callers"), "callers"),
            (ServeError::BackendUnready("work_dir"), "work_dir"),
            (
                ServeError::FrameBound {
                    max_frame_bytes: 4099,
                    payload_bytes: 4096,
                    needed_frame_bytes: 9999,
                },
                "max_frame_bytes",
            ),
            (ServeError::ConnectionKey(io()), "connection_key_file"),
            (
                ServeError::Service(ServiceError::ReplayStore(format!("{CANARY}/replay.cc"))),
                "replay_store",
            ),
            (
                ServeError::Service(ServiceError::InvalidAdmission),
                "callers",
            ),
            (
                ServeError::Service(ServiceError::DuplicateCaller),
                "callers",
            ),
            (
                ServeError::Service(ServiceError::SharedCallerKey),
                "callers",
            ),
            (ServeError::Listen(io()), "listener"),
        ];
        for (error, field) in cases {
            let shown = ConfigError::from(error);
            let text = format!("{shown} {shown:?}");
            assert!(text.contains(field), "{text}");
            for stored in [CANARY, "4099", "9999", "replay.cc"] {
                assert!(!text.contains(stored), "{text}");
            }
        }
    }

    #[test]
    fn the_log_gets_the_size_of_the_childs_stderr_and_never_its_bytes() {
        let log = Captured::default();
        let sink = LogSink(Mutex::new(log.clone()));
        sink.stderr_tail(b"canary-stderr-text, 22 bytes");
        let written = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            written,
            "claude-connector: child stderr, 28 bytes
"
        );
        assert!(!written.contains("canary"));
    }

    #[test]
    fn systemd_unit_names_allow_plain_and_instanced_services_only() {
        assert!(is_systemd_unit_name("agent.service"));
        assert!(is_systemd_unit_name("agent@alice.service"));
        assert!(is_systemd_unit_name("foo.bar@baz-1_2.service"));
        let max_len = format!("{}.service", "a".repeat(256 - ".service".len()));
        assert_eq!(max_len.len(), 256);
        assert!(is_systemd_unit_name(&max_len));

        let too_long = format!("{}.service", "a".repeat(257 - ".service".len()));
        for bad in [
            "agent@.service",
            "@a.service",
            "a@b@c.service",
            ".service",
            "agent",
            "a/b.service",
            "a..b.service",
            ".a.service",
            "a.@b.service",
            "a@.b.service",
            "a b.service",
            too_long.as_str(),
        ] {
            assert!(!is_systemd_unit_name(bad), "unexpectedly accepted {bad:?}");
        }
    }

    #[test]
    fn routes_for_maps_all_allowed_models_to_configured_provider() {
        let caller_with = |id: &str, models: &[&str]| CallerConfig {
            caller_runtime_id: id.to_string(),
            connection_key_file: PathBuf::from("/tmp/caller.key"),
            connection_key_epoch: 1,
            allowed_models: models.iter().map(|model| (*model).to_string()).collect(),
            max_concurrent_requests: 2,
            max_payload_bytes: MIN_PAYLOAD_BYTES,
            max_output_tokens: 4_096,
        };
        let mut config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: PathBuf::from("/tmp/replay.cc"),
            claude_binary: PathBuf::from("/tmp/claude"),
            claude_binary_sha256: [1; 32],
            work_dir: PathBuf::from("/tmp/work"),
            config_dir: PathBuf::from("/tmp/home"),
            prompt_dir: PathBuf::from("/tmp/prompts"),
            instance: "persona-a".to_string(),
            token_credential: "claude-token".to_string(),
            handle_secret_credential: "claude-handle-secret".to_string(),
            auth: ClaudeAuth::OAuthToken,
            deadline_ms: 600_000,
            max_line_bytes: 4 << 20,
            max_total_bytes: 64 << 20,
            stderr_tail_bytes: 8_192,
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            callers: vec![
                caller_with("caller-a", &["claude-haiku-5-5", "claude-sonnet-5-5"]),
                caller_with("caller-b", &["claude-sonnet-5-5", "claude-opus-5-1"]),
            ],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };

        let oauth_routes = routes_for(&config).unwrap();
        for model in ["claude-haiku-5-5", "claude-sonnet-5-5", "claude-opus-5-1"] {
            assert_eq!(
                oauth_routes.provider_for(model),
                Some(crate::config::PROVIDER)
            );
        }
        assert_eq!(oauth_routes.provider_for("unlisted-model"), None);

        config.auth = ClaudeAuth::ApiKey;
        let api_routes = routes_for(&config).unwrap();
        for model in ["claude-haiku-5-5", "claude-sonnet-5-5", "claude-opus-5-1"] {
            assert_eq!(
                api_routes.provider_for(model),
                Some(crate::messages::PROVIDER)
            );
        }
        assert_eq!(api_routes.provider_for("unlisted-model"), None);
    }

    #[cfg(unix)]
    mod prompt_dir {
        use std::os::unix::fs::{PermissionsExt, chown, symlink};
        use std::path::PathBuf;

        use super::super::check_prompt_dir;

        struct Dir(PathBuf);

        impl Dir {
            fn new(name: &str) -> Self {
                let path = std::env::temp_dir()
                    .join(format!("claude-prompt-dir-{}-{name}", std::process::id()));
                let _ = std::fs::remove_dir_all(&path);
                std::fs::create_dir_all(&path).unwrap();
                Self(path)
            }
            fn mode(&self, mode: u32) {
                std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(mode)).unwrap();
            }
        }

        impl Drop for Dir {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        #[test]
        fn only_mode_0700_passes() {
            let dir = Dir::new("modes");
            dir.mode(0o700);
            assert!(check_prompt_dir(&dir.0).is_ok());
            // Each of these leaves the owner able to enter, or adds a bit
            // beyond the owner's three; all are refused.
            for mode in [
                0o500, 0o300, 0o100, 0o600, 0o770, 0o707, 0o750, 0o755, 0o1700, 0o2700, 0o4700,
            ] {
                dir.mode(mode);
                assert!(check_prompt_dir(&dir.0).is_err(), "{mode:o}");
            }
        }

        #[test]
        fn a_link_to_a_good_directory_is_refused() {
            let dir = Dir::new("link-target");
            dir.mode(0o700);
            let link =
                std::env::temp_dir().join(format!("claude-prompt-dir-{}-link", std::process::id()));
            let _ = std::fs::remove_file(&link);
            symlink(&dir.0, &link).unwrap();
            let refused = check_prompt_dir(&link).is_err();
            std::fs::remove_file(&link).unwrap();
            assert!(refused);
        }

        #[test]
        fn a_directory_owned_by_another_user_is_refused() {
            // SAFETY: geteuid has no preconditions and cannot fail.
            if unsafe { libc::geteuid() } != 0 {
                eprintln!("skipped: only root can give a directory away");
                return;
            }
            let dir = Dir::new("owner");
            dir.mode(0o700);
            assert!(check_prompt_dir(&dir.0).is_ok());
            chown(&dir.0, Some(1234), None).unwrap();
            assert!(check_prompt_dir(&dir.0).is_err());
        }
    }
}
