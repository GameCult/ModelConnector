//! The claude-connector's configuration document and its serve verb. One typed
//! CultCache record owns every bound and path the backend and the serve loop
//! run with; nothing in the connector's environment, flags or JSON can change
//! them. Validation errors name a field and never echo a value.

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cultcache_rs::{CultCache, DatabaseEntry, SingleFileMessagePackBackingStore};
#[cfg(unix)]
use model_connector::ProviderBackend;
use model_connector::{
    CallerAdmission, CallerConfig, LeaseScope, MAX_IDENTITY_BYTES, MIN_PAYLOAD_BYTES,
    ProviderRoutes, ServeError, ServeLimits, ServiceError, TransportService, load_admissions,
    serve_service,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use zeroize::Zeroizing;

use crate::backend::readiness;
#[cfg(target_os = "linux")]
use crate::lease::{LeaseHolder, LeaseLimits, serve_leases, user_uid};
#[cfg(unix)]
use crate::meter;
#[cfg(target_os = "linux")]
use crate::unit::SystemdUnits;
use crate::{
    ClaudeCodeBackend, ClaudeCodeConfig, ClaudeCodeLimits, CredentialTokenSource, ModelRow,
    ProviderEntry, ProviderWire, StderrSink, TokenSource,
};
#[cfg(unix)]
use crate::{MessagesBackend, MessagesConfig};

const CONFIG_KEY: &str = "runtime";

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
#[cultcache(type = "gamecult.model_connector.connector_config.v3")]
pub struct ClaudeConnectorConfig {
    /// A loopback socket address.
    #[cultcache(key = 0)]
    pub listen: String,
    #[cultcache(key = 1)]
    pub replay_store: PathBuf,
    #[cultcache(key = 2)]
    pub max_frame_bytes: usize,
    #[cultcache(key = 3)]
    pub max_connections: usize,
    #[cultcache(key = 4)]
    pub socket_timeout_ms: u64,
    #[cultcache(key = 5)]
    pub max_expiry_skew_ms: u64,
    /// Configured upstream providers; each carries its own credential and wire parameters.
    #[cultcache(key = 6)]
    pub providers: Vec<ProviderEntry>,
    /// Caller-facing models, each routed to a configured provider.
    #[cultcache(key = 7)]
    pub models: Vec<ModelRow>,
    /// Every caller of this connector: its own connection key and epoch, models,
    /// concurrency, payload and output bounds.
    /// Ids are unique. Handles are bound to the caller that was given them.
    #[cultcache(key = 8)]
    pub callers: Vec<CallerConfig>,
    /// Where the credential lease socket is bound (a systemd RuntimeDirectory),
    /// or none when this connector lends no token.
    #[cultcache(key = 9)]
    pub lease_socket: Option<PathBuf>,
    /// The accounts allowed to lease, each bound to a configured caller.
    /// Empty exactly when `lease_socket` is none.
    #[cultcache(key = 10)]
    pub lease_holders: Vec<LeaseHolderConfig>,
    /// The furthest a lease's expiry may lie from now.
    #[cultcache(key = 11)]
    pub lease_max_ms: u64,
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
    /// A configured provider entry exists but cannot be used now.
    #[error("configured provider {id} field {field} cannot be used")]
    UnusableEntry { id: String, field: &'static str },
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
    /// The one validation: `config init`, `config add-provider`, `config add-model`,
    /// `config check`, and `serve` all pass through it. Returns the listen address.
    pub fn validate(&self) -> Result<SocketAddr, ConfigError> {
        let listen = self
            .listen
            .parse::<SocketAddr>()
            .ok()
            .filter(|address| address.ip().is_loopback())
            .ok_or(ConfigError::Invalid("listen"))?;
        if !self.replay_store.is_absolute() {
            return Err(ConfigError::Invalid("replay_store"));
        }
        if self.max_frame_bytes == 0
            || self.max_connections == 0
            || self.socket_timeout_ms == 0
            || self.max_expiry_skew_ms == 0
        {
            return Err(ConfigError::Invalid("serve limits"));
        }

        if self.providers.is_empty() {
            return Err(ConfigError::Invalid("providers"));
        }
        let mut provider_ids = BTreeSet::new();
        let mut credential_names = BTreeSet::new();
        let mut cli_provider: Option<&str> = None;
        for entry in &self.providers {
            if !is_valid_identity(&entry.id) || entry.id == "model-connector" {
                return Err(ConfigError::Invalid("provider_id"));
            }
            if !provider_ids.insert(entry.id.as_str()) {
                return Err(ConfigError::Invalid("providers"));
            }
            if let Some(credential) = &entry.credential {
                if !is_credential_name(credential) {
                    return Err(ConfigError::Invalid("credential"));
                }
                if !credential_names.insert(credential.as_str()) {
                    return Err(ConfigError::Invalid("credential"));
                }
            }
            match &entry.wire {
                ProviderWire::AnthropicMessages {
                    base_url,
                    deadline_ms,
                    max_response_bytes,
                } => {
                    let is_loopback = validate_base_url(base_url)?;
                    if !is_loopback && entry.credential.is_none() {
                        return Err(ConfigError::Invalid("credential"));
                    }
                    if *deadline_ms == 0 || *max_response_bytes == 0 {
                        return Err(ConfigError::Invalid("http limits"));
                    }
                }
                ProviderWire::OpenAiChat { .. } => {
                    return Err(ConfigError::Invalid("providers"));
                }
                ProviderWire::ClaudeCodeCli {
                    binary,
                    binary_sha256,
                    work_dir,
                    config_dir,
                    prompt_dir,
                    handle_secret_credential,
                    instance,
                    deadline_ms,
                    max_line_bytes,
                    max_total_bytes,
                    stderr_tail_bytes,
                    meter_model,
                } => {
                    if cli_provider.is_some() {
                        return Err(ConfigError::Invalid("providers"));
                    }
                    cli_provider = Some(entry.id.as_str());
                    if entry.credential.is_none() {
                        return Err(ConfigError::Invalid("credential"));
                    }
                    for (field, path) in [
                        ("claude_binary", binary),
                        ("work_dir", work_dir),
                        ("config_dir", config_dir),
                        ("prompt_dir", prompt_dir),
                    ] {
                        if !path.is_absolute() {
                            return Err(ConfigError::Invalid(field));
                        }
                    }
                    if *binary_sha256 == [0; 32] {
                        return Err(ConfigError::Invalid("claude_binary_sha256"));
                    }
                    if !is_trimmed_nonempty(instance) {
                        return Err(ConfigError::Invalid("instance"));
                    }
                    if !is_credential_name(handle_secret_credential)
                        || !credential_names.insert(handle_secret_credential.as_str())
                    {
                        return Err(ConfigError::Invalid("handle_secret_credential"));
                    }
                    if *deadline_ms == 0
                        || *max_line_bytes == 0
                        || *max_total_bytes < *max_line_bytes
                        || *stderr_tail_bytes == 0
                    {
                        return Err(ConfigError::Invalid("child limits"));
                    }
                    if let Some(model) = meter_model
                        && !is_valid_identity(model)
                    {
                        return Err(ConfigError::Invalid("meter_model"));
                    }
                }
            }
        }

        if self.models.is_empty() {
            return Err(ConfigError::Invalid("models"));
        }
        let mut model_ids = BTreeSet::new();
        for model in &self.models {
            if !is_valid_identity(&model.id) {
                return Err(ConfigError::Invalid("model_id"));
            }
            if !model_ids.insert(model.id.as_str()) {
                return Err(ConfigError::Invalid("models"));
            }
            if !provider_ids.contains(model.provider.as_str()) {
                return Err(ConfigError::Invalid("model_provider"));
            }
            if !is_trimmed_nonempty(&model.upstream) {
                return Err(ConfigError::Invalid("upstream"));
            }
            for effort in [
                &model.efforts.low,
                &model.efforts.medium,
                &model.efforts.high,
                &model.efforts.max,
            ] {
                if let Some(value) = effort
                    && !is_trimmed_nonempty(value)
                {
                    return Err(ConfigError::Invalid("efforts"));
                }
            }
            if let Some(value) = &model.unset_effort
                && !is_trimmed_nonempty(value)
            {
                return Err(ConfigError::Invalid("unset_effort"));
            }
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
                if !model_ids.contains(model.as_str()) || !seen.insert(model.as_str()) {
                    return Err(ConfigError::Invalid("allowed_models"));
                }
            }
        }
        self.validate_leases(cli_provider)?;
        Ok(listen)
    }

    fn cli_entry(&self) -> Option<&ProviderEntry> {
        self.providers
            .iter()
            .find(|entry| matches!(entry.wire, ProviderWire::ClaudeCodeCli { .. }))
    }

    fn validate_leases(&self, cli_provider: Option<&str>) -> Result<(), ConfigError> {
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
        let Some(cli_id) = cli_provider else {
            return Err(ConfigError::Invalid("lease_socket"));
        };
        let has_cli_meter_target = self.cli_entry().is_some_and(|entry| match &entry.wire {
            ProviderWire::ClaudeCodeCli { meter_model, .. } => {
                meter_model.is_some() || self.models.iter().any(|model| model.provider == cli_id)
            }
            _ => false,
        });
        if !has_cli_meter_target {
            return Err(ConfigError::Invalid("meter_model"));
        }
        let mut users = BTreeSet::new();
        if self.lease_holders.is_empty()
            || !self.lease_holders.iter().all(|lease| {
                is_trimmed_nonempty(&lease.unix_user)
                    && self
                        .callers
                        .iter()
                        .any(|caller| caller.caller_runtime_id == lease.caller_id)
                    && lease.provider == cli_id
                    && is_systemd_unit_name(&lease.unit)
                    && users.insert(lease.unix_user.as_str())
            })
        {
            return Err(ConfigError::Invalid("lease_holders"));
        }
        Ok(())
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

fn backend_config_for(entry: &ProviderEntry) -> Option<ClaudeCodeConfig> {
    let ProviderWire::ClaudeCodeCli {
        binary,
        binary_sha256,
        work_dir,
        config_dir,
        prompt_dir,
        handle_secret_credential,
        instance,
        deadline_ms,
        max_line_bytes,
        max_total_bytes,
        stderr_tail_bytes,
        ..
    } = &entry.wire
    else {
        return None;
    };
    let token_credential = entry.credential.as_ref()?.clone();
    Some(ClaudeCodeConfig {
        claude_binary: binary.clone(),
        claude_binary_sha256: *binary_sha256,
        work_dir: work_dir.clone(),
        config_dir: config_dir.clone(),
        prompt_dir: prompt_dir.clone(),
        token_credential,
        handle_secret_credential: handle_secret_credential.clone(),
        instance: instance.clone(),
        limits: ClaudeCodeLimits {
            deadline: Duration::from_millis(*deadline_ms),
            max_line_bytes: *max_line_bytes,
            max_total_bytes: *max_total_bytes,
            stderr_tail_bytes: *stderr_tail_bytes,
        },
    })
}

#[cfg(unix)]
fn messages_config_for(entry: &ProviderEntry) -> Option<MessagesConfig> {
    let ProviderWire::AnthropicMessages {
        deadline_ms,
        max_response_bytes,
        ..
    } = &entry.wire
    else {
        return None;
    };
    let key_credential = entry.credential.as_ref()?.clone();
    Some(MessagesConfig {
        key_credential,
        deadline: Duration::from_millis(*deadline_ms),
        max_response_bytes: *max_response_bytes,
    })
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

fn is_valid_identity(text: &str) -> bool {
    is_trimmed_nonempty(text) && text.len() <= MAX_IDENTITY_BYTES
}

/// Accepts `https://` URLs and loopback-IP `http://` URLs; rejects userinfo,
/// query strings, fragments, whitespace, control characters, and trailing `/`.
/// Returns `Ok(true)` when the host is a loopback `IpAddr`, `Ok(false)` otherwise.
fn validate_base_url(url: &str) -> Result<bool, ConfigError> {
    if url.is_empty()
        || url.ends_with('/')
        || url.chars().any(|c| c.is_whitespace() || c.is_control())
        || url.contains(['?', '#', '\\'])
    {
        return Err(ConfigError::Invalid("base_url"));
    }
    let (is_http, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (false, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (true, rest)
    } else {
        return Err(ConfigError::Invalid("base_url"));
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, Some(path)),
        None => (rest, None),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(ConfigError::Invalid("base_url"));
    }
    if let Some(path) = path
        && (path.is_empty() || path.split('/').any(str::is_empty))
    {
        return Err(ConfigError::Invalid("base_url"));
    }
    let (host, port) = parse_authority(authority).ok_or(ConfigError::Invalid("base_url"))?;
    if let Some(port) = port
        && (port.is_empty()
            || !port.bytes().all(|b| b.is_ascii_digit())
            || !port.parse::<u16>().is_ok_and(|p| p > 0))
    {
        return Err(ConfigError::Invalid("base_url"));
    }
    let is_loopback = host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    if is_http && !is_loopback {
        return Err(ConfigError::Invalid("base_url"));
    }
    Ok(is_loopback)
}

fn parse_authority(authority: &str) -> Option<(&str, Option<&str>)> {
    if let Some(after_open) = authority.strip_prefix('[') {
        let (host, rest) = after_open.split_once(']')?;
        host.parse::<std::net::Ipv6Addr>().ok()?;
        let port = if rest.is_empty() {
            None
        } else {
            Some(rest.strip_prefix(':')?)
        };
        return Some((host, port));
    }
    if authority.contains(['[', ']']) {
        return None;
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if host.is_empty()
        || host.starts_with('.')
        || host.ends_with('.')
        || host.contains("..")
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
    {
        return None;
    }
    Some((host, port))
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

struct MissingCredentialsDirectory;

impl TokenSource for MissingCredentialsDirectory {
    fn read(&self) -> Option<Zeroizing<String>> {
        None
    }

    fn missing(&self) -> &'static str {
        "credentials_directory"
    }
}

fn token_source_in(
    creds_dir: Option<&Path>,
    name: &str,
    field: &'static str,
) -> Box<dyn TokenSource> {
    match creds_dir {
        Some(dir) => Box::new(CredentialTokenSource::in_directory(dir, name).for_field(field)),
        None => Box::new(MissingCredentialsDirectory),
    }
}

fn entry_readiness(entry: &ProviderEntry, creds_dir: Option<&Path>) -> Result<(), ConfigError> {
    match &entry.wire {
        ProviderWire::ClaudeCodeCli { .. } => {
            let backend = backend_config_for(entry).ok_or_else(|| ConfigError::UnusableEntry {
                id: entry.id.clone(),
                field: "credential",
            })?;
            #[cfg(unix)]
            check_prompt_dir(&backend.prompt_dir).map_err(|_| ConfigError::UnusableEntry {
                id: entry.id.clone(),
                field: "prompt_dir",
            })?;
            let tokens = token_source_in(creds_dir, &backend.token_credential, "credential");
            let handle_secret = token_source_in(
                creds_dir,
                &backend.handle_secret_credential,
                "handle_secret_credential",
            );
            readiness(&backend, tokens.as_ref(), handle_secret.as_ref()).map_err(|field| {
                ConfigError::UnusableEntry {
                    id: entry.id.clone(),
                    field,
                }
            })
        }
        ProviderWire::AnthropicMessages { .. } => {
            if let Some(credential) = &entry.credential {
                let source = token_source_in(creds_dir, credential, "credential");
                if source.read().is_none() {
                    return Err(ConfigError::UnusableEntry {
                        id: entry.id.clone(),
                        field: source.missing(),
                    });
                }
            }
            Ok(())
        }
        ProviderWire::OpenAiChat { .. } => Err(ConfigError::Invalid("providers")),
    }
}

/// Everything `serve` needs true before it binds, in one place so that
/// `config check` passes exactly what `serve` will start: the prompt
/// directory, the other directories, every entry's credential, the pin, the
/// connection key and the frame and connection bounds. Returns the admitted callers.
fn readiness_of(config: &ClaudeConnectorConfig) -> Result<Vec<CallerAdmission>, ConfigError> {
    let creds_dir = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
    readiness_of_in(config, creds_dir.as_deref())
}

fn readiness_of_in(
    config: &ClaudeConnectorConfig,
    creds_dir: Option<&Path>,
) -> Result<Vec<CallerAdmission>, ConfigError> {
    config.validate()?;
    let admissions = load_admissions(&config.callers)?;
    config.serve_limits().validate(&admissions)?;
    for entry in &config.providers {
        entry_readiness(entry, creds_dir)?;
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
    let cli_cred = config
        .cli_entry()
        .and_then(|entry| entry.credential.as_ref())
        .ok_or(ConfigError::Unusable("providers"))?;
    let tokens = Arc::new(CredentialTokenSource::from_environment(cli_cred.clone()));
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

/// Maps every configured model to its configured provider entry id.
#[cfg(any(unix, test))]
fn routes_for(config: &ClaudeConnectorConfig) -> Result<ProviderRoutes, ConfigError> {
    ProviderRoutes::new(
        config
            .models
            .iter()
            .map(|model| (model.id.clone(), model.provider.clone())),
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
    let [entry] = config.providers.as_slice() else {
        return Err(ConfigError::Unusable("providers"));
    };
    let (claude, backend): (Option<Arc<ClaudeCodeBackend>>, Arc<dyn ProviderBackend>) =
        match &entry.wire {
            ProviderWire::ClaudeCodeCli { .. } if entry.id == crate::config::PROVIDER => {
                let claude = Arc::new(ClaudeCodeBackend::new(
                    backend_config_for(entry).ok_or(ConfigError::Unusable("providers"))?,
                    Box::new(LogSink(std::sync::Mutex::new(std::io::stderr()))),
                ));
                let backend: Arc<dyn ProviderBackend> = claude.clone();
                (Some(claude), backend)
            }
            ProviderWire::AnthropicMessages { base_url, .. }
                if entry.id == crate::messages::PROVIDER
                    && base_url == crate::messages::ENDPOINT
                    && entry.credential.is_some() =>
            {
                let messages = Arc::new(MessagesBackend::new(
                    messages_config_for(entry).ok_or(ConfigError::Unusable("providers"))?,
                ));
                (None, messages)
            }
            _ => return Err(ConfigError::Unusable("providers")),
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
    let quota = claude.as_ref().map_or_else(
        || Arc::new(crate::QuotaCell::new()),
        |claude| claude.quota(),
    );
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
    use crate::{EffortMap, ForcedToolChoice, OutputSchemaSupport};

    fn test_model(id: &str, provider: &str) -> ModelRow {
        ModelRow {
            id: id.to_string(),
            provider: provider.to_string(),
            upstream: id.to_string(),
            efforts: EffortMap {
                low: Some("low".to_string()),
                medium: Some("medium".to_string()),
                high: Some("high".to_string()),
                max: Some("max".to_string()),
            },
            unset_effort: None,
            forced_tool_choice: ForcedToolChoice::Never,
            output_schema: OutputSchemaSupport::Native,
            strict_tools: false,
        }
    }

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

    #[cfg(unix)]
    static CREDENTIALS_ENV_LOCK: Mutex<()> = Mutex::new(());

    /// `serve` starts the meter beside the listener, wired to the backend's own
    /// cell: it makes no call while nobody asks, and once a lease is asked for
    /// it runs the claude binary and serve stays up. The binary is a script
    /// that replays a real captured call.
    #[cfg(unix)]
    #[test]
    fn serve_config_starts_the_meter_and_stays_up() {
        use std::os::unix::fs::PermissionsExt;

        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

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
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![ProviderEntry {
                id: crate::config::PROVIDER.to_string(),
                credential: Some("claude-token".to_string()),
                wire: ProviderWire::ClaudeCodeCli {
                    binary: at("claude"),
                    binary_sha256: sha2::Sha256::digest(script.as_bytes()).into(),
                    work_dir: at("work"),
                    config_dir: at("home"),
                    prompt_dir: at("prompts"),
                    handle_secret_credential: "claude-handle-secret".to_string(),
                    instance: "persona-a".to_string(),
                    deadline_ms: 600_000,
                    max_line_bytes: 4 << 20,
                    max_total_bytes: 64 << 20,
                    stderr_tail_bytes: 8192,
                    meter_model: None,
                },
            }],
            models: vec![test_model("claude-haiku-5-5", crate::config::PROVIDER)],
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
        assert!(
            !served.is_finished(),
            "serve returned after starting the meter"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn serve_config_single_entry_messages_guards_and_fails_closed() {
        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = std::env::temp_dir().join(format!(
            "claude-connector-serve-messages-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let creds = dir.join("creds");
        std::fs::create_dir_all(&creds).unwrap();
        let key_file = dir.join("caller.key");
        std::fs::write(&key_file, "k".repeat(48)).unwrap();
        std::fs::write(creds.join("api-key"), "sk-ant-test-key").unwrap();

        let make_config =
            |providers: Vec<ProviderEntry>, model_provider: &str| ClaudeConnectorConfig {
                listen: "127.0.0.1:0".to_string(),
                replay_store: dir.join("replay.cc"),
                max_frame_bytes: 2 << 20,
                max_connections: 8,
                socket_timeout_ms: 10_000,
                max_expiry_skew_ms: 300_000,
                providers,
                models: vec![test_model("claude-haiku-5-5", model_provider)],
                callers: vec![CallerConfig {
                    caller_runtime_id: "persona-a-caller".to_string(),
                    connection_key_file: key_file.clone(),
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
        let messages_entry = |id: &str, base_url: &str, cred: Option<&str>| ProviderEntry {
            id: id.to_string(),
            credential: cred.map(String::from),
            wire: ProviderWire::AnthropicMessages {
                base_url: base_url.to_string(),
                deadline_ms: 60_000,
                max_response_bytes: 16 << 20,
            },
        };

        assert!(
            messages_config_for(&messages_entry(
                crate::messages::PROVIDER,
                "http://127.0.0.1:18080",
                None
            ))
            .is_none()
        );

        let cfg_path = dir.join("connector.cc");
        // SAFETY: guarded by CREDENTIALS_ENV_LOCK across all in-process tests touching CREDENTIALS_DIRECTORY.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", &creds) };

        let assert_fails_closed = |config: &ClaudeConnectorConfig, label: &str| {
            write_config(&cfg_path, config).unwrap();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let path = cfg_path.clone();
            std::thread::spawn(move || {
                let res = serve_config_with(&path, |_| {
                    let _ = started_tx.send(());
                });
                let _ = done_tx.send(res);
            });
            let result = done_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or_else(|_| {
                    panic!(
                        "serve_config_with did not fail closed for {label} (started={})",
                        started_rx.try_recv().is_ok()
                    )
                });
            assert!(
                matches!(result, Err(ConfigError::Unusable("providers"))),
                "expected Unusable(\"providers\") for {label}, got {result:?}"
            );
        };

        // Keyless loopback passes readiness_of_in and fails closed in serve_config_with.
        let keyless_loopback = make_config(
            vec![messages_entry(
                crate::messages::PROVIDER,
                "http://127.0.0.1:18080",
                None,
            )],
            crate::messages::PROVIDER,
        );
        assert!(readiness_of_in(&keyless_loopback, None).is_ok());
        assert_fails_closed(&keyless_loopback, "keyless loopback");

        // Custom base_url (loopback or HTTPS) with credential also fails closed in serve_config_with.
        for custom_url in ["http://127.0.0.1:18080", "https://staging.example.test"] {
            let custom = make_config(
                vec![messages_entry(
                    crate::messages::PROVIDER,
                    custom_url,
                    Some("api-key"),
                )],
                crate::messages::PROVIDER,
            );
            assert_fails_closed(&custom, custom_url);
        }

        // Non-matching id or multi-provider config fails closed in serve_config_with.
        let wrong_id = make_config(
            vec![messages_entry(
                "custom-messages",
                crate::messages::ENDPOINT,
                Some("api-key"),
            )],
            "custom-messages",
        );
        assert_fails_closed(&wrong_id, "wrong_id");

        let multi = make_config(
            vec![
                messages_entry(
                    crate::messages::PROVIDER,
                    crate::messages::ENDPOINT,
                    Some("api-key"),
                ),
                messages_entry("local-stub", "http://127.0.0.1:18080", None),
            ],
            crate::messages::PROVIDER,
        );
        assert_fails_closed(&multi, "multi-provider");

        // Default ENDPOINT + credential with matching id serves cleanly.
        let valid_messages = make_config(
            vec![messages_entry(
                crate::messages::PROVIDER,
                crate::messages::ENDPOINT,
                Some("api-key"),
            )],
            crate::messages::PROVIDER,
        );
        write_config(&cfg_path, &valid_messages).unwrap();
        let started_flag = Arc::new(Mutex::new(false));
        let started_clone = started_flag.clone();
        let path_for_thread = cfg_path.clone();
        let served = std::thread::spawn(move || {
            serve_config_with(&path_for_thread, |_| {
                *started_clone.lock().unwrap() = true;
            })
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !*started_flag.lock().unwrap() {
            if served.is_finished() {
                panic!(
                    "serve_config_with exited before starting for valid AnthropicMessages: {:?}",
                    served.join()
                );
            }
            assert!(
                std::time::Instant::now() < deadline,
                "serve_config_with never started for valid AnthropicMessages"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!served.is_finished());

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
        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: PathBuf::from("/tmp/replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "anthropic-primary".to_string(),
                    credential: Some("anthropic-key".to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "https://api.anthropic.com".to_string(),
                        deadline_ms: 600_000,
                        max_response_bytes: 64 << 20,
                    },
                },
                ProviderEntry {
                    id: "local-stub".to_string(),
                    credential: None,
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "http://127.0.0.1:9000".to_string(),
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![
                test_model("claude-haiku-5-5", "anthropic-primary"),
                test_model("claude-sonnet-5-5", "anthropic-primary"),
                test_model("custom-model", "local-stub"),
            ],
            callers: vec![
                caller_with("caller-a", &["claude-haiku-5-5", "custom-model"]),
                caller_with("caller-b", &["claude-sonnet-5-5"]),
            ],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };

        let routes = routes_for(&config).unwrap();
        assert_eq!(
            routes.provider_for("claude-haiku-5-5"),
            Some("anthropic-primary")
        );
        assert_eq!(
            routes.provider_for("claude-sonnet-5-5"),
            Some("anthropic-primary")
        );
        assert_eq!(routes.provider_for("custom-model"), Some("local-stub"));
        assert_eq!(routes.provider_for("unlisted-model"), None);
    }

    #[test]
    fn readiness_of_in_checks_every_entry_and_names_failing_id_without_leaking_secret() {
        const SECRET_A: &str = "canary-secret-alpha-91c2";
        const SECRET_B: &str = "canary-secret-beta-47f0";
        const CRED_A: &str = "canary-cred-a";
        const CRED_B: &str = "canary-cred-b";

        let dir =
            std::env::temp_dir().join(format!("claude-connector-ready-in-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let creds = dir.join("creds");
        std::fs::create_dir_all(&creds).unwrap();
        let key_file = dir.join("caller.key");
        std::fs::write(&key_file, "k".repeat(48)).unwrap();
        std::fs::write(creds.join(CRED_A), SECRET_A).unwrap();
        std::fs::write(creds.join(CRED_B), SECRET_B).unwrap();

        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: dir.join("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "provider-one".to_string(),
                    credential: Some(CRED_A.to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "https://one.example.test".to_string(),
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "provider-two".to_string(),
                    credential: Some(CRED_B.to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "https://two.example.test".to_string(),
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "loopback-keyless".to_string(),
                    credential: None,
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "http://127.0.0.1:8080".to_string(),
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![
                test_model("model-one", "provider-one"),
                test_model("model-two", "provider-two"),
                test_model("model-local", "loopback-keyless"),
            ],
            callers: vec![CallerConfig {
                caller_runtime_id: "caller-a".to_string(),
                connection_key_file: key_file,
                connection_key_epoch: 1,
                allowed_models: vec!["model-one".to_string(), "model-two".to_string()],
                max_concurrent_requests: 2,
                max_payload_bytes: MIN_PAYLOAD_BYTES,
                max_output_tokens: 4_096,
            }],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };

        assert!(readiness_of_in(&config, Some(&creds)).is_ok());

        // Missing credentials directory names the first entry needing one.
        let no_dir = readiness_of_in(&config, None).map(drop).unwrap_err();
        assert!(matches!(
            no_dir,
            ConfigError::UnusableEntry { ref id, field: "credentials_directory" }
                if id == "provider-one"
        ));

        // Empty credential on the second entry fails naming `provider-two` and never leaks secrets.
        std::fs::write(creds.join(CRED_B), "").unwrap();
        let empty = readiness_of_in(&config, Some(&creds))
            .map(drop)
            .unwrap_err();
        let rendered = format!("{empty} {empty:?}");
        assert!(
            matches!(
                empty,
                ConfigError::UnusableEntry { ref id, field: "credential" }
                    if id == "provider-two"
            ),
            "{rendered}"
        );
        assert!(rendered.contains("provider-two"), "{rendered}");
        for secret in [SECRET_A, SECRET_B, CRED_A, CRED_B] {
            assert!(!rendered.contains(secret), "leaked {secret}: {rendered}");
        }

        // Missing credential file on the second entry also fails naming `provider-two`.
        std::fs::remove_file(creds.join(CRED_B)).unwrap();
        let missing = readiness_of_in(&config, Some(&creds))
            .map(drop)
            .unwrap_err();
        assert!(matches!(
            missing,
            ConfigError::UnusableEntry { ref id, field: "credential" }
                if id == "provider-two"
        ));

        let _ = std::fs::remove_dir_all(&dir);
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
