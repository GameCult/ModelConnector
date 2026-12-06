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
use model_connector::{
    CallerAdmission, CallerConfig, LeaseScope, MAX_IDENTITY_BYTES, MIN_PAYLOAD_BYTES,
    ProviderRoutes, ServeError, ServeLimits, ServiceError, TransportService, load_admissions,
    serve_service,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::backend::readiness;
use crate::credential::{CredentialTokenSource, TokenSource, credential_ready};
#[cfg(target_os = "linux")]
use crate::lease::{LeaseHolder, LeaseLimits, serve_leases, user_uid};
#[cfg(unix)]
use crate::meter;
#[cfg(unix)]
use crate::router::RouterBackend;
#[cfg(target_os = "linux")]
use crate::unit::SystemdUnits;
use crate::{
    ClaudeCodeConfig, ClaudeCodeLimits, ModelRow, ProviderEntry, ProviderWire, StderrSink,
};
#[cfg(unix)]
use crate::{MessagesConfig, OpenAiChatConfig};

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
#[cultcache(type = "gamecult.model_connector.connector_config.v4")]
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
                ProviderWire::OpenAiChat {
                    base_url,
                    strict_unsupported,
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
                    if strict_unsupported.iter().any(|kw| !is_trimmed_nonempty(kw)) {
                        return Err(ConfigError::Invalid("strict_unsupported"));
                    }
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
            if let Some(price) = &model.price
                && price.validate().is_err()
            {
                return Err(ConfigError::Invalid("price"));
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

pub(crate) fn backend_config_for(
    entry: &ProviderEntry,
    models: &[ModelRow],
) -> Option<ClaudeCodeConfig> {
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
        meter_model,
    } = &entry.wire
    else {
        return None;
    };
    let token_credential = entry.credential.as_ref()?.clone();
    let meter_model = meter_model.clone().or_else(|| {
        models
            .iter()
            .find(|model| model.provider == entry.id)
            .map(|model| model.upstream.clone())
    });
    Some(ClaudeCodeConfig {
        provider_id: entry.id.clone(),
        claude_binary: binary.clone(),
        claude_binary_sha256: *binary_sha256,
        work_dir: work_dir.clone(),
        config_dir: config_dir.clone(),
        prompt_dir: prompt_dir.clone(),
        token_credential,
        handle_secret_credential: handle_secret_credential.clone(),
        instance: instance.clone(),
        meter_model,
        limits: ClaudeCodeLimits {
            deadline: Duration::from_millis(*deadline_ms),
            max_line_bytes: *max_line_bytes,
            max_total_bytes: *max_total_bytes,
            stderr_tail_bytes: *stderr_tail_bytes,
        },
    })
}

#[cfg(unix)]
pub(crate) fn messages_config_for(entry: &ProviderEntry) -> Option<MessagesConfig> {
    let ProviderWire::AnthropicMessages {
        base_url,
        deadline_ms,
        max_response_bytes,
    } = &entry.wire
    else {
        return None;
    };
    Some(MessagesConfig {
        provider_id: entry.id.clone(),
        base_url: base_url.clone(),
        key_credential: entry.credential.clone(),
        deadline: Duration::from_millis(*deadline_ms),
        max_response_bytes: *max_response_bytes,
    })
}

#[cfg(unix)]
pub(crate) fn openai_chat_config_for(entry: &ProviderEntry) -> Option<OpenAiChatConfig> {
    let ProviderWire::OpenAiChat {
        base_url,
        strict_unsupported,
        deadline_ms,
        max_response_bytes,
    } = &entry.wire
    else {
        return None;
    };
    Some(OpenAiChatConfig {
        provider_id: entry.id.clone(),
        base_url: base_url.clone(),
        key_credential: entry.credential.clone(),
        strict_unsupported: strict_unsupported.clone(),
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

fn token_source_in(
    creds_dir: Option<&Path>,
    name: &str,
    field: &'static str,
) -> Box<dyn TokenSource> {
    Box::new(CredentialTokenSource::in_optional_directory(creds_dir, name).for_field(field))
}

fn entry_readiness(entry: &ProviderEntry, creds_dir: Option<&Path>) -> Result<(), ConfigError> {
    match &entry.wire {
        ProviderWire::ClaudeCodeCli { .. } => {
            let backend =
                backend_config_for(entry, &[]).ok_or_else(|| ConfigError::UnusableEntry {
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
        ProviderWire::AnthropicMessages { .. } | ProviderWire::OpenAiChat { .. } => {
            if let Some(credential) = &entry.credential {
                let source = token_source_in(creds_dir, credential, "credential");
                credential_ready(source.as_ref()).map_err(|field| ConfigError::UnusableEntry {
                    id: entry.id.clone(),
                    field,
                })?;
            }
            Ok(())
        }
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
    spend: model_connector::SpendSnapshot,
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
                spend,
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

/// Maps every configured model to its configured provider entry id and optional price.
#[cfg(any(unix, test))]
fn routes_for(config: &ClaudeConnectorConfig) -> Result<ProviderRoutes, ConfigError> {
    ProviderRoutes::with_prices(config.models.iter().map(|model| {
        (
            model.id.clone(),
            model.provider.clone(),
            model.price.clone(),
        )
    }))
    .map_err(|error| ConfigError::from(ServeError::Service(error)))
}

/// [`serve_config`] handing the quota cell to `started` once the meter runs:
/// a test stands in for lease requests only through here.
#[cfg(unix)]
fn serve_config_with(
    path: &Path,
    started: impl FnOnce(&Arc<crate::QuotaCell>),
) -> Result<(), ConfigError> {
    serve_bound_with(path, |_| (), started)
}

#[cfg(unix)]
fn serve_bound_with(
    path: &Path,
    bound: impl FnOnce(SocketAddr),
    started: impl FnOnce(&Arc<crate::QuotaCell>),
) -> Result<(), ConfigError> {
    let config = load_config(path)?;
    let admissions = readiness_of(&config)?;
    let listen = config.validate()?;
    let routes = routes_for(&config)?;
    let router = Arc::new(RouterBackend::from_config(
        &config,
        Box::new(LogSink(std::sync::Mutex::new(std::io::stderr()))),
    )?);
    let listener = TcpListener::bind(listen).map_err(|_| ConfigError::Listen)?;
    bound(listener.local_addr().map_err(|_| ConfigError::Listen)?);
    let opened = TransportService::open(
        &config.replay_store,
        routes,
        admissions,
        config.max_expiry_skew_ms,
    )
    .map_err(|error| ConfigError::from(ServeError::Service(error)))?;
    #[cfg(target_os = "linux")]
    let spend = opened.spend_snapshot();
    let service = Arc::new(Mutex::new(opened));
    // The meter is running before the first lease can ask, so that lease can
    // wait for its first read. When no ClaudeCodeCli entry is configured, no
    // meter runs and the cell stays empty.
    let quota = router
        .cli_backend()
        .map_or_else(|| Arc::new(crate::QuotaCell::new()), |c| c.quota());
    if let Some(claude) = router.cli_backend() {
        meter::start(quota.clone(), Box::new(claude.clone()))
            .map_err(|_| ConfigError::Serving("meter"))?;
    }
    started(&quota);
    #[cfg(target_os = "linux")]
    if let Some(socket) = &config.lease_socket {
        start_leases(&config, socket, service.clone(), spend, quota.clone())?;
    }
    serve_service(listener, config.serve_limits(), service, router)?;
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
            price: None,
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
                id: "cli-main".to_string(),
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
            models: vec![test_model("cli-test-model", "cli-main")],
            callers: vec![CallerConfig {
                caller_runtime_id: "persona-a-caller".to_string(),
                connection_key_file: at("caller.key"),
                connection_key_epoch: 1,
                allowed_models: vec!["cli-test-model".to_string()],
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
    struct SeenHttp {
        x_api_key: Option<String>,
        authorization: Option<String>,
        body: serde_json::Value,
    }

    #[cfg(unix)]
    fn spawn_http_mock(responses: Vec<serde_json::Value>) -> (String, Arc<Mutex<Vec<SeenHttp>>>) {
        use std::io::{Read, Write};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen.clone();
        std::thread::spawn(move || {
            for response_json in responses {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = stream.read(&mut chunk).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        let end = pos + 4;
                        header_end = Some(end);
                        let headers = String::from_utf8_lossy(&buf[..pos]);
                        for line in headers.lines().skip(1) {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let end = header_end.unwrap_or(buf.len());
                let headers = String::from_utf8_lossy(&buf[..end]);
                let header = |name: &str| {
                    headers.lines().skip(1).find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                    })
                };
                let x_api_key = header("x-api-key");
                let authorization = header("authorization");
                let body: serde_json::Value =
                    serde_json::from_slice(&buf[end..end + content_len]).unwrap();
                seen_clone.lock().unwrap().push(SeenHttp {
                    x_api_key,
                    authorization,
                    body,
                });
                let payload = response_json.to_string();
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    payload.len(),
                    payload
                );
            }
        });
        (format!("http://{addr}"), seen)
    }

    #[cfg(unix)]
    fn invoke(
        client: &model_connector::ConnectorClient,
        caller: &str,
        request_id: &str,
        model: &str,
        input: Vec<model_connector::InputItem>,
    ) -> model_connector::TransportResult {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let mut req = model_connector::ProviderRequest::new(
            request_id,
            "conv-daemon-test",
            model,
            "Be brief.",
            1024,
        );
        req.input = input;
        let hash = model_connector::provider_request_sha256(&req).unwrap();
        let inv =
            model_connector::TransportInvocation::new(caller, now + 60_000, hash, req).unwrap();
        let result = client.execute(&inv).unwrap();
        result.validate_against(&inv).unwrap();
        result
    }

    #[cfg(unix)]
    #[test]
    fn two_anthropic_messages_loopback_fakes_and_keyless_route_independently() {
        const SECRET_A: &str = "sk-canary-entry-a-1111";
        const SECRET_B: &str = "sk-canary-entry-b-2222";

        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = std::env::temp_dir().join(format!(
            "claude-connector-multi-messages-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let creds = dir.join("creds");
        std::fs::create_dir_all(&creds).unwrap();
        std::fs::write(creds.join("cred-a"), SECRET_A).unwrap();
        std::fs::write(creds.join("cred-b"), SECRET_B).unwrap();
        let key_file = dir.join("caller.key");
        let caller_secret = "k".repeat(48);
        std::fs::write(&key_file, &caller_secret).unwrap();

        let ok_reply = |id: &str, text: &str| {
            serde_json::json!({
                "id": id,
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 3, "output_tokens": 2}
            })
        };
        let (url_a, seen_a) = spawn_http_mock(vec![ok_reply("m_a", "from a")]);
        let (url_b, seen_b) = spawn_http_mock(vec![ok_reply("m_b", "from b")]);
        let (url_local, seen_local) = spawn_http_mock(vec![ok_reply("m_l", "from local")]);

        let model_row = |id: &str, provider: &str, upstream: &str| ModelRow {
            id: id.to_string(),
            provider: provider.to_string(),
            upstream: upstream.to_string(),
            ..test_model(id, provider)
        };

        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: dir.join("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "msg-a".to_string(),
                    credential: Some("cred-a".to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: url_a,
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "msg-b".to_string(),
                    credential: Some("cred-b".to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: url_b,
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "msg-local".to_string(),
                    credential: None,
                    wire: ProviderWire::AnthropicMessages {
                        base_url: url_local,
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![
                model_row("alias-a", "msg-a", "upstream-model-a"),
                model_row("alias-b", "msg-b", "upstream-model-b"),
                model_row("alias-local", "msg-local", "upstream-model-local"),
            ],
            callers: vec![CallerConfig {
                caller_runtime_id: "caller-multi".to_string(),
                connection_key_file: key_file,
                connection_key_epoch: 1,
                allowed_models: vec![
                    "alias-a".to_string(),
                    "alias-b".to_string(),
                    "alias-local".to_string(),
                ],
                max_concurrent_requests: 4,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 32_768,
            }],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };
        let cfg_path = dir.join("connector.cc");
        write_config(&cfg_path, &config).unwrap();
        // SAFETY: guarded by CREDENTIALS_ENV_LOCK across all in-process tests touching CREDENTIALS_DIRECTORY.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", &creds) };

        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let cfg_thread = cfg_path.clone();
        std::thread::spawn(move || {
            let _ = serve_bound_with(
                &cfg_thread,
                |addr| {
                    let _ = addr_tx.send(addr);
                },
                |_| (),
            );
        });
        let endpoint = addr_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let client = model_connector::ConnectorClient::new(
            endpoint,
            &caller_secret,
            2 << 20,
            Some(Duration::from_secs(5)),
        )
        .unwrap();

        let user_msg = vec![model_connector::InputItem::UserText {
            text: "hello".to_string(),
        }];
        let res_a = invoke(
            &client,
            "caller-multi",
            "req-a",
            "alias-a",
            user_msg.clone(),
        );
        let res_b = invoke(
            &client,
            "caller-multi",
            "req-b",
            "alias-b",
            user_msg.clone(),
        );
        let res_l = invoke(&client, "caller-multi", "req-l", "alias-local", user_msg);

        for (res, expected_provider, expected_model) in [
            (&res_a, "msg-a", "alias-a"),
            (&res_b, "msg-b", "alias-b"),
            (&res_l, "msg-local", "alias-local"),
        ] {
            let model_connector::TransportDisposition::Transported { receipt, .. } =
                &res.disposition
            else {
                panic!("expected transported for {expected_provider}: {res:?}");
            };
            assert_eq!(receipt.provider, expected_provider);
            assert_eq!(receipt.model, expected_model);
            let dbg = format!("{res:?}");
            assert!(!dbg.contains(SECRET_A));
            assert!(!dbg.contains(SECRET_B));
        }

        let sa = seen_a.lock().unwrap();
        assert_eq!(sa.len(), 1);
        assert_eq!(sa[0].x_api_key.as_deref(), Some(SECRET_A));
        assert_eq!(sa[0].body["model"], "upstream-model-a");

        let sb = seen_b.lock().unwrap();
        assert_eq!(sb.len(), 1);
        assert_eq!(sb[0].x_api_key.as_deref(), Some(SECRET_B));
        assert_eq!(sb[0].body["model"], "upstream-model-b");

        let sl = seen_local.lock().unwrap();
        assert_eq!(sl.len(), 1);
        assert_eq!(sl[0].x_api_key, None);
        assert_eq!(sl[0].body["model"], "upstream-model-local");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn mixed_cli_and_messages_entries_route_isolate_state_and_scope_quota() {
        use std::os::unix::fs::PermissionsExt;

        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = std::env::temp_dir().join(format!(
            "claude-connector-mixed-serve-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let at = |name: &str| dir.join(name);
        for sub in ["work", "home/projects/test", "prompts", "credentials"] {
            std::fs::create_dir_all(at(sub)).unwrap();
        }
        std::fs::set_permissions(at("prompts"), std::fs::Permissions::from_mode(0o700)).unwrap();

        let session_1 = "11111111-2222-3333-4444-555555555555";
        let session_2 = "66666666-7777-8888-9999-000000000000";
        let session_3 = "22222222-3333-4444-5555-666666666666";
        std::fs::write(at(&format!("home/projects/test/{session_1}.jsonl")), "{}\n").unwrap();

        let line_init = |session: &str| {
            serde_json::json!({
                "type": "system",
                "subtype": "init",
                "session_id": session,
                "model": "cli-wire-model",
                "tools": []
            })
            .to_string()
        };
        let line_text = |id: &str, text: &str| {
            serde_json::json!({
                "type": "assistant",
                "message": {"id": id, "content": [{"type": "text", "text": text}]}
            })
            .to_string()
        };
        let line_result = || {
            serde_json::json!({
                "type": "result",
                "subtype": "success",
                "is_error": false,
                "stop_reason": "end_turn",
                "model_usage_since_last_result": {
                    "cli-wire-model": {"inputTokens": 2, "outputTokens": 3, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0}
                }
            })
            .to_string()
        };
        let rejected_quota = serde_json::json!({
            "type": "rate_limit_event",
            "rate_limit_info": {
                "status": "rejected",
                "unifiedWindows": {
                    "five_hour": {"utilization": 1.0, "resetsAt": 4102444800u64, "status": "rejected"}
                }
            }
        })
        .to_string();

        std::fs::write(
            at("resp-0.jsonl"),
            [
                line_init(session_1),
                line_text("m0", "cli one"),
                line_result(),
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        std::fs::write(
            at("resp-1.jsonl"),
            [
                line_init(session_2),
                line_text("m1", "cli two"),
                line_result(),
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        std::fs::write(
            at("resp-2.jsonl"),
            [
                line_init(session_3),
                rejected_quota,
                line_text("m2", "cli three"),
                line_result(),
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();

        let script = format!(
            "#!/bin/sh\ncat > /dev/null\nN=$(cat '{}' 2>/dev/null || echo 0)\necho $((N+1)) > '{}'\nprintf '%s\\n' \"$*\" >> '{}'\ncat \"{}/resp-$N.jsonl\"\n",
            at("call.idx").display(),
            at("call.idx").display(),
            at("argv.log").display(),
            dir.display(),
        );
        std::fs::write(at("claude"), &script).unwrap();
        std::fs::set_permissions(at("claude"), std::fs::Permissions::from_mode(0o755)).unwrap();
        let caller_secret = "k".repeat(48);
        std::fs::write(at("caller.key"), &caller_secret).unwrap();
        std::fs::write(at("credentials/cli-token"), "sk-ant-oat01-fake-token").unwrap();
        std::fs::write(at("credentials/cli-handle-secret"), "s".repeat(48)).unwrap();
        std::fs::write(at("credentials/msg-key"), "sk-msg-canary-key").unwrap();

        let msg_reply = |id: &str, text: &str| {
            serde_json::json!({
                "id": id,
                "content": [
                    {"type": "thinking", "thinking": "", "signature": "sig=="},
                    {"type": "text", "text": text}
                ],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 4, "output_tokens": 2}
            })
        };
        let (msg_url, msg_seen) = spawn_http_mock(vec![
            msg_reply("msg_1", "msg one"),
            msg_reply("msg_2", "msg two"),
            msg_reply("msg_3", "msg three"),
        ]);

        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: at("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "cli-custom".to_string(),
                    credential: Some("cli-token".to_string()),
                    wire: ProviderWire::ClaudeCodeCli {
                        binary: at("claude"),
                        binary_sha256: sha2::Sha256::digest(script.as_bytes()).into(),
                        work_dir: at("work"),
                        config_dir: at("home"),
                        prompt_dir: at("prompts"),
                        handle_secret_credential: "cli-handle-secret".to_string(),
                        instance: "inst-custom".to_string(),
                        deadline_ms: 600_000,
                        max_line_bytes: 4 << 20,
                        max_total_bytes: 64 << 20,
                        stderr_tail_bytes: 8192,
                        meter_model: None,
                    },
                },
                ProviderEntry {
                    id: "msg-custom".to_string(),
                    credential: Some("msg-key".to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: msg_url,
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![
                ModelRow {
                    id: "cli-alias".to_string(),
                    provider: "cli-custom".to_string(),
                    upstream: "cli-wire-model".to_string(),
                    ..test_model("cli-alias", "cli-custom")
                },
                ModelRow {
                    id: "msg-alias".to_string(),
                    provider: "msg-custom".to_string(),
                    upstream: "msg-wire-model".to_string(),
                    ..test_model("msg-alias", "msg-custom")
                },
            ],
            callers: vec![CallerConfig {
                caller_runtime_id: "caller-mixed".to_string(),
                connection_key_file: at("caller.key"),
                connection_key_epoch: 1,
                allowed_models: vec!["cli-alias".to_string(), "msg-alias".to_string()],
                max_concurrent_requests: 4,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 32_768,
            }],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };
        let cfg_path = at("connector.cc");
        write_config(&cfg_path, &config).unwrap();
        // SAFETY: guarded by CREDENTIALS_ENV_LOCK across all in-process tests touching CREDENTIALS_DIRECTORY.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", at("credentials")) };

        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let cfg_thread = cfg_path.clone();
        std::thread::spawn(move || {
            let _ = serve_bound_with(
                &cfg_thread,
                |addr| {
                    let _ = addr_tx.send(addr);
                },
                |_| (),
            );
        });
        let endpoint = addr_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let client = model_connector::ConnectorClient::new(
            endpoint,
            &caller_secret,
            2 << 20,
            Some(Duration::from_secs(5)),
        )
        .unwrap();

        let user = |text: &str| model_connector::InputItem::UserText {
            text: text.to_string(),
        };

        // 1. CLI call routes to `cli-custom` and returns handle tagged `cli-custom`.
        let cli_1 = invoke(
            &client,
            "caller-mixed",
            "r-cli-1",
            "cli-alias",
            vec![user("hi cli")],
        );
        let model_connector::TransportDisposition::Transported {
            receipt: r_cli_1, ..
        } = &cli_1.disposition
        else {
            panic!("cli_1 failed: {cli_1:?}");
        };
        assert_eq!(r_cli_1.provider, "cli-custom");
        assert_eq!(r_cli_1.model, "cli-alias");
        let cli_1_items = cli_1.transcript_items();
        let cli_state = cli_1_items
            .iter()
            .find(|i| matches!(i, model_connector::InputItem::ReasoningState { .. }))
            .expect("cli handle")
            .clone();
        assert!(matches!(
            &cli_state,
            model_connector::InputItem::ReasoningState { provider, model, .. }
                if provider == "cli-custom" && model == "cli-alias"
        ));

        // 2. Resuming CLI handle tagged `cli-custom` passes `--resume <session_1> --fork-session`.
        let mut resume_input = vec![user("hi cli")];
        resume_input.extend(cli_1_items);
        resume_input.push(user("follow up"));
        let cli_2 = invoke(
            &client,
            "caller-mixed",
            "r-cli-2",
            "cli-alias",
            resume_input,
        );
        assert!(matches!(
            cli_2.disposition,
            model_connector::TransportDisposition::Transported { .. }
        ));

        // 3. Messages call routes to `msg-custom`, sends `msg-wire-model`, returns `msg-custom` state.
        let msg_1 = invoke(
            &client,
            "caller-mixed",
            "r-msg-1",
            "msg-alias",
            vec![user("hi msg")],
        );
        let model_connector::TransportDisposition::Transported {
            receipt: r_msg_1, ..
        } = &msg_1.disposition
        else {
            panic!("msg_1 failed: {msg_1:?}");
        };
        assert_eq!(r_msg_1.provider, "msg-custom");
        assert_eq!(r_msg_1.model, "msg-alias");
        let msg_state = msg_1
            .transcript_items()
            .into_iter()
            .find(|i| matches!(i, model_connector::InputItem::ReasoningState { .. }))
            .expect("msg thinking");
        assert!(matches!(
            &msg_state,
            model_connector::InputItem::ReasoningState { provider, model, .. }
                if provider == "msg-custom" && model == "msg-alias"
        ));

        // 4. ReasoningState isolation CLI -> Messages: prior-turn drops, in-flight refuses.
        let msg_inflight = invoke(
            &client,
            "caller-mixed",
            "r-msg-inf",
            "msg-alias",
            vec![user("hi"), cli_state.clone()],
        );
        assert!(matches!(
            msg_inflight.disposition,
            model_connector::TransportDisposition::Refused(
                model_connector::Refusal::ForeignReasoningState
            )
        ));
        let msg_2 = invoke(
            &client,
            "caller-mixed",
            "r-msg-2",
            "msg-alias",
            vec![user("hi"), cli_state, user("next")],
        );
        let model_connector::TransportDisposition::Transported {
            receipt: r_msg_2, ..
        } = &msg_2.disposition
        else {
            panic!("msg_2 failed: {msg_2:?}");
        };
        assert_eq!(r_msg_2.foreign_reasoning_dropped, 1);

        // 5. ReasoningState isolation Messages -> CLI: in-flight refuses, prior-turn drops & seeds fresh (and triggers rejected quota).
        let cli_inflight = invoke(
            &client,
            "caller-mixed",
            "r-cli-inf",
            "cli-alias",
            vec![user("hi"), msg_state.clone()],
        );
        assert!(matches!(
            cli_inflight.disposition,
            model_connector::TransportDisposition::Refused(
                model_connector::Refusal::ForeignReasoningState
            )
        ));
        let cli_3 = invoke(
            &client,
            "caller-mixed",
            "r-cli-3",
            "cli-alias",
            vec![user("hi"), msg_state, user("next")],
        );
        let model_connector::TransportDisposition::Transported {
            receipt: r_cli_3, ..
        } = &cli_3.disposition
        else {
            panic!("cli_3 failed: {cli_3:?}");
        };
        assert_eq!(r_cli_3.foreign_reasoning_dropped, 1);

        // 6. CLI `plan_quota()` tagged `cli-custom`: ProviderRejected refuses CLI only, Messages still executes.
        let cli_rejected = invoke(
            &client,
            "caller-mixed",
            "r-cli-4",
            "cli-alias",
            vec![user("after reject")],
        );
        assert!(matches!(
            cli_rejected.disposition,
            model_connector::TransportDisposition::Refused(
                model_connector::Refusal::ProviderRejected
            )
        ));
        let msg_3 = invoke(
            &client,
            "caller-mixed",
            "r-msg-3",
            "msg-alias",
            vec![user("still works")],
        );
        assert!(matches!(
            msg_3.disposition,
            model_connector::TransportDisposition::Transported { .. }
        ));

        let argv_lines: Vec<String> = std::fs::read_to_string(at("argv.log"))
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(argv_lines.len(), 3);
        assert!(argv_lines[0].contains("--model cli-wire-model"));
        assert!(!argv_lines[0].contains("--resume"));
        assert!(argv_lines[1].contains(&format!("--resume {session_1} --fork-session")));
        assert!(!argv_lines[2].contains("--resume"));

        let seen_http = msg_seen.lock().unwrap();
        assert_eq!(seen_http.len(), 3);
        assert_eq!(seen_http[0].body["model"], "msg-wire-model");
        // Prior-turn CLI handle was dropped before Messages saw it.
        assert_eq!(seen_http[1].body["messages"].as_array().unwrap().len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn serve_config_with_readiness_names_failing_entry_id_without_leaking_secret() {
        const SECRET_1: &str = "sk-canary-serve-ready-111";
        const CRED_1: &str = "serve-cred-one";
        const CRED_2: &str = "serve-cred-two";

        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = std::env::temp_dir().join(format!(
            "claude-connector-serve-readiness-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let creds = dir.join("creds");
        std::fs::create_dir_all(&creds).unwrap();
        std::fs::write(creds.join(CRED_1), SECRET_1).unwrap();
        let key_file = dir.join("caller.key");
        std::fs::write(&key_file, "k".repeat(48)).unwrap();

        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: dir.join("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "entry-one".to_string(),
                    credential: Some(CRED_1.to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "https://one.example.test".to_string(),
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "entry-two".to_string(),
                    credential: Some(CRED_2.to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: "https://two.example.test".to_string(),
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![test_model("m1", "entry-one"), test_model("m2", "entry-two")],
            callers: vec![CallerConfig {
                caller_runtime_id: "caller-a".to_string(),
                connection_key_file: key_file,
                connection_key_epoch: 1,
                allowed_models: vec!["m1".to_string(), "m2".to_string()],
                max_concurrent_requests: 2,
                max_payload_bytes: MIN_PAYLOAD_BYTES,
                max_output_tokens: 4_096,
            }],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };
        let cfg_path = dir.join("connector.cc");
        write_config(&cfg_path, &config).unwrap();
        // SAFETY: guarded by CREDENTIALS_ENV_LOCK across all in-process tests touching CREDENTIALS_DIRECTORY.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", &creds) };

        let err =
            serve_config_with(&cfg_path, |_| panic!("serve should fail readiness")).unwrap_err();
        let rendered = format!("{err} {err:?}");
        assert!(
            matches!(
                err,
                ConfigError::UnusableEntry { ref id, field: "credential" } if id == "entry-two"
            ),
            "{rendered}"
        );
        assert!(rendered.contains("entry-two"), "{rendered}");
        for secret in [SECRET_1, CRED_1, CRED_2] {
            assert!(!rendered.contains(secret), "leaked {secret}: {rendered}");
        }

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
        let haiku_price = model_connector::PriceRow {
            base: model_connector::TokenRates {
                input: 1_000_000,
                cache_read: 100_000,
                cache_write: 1_250_000,
                output: 5_000_000,
            },
            bands: vec![model_connector::PriceBand {
                weekdays: vec![model_connector::Weekday::Mon],
                utc_hours: vec![1, 2],
                rates: model_connector::TokenRates {
                    input: 500_000,
                    cache_read: 50_000,
                    cache_write: 625_000,
                    output: 2_500_000,
                },
            }],
        };
        let mut priced_haiku = test_model("claude-haiku-5-5", "anthropic-primary");
        priced_haiku.price = Some(haiku_price.clone());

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
                        base_url: "https://primary.example.test".to_string(),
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
                priced_haiku,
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
        assert_eq!(routes.price_for("claude-haiku-5-5"), Some(&haiku_price));
        assert_eq!(
            routes.provider_for("claude-sonnet-5-5"),
            Some("anthropic-primary")
        );
        assert_eq!(routes.price_for("claude-sonnet-5-5"), None);
        assert_eq!(routes.provider_for("custom-model"), Some("local-stub"));
        assert_eq!(routes.price_for("custom-model"), None);
        assert_eq!(routes.provider_for("unlisted-model"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn priced_serve_records_receipt_cost_and_publishes_communal_spend_on_tcp_and_lease_socket() {
        use std::io::{Read, Write};
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::UnixStream;

        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = std::env::temp_dir().join(format!(
            "claude-connector-priced-serve-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let at = |name: &str| dir.join(name);
        for sub in ["work", "home", "prompts", "credentials"] {
            std::fs::create_dir_all(at(sub)).unwrap();
        }
        std::fs::set_permissions(at("prompts"), std::fs::Permissions::from_mode(0o700)).unwrap();

        let script = "#!/bin/sh\ncat > /dev/null\n";
        std::fs::write(at("claude"), script).unwrap();
        std::fs::set_permissions(at("claude"), std::fs::Permissions::from_mode(0o755)).unwrap();

        let secret_a = "a".repeat(48);
        let secret_b = "b".repeat(48);
        std::fs::write(at("caller-a.key"), &secret_a).unwrap();
        std::fs::write(at("caller-b.key"), &secret_b).unwrap();
        std::fs::write(at("credentials/cli-token"), "sk-ant-oat01-fake-token").unwrap();
        std::fs::write(at("credentials/cli-handle-secret"), "s".repeat(48)).unwrap();
        std::fs::write(at("credentials/msg-key"), "sk-msg-priced-key").unwrap();

        let reply = |id: &str, input_tokens: u64, output_tokens: u64| {
            serde_json::json!({
                "id": id,
                "content": [{"type": "text", "text": "ok"}],
                "stop_reason": "end_turn",
                "usage": {
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens
                }
            })
        };
        let (msg_url, seen_http) = spawn_http_mock(vec![
            reply("m1", 1_000_000, 1_000_000),
            reply("m2", 500_000, 500_000),
            reply("m3", 100_000, 50_000),
        ]);

        // Extreme rates ($500,000 per million tokens) prove pricing is visibility-only and never gates.
        let extreme_price = model_connector::PriceRow {
            base: model_connector::TokenRates {
                input: 500_000_000_000,
                cache_read: 0,
                cache_write: 0,
                output: 500_000_000_000,
            },
            bands: Vec::new(),
        };
        let mut priced_model = test_model("m-priced", "msg-entry");
        priced_model.price = Some(extreme_price);
        let unpriced_model = test_model("m-unpriced", "msg-entry");

        let lease_sock = at("lease.sock");
        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: at("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "cli-main".to_string(),
                    credential: Some("cli-token".to_string()),
                    wire: ProviderWire::ClaudeCodeCli {
                        binary: at("claude"),
                        binary_sha256: sha2::Sha256::digest(script.as_bytes()).into(),
                        work_dir: at("work"),
                        config_dir: at("home"),
                        prompt_dir: at("prompts"),
                        handle_secret_credential: "cli-handle-secret".to_string(),
                        instance: "priced-inst".to_string(),
                        deadline_ms: 600_000,
                        max_line_bytes: 4 << 20,
                        max_total_bytes: 64 << 20,
                        stderr_tail_bytes: 8192,
                        meter_model: Some("m-priced".to_string()),
                    },
                },
                ProviderEntry {
                    id: "msg-entry".to_string(),
                    credential: Some("msg-key".to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: msg_url,
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![priced_model, unpriced_model],
            callers: vec![
                CallerConfig {
                    caller_runtime_id: "caller-a".to_string(),
                    connection_key_file: at("caller-a.key"),
                    connection_key_epoch: 1,
                    allowed_models: vec!["m-priced".to_string()],
                    max_concurrent_requests: 4,
                    max_payload_bytes: 1 << 20,
                    max_output_tokens: 32_768,
                },
                CallerConfig {
                    caller_runtime_id: "caller-b".to_string(),
                    connection_key_file: at("caller-b.key"),
                    connection_key_epoch: 1,
                    allowed_models: vec!["m-unpriced".to_string()],
                    max_concurrent_requests: 4,
                    max_payload_bytes: 1 << 20,
                    max_output_tokens: 32_768,
                },
            ],
            lease_socket: Some(lease_sock.clone()),
            lease_holders: vec![LeaseHolderConfig {
                unix_user: "root".to_string(),
                caller_id: "caller-a".to_string(),
                provider: "cli-main".to_string(),
                unit: "agent@alice.service".to_string(),
                scope: LeaseScope::PerCaller,
            }],
            lease_max_ms: 3_600_000,
        };
        let cfg_path = at("connector.cc");
        write_config(&cfg_path, &config).unwrap();
        // SAFETY: guarded by CREDENTIALS_ENV_LOCK across all in-process tests touching CREDENTIALS_DIRECTORY.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", at("credentials")) };

        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let cfg_thread = cfg_path.clone();
        std::thread::spawn(move || {
            let _ = serve_bound_with(
                &cfg_thread,
                |addr| {
                    let _ = addr_tx.send(addr);
                },
                |_| (),
            );
        });
        let endpoint = addr_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !lease_sock.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "lease socket never bound"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        let client_a = model_connector::ConnectorClient::new(
            endpoint,
            &secret_a,
            2 << 20,
            Some(Duration::from_secs(5)),
        )
        .unwrap();
        let client_b = model_connector::ConnectorClient::new(
            endpoint,
            &secret_b,
            2 << 20,
            Some(Duration::from_secs(5)),
        )
        .unwrap();
        let user_msg = vec![model_connector::InputItem::UserText {
            text: "hi".to_string(),
        }];

        // Call 1: priced request records 1_000_000_000_000 micro-USD on receipt.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let mut req1 = model_connector::ProviderRequest::new(
            "req-priced-1",
            "conv-daemon-test",
            "m-priced",
            "Be brief.",
            1024,
        );
        req1.input = user_msg.clone();
        let hash1 = model_connector::provider_request_sha256(&req1).unwrap();
        let inv1 = model_connector::TransportInvocation::new("caller-a", now + 60_000, hash1, req1)
            .unwrap();
        let r1 = client_a.execute(&inv1).unwrap();
        r1.validate_against(&inv1).unwrap();
        let model_connector::TransportDisposition::Transported { receipt: rec1, .. } =
            &r1.disposition
        else {
            panic!("expected transported r1: {r1:?}");
        };
        assert_eq!(rec1.cost_micro_usd, Some(1_000_000_000_000));

        // Replay of req-priced-1 must not hit the backend or double-count monthly spend.
        let r1_replay = client_a.execute(&inv1).unwrap();
        r1_replay.validate_against(&inv1).unwrap();
        assert_eq!(r1_replay, r1);

        // Call 2: even at $1,000,000 accumulated spend, a second priced call proceeds without gating.
        let r2 = invoke(
            &client_a,
            "caller-a",
            "req-priced-2",
            "m-priced",
            user_msg.clone(),
        );
        let model_connector::TransportDisposition::Transported { receipt: rec2, .. } =
            &r2.disposition
        else {
            panic!("expected transported r2: {r2:?}");
        };
        assert_eq!(rec2.cost_micro_usd, Some(500_000_000_000));

        // Call 3: unpriced model call for caller-b leaves receipt cost None and increments calls_without_price.
        let r3 = invoke(
            &client_b,
            "caller-b",
            "req-unpriced-1",
            "m-unpriced",
            user_msg,
        );
        let model_connector::TransportDisposition::Transported { receipt: rec3, .. } =
            &r3.disposition
        else {
            panic!("expected transported r3: {r3:?}");
        };
        assert_eq!(rec3.cost_micro_usd, None);
        assert_eq!(seen_http.lock().unwrap().len(), 3);

        // Both callers see identical communal monthly spend rows over TCP usage_readout.
        let tcp_a = client_a.usage_readout("caller-a").unwrap();
        let tcp_b = client_b.usage_readout("caller-b").unwrap();
        assert_eq!(tcp_a.spend, tcp_b.spend);
        assert_eq!(tcp_a.spend.len(), 2);
        let row_a = tcp_a
            .spend
            .iter()
            .find(|r| r.caller == "caller-a")
            .expect("caller-a spend row");
        assert_eq!(row_a.model, "m-priced");
        assert_eq!(row_a.calls, 2);
        assert_eq!(row_a.cost_micro_usd, 1_500_000_000_000);
        assert_eq!(row_a.calls_without_price, 0);

        let row_b = tcp_a
            .spend
            .iter()
            .find(|r| r.caller == "caller-b")
            .expect("caller-b spend row");
        assert_eq!(row_b.model, "m-unpriced");
        assert_eq!(row_b.calls, 1);
        assert_eq!(row_b.cost_micro_usd, 0);
        assert_eq!(row_b.calls_without_price, 1);

        // Unix lease socket ClaudeUsageReadout matches TCP usage_readout.spend.
        let mut lease_stream = UnixStream::connect(&lease_sock).unwrap();
        lease_stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        lease_stream
            .write_all(&crate::lease::encode_frame(
                &crate::lease::LeaseMessage::ClaudeUsageReadoutRequest(
                    crate::lease::LeaseUsageReadoutRequest {},
                ),
            ))
            .unwrap();
        let mut raw = Vec::new();
        lease_stream.read_to_end(&mut raw).unwrap();
        let Some(crate::lease::LeaseMessage::ClaudeUsageReadout(lease_readout)) =
            crate::lease::decode_frame(&raw)
        else {
            panic!("expected ClaudeUsageReadout on lease socket");
        };
        assert_eq!(lease_readout.spend, tcp_a.spend);

        let _ = std::fs::remove_dir_all(&dir);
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
    #[test]
    fn openai_chat_serve_routes_isolates_state_and_checks_readiness() {
        const SECRET_OAI: &str = "sk-canary-oai-daemon-3333";
        const SECRET_MSG: &str = "sk-canary-msg-daemon-4444";

        let _env_guard = CREDENTIALS_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir =
            std::env::temp_dir().join(format!("claude-connector-oai-serve-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let creds = dir.join("creds");
        std::fs::create_dir_all(&creds).unwrap();
        std::fs::write(creds.join("oai-cred"), SECRET_OAI).unwrap();
        std::fs::write(creds.join("msg-cred"), SECRET_MSG).unwrap();
        let key_file = dir.join("caller.key");
        let caller_secret = "m".repeat(48);
        std::fs::write(&key_file, &caller_secret).unwrap();

        let (url_keyed, seen_keyed) = spawn_http_mock(vec![
            serde_json::json!({
                "id": "oai_k_1",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": null,
                        "reasoning_content": "oai reasoning",
                        "tool_calls": [{
                            "id": "call_oai_1",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": "{\"q\":\"x\"}"}
                        }]
                    },
                    "finish_reason": "tool_calls"
                }],
                "usage": {"prompt_tokens": 5, "completion_tokens": 3}
            }),
            serde_json::json!({
                "id": "oai_k_2",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "replayed ok"},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 8, "completion_tokens": 2}
            }),
        ]);
        let (url_local, seen_local) = spawn_http_mock(vec![serde_json::json!({
            "id": "oai_l_1",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "local ok"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 4, "completion_tokens": 2}
        })]);
        let (url_msg, seen_msg) = spawn_http_mock(vec![serde_json::json!({
            "id": "msg_1",
            "content": [
                {"type": "thinking", "thinking": "msg thought", "signature": "sig-msg"},
                {"type": "text", "text": "msg ok"}
            ],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 4, "output_tokens": 2}
        })]);

        let model_row = |id: &str, provider: &str, upstream: &str| ModelRow {
            id: id.to_string(),
            provider: provider.to_string(),
            upstream: upstream.to_string(),
            ..test_model(id, provider)
        };

        let config = ClaudeConnectorConfig {
            listen: "127.0.0.1:0".to_string(),
            replay_store: dir.join("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![
                ProviderEntry {
                    id: "oai-keyed".to_string(),
                    credential: Some("oai-cred".to_string()),
                    wire: ProviderWire::OpenAiChat {
                        base_url: format!("{url_keyed}/v1"),
                        strict_unsupported: vec!["minLength".to_string()],
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "oai-local".to_string(),
                    credential: None,
                    wire: ProviderWire::OpenAiChat {
                        base_url: format!("{url_local}/v1"),
                        strict_unsupported: vec![],
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
                ProviderEntry {
                    id: "msg-entry".to_string(),
                    credential: Some("msg-cred".to_string()),
                    wire: ProviderWire::AnthropicMessages {
                        base_url: url_msg,
                        deadline_ms: 60_000,
                        max_response_bytes: 16 << 20,
                    },
                },
            ],
            models: vec![
                model_row("model-oai-keyed", "oai-keyed", "deepseek-chat"),
                model_row("model-oai-local", "oai-local", "local-model"),
                model_row("model-msg", "msg-entry", "claude-upstream"),
            ],
            callers: vec![CallerConfig {
                caller_runtime_id: "caller-oai".to_string(),
                connection_key_file: key_file,
                connection_key_epoch: 1,
                allowed_models: vec![
                    "model-oai-keyed".to_string(),
                    "model-oai-local".to_string(),
                    "model-msg".to_string(),
                ],
                max_concurrent_requests: 4,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 32_768,
            }],
            lease_socket: None,
            lease_holders: Vec::new(),
            lease_max_ms: 3_600_000,
        };

        // Readiness check fails naming `oai-keyed` when its credential is empty and never leaks secret.
        std::fs::write(creds.join("oai-cred"), "").unwrap();
        let bad_ready = readiness_of_in(&config, Some(&creds))
            .map(drop)
            .unwrap_err();
        let rendered = format!("{bad_ready} {bad_ready:?}");
        assert!(
            matches!(
                bad_ready,
                ConfigError::UnusableEntry { ref id, field: "credential" }
                    if id == "oai-keyed"
            ),
            "{rendered}"
        );
        assert!(!rendered.contains(SECRET_OAI), "{rendered}");
        assert!(!rendered.contains(SECRET_MSG), "{rendered}");
        std::fs::write(creds.join("oai-cred"), SECRET_OAI).unwrap();
        assert!(readiness_of_in(&config, Some(&creds)).is_ok());

        let cfg_path = dir.join("connector.cc");
        write_config(&cfg_path, &config).unwrap();
        // SAFETY: guarded by CREDENTIALS_ENV_LOCK across all in-process tests touching CREDENTIALS_DIRECTORY.
        unsafe { std::env::set_var("CREDENTIALS_DIRECTORY", &creds) };

        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let cfg_thread = cfg_path.clone();
        std::thread::spawn(move || {
            let _ = serve_bound_with(
                &cfg_thread,
                |addr| {
                    let _ = addr_tx.send(addr);
                },
                |_| (),
            );
        });
        let endpoint = addr_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let client = model_connector::ConnectorClient::new(
            endpoint,
            &caller_secret,
            2 << 20,
            Some(Duration::from_secs(5)),
        )
        .unwrap();

        let user_msg = vec![model_connector::InputItem::UserText {
            text: "hello".to_string(),
        }];
        let res_keyed = invoke(
            &client,
            "caller-oai",
            "req-oai-1",
            "model-oai-keyed",
            user_msg.clone(),
        );
        let res_local = invoke(
            &client,
            "caller-oai",
            "req-oai-local",
            "model-oai-local",
            user_msg.clone(),
        );
        let res_msg = invoke(
            &client,
            "caller-oai",
            "req-msg-1",
            "model-msg",
            user_msg.clone(),
        );

        for (res, expected_provider, expected_model) in [
            (&res_keyed, "oai-keyed", "model-oai-keyed"),
            (&res_local, "oai-local", "model-oai-local"),
            (&res_msg, "msg-entry", "model-msg"),
        ] {
            let model_connector::TransportDisposition::Transported { receipt, .. } =
                &res.disposition
            else {
                panic!("expected transported for {expected_provider}: {res:?}");
            };
            assert_eq!(receipt.provider, expected_provider);
            assert_eq!(receipt.model, expected_model);
            let dbg = format!("{res:?}");
            assert!(!dbg.contains(SECRET_OAI));
            assert!(!dbg.contains(SECRET_MSG));
        }

        // Replay own OpenAiChat state + tool result back to oai-keyed succeeds.
        let mut own_replay = user_msg.clone();
        own_replay.extend(res_keyed.transcript_items());
        own_replay.push(model_connector::InputItem::ToolResult {
            call_id: "call_oai_1".to_string(),
            output: "found".to_string(),
        });
        let res_replayed = invoke(
            &client,
            "caller-oai",
            "req-oai-2",
            "model-oai-keyed",
            own_replay,
        );
        assert!(matches!(
            res_replayed.disposition,
            model_connector::TransportDisposition::Transported { .. }
        ));

        // Foreign ReasoningState between OpenAiChat and AnthropicMessages is refused in-flight.
        let mut oai_to_msg = user_msg.clone();
        oai_to_msg.extend(res_keyed.transcript_items());
        let refused_msg = invoke(
            &client,
            "caller-oai",
            "req-cross-1",
            "model-msg",
            oai_to_msg,
        );
        assert_eq!(
            refused_msg.disposition,
            model_connector::TransportDisposition::Refused(
                model_connector::Refusal::ForeignReasoningState
            )
        );

        let mut msg_to_oai = user_msg;
        msg_to_oai.extend(res_msg.transcript_items());
        let refused_oai = invoke(
            &client,
            "caller-oai",
            "req-cross-2",
            "model-oai-keyed",
            msg_to_oai,
        );
        assert_eq!(
            refused_oai.disposition,
            model_connector::TransportDisposition::Refused(
                model_connector::Refusal::ForeignReasoningState
            )
        );

        let sk = seen_keyed.lock().unwrap();
        assert_eq!(sk.len(), 2);
        assert_eq!(
            sk[0].authorization.as_deref(),
            Some(format!("Bearer {SECRET_OAI}").as_str())
        );
        assert_eq!(sk[0].body["model"], "deepseek-chat");
        assert_eq!(
            sk[1].body["messages"][2]["reasoning_content"],
            "oai reasoning"
        );

        let sl = seen_local.lock().unwrap();
        assert_eq!(sl.len(), 1);
        assert_eq!(sl[0].authorization, None);
        assert_eq!(sl[0].body["model"], "local-model");

        let sm = seen_msg.lock().unwrap();
        assert_eq!(sm.len(), 1);
        assert_eq!(sm[0].x_api_key.as_deref(), Some(SECRET_MSG));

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
