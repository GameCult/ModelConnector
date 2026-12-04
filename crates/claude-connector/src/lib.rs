//! The Claude backend of the connector kit. [`ClaudeCodeBackend`] answers each
//! call by driving the unmodified `claude` binary once, in print mode with
//! stream-json in and out, with every tool, MCP server, settings source and
//! plugin switched off. A binary wires it to [`model_connector::serve`].

pub mod ask;
mod backend;
mod config;
mod credential;
mod daemon;
mod handle;
mod http;
mod launch;
#[cfg(target_os = "linux")]
mod lease;
#[cfg(target_os = "linux")]
pub mod lease_run;
mod messages;
mod meter;
mod openai_chat;
mod process;
mod quota;
mod router;
mod stream;
#[cfg(target_os = "linux")]
mod unit;

pub use backend::{ClaudeCodeBackend, StderrSink};
pub use config::{
    ClaudeCodeConfig, ClaudeCodeLimits, EffortMap, ForcedToolChoice, ModelRow, OutputSchemaSupport,
    ProviderEntry, ProviderWire,
};
pub use credential::{CredentialTokenSource, TokenSource};
pub use daemon::{
    ClaudeConnectorConfig, ConfigError, LeaseHolderConfig, check_ready, load_config, write_config,
};
#[cfg(unix)]
pub use daemon::{check_prompt_dir, serve_config};
pub use handle::{FsSessionStore, MIN_SECRET_BYTES, SessionStore};
pub use launch::ChildEnv;
#[cfg(target_os = "linux")]
pub use lease::{
    LeaseGranted, LeaseHolder, LeaseLimits, LeaseMessage, LeaseRefusalKind, LeaseRefused,
    LeaseRequest, LeaseUsageReadoutRequest, MAX_LEASE_FRAME_BYTES, PeerCredentials, PeerUnit,
    PeerUnits, decode_frame, encode_frame, peer_credentials, serve_leases, user_uid,
};
pub use messages::{MessagesBackend, MessagesConfig};
pub use openai_chat::{OpenAiChatBackend, OpenAiChatConfig};
#[cfg(unix)]
pub use process::StdProcessPort;
pub use process::{ProcessPort, RunningChild, StdoutRead};
pub use quota::QuotaCell;
pub use router::RouterBackend;
#[cfg(target_os = "linux")]
pub use unit::SystemdUnits;
