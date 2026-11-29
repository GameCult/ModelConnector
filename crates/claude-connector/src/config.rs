use std::path::PathBuf;
use std::time::Duration;
nuse serde::{Deserialize, Serialize};

/// The provider tag the kit puts on every receipt and on the reasoning state
/// of this backend. It is distinct from any Messages-API backend's tag, so the
/// kit treats each backend's state as foreign to the other.
pub(crate) const PROVIDER: &str = "claude-code";

/// Which credential the child authenticates with. One choice for the whole
/// connector; the credential itself is the systemd credential
/// [`ClaudeCodeConfig::token_credential`] names, and it reaches the child on a
/// pipe whichever this is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClaudeAuth {
    /// The subscription's OAuth token. The plan's usage is metered.
    #[default]
    OAuthToken,
    /// An Anthropic API key. Nothing is metered: a key has no subscription plan.
    ApiKey,
}

impl ClaudeAuth {
    /// The variable that tells the CLI which descriptor holds the credential.
    pub(crate) fn fd_var(self) -> &'static str {
        match self {
            Self::OAuthToken => "CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR",
            Self::ApiKey => "CLAUDE_CODE_API_KEY_FILE_DESCRIPTOR",
        }
    }

    /// Whether the credential has a subscription plan to meter.
    pub(crate) fn is_metered(self) -> bool {
        self == Self::OAuthToken
    }
}

/// What the connector's binary hands the backend. Every path is absolute.
#[derive(Debug, Clone)]
pub struct ClaudeCodeConfig {
    /// The `claude` executable.
    pub claude_binary: PathBuf,
    /// The SHA-256 the executable must have for [`ready`](model_connector::ProviderBackend::ready).
    pub claude_binary_sha256: [u8; 32],
    /// An empty directory the connector owns: the CLI writes its cwd, git state
    /// and platform into the system prompt.
    pub work_dir: PathBuf,
    /// Passed to the child as `CLAUDE_CONFIG_DIR` and `HOME`; it holds the
    /// CLI's session store.
    pub config_dir: PathBuf,
    /// A directory the connector owns (mode 0700), where each call's system
    /// prompt is staged for the child.
    pub prompt_dir: PathBuf,
    /// The name of the systemd credential that holds the child's credential, under
    /// `$CREDENTIALS_DIRECTORY`.
    pub token_credential: String,
    /// Which credential that is: the subscription token or an API key.
    pub auth: ClaudeAuth,
    /// The name of the systemd credential that holds the handle secret: the
    /// key every handle is authenticated with.
    pub handle_secret_credential: String,
    /// The connector instance id written into every handle.
    pub instance: String,
    pub limits: ClaudeCodeLimits,
}

/// The bounds of one child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaudeCodeLimits {
    /// The whole call, spawn to result.
    pub deadline: Duration,
    pub max_line_bytes: usize,
    pub max_total_bytes: usize,
    pub stderr_tail_bytes: usize,
}
