use std::path::PathBuf;
use std::time::Duration;

use model_connector::{PriceRow, ReasoningEffort};
use serde::{Deserialize, Serialize};

/// One configured provider entry in the connector's v4 config document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderEntry {
    /// Provider tag written on receipts and reasoning state items.
    pub id: String,
    /// Systemd credential name under `$CREDENTIALS_DIRECTORY`; `None` only for
    /// a loopback HTTP `base_url`.
    pub credential: Option<String>,
    pub wire: ProviderWire,
}

/// Wire protocol and per-provider backend parameters for a [`ProviderEntry`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProviderWire {
    AnthropicMessages {
        base_url: String,
        deadline_ms: u64,
        max_response_bytes: usize,
    },
    OpenAiChat {
        base_url: String,
        strict_unsupported: Vec<String>,
        deadline_ms: u64,
        max_response_bytes: usize,
    },
    ClaudeCodeCli {
        binary: PathBuf,
        binary_sha256: [u8; 32],
        work_dir: PathBuf,
        config_dir: PathBuf,
        prompt_dir: PathBuf,
        handle_secret_credential: String,
        instance: String,
        deadline_ms: u64,
        max_line_bytes: usize,
        max_total_bytes: usize,
        stderr_tail_bytes: usize,
        meter_model: Option<String>,
    },
}

/// One caller-facing model routed to a [`ProviderEntry`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRow {
    /// Caller-facing model id named in `ProviderRequest.model` and `allowed_models`.
    pub id: String,
    /// Id of the [`ProviderEntry`] that serves this model.
    pub provider: String,
    /// Provider-side model name sent on the wire.
    pub upstream: String,
    pub efforts: EffortMap,
    pub unset_effort: Option<String>,
    pub forced_tool_choice: ForcedToolChoice,
    pub output_schema: OutputSchemaSupport,
    pub strict_tools: bool,
    pub price: Option<PriceRow>,
}

impl ModelRow {
    pub(crate) fn resolve_effort(
        &self,
        requested: Option<ReasoningEffort>,
    ) -> Result<Option<&str>, String> {
        match requested {
            Some(effort) => self.efforts.get(effort).map(Some).ok_or_else(|| {
                format!(
                    "model {} does not support reasoning effort {effort:?}",
                    self.id
                )
            }),
            None => Ok(self.unset_effort.as_deref()),
        }
    }

    pub(crate) fn thinking_active(effort: Option<&str>) -> bool {
        effort.is_some_and(|level| level != "none")
    }

    pub(crate) fn allows_forced_tool_choice(&self, thinking_active: bool) -> bool {
        match self.forced_tool_choice {
            ForcedToolChoice::Always => true,
            ForcedToolChoice::WithoutThinking => !thinking_active,
            ForcedToolChoice::Never => false,
        }
    }
}

/// Maps each contract [`ReasoningEffort`] to the provider's wire value.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffortMap {
    pub low: Option<String>,
    pub medium: Option<String>,
    pub high: Option<String>,
    pub max: Option<String>,
}

impl EffortMap {
    pub fn get(&self, effort: ReasoningEffort) -> Option<&str> {
        match effort {
            ReasoningEffort::Low => self.low.as_deref(),
            ReasoningEffort::Medium => self.medium.as_deref(),
            ReasoningEffort::High => self.high.as_deref(),
            ReasoningEffort::Max => self.max.as_deref(),
        }
    }
}

/// Whether the model accepts `ToolChoice::Required` (`tool_choice: any` / `required`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForcedToolChoice {
    Always,
    WithoutThinking,
    Never,
}

/// Whether the model natively enforces a request's output JSON schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputSchemaSupport {
    Native,
    None,
}

/// What the connector's binary hands the backend. Every path is absolute.
#[derive(Debug, Clone)]
pub struct ClaudeCodeConfig {
    /// Provider tag written on receipts and reasoning state items.
    pub provider_id: String,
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
    /// The name of the systemd credential that holds the child's subscription token, under
    /// `$CREDENTIALS_DIRECTORY`.
    pub token_credential: String,
    /// The name of the systemd credential that holds the handle secret: the
    /// key every handle is authenticated with.
    pub handle_secret_credential: String,
    /// The connector instance id written into every handle.
    pub instance: String,
    /// Upstream model name used for the subscription plan meter's minimal call.
    pub meter_model: Option<String>,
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
