//! The Messages API backend: one non-streaming `POST /v1/messages` per call,
//! authenticated with an Anthropic API key. It is the backend of a connector
//! whose document says `auth` is an API key; the `claude` CLI is never spawned
//! for it. Tools, tool calls and results, thinking blocks, cache breakpoints
//! and cache usage map natively; the contract's shapes are unchanged.
//!
//! API facts this module follows were read from the Claude API reference on
//! 2026-11-29 (`anthropic-version: 2026-10-21`):
//! - `claude-sonnet-5-5`, `claude-opus-5-5` and any model
//!   [`rejects_forced_tool_choice`] does not name answer a forced
//!   `tool_choice` (`any`, `tool`) with a 400. [`ToolChoice::Required`] is
//!   `tool_choice: any` on a model that accepts it and a typed refusal before
//!   sending on one that does not; the request's `system` never depends on it.
//!   Thinking is `{"type":"adaptive"}` with `output_config.effort`
//!   (`thinking.budget_tokens` is rejected), and a request's output schema is
//!   `output_config.format` (`json_schema`) instead of a forced tool.
//! - A thinking block is replayed unchanged, in transcript order; the API
//!   drops one its model cannot read. Its `signature` is the provider's.
//! - Usage reports thinking tokens in `output_tokens_details.thinking_tokens`
//!   (a detail of `output_tokens`) and `input_tokens` apart from `cache_read_input_tokens` and
//!   `cache_creation_input_tokens`.
//!
//! The key is read from the systemd credential at every call and reaches the
//! HTTP client as the `x-api-key` header; it is in no environment, argument,
//! log line or message. A failed call is never run again, and a redirect is
//! never followed: it would carry the key to whatever host it names.
//!
//! Failures are typed as the Persona drain reads them: no answer could be had
//! (connection, deadline, 5xx, 429, 402, 3xx) is an outage kind, and only a
//! request or answer the provider refused is a strike. Two 400
//! `invalid_request_error` answers are the exception: the provider reports a
//! spent balance and the operator's Console spend limit as a 400 whose message
//! begins with a fixed string (`SPEND_EXHAUSTED`), and only that string tells
//! them from a bad request, so they are matched, as 402 is, to `Authentication`.
//!
//! The assistant turn is replayed from what the contract carries: thinking
//! blocks as parsed, text by its text, tool calls by id, name and input. The
//! contract has no shape for a block of another type or for a tool call's other
//! fields, and the API rejects an empty text block, so those are not replayed;
//! with no server tools sent, no response carries one.

use std::time::Duration;

use model_connector::{
    CacheRetention, FailureKind, InputItem, PlanQuotaSnapshot, ProviderBackend, ProviderCall,
    ProviderRequest, ReasoningEffort, StopReason, ToolChoice, TransportEvent,
    TransportEventPayload, TransportOutcome, TransportResult, Usage,
};
use serde_json::{Map, Value, json};

use crate::backend::TokenSource;

/// The provider tag on every receipt and every reasoning block of this
/// backend; distinct from the CLI backend's tag.
pub(crate) const PROVIDER: &str = "anthropic-messages";
const ENDPOINT: &str = "https://api.anthropic.com";
const API_VERSION: &str = "2026-10-21";
/// The longest provider message a receipt carries.
const MESSAGE_BYTES: usize = 2048;

/// Whether the API answers `tool_choice: any` with a 400 for this model, by
/// the table in the tool-use docs (read 2026-11-29). A model not named as
/// accepting it is treated as rejecting it, so a new model is refused here
/// until someone reads its row.
fn rejects_forced_tool_choice(model: &str) -> bool {
    let base = match model.rsplit_once('-') {
        Some((base, date)) if date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit()) => base,
        _ => model,
    };
    !matches!(
        base,
        "claude-opus-5"
            | "claude-sonnet-5"
            | "claude-haiku-5-5"
            | "claude-haiku-4-5"
            | "claude-opus-4-8"
            | "claude-opus-4-7"
            | "claude-opus-4-6"
            | "claude-opus-4-5"
            | "claude-sonnet-4-6"
            | "claude-sonnet-4-5"
    )
}

/// What the connector's binary hands the backend.
#[derive(Debug, Clone)]
pub struct MessagesConfig {
    /// The name of the systemd credential that holds the API key, under
    /// `$CREDENTIALS_DIRECTORY`.
    pub key_credential: String,
    /// The whole call, connect to the last byte of the response.
    pub deadline: Duration,
    /// The largest response body read.
    pub max_response_bytes: usize,
}

/// Answers each call with one HTTP request to the Messages API.
pub struct MessagesBackend {
    agent: ureq::Agent,
    endpoint: String,
    keys: Box<dyn TokenSource>,
    max_response_bytes: u64,
}

impl MessagesBackend {
    /// The backend over the real API, with the key read from the credential
    /// `config.key_credential` names.
    pub fn new(config: MessagesConfig) -> Self {
        let keys = Box::new(crate::backend::CredentialTokenSource::from_environment(
            config.key_credential.clone(),
        ));
        Self::with_parts(config, keys, ENDPOINT.to_string())
    }

    pub(crate) fn with_parts(
        config: MessagesConfig,
        keys: Box<dyn TokenSource>,
        endpoint: String,
    ) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(config.deadline))
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into();
        Self {
            agent,
            endpoint,
            keys,
            max_response_bytes: config.max_response_bytes as u64,
        }
    }

    fn run(&self, request: &ProviderRequest) -> (Vec<TransportEvent>, TransportOutcome) {
        let Some(key) = self.keys.read() else {
            return failed(
                FailureKind::Authentication,
                "anthropic-messages: the connector has no API key".to_string(),
                Some(zero_usage()),
            );
        };
        let body = match render(request).and_then(|body| {
            serde_json::to_vec(&body).map_err(|_| "the request could not be encoded".to_string())
        }) {
            Ok(body) => body,
            Err(message) => {
                return failed(
                    FailureKind::InvalidRequest,
                    format!("anthropic-messages: {message}"),
                    Some(zero_usage()),
                );
            }
        };
        let sent = self
            .agent
            .post(format!("{}/v1/messages", self.endpoint))
            .header("x-api-key", key.as_str())
            .header("anthropic-version", API_VERSION)
            .header("content-type", "application/json")
            .send(&body[..]);
        let mut response = match sent {
            Ok(response) => response,
            Err(error) => return transport_failure(&error),
        };
        let status = response.status().as_u16();
        let text = match response
            .body_mut()
            .with_config()
            .limit(self.max_response_bytes)
            .read_to_vec()
        {
            Ok(bytes) => bytes,
            Err(error) => return transport_failure(&error),
        };
        if !(200..300).contains(&status) {
            return http_failure(status, &text);
        }
        let required = request.tool_choice == ToolChoice::Required && !request.tools.is_empty();
        match parse(&text, required) {
            Ok(done) => {
                let events = done
                    .payloads
                    .into_iter()
                    .enumerate()
                    .map(|(sequence, payload)| TransportEvent {
                        sequence: sequence as u64,
                        payload,
                    })
                    .collect();
                (
                    events,
                    TransportOutcome::Completed {
                        provider_response_id: done.id,
                        stop_reason: done.stop_reason,
                        usage: done.usage,
                    },
                )
            }
            Err(failure) => failed(failure.kind, failure.message, failure.usage),
        }
    }
}

impl ProviderBackend for MessagesBackend {
    fn ready(&self) -> Result<(), &'static str> {
        match self.keys.read() {
            Some(_) => Ok(()),
            None => Err(self.keys.missing()),
        }
    }

    fn provider(&self) -> &str {
        PROVIDER
    }

    fn plan_quota(&self) -> PlanQuotaSnapshot {
        PlanQuotaSnapshot::default()
    }

    fn execute(&self, call: &ProviderCall) -> TransportResult {
        let (events, outcome) = self.run(call.request());
        call.transported(events, outcome)
    }
}

// ---- request ----

/// The request body, or what is wrong with the request.
fn render(request: &ProviderRequest) -> Result<Value, String> {
    let mut body = Map::new();
    body.insert("model".into(), json!(request.model));
    body.insert("max_tokens".into(), json!(request.max_output_tokens));

    // Breakpoints, when caching is asked: after the tools, after the system
    // prompt and on the last message (three of the API's four). The render
    // order is tools, system, messages, and an entry is written only where a
    // breakpoint sits, so the stable prefix is reused by a later turn whose
    // messages differ.
    let mark = request.cache_retention.map(cache_mark);

    let mut system = json!({"type": "text", "text": request.instructions});
    if let Some(mark) = &mark {
        system["cache_control"] = mark.clone();
    }
    body.insert("system".into(), json!([system]));

    let mut messages = messages_of(&request.input)?;
    if let Some(mark) = &mark {
        mark_last_message(&mut messages, mark.clone());
    }
    body.insert("messages".into(), Value::Array(messages));

    if !request.tools.is_empty() {
        let mut tools = Vec::with_capacity(request.tools.len());
        for tool in &request.tools {
            let schema: Value = serde_json::from_str(&tool.parameters_json)
                .map_err(|_| format!("tool {} has parameters that are not JSON", tool.name))?;
            tools.push(json!({
                "name": tool.name,
                "description": tool.description,
                "input_schema": schema,
            }));
        }
        if let (Some(mark), Some(last)) = (&mark, tools.last_mut()) {
            last["cache_control"] = mark.clone();
        }
        body.insert("tools".into(), Value::Array(tools));
        let kind = if request.tool_choice == ToolChoice::Required {
            if rejects_forced_tool_choice(&request.model) {
                return Err(format!(
                    "model {} does not accept a required tool choice",
                    request.model
                ));
            }
            Some("any")
        } else if !request.parallel_tool_calls {
            Some("auto")
        } else {
            None
        };
        if let Some(kind) = kind {
            let mut choice = json!({"type": kind});
            if !request.parallel_tool_calls {
                choice["disable_parallel_tool_use"] = json!(true);
            }
            body.insert("tool_choice".into(), choice);
        }
    }

    let mut output = Map::new();
    if let Some(effort) = request.reasoning_effort {
        body.insert("thinking".into(), json!({"type": "adaptive"}));
        output.insert("effort".into(), json!(effort_name(effort)));
    }
    if let Some(schema) = &request.output_schema_json {
        let schema: Value = serde_json::from_str(schema)
            .map_err(|_| "the output schema is not JSON".to_string())?;
        output.insert(
            "format".into(),
            json!({"type": "json_schema", "schema": schema}),
        );
    }
    if !output.is_empty() {
        body.insert("output_config".into(), Value::Object(output));
    }
    Ok(Value::Object(body))
}

fn effort_name(effort: ReasoningEffort) -> &'static str {
    match effort {
        ReasoningEffort::Low => "low",
        ReasoningEffort::Medium => "medium",
        ReasoningEffort::High => "high",
        ReasoningEffort::Max => "max",
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    User,
    Assistant,
}

/// The transcript as alternating messages: consecutive assistant-side items
/// (reasoning, text, tool calls) are one assistant message in their order,
/// consecutive user-side items (text, tool results) one user message with its
/// tool results first, as the API requires.
fn messages_of(input: &[InputItem]) -> Result<Vec<Value>, String> {
    let mut messages: Vec<Value> = Vec::new();
    let mut open: Option<(Role, Vec<Value>)> = None;
    for item in input {
        let (role, block) = block_of(item)?;
        match &mut open {
            Some((current, blocks)) if *current == role => blocks.push(block),
            _ => {
                if let Some(done) = open.take() {
                    messages.push(message_of(done));
                }
                open = Some((role, vec![block]));
            }
        }
    }
    if let Some(done) = open {
        messages.push(message_of(done));
    }
    Ok(messages)
}

fn message_of((role, mut blocks): (Role, Vec<Value>)) -> Value {
    if role == Role::User {
        blocks.sort_by_key(|block| block["type"] != "tool_result");
    }
    json!({
        "role": if role == Role::User { "user" } else { "assistant" },
        "content": blocks,
    })
}

fn block_of(item: &InputItem) -> Result<(Role, Value), String> {
    Ok(match item {
        InputItem::UserText { text } => (Role::User, json!({"type": "text", "text": text})),
        InputItem::AssistantText { text } => {
            (Role::Assistant, json!({"type": "text", "text": text}))
        }
        InputItem::ToolCall {
            call_id,
            name,
            arguments,
        } => {
            let input: Value = serde_json::from_str(arguments)
                .ok()
                .filter(Value::is_object)
                .ok_or_else(|| format!("the arguments of call {call_id} are not a JSON object"))?;
            (
                Role::Assistant,
                json!({"type": "tool_use", "id": call_id, "name": name, "input": input}),
            )
        }
        InputItem::ToolResult { call_id, output } => (
            Role::User,
            json!({"type": "tool_result", "tool_use_id": call_id, "content": output}),
        ),
        InputItem::ReasoningState {
            provider, state, ..
        } => {
            let block: Value = serde_json::from_slice(state)
                .ok()
                .filter(|block: &Value| {
                    provider == PROVIDER
                        && matches!(
                            block["type"].as_str(),
                            Some("thinking" | "redacted_thinking")
                        )
                })
                .ok_or_else(|| {
                    "a reasoning state is not a thinking block of this provider".to_string()
                })?;
            (Role::Assistant, block)
        }
    })
}

fn cache_mark(retention: CacheRetention) -> Value {
    match retention {
        CacheRetention::Short => json!({"type": "ephemeral"}),
        CacheRetention::Long => json!({"type": "ephemeral", "ttl": "1h"}),
    }
}

/// Puts the breakpoint on the last block of the last message that can carry
/// it (a thinking block cannot).
fn mark_last_message(messages: &mut [Value], mark: Value) {
    let Some(blocks) = messages
        .last_mut()
        .and_then(|message| message["content"].as_array_mut())
    else {
        return;
    };
    if let Some(block) = blocks.iter_mut().rev().find(|block| {
        !matches!(
            block["type"].as_str(),
            Some("thinking" | "redacted_thinking")
        )
    }) {
        block["cache_control"] = mark;
    }
}

// ---- response ----

struct Done {
    id: Option<String>,
    payloads: Vec<TransportEventPayload>,
    stop_reason: StopReason,
    usage: Usage,
}

struct Failure {
    kind: FailureKind,
    message: String,
    usage: Option<Usage>,
}

/// `required`: the request forced a tool call, so an answer without one is a
/// failure, never a completed turn.
fn parse(bytes: &[u8], required: bool) -> Result<Done, Failure> {
    let provider_failure = |message: &str, usage: Option<Usage>| Failure {
        kind: FailureKind::Provider,
        message: format!("anthropic-messages: {message}"),
        usage,
    };
    let response: Value = serde_json::from_slice(bytes)
        .map_err(|_| provider_failure("the response is not JSON", None))?;
    let usage = usage_of(&response["usage"]);
    let blocks = response["content"]
        .as_array()
        .ok_or_else(|| provider_failure("the response has no content", usage.clone()))?;
    let mut payloads = Vec::new();
    for block in blocks {
        match block["type"].as_str() {
            Some("text") => {
                if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
                    payloads.push(TransportEventPayload::TextDelta {
                        text: text.to_string(),
                    });
                }
            }
            Some("tool_use") => {
                let (Some(id), Some(name)) = (block["id"].as_str(), block["name"].as_str()) else {
                    return Err(provider_failure("a tool call has no id or name", usage));
                };
                payloads.push(TransportEventPayload::ToolCall {
                    call_id: id.to_string(),
                    name: name.to_string(),
                    arguments: serde_json::to_string(&block["input"]).unwrap_or_default(),
                });
            }
            Some("thinking" | "redacted_thinking") => {
                payloads.push(TransportEventPayload::ReasoningState {
                    state: serde_json::to_vec(block).unwrap_or_default(),
                });
            }
            _ => {}
        }
    }
    if required
        && !payloads
            .iter()
            .any(|payload| matches!(payload, TransportEventPayload::ToolCall { .. }))
    {
        return Err(provider_failure("a required tool call did not come", usage));
    }
    let stop_reason = match response["stop_reason"].as_str() {
        Some("end_turn") => StopReason::EndTurn,
        Some("tool_use") => StopReason::ToolUse,
        Some("max_tokens") => StopReason::MaxOutputTokens,
        Some("stop_sequence") => StopReason::StopSequence,
        Some("refusal") => StopReason::Refusal,
        Some("model_context_window_exceeded") => StopReason::ContextWindow,
        _ => {
            return Err(provider_failure(
                "the stop reason is not one this backend maps",
                usage,
            ));
        }
    };
    Ok(Done {
        id: response["id"].as_str().map(str::to_string),
        payloads,
        stop_reason,
        usage: usage.unwrap_or_else(zero_usage),
    })
}

fn usage_of(usage: &Value) -> Option<Usage> {
    usage.is_object().then(|| {
        let count = |name: &str| usage[name].as_u64().unwrap_or(0);
        Usage {
            input_tokens: count("input_tokens"),
            cache_read_tokens: count("cache_read_input_tokens"),
            cache_write_tokens: count("cache_creation_input_tokens"),
            output_tokens: count("output_tokens"),
            reasoning_tokens: usage["output_tokens_details"]["thinking_tokens"].as_u64(),
        }
    })
}

// ---- failures ----

/// The Persona drain treats `RateLimited`, `Unavailable`, `Timeout` and
/// `Authentication` as outages and every other kind as a strike against the
/// line the turn was waking on. A fault of the key's account or of the path to
/// the API is never the line's.
///
/// 402 is a credential-level fault, not a transient one: the key's account
/// cannot pay and only the operator fixes it, as with 401 and 403, so it is
/// `Authentication`; `Unavailable` would promise that it heals itself.
fn kind_of_status(status: u16) -> FailureKind {
    match status {
        401..=403 => FailureKind::Authentication,
        408 | 504 => FailureKind::Timeout,
        429 => FailureKind::RateLimited,
        300..=399 | 500..=599 => FailureKind::Unavailable,
        400 => FailureKind::InvalidRequest,
        _ => FailureKind::Provider,
    }
}

/// The fixed beginnings of the provider's 400 messages for a spent balance
/// and a reached Console spend limit, lower-cased.
const SPEND_EXHAUSTED: [&str; 2] = [
    "your credit balance is too low",
    "you have reached your specified api usage limits",
];

fn spend_exhausted(error: &Value) -> bool {
    error["type"].as_str() == Some("invalid_request_error")
        && error["message"].as_str().is_some_and(|text| {
            let text = text.trim_start().to_lowercase();
            SPEND_EXHAUSTED.iter().any(|prefix| text.starts_with(prefix))
        })
}

/// A failure the provider answered: its own type and message, bounded.
fn http_failure(status: u16, body: &[u8]) -> (Vec<TransportEvent>, TransportOutcome) {
    let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let error = &parsed["error"];
    let mut message = format!("anthropic-messages: HTTP {status}");
    if let Some(kind) = error["type"].as_str() {
        message.push(' ');
        message.push_str(kind);
    }
    if let Some(text) = error["message"].as_str().filter(|text| !text.is_empty()) {
        message.push_str(": ");
        message.push_str(text);
    }
    let kind = if status == 400 && spend_exhausted(error) {
        FailureKind::Authentication
    } else {
        kind_of_status(status)
    };
    failed(kind, bounded(message), None)
}

/// A failure before an answer: the deadline, the size cap, the connection.
fn transport_failure(error: &ureq::Error) -> (Vec<TransportEvent>, TransportOutcome) {
    let (kind, what) = match error {
        ureq::Error::Timeout(_) => (
            FailureKind::Timeout,
            "the deadline passed before a response",
        ),
        ureq::Error::BodyExceedsLimit(_) => {
            (FailureKind::Provider, "the response passed its size cap")
        }
        ureq::Error::BadUri(_) | ureq::Error::Http(_) | ureq::Error::InvalidProxyUrl => {
            (FailureKind::Provider, "the request could not be built")
        }
        _ => (FailureKind::Unavailable, "the API could not be reached"),
    };
    failed(kind, format!("anthropic-messages: {what}"), None)
}

fn bounded(mut message: String) -> String {
    if message.len() > MESSAGE_BYTES {
        let mut end = MESSAGE_BYTES;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
    message
}

fn zero_usage() -> Usage {
    Usage {
        input_tokens: 0,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 0,
        reasoning_tokens: None,
    }
}

fn failed(
    kind: FailureKind,
    message: String,
    usage: Option<Usage>,
) -> (Vec<TransportEvent>, TransportOutcome) {
    (
        Vec::new(),
        TransportOutcome::Failed {
            kind,
            message,
            usage,
        },
    )
}

#[cfg(test)]
mod tests;
