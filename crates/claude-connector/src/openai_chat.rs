//! The OpenAI-compatible Chat Completions backend: one non-streaming
//! `POST {base_url}/chat/completions` per call against a configured `base_url`
//! with an optional systemd API key credential (sent as `Authorization: Bearer`,
//! omitted only for keyless loopback HTTP).
//!
//! No vendor dialect enum lives here. Non-standard non-null fields on the
//! assistant message (such as DeepSeek `reasoning_content`) and on each tool
//! call (such as Gemini `extra_content.google.thought_signature`) are captured
//! generically into one opaque `ReasoningState` JSON object
//! `{"message":{...},"tool_calls":{call_id:{...}}}` and restored byte-exact on
//! replay onto the same assistant message and tool calls. Foreign provider
//! state is refused before sending.
//!
//! Per-model `ModelRow` policies govern `efforts` / `unset_effort`,
//! `forced_tool_choice` (using `ModelRow::thinking_active` so
//! `unset_effort: Some("none")` counts as thinking-inactive), `output_schema`,
//! and `strict_tools`.

use std::time::Duration;

use model_connector::{
    FailureKind, InputItem, ProviderRequest, StopReason, ToolChoice, TransportEvent,
    TransportEventPayload, TransportOutcome, Usage,
};
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

use crate::config::{ModelRow, OutputSchemaSupport};
use crate::credential::{CredentialTokenSource, TokenSource, credential_ready};
use crate::http::{build_agent, failed, http_failure, read_key, transport_failure, zero_usage};

const BACKEND_LABEL: &str = "openai-chat";

const STANDARD_MESSAGE_FIELDS: &[&str] = &[
    "role",
    "content",
    "tool_calls",
    "refusal",
    "annotations",
    "audio",
    "function_call",
];

const STANDARD_TOOL_CALL_FIELDS: &[&str] = &["id", "type", "function", "index"];

/// What the connector's config hands the OpenAI-compatible backend.
#[derive(Debug, Clone)]
pub struct OpenAiChatConfig {
    /// Provider tag written on receipts and matched on reasoning state items.
    pub provider_id: String,
    /// Base URL for the Chat Completions API (`https://...` or loopback `http://...`),
    /// including any version path segment (e.g. `/v1` or `/v1beta/openai`).
    pub base_url: String,
    /// The name of the systemd credential that holds the bearer token, under
    /// `$CREDENTIALS_DIRECTORY`; `None` only for a loopback HTTP `base_url`.
    pub key_credential: Option<String>,
    /// Schema keywords to strip-and-describe in strict tool mode.
    pub strict_unsupported: Vec<String>,
    /// The whole call, connect to the last byte of the response.
    pub deadline: Duration,
    /// The largest response body read.
    pub max_response_bytes: usize,
}

/// Answers each call with one HTTP request to `POST {base_url}/chat/completions`.
pub struct OpenAiChatBackend {
    provider_id: String,
    agent: ureq::Agent,
    endpoint: String,
    keys: Option<Box<dyn TokenSource>>,
    strict_unsupported: Vec<String>,
    max_response_bytes: u64,
}

impl OpenAiChatBackend {
    /// The backend over the configured base URL, with an optional bearer token
    /// read from the credential `config.key_credential` names.
    pub fn new(config: OpenAiChatConfig) -> Self {
        let keys = config.key_credential.as_ref().map(|name| {
            Box::new(CredentialTokenSource::from_environment(name.clone())) as Box<dyn TokenSource>
        });
        Self::with_parts(config, keys)
    }

    pub(crate) fn with_parts(config: OpenAiChatConfig, keys: Option<Box<dyn TokenSource>>) -> Self {
        let endpoint = format!("{}/chat/completions", config.base_url.trim_end_matches('/'));
        Self {
            provider_id: config.provider_id,
            agent: build_agent(config.deadline),
            endpoint,
            keys,
            strict_unsupported: config.strict_unsupported,
            max_response_bytes: config.max_response_bytes as u64,
        }
    }

    pub fn provider_id(&self) -> &str {
        &self.provider_id
    }

    pub fn ready(&self) -> Result<(), &'static str> {
        match &self.keys {
            Some(source) => credential_ready(source.as_ref()),
            None => Ok(()),
        }
    }

    pub(crate) fn run_model(
        &self,
        request: &ProviderRequest,
        row: &ModelRow,
    ) -> (Vec<TransportEvent>, TransportOutcome) {
        let key = match read_key(self.keys.as_deref(), BACKEND_LABEL) {
            Ok(key) => key,
            Err(failure) => return failure,
        };
        let body = match render(request, &self.provider_id, row, &self.strict_unsupported).and_then(
            |body| {
                serde_json::to_vec(&body)
                    .map_err(|_| "the request could not be encoded".to_string())
            },
        ) {
            Ok(body) => body,
            Err(message) => {
                return failed(
                    FailureKind::InvalidRequest,
                    format!("{BACKEND_LABEL}: {message}"),
                    Some(zero_usage()),
                );
            }
        };
        let mut post = self
            .agent
            .post(&self.endpoint)
            .header("content-type", "application/json");
        if let Some(key) = &key {
            let bearer = Zeroizing::new(format!("Bearer {}", key.as_str()));
            post = post.header("authorization", bearer.as_str());
        }
        let sent = post.send(&body[..]);
        let mut response = match sent {
            Ok(response) => response,
            Err(error) => return transport_failure(BACKEND_LABEL, &error),
        };
        let status = response.status().as_u16();
        let text = match response
            .body_mut()
            .with_config()
            .limit(self.max_response_bytes)
            .read_to_vec()
        {
            Ok(bytes) => bytes,
            Err(error) => return transport_failure(BACKEND_LABEL, &error),
        };
        if !(200..300).contains(&status) {
            return http_failure(
                BACKEND_LABEL,
                status,
                &text,
                key.as_deref().map(String::as_str),
                spend_exhausted,
            );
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

// ---- request ----

/// Lowers `request` into a Chat Completions JSON body, or explains why the
/// request is refused before sending.
fn render(
    request: &ProviderRequest,
    provider_id: &str,
    row: &ModelRow,
    strict_unsupported: &[String],
) -> Result<Value, String> {
    let effort = row.resolve_effort(request.reasoning_effort)?;
    if request.tool_choice == ToolChoice::Required
        && !row.allows_forced_tool_choice(ModelRow::thinking_active(effort))
    {
        return Err(format!(
            "model {} does not accept a required tool choice",
            row.id
        ));
    }
    if request.output_schema_json.is_some() && row.output_schema == OutputSchemaSupport::None {
        return Err(format!("model {} does not accept an output schema", row.id));
    }

    let mut body = Map::new();
    body.insert("model".into(), json!(request.model));
    body.insert(
        "max_completion_tokens".into(),
        json!(request.max_output_tokens),
    );
    if let Some(level) = effort {
        body.insert("reasoning_effort".into(), json!(level));
    }

    let messages = messages_of(&request.instructions, &request.input, provider_id)?;
    body.insert("messages".into(), Value::Array(messages));

    if !request.tools.is_empty() {
        let mut tools = Vec::with_capacity(request.tools.len());
        for tool in &request.tools {
            let mut schema: Value = serde_json::from_str(&tool.parameters_json)
                .map_err(|_| format!("tool {} has parameters that are not JSON", tool.name))?;
            if row.strict_tools {
                if !schema.is_object() {
                    return Err(format!(
                        "tool {} has parameters that are not a JSON object",
                        tool.name
                    ));
                }
                normalize_strict_schema(&mut schema, &tool.name, strict_unsupported)?;
            }
            tools.push(json!({
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": schema,
                    "strict": row.strict_tools,
                }
            }));
        }
        body.insert("tools".into(), Value::Array(tools));
        body.insert(
            "parallel_tool_calls".into(),
            json!(request.parallel_tool_calls),
        );
        if request.tool_choice == ToolChoice::Required {
            body.insert("tool_choice".into(), json!("required"));
        }
    }

    if let Some(schema) = &request.output_schema_json {
        let schema: Value = serde_json::from_str(schema)
            .map_err(|_| "the output schema is not JSON".to_string())?;
        body.insert(
            "response_format".into(),
            json!({
                "type": "json_schema",
                "json_schema": {
                    "name": "output_schema",
                    "schema": schema,
                    "strict": true,
                }
            }),
        );
    }

    Ok(Value::Object(body))
}

const STRUCTURAL_KEYWORDS: &[&str] = &[
    "allOf",
    "not",
    "if",
    "then",
    "else",
    "dependentRequired",
    "dependentSchemas",
    "dependencies",
];

const SCHEMA_MAP_KEYS: &[&str] = &["properties", "$defs", "definitions"];
const SCHEMA_ARRAY_KEYS: &[&str] = &["prefixItems", "anyOf", "oneOf"];

fn normalize_strict_schema(
    schema: &mut Value,
    tool_name: &str,
    strict_unsupported: &[String],
) -> Result<(), String> {
    reject_structural_keywords(schema, tool_name)?;
    strip_and_describe_schema(schema, strict_unsupported);
    Ok(())
}

fn reject_structural_keywords(schema: &Value, tool_name: &str) -> Result<(), String> {
    let Some(obj) = schema.as_object() else {
        return Ok(());
    };

    for &kw in STRUCTURAL_KEYWORDS {
        if obj.contains_key(kw) {
            return Err(format!(
                "tool {tool_name} uses unsupported structural keyword {kw} in strict mode"
            ));
        }
    }

    for key in SCHEMA_MAP_KEYS {
        if let Some(Value::Object(map)) = obj.get(*key) {
            for subschema in map.values() {
                reject_structural_keywords(subschema, tool_name)?;
            }
        }
    }

    if let Some(items) = obj.get("items") {
        match items {
            Value::Array(arr) => {
                for subschema in arr {
                    reject_structural_keywords(subschema, tool_name)?;
                }
            }
            other => reject_structural_keywords(other, tool_name)?,
        }
    }

    if let Some(additional) = obj.get("additionalProperties") {
        reject_structural_keywords(additional, tool_name)?;
    }

    for key in SCHEMA_ARRAY_KEYS {
        if let Some(Value::Array(arr)) = obj.get(*key) {
            for subschema in arr {
                reject_structural_keywords(subschema, tool_name)?;
            }
        }
    }

    Ok(())
}

fn strip_and_describe_schema(schema: &mut Value, strict_unsupported: &[String]) {
    let Some(obj) = schema.as_object_mut() else {
        return;
    };

    let mut clauses = Vec::new();
    for kw in strict_unsupported {
        if let Some(value) = obj.remove(kw.as_str())
            && let Some(clause) = describe_constraint(kw, &value)
        {
            clauses.push(clause);
        }
    }
    if !clauses.is_empty() {
        append_clauses(obj, &clauses);
    }

    for key in SCHEMA_MAP_KEYS {
        if let Some(Value::Object(map)) = obj.get_mut(*key) {
            for subschema in map.values_mut() {
                strip_and_describe_schema(subschema, strict_unsupported);
            }
        }
    }

    if let Some(items) = obj.get_mut("items") {
        match items {
            Value::Array(arr) => {
                for subschema in arr {
                    strip_and_describe_schema(subschema, strict_unsupported);
                }
            }
            other => strip_and_describe_schema(other, strict_unsupported),
        }
    }

    if let Some(additional) = obj.get_mut("additionalProperties") {
        strip_and_describe_schema(additional, strict_unsupported);
    }

    for key in SCHEMA_ARRAY_KEYS {
        if let Some(Value::Array(arr)) = obj.get_mut(*key) {
            for subschema in arr {
                strip_and_describe_schema(subschema, strict_unsupported);
            }
        }
    }
}

fn describe_constraint(keyword: &str, value: &Value) -> Option<String> {
    let clause = match keyword {
        "minLength" => match value.as_u64() {
            Some(1) => "(at least 1 character)".to_string(),
            Some(n) => format!("(at least {n} characters)"),
            None => format!("({keyword}: {value})"),
        },
        "maxLength" => match value.as_u64() {
            Some(1) => "(at most 1 character)".to_string(),
            Some(n) => format!("(at most {n} characters)"),
            None => format!("({keyword}: {value})"),
        },
        "minimum" if value.is_number() => format!("(at least {value})"),
        "maximum" if value.is_number() => format!("(at most {value})"),
        "exclusiveMinimum" if value.is_number() => format!("(greater than {value})"),
        "exclusiveMaximum" if value.is_number() => format!("(less than {value})"),
        "multipleOf" if value.is_number() => format!("(multiple of {value})"),
        "minItems" => match value.as_u64() {
            Some(1) => "(at least 1 item)".to_string(),
            Some(n) => format!("(at least {n} items)"),
            None => format!("({keyword}: {value})"),
        },
        "maxItems" => match value.as_u64() {
            Some(1) => "(at most 1 item)".to_string(),
            Some(n) => format!("(at most {n} items)"),
            None => format!("({keyword}: {value})"),
        },
        "uniqueItems" => match value.as_bool() {
            Some(true) => "(unique items)".to_string(),
            Some(false) => return None,
            None => format!("({keyword}: {value})"),
        },
        "pattern" => match value.as_str() {
            Some(pattern) => format!("(pattern: {pattern})"),
            None => format!("({keyword}: {value})"),
        },
        "format" => match value.as_str() {
            Some(fmt) => format!("(format: {fmt})"),
            None => format!("({keyword}: {value})"),
        },
        _ => format!("({keyword}: {value})"),
    };
    Some(clause)
}

fn append_clauses(obj: &mut Map<String, Value>, clauses: &[String]) {
    let joined = clauses.join(" ");
    let updated = match obj
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(existing) => format!("{existing} {joined}"),
        None => joined,
    };
    obj.insert("description".to_string(), Value::String(updated));
}

#[derive(Default)]
struct AssistantTurn {
    text: String,
    tool_calls: Vec<Value>,
    restored_message: Map<String, Value>,
    restored_tool_calls: Map<String, Value>,
}

impl AssistantTurn {
    fn flush(mut self) -> Value {
        let mut message = Map::new();
        message.insert("role".into(), json!("assistant"));
        message.insert(
            "content".into(),
            if self.text.is_empty() {
                Value::Null
            } else {
                Value::String(self.text)
            },
        );
        for (key, value) in self.restored_message {
            if !matches!(key.as_str(), "role" | "content" | "tool_calls") {
                message.insert(key, value);
            }
        }
        if !self.tool_calls.is_empty() {
            for tool_call in &mut self.tool_calls {
                let Some(call_id) = tool_call["id"].as_str() else {
                    continue;
                };
                if let Some(Value::Object(extra)) = self.restored_tool_calls.get(call_id)
                    && let Some(obj) = tool_call.as_object_mut()
                {
                    for (key, value) in extra {
                        if !matches!(key.as_str(), "id" | "type" | "function") {
                            obj.insert(key.clone(), value.clone());
                        }
                    }
                }
            }
            message.insert("tool_calls".into(), Value::Array(self.tool_calls));
        }
        Value::Object(message)
    }
}

fn messages_of(
    instructions: &str,
    input: &[InputItem],
    provider_id: &str,
) -> Result<Vec<Value>, String> {
    let mut messages = Vec::with_capacity(input.len() + 1);
    messages.push(json!({
        "role": "system",
        "content": instructions,
    }));

    let mut open_assistant: Option<AssistantTurn> = None;
    for item in input {
        match item {
            InputItem::UserText { text } => {
                if let Some(turn) = open_assistant.take() {
                    messages.push(turn.flush());
                }
                messages.push(json!({
                    "role": "user",
                    "content": text,
                }));
            }
            InputItem::ToolResult { call_id, output } => {
                if let Some(turn) = open_assistant.take() {
                    messages.push(turn.flush());
                }
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": call_id,
                    "content": output,
                }));
            }
            InputItem::AssistantText { text } => {
                let turn = open_assistant.get_or_insert_with(AssistantTurn::default);
                turn.text.push_str(text);
            }
            InputItem::ToolCall {
                call_id,
                name,
                arguments,
            } => {
                let turn = open_assistant.get_or_insert_with(AssistantTurn::default);
                turn.tool_calls.push(json!({
                    "id": call_id,
                    "type": "function",
                    "function": {
                        "name": name,
                        "arguments": arguments,
                    }
                }));
            }
            InputItem::ReasoningState {
                provider, state, ..
            } => {
                if provider != provider_id {
                    return Err("a reasoning state belongs to another provider".to_string());
                }
                let turn = open_assistant.get_or_insert_with(AssistantTurn::default);
                apply_reasoning_state(turn, state)?;
            }
        }
    }
    if let Some(turn) = open_assistant {
        messages.push(turn.flush());
    }
    Ok(messages)
}

fn apply_reasoning_state(turn: &mut AssistantTurn, state: &[u8]) -> Result<(), String> {
    let parsed: Value = serde_json::from_slice(state)
        .map_err(|_| "a reasoning state is not valid JSON".to_string())?;
    let Some(obj) = parsed.as_object() else {
        return Err("a reasoning state is not a JSON object".to_string());
    };
    let (Some(msg_fields), Some(tc_fields)) = (
        obj.get("message").and_then(Value::as_object),
        obj.get("tool_calls").and_then(Value::as_object),
    ) else {
        return Err("a reasoning state is missing message or tool_calls maps".to_string());
    };
    for (key, value) in msg_fields {
        turn.restored_message.insert(key.clone(), value.clone());
    }
    for (call_id, value) in tc_fields {
        let Some(fields) = value.as_object() else {
            return Err("a tool call reasoning state entry is not an object".to_string());
        };
        let entry = turn
            .restored_tool_calls
            .entry(call_id.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(existing) = entry.as_object_mut() {
            for (k, v) in fields {
                existing.insert(k.clone(), v.clone());
            }
        }
    }
    Ok(())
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
        message: format!("{BACKEND_LABEL}: {message}"),
        usage,
    };
    let response: Value = serde_json::from_slice(bytes)
        .map_err(|_| provider_failure("the response is not JSON", None))?;
    let usage = usage_of(&response["usage"]);
    let choice = response["choices"]
        .as_array()
        .and_then(|choices| choices.first())
        .ok_or_else(|| provider_failure("the response has no choices", usage.clone()))?;

    let stop_reason = match choice["finish_reason"].as_str() {
        Some("stop") => StopReason::EndTurn,
        Some("tool_calls") => StopReason::ToolUse,
        Some("length") => StopReason::MaxOutputTokens,
        Some("content_filter") => StopReason::Refusal,
        Some("insufficient_system_resource") => {
            return Err(Failure {
                kind: FailureKind::Unavailable,
                message: format!("{BACKEND_LABEL}: insufficient system resource"),
                usage,
            });
        }
        Some("aborted") => return Err(provider_failure("the generation was aborted", usage)),
        _ => {
            return Err(provider_failure(
                "the finish reason is not one this backend maps",
                usage,
            ));
        }
    };

    let message = choice["message"]
        .as_object()
        .ok_or_else(|| provider_failure("the response choice has no message", usage.clone()))?;

    let mut payloads = Vec::new();
    let mut captured_message = Map::new();
    for (key, value) in message {
        if !STANDARD_MESSAGE_FIELDS.contains(&key.as_str()) && !value.is_null() {
            captured_message.insert(key.clone(), value.clone());
        }
    }

    if let Some(text) = message
        .get("content")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        payloads.push(TransportEventPayload::TextDelta {
            text: text.to_string(),
        });
    }

    let mut captured_tool_calls = Map::new();
    let mut has_tool_call = false;
    if let Some(tool_calls_val) = message.get("tool_calls").filter(|v| !v.is_null()) {
        let Some(tool_calls) = tool_calls_val.as_array() else {
            return Err(provider_failure("tool_calls is not an array", usage));
        };
        for tool_call in tool_calls {
            let Some(tc_obj) = tool_call.as_object() else {
                return Err(provider_failure("a tool call is not an object", usage));
            };
            let Some(id) = tc_obj
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            else {
                return Err(provider_failure("a tool call has no id", usage));
            };
            let Some(function) = tc_obj.get("function").and_then(Value::as_object) else {
                return Err(provider_failure("a tool call has no function", usage));
            };
            let Some(name) = function
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
            else {
                return Err(provider_failure("a tool call has no function name", usage));
            };
            let Some(arguments) = function
                .get("arguments")
                .and_then(Value::as_str)
                .filter(|args| !args.is_empty())
            else {
                return Err(provider_failure(
                    "a tool call has missing or empty arguments",
                    usage,
                ));
            };
            has_tool_call = true;
            payloads.push(TransportEventPayload::ToolCall {
                call_id: id.to_string(),
                name: name.to_string(),
                arguments: arguments.to_string(),
            });

            let mut tc_extra = Map::new();
            for (key, value) in tc_obj {
                if !STANDARD_TOOL_CALL_FIELDS.contains(&key.as_str()) && !value.is_null() {
                    tc_extra.insert(key.clone(), value.clone());
                }
            }
            if !tc_extra.is_empty() {
                captured_tool_calls.insert(id.to_string(), Value::Object(tc_extra));
            }
        }
    }

    if !captured_message.is_empty() || !captured_tool_calls.is_empty() {
        let state = serde_json::to_vec(&json!({
            "message": captured_message,
            "tool_calls": captured_tool_calls,
        }))
        .unwrap_or_default();
        payloads.push(TransportEventPayload::ReasoningState { state });
    }

    if required && !has_tool_call {
        return Err(provider_failure("a required tool call did not come", usage));
    }

    Ok(Done {
        id: response["id"].as_str().map(str::to_string),
        payloads,
        stop_reason,
        usage: usage.unwrap_or_else(zero_usage),
    })
}

fn usage_of(usage: &Value) -> Option<Usage> {
    usage.is_object().then(|| {
        let prompt_tokens = usage["prompt_tokens"].as_u64().unwrap_or(0);
        let cache_read_tokens = usage["prompt_tokens_details"]["cached_tokens"]
            .as_u64()
            .or_else(|| usage["prompt_cache_hit_tokens"].as_u64())
            .unwrap_or(0);
        Usage {
            input_tokens: prompt_tokens.saturating_sub(cache_read_tokens),
            cache_read_tokens,
            cache_write_tokens: 0,
            output_tokens: usage["completion_tokens"].as_u64().unwrap_or(0),
            reasoning_tokens: usage["completion_tokens_details"]["reasoning_tokens"].as_u64(),
        }
    })
}

// ---- failures ----

const SPENT_BALANCE_TYPES_OR_CODES: &[&str] = &[
    "insufficient_balance",
    "insufficient_quota",
    "billing_hard_limit_reached",
];

const SPENT_BALANCE_PREFIXES: &[&str] = &[
    "insufficient balance",
    "your credit balance is too low",
    "you have reached your specified api usage limits",
    "you exceeded your current quota",
    "insufficient quota",
    "billing hard limit",
];

fn spend_exhausted(status: u16, error: &Value) -> bool {
    let tag_matches = |tag: Option<&str>, allowed: &[&str]| {
        tag.is_some_and(|v| {
            let lowered = v.trim().to_ascii_lowercase();
            allowed.iter().any(|candidate| lowered == *candidate)
        })
    };
    let msg_starts_with = |prefixes: &[&str]| {
        error["message"].as_str().is_some_and(|text| {
            let lowered = text.trim_start().to_ascii_lowercase();
            prefixes.iter().any(|prefix| lowered.starts_with(prefix))
        })
    };
    match status {
        400 => {
            tag_matches(error["type"].as_str(), SPENT_BALANCE_TYPES_OR_CODES)
                || tag_matches(error["code"].as_str(), SPENT_BALANCE_TYPES_OR_CODES)
                || msg_starts_with(SPENT_BALANCE_PREFIXES)
        }
        429 => {
            tag_matches(error["type"].as_str(), &["insufficient_quota"])
                || tag_matches(error["code"].as_str(), &["insufficient_quota"])
                || msg_starts_with(&[
                    "you exceeded your current quota",
                    "insufficient quota",
                    "insufficient_quota",
                ])
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
