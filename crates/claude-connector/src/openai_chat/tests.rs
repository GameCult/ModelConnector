use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use model_connector::{ReasoningEffort, ToolDefinition};
use serde_json::json;
use zeroize::Zeroizing;

use super::*;
use crate::config::{EffortMap, ForcedToolChoice};

const PROVIDER: &str = "openai-compat";
const KEY: &str = "sk-oai-test-canary-9876";

struct Fixed(Option<&'static str>);

impl TokenSource for Fixed {
    fn read(&self) -> Option<Zeroizing<String>> {
        self.0.map(|key| Zeroizing::new(key.to_string()))
    }
}

struct Seen {
    path: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn mock(responses: Vec<(u16, String)>) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    thread::spawn(move || {
        for (status, body) in responses {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let req = read_http_request(&mut stream);
            log.lock().unwrap().push(req);
            let reason = match status {
                200 => "OK",
                400 => "Bad Request",
                401 => "Unauthorized",
                402 => "Payment Required",
                403 => "Forbidden",
                404 => "Not Found",
                408 => "Request Timeout",
                429 => "Too Many Requests",
                500 => "Internal Server Error",
                502 => "Bad Gateway",
                503 => "Service Unavailable",
                504 => "Gateway Timeout",
                _ => "Status",
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
        }
    });
    (url, seen)
}

fn read_http_request(stream: &mut std::net::TcpStream) -> Seen {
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
    let head = String::from_utf8_lossy(&buf[..end]);
    let mut lines = head.lines();
    let path = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string();
    let headers = lines
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.trim().to_string(), v.trim().to_string()))
        })
        .collect();
    let body = serde_json::from_slice(&buf[end..end + content_len]).unwrap_or(Value::Null);
    Seen {
        path,
        headers,
        body,
    }
}

fn backend(url: String, key: Option<&'static str>) -> OpenAiChatBackend {
    backend_with_strict_unsupported(url, key, &[])
}

fn backend_with_strict_unsupported(
    url: String,
    key: Option<&'static str>,
    strict_unsupported: &[&str],
) -> OpenAiChatBackend {
    OpenAiChatBackend::with_parts(
        OpenAiChatConfig {
            provider_id: PROVIDER.to_string(),
            base_url: url,
            key_credential: key.map(|_| "oai-key".to_string()),
            strict_unsupported: strict_unsupported
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            deadline: Duration::from_secs(10),
            max_response_bytes: 1 << 20,
        },
        key.map(|k| Box::new(Fixed(Some(k))) as Box<dyn TokenSource>),
    )
}

fn deepseek_row() -> ModelRow {
    ModelRow {
        id: "ds-flash".to_string(),
        provider: PROVIDER.to_string(),
        upstream: "deepseek-chat".to_string(),
        efforts: EffortMap {
            low: Some("low".to_string()),
            medium: Some("high".to_string()),
            high: Some("high".to_string()),
            max: Some("max".to_string()),
        },
        unset_effort: Some("none".to_string()),
        forced_tool_choice: ForcedToolChoice::WithoutThinking,
        output_schema: OutputSchemaSupport::None,
        strict_tools: true,
        price: None,
    }
}

fn openai_row() -> ModelRow {
    ModelRow {
        id: "oai-5".to_string(),
        provider: PROVIDER.to_string(),
        upstream: "gpt-5".to_string(),
        efforts: EffortMap {
            low: Some("low".to_string()),
            medium: Some("medium".to_string()),
            high: Some("high".to_string()),
            max: None,
        },
        unset_effort: None,
        forced_tool_choice: ForcedToolChoice::Never,
        output_schema: OutputSchemaSupport::Native,
        strict_tools: true,
        price: None,
    }
}

fn weather_tool() -> ToolDefinition {
    ToolDefinition {
        name: "get_weather".to_string(),
        description: "Get current weather".to_string(),
        parameters_json: json!({
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
            "additionalProperties": false
        })
        .to_string(),
    }
}

fn base_request(model: &str) -> ProviderRequest {
    let mut req = ProviderRequest::new("req-1", "conv-1", model, "Be brief.", 1024);
    req.input = vec![InputItem::UserText {
        text: "Hello".to_string(),
    }];
    req
}

fn chat_ok(id: &str, message: Value, finish_reason: &str, usage: Value) -> String {
    json!({
        "id": id,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish_reason,
        }],
        "usage": usage,
    })
    .to_string()
}

fn failure_of(outcome: &TransportOutcome) -> (FailureKind, &str, Option<&Usage>) {
    match outcome {
        TransportOutcome::Failed {
            kind,
            message,
            usage,
        } => (*kind, message.as_str(), usage.as_ref()),
        other => panic!("expected Failed, got {other:?}"),
    }
}

#[test]
fn golden_deepseek_and_openai_request_bodies() {
    let reply_ds = chat_ok(
        "ds-1",
        json!({
            "role": "assistant",
            "content": null,
            "tool_calls": [{
                "id": "call_1",
                "type": "function",
                "function": {"name": "get_weather", "arguments": "{\"city\":\"Oslo\"}"}
            }]
        }),
        "tool_calls",
        json!({"prompt_tokens": 12, "completion_tokens": 8}),
    );
    let reply_oai = chat_ok(
        "oai-1",
        json!({"role": "assistant", "content": "{\"ok\":true}", "refusal": null}),
        "stop",
        json!({"prompt_tokens": 10, "completion_tokens": 4}),
    );
    let (url, seen) = mock(vec![(200, reply_ds), (200, reply_oai)]);
    let client = backend(url, Some(KEY));

    // DeepSeek-shaped row: unset_effort "none" permits Required under WithoutThinking.
    let ds = deepseek_row();
    let mut ds_req = base_request(&ds.upstream);
    ds_req.tools = vec![weather_tool()];
    ds_req.tool_choice = ToolChoice::Required;
    ds_req.parallel_tool_calls = true;

    let (_, outcome) = client.run_model(&ds_req, &ds);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    // DeepSeek-shaped row refuses active thinking + Required BEFORE sending.
    let mut ds_thinking_req = ds_req.clone();
    ds_thinking_req.reasoning_effort = Some(ReasoningEffort::High);
    let (_, outcome) = client.run_model(&ds_thinking_req, &ds);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);

    // DeepSeek-shaped row refuses output_schema when OutputSchemaSupport::None BEFORE sending.
    let mut ds_schema_req = base_request(&ds.upstream);
    ds_schema_req.output_schema_json = Some(json!({"type": "object"}).to_string());
    let (_, outcome) = client.run_model(&ds_schema_req, &ds);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);

    // OpenAI-shaped row: json_schema strict: true, max_completion_tokens, mapped reasoning_effort.
    let oai = openai_row();
    let mut oai_req = base_request(&oai.upstream);
    oai_req.reasoning_effort = Some(ReasoningEffort::Medium);
    oai_req.output_schema_json = Some(
        json!({
            "type": "object",
            "properties": {"ok": {"type": "boolean"}},
            "required": ["ok"],
            "additionalProperties": false
        })
        .to_string(),
    );
    let (_, outcome) = client.run_model(&oai_req, &oai);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    // OpenAI-shaped row refuses unmapped effort BEFORE sending.
    let mut oai_bad_effort = base_request(&oai.upstream);
    oai_bad_effort.reasoning_effort = Some(ReasoningEffort::Max);
    let (_, outcome) = client.run_model(&oai_bad_effort, &oai);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);

    // OpenAI-shaped row refuses ToolChoice::Required when ForcedToolChoice::Never BEFORE sending.
    let mut oai_forced = base_request(&oai.upstream);
    oai_forced.tools = vec![weather_tool()];
    oai_forced.tool_choice = ToolChoice::Required;
    let (_, outcome) = client.run_model(&oai_forced, &oai);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);

    // Only the two valid requests reached the wire.
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0].body,
        json!({
            "model": "deepseek-chat",
            "max_completion_tokens": 1024,
            "reasoning_effort": "none",
            "messages": [
                {"role": "system", "content": "Be brief."},
                {"role": "user", "content": "Hello"}
            ],
            "tools": [{
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "description": "Get current weather",
                    "parameters": {
                        "type": "object",
                        "properties": {"city": {"type": "string"}},
                        "required": ["city"],
                        "additionalProperties": false
                    },
                    "strict": true
                }
            }],
            "parallel_tool_calls": true,
            "tool_choice": "required"
        })
    );
    assert_eq!(
        seen[1].body,
        json!({
            "model": "gpt-5",
            "max_completion_tokens": 1024,
            "reasoning_effort": "medium",
            "messages": [
                {"role": "system", "content": "Be brief."},
                {"role": "user", "content": "Hello"}
            ],
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "output_schema",
                    "schema": {
                        "type": "object",
                        "properties": {"ok": {"type": "boolean"}},
                        "required": ["ok"],
                        "additionalProperties": false
                    },
                    "strict": true
                }
            }
        })
    );
}

#[test]
fn two_tool_calls_collapse_into_one_assistant_message_and_tool_messages() {
    let reply = chat_ok(
        "c-1",
        json!({"role": "assistant", "content": "All done."}),
        "stop",
        json!({"prompt_tokens": 20, "completion_tokens": 5}),
    );
    let (url, seen) = mock(vec![(200, reply.clone()), (200, reply)]);
    let client = backend(url, Some(KEY));
    let row = deepseek_row();

    // Case 1: assistant text + two tool calls + two tool results.
    let mut req = base_request(&row.upstream);
    req.input.extend([
        InputItem::AssistantText {
            text: "Checking both.".to_string(),
        },
        InputItem::ToolCall {
            call_id: "call_a".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Oslo"}"#.to_string(),
        },
        InputItem::ToolCall {
            call_id: "call_b".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Bergen"}"#.to_string(),
        },
        InputItem::ToolResult {
            call_id: "call_a".to_string(),
            output: "4C".to_string(),
        },
        InputItem::ToolResult {
            call_id: "call_b".to_string(),
            output: "7C".to_string(),
        },
    ]);
    let (_, outcome) = client.run_model(&req, &row);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    // Case 2: tool-call-only assistant turn (no text) emits content: null.
    let mut req_null = base_request(&row.upstream);
    req_null.input.extend([
        InputItem::ToolCall {
            call_id: "call_x".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Trondheim"}"#.to_string(),
        },
        InputItem::ToolResult {
            call_id: "call_x".to_string(),
            output: "2C".to_string(),
        },
    ]);
    let (_, outcome) = client.run_model(&req_null, &row);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    let seen = seen.lock().unwrap();
    assert_eq!(
        seen[0].body["messages"],
        json!([
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "Hello"},
            {
                "role": "assistant",
                "content": "Checking both.",
                "tool_calls": [
                    {
                        "id": "call_a",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": r#"{"city":"Oslo"}"#}
                    },
                    {
                        "id": "call_b",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": r#"{"city":"Bergen"}"#}
                    }
                ]
            },
            {"role": "tool", "tool_call_id": "call_a", "content": "4C"},
            {"role": "tool", "tool_call_id": "call_b", "content": "7C"}
        ])
    );
    assert_eq!(seen[1].body["messages"][2]["content"], Value::Null);
}

#[test]
fn reasoning_content_and_extra_content_round_trip_byte_exact() {
    let reply_with_state = chat_ok(
        "r-state",
        json!({
            "role": "assistant",
            "content": null,
            "refusal": null,
            "annotations": [],
            "reasoning_content": "Let me think step-by-step:\n1. check Oslo",
            "tool_calls": [
                {
                    "index": 0,
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": r#"{"city":"Oslo"}"#},
                    "extra_content": {"google": {"thought_signature": "SigBlob==/123"}}
                },
                {
                    "index": 1,
                    "id": "call_2",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": r#"{"city":"Tromso"}"#}
                }
            ]
        }),
        "tool_calls",
        json!({"prompt_tokens": 10, "completion_tokens": 15}),
    );
    let reply_standard_only = chat_ok(
        "r-std",
        json!({
            "role": "assistant",
            "content": "Plain answer",
            "refusal": null,
            "annotations": [],
            "reasoning_content": null,
            "tool_calls": [{
                "index": 0,
                "id": "call_std",
                "type": "function",
                "function": {"name": "get_weather", "arguments": r#"{"city":"Oslo"}"#},
                "extra_content": null
            }]
        }),
        "tool_calls",
        json!({"prompt_tokens": 5, "completion_tokens": 5}),
    );
    let reply_done = chat_ok(
        "r-done",
        json!({"role": "assistant", "content": "Done"}),
        "stop",
        json!({"prompt_tokens": 30, "completion_tokens": 5}),
    );

    let (url, seen) = mock(vec![
        (200, reply_with_state),
        (200, reply_standard_only),
        (200, reply_done),
    ]);
    let client = backend(url, Some(KEY));
    let row = deepseek_row();

    // 1. Capture reasoning_content and tool_calls[].extra_content into one ReasoningState.
    let (events, outcome) = client.run_model(&base_request(&row.upstream), &row);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));
    let state_events: Vec<&[u8]> = events
        .iter()
        .filter_map(|e| match &e.payload {
            TransportEventPayload::ReasoningState { state } => Some(state.as_slice()),
            _ => None,
        })
        .collect();
    assert_eq!(state_events.len(), 1);
    let state_json: Value = serde_json::from_slice(state_events[0]).unwrap();
    assert_eq!(
        state_json,
        json!({
            "message": {"reasoning_content": "Let me think step-by-step:\n1. check Oslo"},
            "tool_calls": {
                "call_1": {"extra_content": {"google": {"thought_signature": "SigBlob==/123"}}}
            }
        })
    );

    // 2. Standard fields (refusal, annotations, index) and null reasoning emit no ReasoningState.
    let (std_events, outcome) = client.run_model(&base_request(&row.upstream), &row);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));
    assert!(
        !std_events
            .iter()
            .any(|e| matches!(e.payload, TransportEventPayload::ReasoningState { .. })),
        "standard/null fields must not emit ReasoningState: {std_events:?}"
    );

    // 3. Replay restores reasoning_content onto assistant message and extra_content onto call_1 byte-exact.
    let mut replay_req = base_request(&row.upstream);
    replay_req.input.extend([
        InputItem::ReasoningState {
            provider: PROVIDER.to_string(),
            model: row.id.clone(),
            state: state_events[0].to_vec(),
        },
        InputItem::ToolCall {
            call_id: "call_1".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Oslo"}"#.to_string(),
        },
        InputItem::ToolCall {
            call_id: "call_2".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Tromso"}"#.to_string(),
        },
        InputItem::ToolResult {
            call_id: "call_1".to_string(),
            output: "4C".to_string(),
        },
        InputItem::ToolResult {
            call_id: "call_2".to_string(),
            output: "-2C".to_string(),
        },
    ]);
    let (_, outcome) = client.run_model(&replay_req, &row);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    // 4. Foreign provider ReasoningState is refused before sending and never reaches the wire.
    let mut foreign_req = base_request(&row.upstream);
    foreign_req.input.push(InputItem::ReasoningState {
        provider: "other-provider".to_string(),
        model: "other-model".to_string(),
        state: state_events[0].to_vec(),
    });
    let (_, outcome) = client.run_model(&foreign_req, &row);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    let replayed_assistant = &seen[2].body["messages"][2];
    assert_eq!(
        replayed_assistant["reasoning_content"],
        "Let me think step-by-step:\n1. check Oslo"
    );
    assert_eq!(
        replayed_assistant["tool_calls"][0]["extra_content"],
        json!({"google": {"thought_signature": "SigBlob==/123"}})
    );
    assert!(
        replayed_assistant["tool_calls"][1]
            .get("extra_content")
            .is_none()
    );
}

#[test]
fn usage_maps_cached_tokens_and_prompt_cache_hit_tokens() {
    let reply_openai_usage = chat_ok(
        "u-1",
        json!({"role": "assistant", "content": "a"}),
        "stop",
        json!({
            "prompt_tokens": 100,
            "completion_tokens": 30,
            "prompt_tokens_details": {"cached_tokens": 60},
            "completion_tokens_details": {"reasoning_tokens": 12}
        }),
    );
    let reply_deepseek_usage = chat_ok(
        "u-2",
        json!({"role": "assistant", "content": "b"}),
        "stop",
        json!({
            "prompt_tokens": 100,
            "completion_tokens": 25,
            "prompt_cache_hit_tokens": 80,
            "prompt_cache_miss_tokens": 20,
            "completion_tokens_details": {"reasoning_tokens": 9}
        }),
    );
    let reply_saturating = chat_ok(
        "u-3",
        json!({"role": "assistant", "content": "c"}),
        "stop",
        json!({
            "prompt_tokens": 10,
            "completion_tokens": 2,
            "prompt_tokens_details": {"cached_tokens": 50}
        }),
    );

    let (url, _) = mock(vec![
        (200, reply_openai_usage),
        (200, reply_deepseek_usage),
        (200, reply_saturating),
    ]);
    let client = backend(url, Some(KEY));
    let row = deepseek_row();

    let (_, outcome_1) = client.run_model(&base_request(&row.upstream), &row);
    assert_eq!(
        outcome_1,
        TransportOutcome::Completed {
            provider_response_id: Some("u-1".to_string()),
            stop_reason: StopReason::EndTurn,
            usage: Usage {
                input_tokens: 40,
                cache_read_tokens: 60,
                cache_write_tokens: 0,
                output_tokens: 30,
                reasoning_tokens: Some(12),
            },
        }
    );

    let (_, outcome_2) = client.run_model(&base_request(&row.upstream), &row);
    assert_eq!(
        outcome_2,
        TransportOutcome::Completed {
            provider_response_id: Some("u-2".to_string()),
            stop_reason: StopReason::EndTurn,
            usage: Usage {
                input_tokens: 20,
                cache_read_tokens: 80,
                cache_write_tokens: 0,
                output_tokens: 25,
                reasoning_tokens: Some(9),
            },
        }
    );

    let (_, outcome_3) = client.run_model(&base_request(&row.upstream), &row);
    assert_eq!(
        outcome_3,
        TransportOutcome::Completed {
            provider_response_id: Some("u-3".to_string()),
            stop_reason: StopReason::EndTurn,
            usage: Usage {
                input_tokens: 0,
                cache_read_tokens: 50,
                cache_write_tokens: 0,
                output_tokens: 2,
                reasoning_tokens: None,
            },
        }
    );
}

#[test]
fn every_finish_reason_maps_and_required_without_tool_fails() {
    let cases = [
        ("stop", Some(StopReason::EndTurn), None),
        ("tool_calls", Some(StopReason::ToolUse), None),
        ("length", Some(StopReason::MaxOutputTokens), None),
        ("content_filter", Some(StopReason::Refusal), None),
        (
            "insufficient_system_resource",
            None,
            Some(FailureKind::Unavailable),
        ),
        ("aborted", None, Some(FailureKind::Provider)),
        ("unknown_reason", None, Some(FailureKind::Provider)),
    ];
    let mut responses: Vec<(u16, String)> = cases
        .iter()
        .enumerate()
        .map(|(i, (reason, _, _))| {
            (
                200,
                chat_ok(
                    &format!("fr-{i}"),
                    json!({"role": "assistant", "content": "text"}),
                    reason,
                    json!({"prompt_tokens": 3, "completion_tokens": 2}),
                ),
            )
        })
        .collect();
    // Null finish_reason case.
    responses.push((
        200,
        json!({
            "id": "fr-null",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "text"},
                "finish_reason": null,
            }],
            "usage": {"prompt_tokens": 3, "completion_tokens": 2},
        })
        .to_string(),
    ));
    // Required tool call returning zero tool calls.
    responses.push((
        200,
        chat_ok(
            "fr-req-miss",
            json!({"role": "assistant", "content": "no tool called"}),
            "stop",
            json!({"prompt_tokens": 3, "completion_tokens": 2}),
        ),
    ));
    // Auto tool choice with tools present and zero tool calls completes with TextDelta.
    responses.push((
        200,
        chat_ok(
            "fr-auto-text",
            json!({"role": "assistant", "content": "plain reply"}),
            "stop",
            json!({"prompt_tokens": 3, "completion_tokens": 2}),
        ),
    ));
    // Empty content string emits no TextDelta event.
    responses.push((
        200,
        chat_ok(
            "fr-empty-text",
            json!({"role": "assistant", "content": ""}),
            "stop",
            json!({"prompt_tokens": 3, "completion_tokens": 2}),
        ),
    ));

    let (url, _) = mock(responses);
    let client = backend(url, Some(KEY));
    let row = deepseek_row();

    for (reason, expected_stop, expected_fail) in cases {
        let (events, outcome) = client.run_model(&base_request(&row.upstream), &row);
        match (expected_stop, expected_fail) {
            (Some(stop), None) => {
                assert!(
                    matches!(outcome, TransportOutcome::Completed { stop_reason, .. } if stop_reason == stop),
                    "{reason}: got {outcome:?}"
                );
                assert!(
                    events.iter().any(|e| matches!(
                        &e.payload,
                        TransportEventPayload::TextDelta { text } if text == "text"
                    )),
                    "{reason}: missing TextDelta in {events:?}"
                );
            }
            (None, Some(kind)) => {
                let (got_kind, msg, _) = failure_of(&outcome);
                assert_eq!(got_kind, kind, "{reason}");
                if reason == "aborted" {
                    assert!(msg.contains("aborted"), "{msg}");
                }
            }
            _ => unreachable!(),
        }
    }

    let (_, null_outcome) = client.run_model(&base_request(&row.upstream), &row);
    assert_eq!(failure_of(&null_outcome).0, FailureKind::Provider);

    let mut req_tool = base_request(&row.upstream);
    req_tool.tools = vec![weather_tool()];
    req_tool.tool_choice = ToolChoice::Required;
    let (_, req_outcome) = client.run_model(&req_tool, &row);
    assert_eq!(failure_of(&req_outcome).0, FailureKind::Provider);

    let mut auto_tool = base_request(&row.upstream);
    auto_tool.tools = vec![weather_tool()];
    auto_tool.tool_choice = ToolChoice::Auto;
    let (auto_events, auto_outcome) = client.run_model(&auto_tool, &row);
    assert!(matches!(
        auto_outcome,
        TransportOutcome::Completed {
            stop_reason: StopReason::EndTurn,
            ..
        }
    ));
    assert_eq!(auto_events.len(), 1);
    assert!(matches!(
        &auto_events[0].payload,
        TransportEventPayload::TextDelta { text } if text == "plain reply"
    ));

    let (empty_events, empty_outcome) = client.run_model(&base_request(&row.upstream), &row);
    assert!(matches!(
        empty_outcome,
        TransportOutcome::Completed {
            stop_reason: StopReason::EndTurn,
            ..
        }
    ));
    assert!(empty_events.is_empty(), "empty content must emit no events");
}

#[test]
fn transport_auth_redirect_proxy_canary_and_http_errors() {
    // 1. Version path preservation + Bearer sent vs keyless omitted + HTTP error mapping + canary.
    let ok_reply = chat_ok(
        "ok-1",
        json!({"role": "assistant", "content": "ok"}),
        "stop",
        json!({"prompt_tokens": 1, "completion_tokens": 1}),
    );
    let err_cases: Vec<(u16, Value, FailureKind)> = vec![
        (
            402,
            json!({"error": {"type": "billing_error", "message": format!("Insufficient Balance for {KEY}")}}),
            FailureKind::Authentication,
        ),
        (
            400,
            json!({"error": {"type": "invalid_request_error", "message": format!("Insufficient Balance with key {KEY}")}}),
            FailureKind::Authentication,
        ),
        (
            400,
            json!({"error": {"code": "insufficient_balance", "message": "Account balance is zero"}}),
            FailureKind::Authentication,
        ),
        (
            429,
            json!({"error": {"type": "insufficient_quota", "message": "Quota reached"}}),
            FailureKind::Authentication,
        ),
        (
            429,
            json!({"error": {"code": "insufficient_quota", "message": "Quota reached"}}),
            FailureKind::Authentication,
        ),
        (
            429,
            json!({"error": {"type": "rate_limit_error", "message": "You exceeded your current quota"}}),
            FailureKind::Authentication,
        ),
        (
            429,
            json!({"error": {"type": "rate_limit_error", "message": "Slow down"}}),
            FailureKind::RateLimited,
        ),
        (
            400,
            json!({"error": {"type": "invalid_request_error", "message": "Bad parameter"}}),
            FailureKind::InvalidRequest,
        ),
        (
            401,
            json!({"error": {"type": "authentication_error", "message": "Invalid token"}}),
            FailureKind::Authentication,
        ),
        (
            403,
            json!({"error": {"type": "permission_error", "message": "Forbidden"}}),
            FailureKind::Authentication,
        ),
        (
            404,
            json!({"error": {"type": "not_found_error", "message": "No model"}}),
            FailureKind::Provider,
        ),
        (
            408,
            json!({"error": {"type": "timeout", "message": "Timed out"}}),
            FailureKind::Timeout,
        ),
        (
            504,
            json!({"error": {"type": "timeout", "message": "Gateway timeout"}}),
            FailureKind::Timeout,
        ),
        (
            500,
            json!({"error": {"type": "server_error", "message": "Boom"}}),
            FailureKind::Unavailable,
        ),
    ];

    let mut responses = vec![(200, ok_reply.clone())];
    responses.extend(err_cases.iter().map(|(s, body, _)| (*s, body.to_string())));
    let (base, seen) = mock(responses);
    let versioned = format!("{base}/v1beta/openai/");
    let keyed = backend(versioned, Some(KEY));
    let row = deepseek_row();

    let (_, ok) = keyed.run_model(&base_request(&row.upstream), &row);
    assert!(matches!(ok, TransportOutcome::Completed { .. }));

    for (status, _, expected_kind) in &err_cases {
        let (_, outcome) = keyed.run_model(&base_request(&row.upstream), &row);
        let (kind, msg, _) = failure_of(&outcome);
        assert_eq!(kind, *expected_kind, "status {status}: {msg}");
        assert!(
            !msg.contains(KEY),
            "bearer canary leaked in error for status {status}: {msg}"
        );
    }

    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].path, "/v1beta/openai/chat/completions");
        assert_eq!(
            seen[0].header("authorization"),
            Some(format!("Bearer {KEY}").as_str())
        );
    }

    // 2. Keyless loopback omits Authorization header.
    let (url_keyless, seen_keyless) = mock(vec![(200, ok_reply.clone())]);
    let keyless = backend(format!("{url_keyless}/v1"), None);
    let (_, ok) = keyless.run_model(&base_request(&row.upstream), &row);
    assert!(matches!(ok, TransportOutcome::Completed { .. }));
    {
        let seen_keyless = seen_keyless.lock().unwrap();
        assert_eq!(seen_keyless[0].path, "/v1/chat/completions");
        assert_eq!(seen_keyless[0].header("authorization"), None);
    }

    // 3. 302 redirect fails Unavailable without contacting redirect target.
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    target.set_nonblocking(true).unwrap();
    let target_url = format!("http://{}/stolen", target.local_addr().unwrap());
    let redir_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let redir_url = format!("http://{}", redir_listener.local_addr().unwrap());
    let location = target_url.clone();
    thread::spawn(move || {
        let (mut stream, _) = redir_listener.accept().unwrap();
        let _ = read_http_request(&mut stream);
        let _ = write!(
            stream,
            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n"
        );
    });
    let (_, redir_outcome) =
        backend(redir_url, Some(KEY)).run_model(&base_request(&row.upstream), &row);
    let (kind, msg, _) = failure_of(&redir_outcome);
    assert_eq!(kind, FailureKind::Unavailable);
    assert!(!msg.contains(KEY));
    assert!(
        matches!(target.accept(), Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "redirect target must never be contacted"
    );

    // 4. .proxy(None) ignores HTTP_PROXY / HTTPS_PROXY when OpenAiChatBackend sends.
    {
        let _guard = crate::http::PROXY_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let old_http = std::env::var_os("HTTP_PROXY");
        let old_https = std::env::var_os("HTTPS_PROXY");

        let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        proxy_listener.set_nonblocking(true).unwrap();
        let proxy_url = format!("http://{}", proxy_listener.local_addr().unwrap());

        let (direct_url, direct_seen) = mock(vec![(200, ok_reply)]);
        // SAFETY: guarded by PROXY_ENV_LOCK.
        unsafe {
            std::env::set_var("HTTP_PROXY", &proxy_url);
            std::env::set_var("HTTPS_PROXY", &proxy_url);
        }
        let (_, direct_outcome) =
            backend(direct_url, Some(KEY)).run_model(&base_request(&row.upstream), &row);
        // SAFETY: guarded by PROXY_ENV_LOCK.
        unsafe {
            match old_http {
                Some(v) => std::env::set_var("HTTP_PROXY", v),
                None => std::env::remove_var("HTTP_PROXY"),
            }
            match old_https {
                Some(v) => std::env::set_var("HTTPS_PROXY", v),
                None => std::env::remove_var("HTTPS_PROXY"),
            }
        }
        assert!(matches!(direct_outcome, TransportOutcome::Completed { .. }));
        assert_eq!(direct_seen.lock().unwrap().len(), 1);
        assert!(
            matches!(proxy_listener.accept(), Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "HTTP_PROXY/HTTPS_PROXY must be ignored"
        );
    }

    // 5. Missing credential fails Authentication before sending.
    let missing = backend("http://127.0.0.1:9".to_string(), None);
    let missing_with_source = OpenAiChatBackend::with_parts(
        OpenAiChatConfig {
            provider_id: PROVIDER.to_string(),
            base_url: "http://127.0.0.1:9".to_string(),
            key_credential: Some("missing".to_string()),
            strict_unsupported: Vec::new(),
            deadline: Duration::from_secs(5),
            max_response_bytes: 1 << 20,
        },
        Some(Box::new(Fixed(None))),
    );
    assert_eq!(missing.ready(), Ok(()));
    assert_eq!(missing_with_source.ready(), Err("token_credential"));
    let (_, missing_outcome) = missing_with_source.run_model(&base_request(&row.upstream), &row);
    assert_eq!(failure_of(&missing_outcome).0, FailureKind::Authentication);

    // 6. Oversized response fails Provider.
    let big = chat_ok(
        "big",
        json!({"role": "assistant", "content": "x".repeat(4096)}),
        "stop",
        json!({"prompt_tokens": 1, "completion_tokens": 1}),
    );
    let (big_url, _) = mock(vec![(200, big)]);
    let small_cap = OpenAiChatBackend::with_parts(
        OpenAiChatConfig {
            provider_id: PROVIDER.to_string(),
            base_url: big_url,
            key_credential: None,
            strict_unsupported: Vec::new(),
            deadline: Duration::from_secs(5),
            max_response_bytes: 512,
        },
        None,
    );
    let (_, big_outcome) = small_cap.run_model(&base_request(&row.upstream), &row);
    assert_eq!(failure_of(&big_outcome).0, FailureKind::Provider);

    // 7. Dead endpoint fails Unavailable; silent endpoint fails Timeout.
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let (_, dead_outcome) = backend(dead_url, None).run_model(&base_request(&row.upstream), &row);
    assert_eq!(failure_of(&dead_outcome).0, FailureKind::Unavailable);

    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_url = format!("http://{}", silent.local_addr().unwrap());
    let slow = OpenAiChatBackend::with_parts(
        OpenAiChatConfig {
            provider_id: PROVIDER.to_string(),
            base_url: silent_url,
            key_credential: None,
            strict_unsupported: Vec::new(),
            deadline: Duration::from_millis(200),
            max_response_bytes: 1 << 20,
        },
        None,
    );
    let (_, slow_outcome) = slow.run_model(&base_request(&row.upstream), &row);
    assert_eq!(failure_of(&slow_outcome).0, FailureKind::Timeout);
    drop(silent);
}

#[test]
fn strict_tools_strip_and_describe_keeps_supported_keywords_and_formats_all_constraints() {
    let ok = |id: &str| {
        chat_ok(
            id,
            json!({"role": "assistant", "content": "ok"}),
            "stop",
            json!({"prompt_tokens": 5, "completion_tokens": 2}),
        )
    };
    let (url, seen) = mock(vec![(200, ok("ds-strict")), (200, ok("all-kw"))]);

    // 1. DeepSeek-shaped tool schema: strips maxLength and minItems into descriptions, keeps pattern;
    // duplicate strict_unsupported entries do not duplicate clauses.
    let ds_client = backend_with_strict_unsupported(
        url.clone(),
        Some(KEY),
        &[
            "minLength",
            "maxLength",
            "minItems",
            "maxItems",
            "maxLength",
        ],
    );
    let ds = deepseek_row();
    let mut ds_req = base_request(&ds.upstream);
    ds_req.tools = vec![ToolDefinition {
        name: "search_items".to_string(),
        description: "Search items".to_string(),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "  Search query.  ",
                    "maxLength": 80,
                    "pattern": "^[a-z]+$"
                },
                "tags": {
                    "type": "array",
                    "items": {"type": "string"},
                    "minItems": 2
                }
            },
            "required": ["query", "tags"],
            "additionalProperties": false
        })
        .to_string(),
    }];
    let (_, ds_outcome) = ds_client.run_model(&ds_req, &ds);
    assert!(matches!(ds_outcome, TransportOutcome::Completed { .. }));

    // 2. All 12 named keywords (singular/plural 1 vs N, uniqueItems true/false) + fallback,
    // plus whitespace-only/absent description handling, and output_schema_json untouched.
    let all_client = backend_with_strict_unsupported(
        url,
        Some(KEY),
        &[
            "minLength",
            "maxLength",
            "minimum",
            "maximum",
            "exclusiveMinimum",
            "exclusiveMaximum",
            "multipleOf",
            "minItems",
            "maxItems",
            "uniqueItems",
            "pattern",
            "format",
            "contentMediaType",
        ],
    );
    let oai = openai_row();
    let mut all_req = base_request(&oai.upstream);
    all_req.output_schema_json = Some(
        json!({
            "type": "object",
            "properties": {"name": {"type": "string", "maxLength": 12}},
            "required": ["name"],
            "additionalProperties": false
        })
        .to_string(),
    );
    all_req.tools = vec![ToolDefinition {
        name: "everything".to_string(),
        description: "Exercise all constraints".to_string(),
        parameters_json: json!({
            "type": "object",
            "properties": {
                "singular_text": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 1
                },
                "plural_text": {
                    "type": "string",
                    "description": "   \t ",
                    "minLength": 3,
                    "maxLength": 80,
                    "pattern": "^[A-Z]+$",
                    "format": "uuid",
                    "contentMediaType": "application/json"
                },
                "bounds": {
                    "type": "number",
                    "description": "Score",
                    "minimum": -5,
                    "maximum": 99.5,
                    "exclusiveMinimum": 0,
                    "exclusiveMaximum": 100,
                    "multipleOf": 0.25
                },
                "singular_list": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 1,
                    "uniqueItems": true
                },
                "plural_list": {
                    "type": "array",
                    "description": "Items",
                    "minItems": 2,
                    "maxItems": 5,
                    "uniqueItems": false
                },
                "bad_typed": {
                    "type": "string",
                    "minLength": "bad",
                    "maxLength": "bad",
                    "minimum": "low",
                    "maximum": "high",
                    "exclusiveMinimum": true,
                    "exclusiveMaximum": false,
                    "multipleOf": "step",
                    "minItems": -1,
                    "maxItems": 1.5,
                    "uniqueItems": "yes",
                    "pattern": 42,
                    "format": false
                }
            }
        })
        .to_string(),
    }];
    let (_, all_outcome) = all_client.run_model(&all_req, &oai);
    assert!(matches!(all_outcome, TransportOutcome::Completed { .. }));

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);

    let ds_tool = &seen[0].body["tools"][0]["function"];
    assert_eq!(ds_tool["strict"], true);
    let ds_params = &ds_tool["parameters"];
    assert_eq!(
        ds_params["properties"]["query"],
        json!({
            "type": "string",
            "description": "Search query. (at most 80 characters)",
            "pattern": "^[a-z]+$"
        })
    );
    assert_eq!(
        ds_params["properties"]["tags"],
        json!({
            "type": "array",
            "items": {"type": "string"},
            "description": "(at least 2 items)"
        })
    );

    let oai_props = &seen[1].body["tools"][0]["function"]["parameters"]["properties"];
    assert_eq!(
        oai_props["singular_text"],
        json!({
            "type": "string",
            "description": "(at least 1 character) (at most 1 character)"
        })
    );
    assert_eq!(
        oai_props["plural_text"],
        json!({
            "type": "string",
            "description": "(at least 3 characters) (at most 80 characters) (pattern: ^[A-Z]+$) (format: uuid) (contentMediaType: \"application/json\")"
        })
    );
    assert_eq!(
        oai_props["bounds"],
        json!({
            "type": "number",
            "description": "Score (at least -5) (at most 99.5) (greater than 0) (less than 100) (multiple of 0.25)"
        })
    );
    assert_eq!(
        oai_props["singular_list"],
        json!({
            "type": "array",
            "description": "(at least 1 item) (at most 1 item) (unique items)"
        })
    );
    assert_eq!(
        oai_props["plural_list"],
        json!({
            "type": "array",
            "description": "Items (at least 2 items) (at most 5 items)"
        })
    );
    assert_eq!(
        oai_props["bad_typed"],
        json!({
            "type": "string",
            "description": "(minLength: \"bad\") (maxLength: \"bad\") (minimum: \"low\") (maximum: \"high\") (exclusiveMinimum: true) (exclusiveMaximum: false) (multipleOf: \"step\") (minItems: -1) (maxItems: 1.5) (uniqueItems: \"yes\") (pattern: 42) (format: false)"
        })
    );
    // output_schema_json is never touched by strict_unsupported.
    assert_eq!(
        seen[1].body["response_format"]["json_schema"]["schema"]["properties"]["name"]["maxLength"],
        12
    );
}

#[test]
fn strict_tools_walks_all_schema_containers_and_ignores_property_names() {
    let reply = chat_ok(
        "walk-1",
        json!({"role": "assistant", "content": "ok"}),
        "stop",
        json!({"prompt_tokens": 5, "completion_tokens": 2}),
    );
    let (url, seen) = mock(vec![(200, reply)]);
    let client = backend_with_strict_unsupported(
        url,
        Some(KEY),
        &[
            "minLength",
            "maxLength",
            "minimum",
            "minItems",
            "format",
            "pattern",
            "exclusiveMaximum",
        ],
    );
    let ds = deepseek_row();
    let mut req = base_request(&ds.upstream);
    req.tools = vec![ToolDefinition {
        name: "container_walk".to_string(),
        description: "Walk containers".to_string(),
        parameters_json: json!({
            "type": "object",
            "maxLength": 500,
            "properties": {
                "allOf": {"type": "string", "maxLength": 10},
                "not": {"type": "string", "format": "email"},
                "maxLength": {"type": "integer", "minimum": 1},
                "format": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 2}
                },
                "tuple_items": {
                    "type": "array",
                    "items": [
                        {"type": "string", "maxLength": 4},
                        {"type": "integer", "minimum": 0}
                    ]
                },
                "prefix_list": {
                    "type": "array",
                    "prefixItems": [
                        {"type": "string", "format": "uuid"}
                    ]
                },
                "extra_map": {
                    "type": "object",
                    "additionalProperties": {"type": "string", "pattern": "^k_"}
                },
                "either": {
                    "anyOf": [
                        {"type": "string", "minLength": 1},
                        {"type": "null"}
                    ]
                },
                "choice": {
                    "oneOf": [
                        {"type": "number", "exclusiveMaximum": 10},
                        {"type": "boolean"}
                    ]
                }
            },
            "$defs": {
                "Node": {"type": "string", "maxLength": 16},
                "allOf": {"type": "string", "minLength": 3}
            },
            "definitions": {
                "Legacy": {"type": "array", "minItems": 3}
            },
            "additionalProperties": false
        })
        .to_string(),
    }];

    let (_, outcome) = client.run_model(&req, &ds);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let params = &seen[0].body["tools"][0]["function"]["parameters"];

    // Root normalized, additionalProperties: false untouched, no synthesized required.
    assert_eq!(params["description"], "(at most 500 characters)");
    assert!(params.get("maxLength").is_none());
    assert_eq!(params["additionalProperties"], false);
    assert!(params.get("required").is_none());

    // User property names colliding with schema keywords are preserved as property names
    // while their property schemas are normalized.
    let props = &params["properties"];
    assert_eq!(
        props["allOf"],
        json!({"type": "string", "description": "(at most 10 characters)"})
    );
    assert_eq!(
        props["not"],
        json!({"type": "string", "description": "(format: email)"})
    );
    assert_eq!(
        props["maxLength"],
        json!({"type": "integer", "description": "(at least 1)"})
    );
    assert_eq!(
        props["format"]["items"],
        json!({"type": "string", "description": "(at least 2 characters)"})
    );
    assert_eq!(
        props["tuple_items"]["items"],
        json!([
            {"type": "string", "description": "(at most 4 characters)"},
            {"type": "integer", "description": "(at least 0)"}
        ])
    );
    assert_eq!(
        props["prefix_list"]["prefixItems"],
        json!([{"type": "string", "description": "(format: uuid)"}])
    );
    assert_eq!(
        props["extra_map"]["additionalProperties"],
        json!({"type": "string", "description": "(pattern: ^k_)"})
    );
    assert!(props["extra_map"].get("required").is_none());
    assert_eq!(
        props["either"]["anyOf"],
        json!([
            {"type": "string", "description": "(at least 1 character)"},
            {"type": "null"}
        ])
    );
    assert_eq!(
        props["choice"]["oneOf"],
        json!([
            {"type": "number", "description": "(less than 10)"},
            {"type": "boolean"}
        ])
    );
    assert_eq!(
        params["$defs"]["Node"],
        json!({"type": "string", "description": "(at most 16 characters)"})
    );
    assert_eq!(
        params["$defs"]["allOf"],
        json!({"type": "string", "description": "(at least 3 characters)"})
    );
    assert_eq!(
        params["definitions"]["Legacy"],
        json!({"type": "array", "description": "(at least 3 items)"})
    );
}

#[test]
fn strict_tools_refuses_every_structural_keyword_before_sending() {
    let (url, seen) = mock(vec![]);
    let empty_client = backend_with_strict_unsupported(url.clone(), Some(KEY), &[]);
    let listed_client = backend_with_strict_unsupported(
        url,
        Some(KEY),
        &[
            "allOf",
            "not",
            "if",
            "then",
            "else",
            "dependentRequired",
            "dependentSchemas",
            "dependencies",
        ],
    );
    let ds = deepseek_row();

    let structural = [
        ("allOf", json!([{"type": "object"}])),
        ("not", json!({"type": "null"})),
        ("if", json!({"properties": {"a": {"const": 1}}})),
        ("then", json!({"required": ["b"]})),
        ("else", json!({"required": ["c"]})),
        ("dependentRequired", json!({"a": ["b"]})),
        ("dependentSchemas", json!({"a": {"type": "object"}})),
        ("dependencies", json!({"a": ["b"]})),
    ];

    for (kw, val) in &structural {
        // Root structural keyword refused even when strict_unsupported is empty or lists it.
        let mut root_schema = json!({"type": "object"});
        root_schema
            .as_object_mut()
            .unwrap()
            .insert((*kw).to_string(), val.clone());
        for client in [&empty_client, &listed_client] {
            let mut req = base_request(&ds.upstream);
            req.tools = vec![ToolDefinition {
                name: "bad_tool".to_string(),
                description: "Bad".to_string(),
                parameters_json: root_schema.to_string(),
            }];
            let (_, outcome) = client.run_model(&req, &ds);
            let (kind, message, _) = failure_of(&outcome);
            assert_eq!(kind, FailureKind::InvalidRequest, "{kw}: {message}");
            assert!(message.contains("bad_tool"), "{kw}: {message}");
            assert!(message.contains(kw), "{kw}: {message}");
        }
    }

    // Nested structural keywords across every schema container also fail pre-send.
    let nested_schemas = [
        (
            "allOf",
            json!({"type": "object", "properties": {"p": {"allOf": [{"type": "string"}]}}}),
        ),
        (
            "not",
            json!({"type": "object", "properties": {"p": {"type": "array", "items": {"not": {"type": "null"}}}}}),
        ),
        (
            "if",
            json!({"type": "object", "properties": {"p": {"type": "array", "items": [{"if": {"type": "string"}}]}}}),
        ),
        (
            "then",
            json!({"type": "object", "properties": {"p": {"type": "array", "prefixItems": [{"then": {"type": "string"}}]}}}),
        ),
        (
            "else",
            json!({"type": "object", "additionalProperties": {"else": {"type": "string"}}}),
        ),
        (
            "dependentRequired",
            json!({"type": "object", "$defs": {"D": {"dependentRequired": {"a": ["b"]}}}}),
        ),
        (
            "dependentSchemas",
            json!({"type": "object", "definitions": {"D": {"dependentSchemas": {"a": {"type": "object"}}}}}),
        ),
        (
            "dependencies",
            json!({"type": "object", "anyOf": [{"dependencies": {"a": ["b"]}}]}),
        ),
        (
            "allOf",
            json!({"type": "object", "oneOf": [{"allOf": [{"type": "string"}]}]}),
        ),
    ];
    for (kw, schema) in nested_schemas {
        let mut req = base_request(&ds.upstream);
        req.tools = vec![ToolDefinition {
            name: "nested_bad".to_string(),
            description: "Nested bad".to_string(),
            parameters_json: schema.to_string(),
        }];
        let (_, outcome) = empty_client.run_model(&req, &ds);
        let (kind, message, _) = failure_of(&outcome);
        assert_eq!(kind, FailureKind::InvalidRequest, "{kw}: {message}");
        assert!(message.contains("nested_bad"), "{kw}: {message}");
        assert!(message.contains(kw), "{kw}: {message}");
    }

    // Non-object schema fails pre-send when strict_tools is true.
    let mut non_obj_req = base_request(&ds.upstream);
    non_obj_req.tools = vec![ToolDefinition {
        name: "non_obj_tool".to_string(),
        description: "Non object".to_string(),
        parameters_json: "[]".to_string(),
    }];
    let (_, non_obj_outcome) = empty_client.run_model(&non_obj_req, &ds);
    let (kind, message, _) = failure_of(&non_obj_outcome);
    assert_eq!(kind, FailureKind::InvalidRequest);
    assert!(message.contains("non_obj_tool"), "{message}");

    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn strict_tools_refuses_nested_structural_keyword_even_when_container_is_in_strict_unsupported() {
    let (url, seen) = mock(vec![]);
    let client = backend_with_strict_unsupported(
        url,
        Some(KEY),
        &[
            "oneOf",
            "anyOf",
            "prefixItems",
            "items",
            "additionalProperties",
            "properties",
            "$defs",
            "definitions",
        ],
    );
    let ds = deepseek_row();
    let cases = [
        (
            "allOf",
            json!({"type": "object", "oneOf": [{"type": "object", "allOf": [{"type": "string"}]}]}),
        ),
        (
            "not",
            json!({"type": "object", "anyOf": [{"not": {"type": "null"}}]}),
        ),
        (
            "if",
            json!({"type": "array", "prefixItems": [{"if": {"type": "string"}}]}),
        ),
        (
            "then",
            json!({"type": "array", "items": {"then": {"type": "string"}}}),
        ),
        (
            "else",
            json!({"type": "array", "items": [{"else": {"type": "string"}}]}),
        ),
        (
            "else",
            json!({"type": "object", "additionalProperties": {"else": {"type": "string"}}}),
        ),
        (
            "dependentRequired",
            json!({"type": "object", "properties": {"p": {"dependentRequired": {"a": ["b"]}}}}),
        ),
        (
            "dependentSchemas",
            json!({"type": "object", "$defs": {"D": {"dependentSchemas": {"a": {"type": "object"}}}}}),
        ),
        (
            "dependencies",
            json!({"type": "object", "definitions": {"D": {"dependencies": {"a": ["b"]}}}}),
        ),
    ];

    for (kw, schema) in cases {
        let mut req = base_request(&ds.upstream);
        req.tools = vec![ToolDefinition {
            name: "container_bypass_check".to_string(),
            description: "Should refuse before stripping".to_string(),
            parameters_json: schema.to_string(),
        }];
        let (_, outcome) = client.run_model(&req, &ds);
        let (kind, message, _) = failure_of(&outcome);
        assert_eq!(kind, FailureKind::InvalidRequest, "{kw}: {message}");
        assert!(
            message.contains("container_bypass_check"),
            "{kw}: {message}"
        );
        assert!(message.contains(kw), "{kw}: {message}");
    }

    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn non_strict_tools_leave_schema_and_structural_keywords_untouched() {
    let reply = chat_ok(
        "non-strict-1",
        json!({"role": "assistant", "content": "ok"}),
        "stop",
        json!({"prompt_tokens": 5, "completion_tokens": 2}),
    );
    let (url, seen) = mock(vec![(200, reply)]);
    let client = backend_with_strict_unsupported(
        url,
        Some(KEY),
        &["minLength", "maxLength", "minItems", "format"],
    );
    let mut row = deepseek_row();
    row.strict_tools = false;

    let original_schema = json!({
        "type": "object",
        "allOf": [{"type": "object"}],
        "not": {"type": "null"},
        "if": {"properties": {"a": {"const": 1}}},
        "then": {"required": ["b"]},
        "else": {"required": ["c"]},
        "dependentRequired": {"a": ["b"]},
        "dependentSchemas": {"a": {"type": "object"}},
        "dependencies": {"a": ["b"]},
        "properties": {
            "name": {
                "type": "string",
                "description": "Name",
                "minLength": 2,
                "maxLength": 40,
                "format": "uuid"
            },
            "items": {
                "type": "array",
                "minItems": 1
            }
        }
    });

    let mut req = base_request(&row.upstream);
    req.tools = vec![ToolDefinition {
        name: "passthrough".to_string(),
        description: "Untouched".to_string(),
        parameters_json: original_schema.to_string(),
    }];
    let (_, outcome) = client.run_model(&req, &row);
    assert!(matches!(outcome, TransportOutcome::Completed { .. }));

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].body["tools"][0]["function"]["strict"], false);
    assert_eq!(
        seen[0].body["tools"][0]["function"]["parameters"],
        original_schema
    );
}
