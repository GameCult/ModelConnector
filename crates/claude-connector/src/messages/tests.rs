use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use model_connector::{ReasoningEffort, ToolDefinition};
use zeroize::Zeroizing;

use super::*;
use crate::config::{EffortMap, ForcedToolChoice};
use crate::router::RouterBackend;

const PROVIDER: &str = "anthropic-messages";
const KEY: &str = "sk-ant-test-key-canary-0001";
const MODEL: &str = "claude-sonnet-5-5";

fn default_row(model: &str) -> ModelRow {
    ModelRow {
        id: model.to_string(),
        provider: PROVIDER.to_string(),
        upstream: model.to_string(),
        efforts: EffortMap {
            low: Some("low".to_string()),
            medium: Some("medium".to_string()),
            high: Some("high".to_string()),
            max: Some("max".to_string()),
        },
        unset_effort: None,
        forced_tool_choice: ForcedToolChoice::Always,
        output_schema: OutputSchemaSupport::Native,
        strict_tools: false,
        price: None,
    }
}

fn render(request: &ProviderRequest) -> Result<Value, String> {
    super::render(request, PROVIDER, &default_row(&request.model))
}

trait RunDefault {
    fn run(&self, request: &ProviderRequest) -> (Vec<TransportEvent>, TransportOutcome);
}

impl RunDefault for MessagesBackend {
    fn run(&self, request: &ProviderRequest) -> (Vec<TransportEvent>, TransportOutcome) {
        self.run_model(request, &default_row(&request.model))
    }
}

struct Fixed(Option<&'static str>);

impl TokenSource for Fixed {
    fn read(&self) -> Option<Zeroizing<String>> {
        self.0.map(|key| Zeroizing::new(key.to_string()))
    }
}

/// One request a mock server saw.
struct Seen {
    path: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// A server on loopback that answers each connection with the next reply
/// and records what it was sent.
fn mock(replies: Vec<(u16, String)>) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    thread::spawn(move || {
        for (status, reply) in replies {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut raw = Vec::new();
            let mut chunk = [0_u8; 4096];
            let split = loop {
                let n = stream.read(&mut chunk).unwrap();
                raw.extend_from_slice(&chunk[..n]);
                if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break at + 4;
                }
                assert!(n > 0, "the client closed before its headers ended");
            };
            let head = String::from_utf8(raw[..split].to_vec()).unwrap();
            let mut lines = head.split("\r\n");
            let path = lines.next().unwrap().split(' ').nth(1).unwrap().to_string();
            let headers: Vec<(String, String)> = lines
                .filter_map(|line| line.split_once(": "))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            let length: usize = headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, v)| v.parse().unwrap());
            while raw.len() < split + length {
                let n = stream.read(&mut chunk).unwrap();
                raw.extend_from_slice(&chunk[..n]);
            }
            log.lock().unwrap().push(Seen {
                path,
                headers,
                body: serde_json::from_slice(&raw[split..split + length]).unwrap(),
            });
            let response = format!(
                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    (url, seen)
}

fn backend(url: String, key: Option<&'static str>) -> MessagesBackend {
    MessagesBackend::with_parts(
        MessagesConfig {
            provider_id: PROVIDER.to_string(),
            base_url: url,
            key_credential: Some("claude-key".to_string()),
            deadline: Duration::from_secs(10),
            max_response_bytes: 1 << 20,
        },
        Some(Box::new(Fixed(key))),
    )
}

fn request() -> ProviderRequest {
    let mut request = ProviderRequest::new("req-1", "conv-1", MODEL, "Be brief.", 1024);
    request.input = vec![InputItem::UserText {
        text: "hello".to_string(),
    }];
    request
}

fn weather_tool() -> ToolDefinition {
    ToolDefinition {
        name: "get_weather".to_string(),
        description: "Weather for a city.".to_string(),
        parameters_json:
            r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#
                .to_string(),
    }
}

fn answer(content: Value, stop_reason: &str, usage: Value) -> String {
    json!({
        "id": "msg_01ABC",
        "type": "message",
        "role": "assistant",
        "model": MODEL,
        "content": content,
        "stop_reason": stop_reason,
        "usage": usage,
    })
    .to_string()
}

fn plain_usage() -> Value {
    json!({"input_tokens": 12, "output_tokens": 7})
}

fn completed(outcome: &TransportOutcome) -> (&StopReason, &Usage) {
    match outcome {
        TransportOutcome::Completed {
            stop_reason, usage, ..
        } => (stop_reason, usage),
        other => panic!("expected a completed call, got {other:?}"),
    }
}

fn failure_of(outcome: &TransportOutcome) -> (FailureKind, &str, &Option<Usage>) {
    match outcome {
        TransportOutcome::Failed {
            kind,
            message,
            usage,
        } => (*kind, message.as_str(), usage),
        other => panic!("expected a failed call, got {other:?}"),
    }
}

#[test]
fn t_c0_tool_use_maps_to_tool_call() {
    let reply = answer(
        json!([
            {"type": "text", "text": "Checking."},
            {"type": "tool_use", "id": "toolu_01X", "name": "get_weather", "input": {"city": "Oslo"}}
        ]),
        "tool_use",
        plain_usage(),
    );
    let (url, seen) = mock(vec![(200, reply)]);
    let mut asked = request();
    asked.tools = vec![weather_tool()];
    let (events, outcome) = backend(url, Some(KEY)).run(&asked);

    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0].payload,
        TransportEventPayload::TextDelta {
            text: "Checking.".to_string()
        }
    );
    let TransportEventPayload::ToolCall {
        call_id,
        name,
        arguments,
    } = &events[1].payload
    else {
        panic!("not a tool call: {:?}", events[1]);
    };
    assert_eq!(
        (call_id.as_str(), name.as_str()),
        ("toolu_01X", "get_weather")
    );
    assert_eq!(
        serde_json::from_str::<Value>(arguments).unwrap(),
        json!({"city": "Oslo"})
    );
    assert_eq!(completed(&outcome).0, &StopReason::ToolUse);
    assert!(matches!(
        &outcome,
        TransportOutcome::Completed { provider_response_id: Some(id), .. } if id == "msg_01ABC"
    ));

    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].path, "/v1/messages");
    assert_eq!(seen[0].header("x-api-key"), Some(KEY));
    assert_eq!(seen[0].header("anthropic-version"), Some(API_VERSION));
    let body = &seen[0].body;
    assert_eq!(body["model"], MODEL);
    assert_eq!(body["max_tokens"], 1024);
    assert_eq!(
        body["system"],
        json!([{"type": "text", "text": "Be brief."}])
    );
    assert_eq!(body["tools"][0]["name"], "get_weather");
    assert_eq!(
        body["tools"][0]["input_schema"]["required"],
        json!(["city"])
    );
    assert_eq!(
        body["tool_choice"],
        json!({"type": "auto", "disable_parallel_tool_use": true})
    );
    assert!(body.get("stream").is_none());
}

#[test]
fn t_c0_tool_result_round_trip() {
    let mut asked = request();
    asked.input = vec![
        InputItem::UserText {
            text: "weather in Oslo and Rome?".to_string(),
        },
        InputItem::AssistantText {
            text: "Checking both.".to_string(),
        },
        InputItem::ToolCall {
            call_id: "toolu_01X".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Oslo"}"#.to_string(),
        },
        InputItem::ToolCall {
            call_id: "toolu_01Y".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Rome"}"#.to_string(),
        },
        InputItem::ToolResult {
            call_id: "toolu_01X".to_string(),
            output: "cold".to_string(),
        },
        InputItem::ToolResult {
            call_id: "toolu_01Y".to_string(),
            output: "warm".to_string(),
        },
    ];
    asked.tools = vec![weather_tool()];
    asked.parallel_tool_calls = true;
    let body = render(&asked).unwrap();

    assert_eq!(
        body["messages"],
        json!([
            {"role": "user", "content": [{"type": "text", "text": "weather in Oslo and Rome?"}]},
            {"role": "assistant", "content": [
                {"type": "text", "text": "Checking both."},
                {"type": "tool_use", "id": "toolu_01X", "name": "get_weather", "input": {"city": "Oslo"}},
                {"type": "tool_use", "id": "toolu_01Y", "name": "get_weather", "input": {"city": "Rome"}}
            ]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_01X", "content": "cold"},
                {"type": "tool_result", "tool_use_id": "toolu_01Y", "content": "warm"}
            ]}
        ])
    );
    assert!(
        body.get("tool_choice").is_none(),
        "parallel calls are the default"
    );

    // Text after a tool result stays in the same user message, after the results.
    asked.input.push(InputItem::UserText {
        text: "and be brief".to_string(),
    });
    let body = render(&asked).unwrap();
    let last = &body["messages"][2]["content"];
    assert_eq!(last[2], json!({"type": "text", "text": "and be brief"}));
}

#[test]
fn a_tool_call_whose_arguments_are_not_an_object_is_refused_before_sending() {
    let mut asked = request();
    asked.input.push(InputItem::ToolCall {
        call_id: "toolu_01X".to_string(),
        name: "get_weather".to_string(),
        arguments: "[1]".to_string(),
    });
    assert!(render(&asked).is_err());
}

#[test]
fn t_c0_thinking_replayed_verbatim() {
    let thinking = json!({
        "type": "thinking",
        "thinking": "The user wants the weather; call the tool. \u{1F326}",
        "signature": "EqQBCkYIBxgCKkA+/abc123=="
    });
    let redacted = json!({"type": "redacted_thinking", "data": "EmwKAhgBEgy3va3pzix/LafPsn4="});
    let reply = answer(
        json!([
            thinking,
            redacted,
            {"type": "tool_use", "id": "toolu_01X", "name": "get_weather", "input": {"city": "Oslo"}}
        ]),
        "tool_use",
        plain_usage(),
    );
    let (url, _) = mock(vec![(200, reply)]);
    let mut asked = request();
    asked.tools = vec![weather_tool()];
    let (events, _) = backend(url, Some(KEY)).run(&asked);

    let states: Vec<&Vec<u8>> = events
        .iter()
        .filter_map(|event| match &event.payload {
            TransportEventPayload::ReasoningState { state } => Some(state),
            _ => None,
        })
        .collect();
    assert_eq!(states.len(), 2);
    assert_eq!(states[0], &serde_json::to_vec(&thinking).unwrap());

    // The next request: the connector's own result items, as the contract replays them.
    let mut next = request();
    next.input
        .extend(events.iter().map(|event| match &event.payload {
            TransportEventPayload::ReasoningState { state } => InputItem::ReasoningState {
                provider: PROVIDER.to_string(),
                model: MODEL.to_string(),
                state: state.clone(),
            },
            TransportEventPayload::ToolCall {
                call_id,
                name,
                arguments,
            } => InputItem::ToolCall {
                call_id: call_id.clone(),
                name: name.clone(),
                arguments: arguments.clone(),
            },
            TransportEventPayload::TextDelta { text } => {
                InputItem::AssistantText { text: text.clone() }
            }
        }));
    next.input.push(InputItem::ToolResult {
        call_id: "toolu_01X".to_string(),
        output: "cold".to_string(),
    });
    next.tools = vec![weather_tool()];
    let body = render(&next).unwrap();
    let assistant = &body["messages"][1]["content"];
    assert_eq!(
        assistant[0], thinking,
        "the block comes back unchanged and first"
    );
    assert_eq!(assistant[1], redacted);
    assert_eq!(assistant[2]["type"], "tool_use");
}

#[test]
fn a_reasoning_state_that_is_not_this_providers_thinking_block_is_refused() {
    let state = |provider: &str, bytes: &[u8]| InputItem::ReasoningState {
        provider: provider.to_string(),
        model: MODEL.to_string(),
        state: bytes.to_vec(),
    };
    for item in [
        state(
            "claude-code",
            br#"{"type":"thinking","thinking":"x","signature":"s"}"#,
        ),
        state(PROVIDER, b"not json"),
        state(PROVIDER, br#"{"type":"text","text":"x"}"#),
    ] {
        let mut asked = request();
        asked.input.push(item);
        assert!(render(&asked).is_err());
    }
}

#[test]
fn effort_is_adaptive_thinking_with_an_effort_and_never_a_budget() {
    let mut asked = request();
    let plain = render(&asked).unwrap();
    assert!(plain.get("thinking").is_none() && plain.get("output_config").is_none());

    asked.reasoning_effort = Some(ReasoningEffort::Medium);
    let body = render(&asked).unwrap();
    assert_eq!(body["thinking"], json!({"type": "adaptive"}));
    assert_eq!(body["output_config"], json!({"effort": "medium"}));
    assert!(!body.to_string().contains("budget_tokens"));
}

#[test]
fn t_c0_cache_control_long() {
    let mut asked = request();
    asked.input = vec![
        InputItem::UserText {
            text: "first".to_string(),
        },
        InputItem::AssistantText {
            text: "second".to_string(),
        },
        InputItem::UserText {
            text: "third".to_string(),
        },
        InputItem::UserText {
            text: "fourth".to_string(),
        },
    ];
    let count = |body: &Value| body.to_string().matches("cache_control").count();

    assert_eq!(count(&render(&asked).unwrap()), 0);

    asked.cache_retention = Some(CacheRetention::Long);
    let body = render(&asked).unwrap();
    assert_eq!(count(&body), 2, "the system prompt and the last message");
    assert_eq!(
        body["system"][0]["cache_control"],
        json!({"type": "ephemeral", "ttl": "1h"})
    );
    let blocks = &body["messages"][2]["content"];
    assert!(blocks[0].get("cache_control").is_none());
    assert_eq!(
        blocks[1]["cache_control"],
        json!({"type": "ephemeral", "ttl": "1h"})
    );

    asked.cache_retention = Some(CacheRetention::Short);
    let body = render(&asked).unwrap();
    assert_eq!(count(&body), 2);
    assert_eq!(
        body["system"][0]["cache_control"],
        json!({"type": "ephemeral"})
    );
    assert_eq!(
        body["messages"][2]["content"][1]["cache_control"],
        json!({"type": "ephemeral"})
    );
}

#[test]
fn caching_marks_the_last_tool_and_the_system_prompt_so_the_prefix_outlives_the_turn() {
    let mut asked = request();
    asked.tools = vec![
        ToolDefinition {
            name: "first".to_string(),
            description: "one".to_string(),
            parameters_json: r#"{"type":"object"}"#.to_string(),
        },
        ToolDefinition {
            name: "second".to_string(),
            description: "two".to_string(),
            parameters_json: r#"{"type":"object"}"#.to_string(),
        },
    ];
    let count = |body: &Value| body.to_string().matches("cache_control").count();
    assert_eq!(
        count(&render(&asked).unwrap()),
        0,
        "no retention, no breakpoint"
    );

    asked.cache_retention = Some(CacheRetention::Long);
    let body = render(&asked).unwrap();
    let mark = json!({"type": "ephemeral", "ttl": "1h"});
    assert_eq!(count(&body), 3, "at most the API's four: {body}");
    assert!(body["tools"][0].get("cache_control").is_none());
    assert_eq!(body["tools"][1]["cache_control"], mark);
    assert_eq!(body["system"][0]["cache_control"], mark);
}

#[test]
fn a_breakpoint_skips_a_trailing_thinking_block() {
    let mut asked = request();
    asked.cache_retention = Some(CacheRetention::Short);
    asked.input.push(InputItem::AssistantText {
        text: "answer".to_string(),
    });
    asked.input.push(InputItem::ReasoningState {
        provider: PROVIDER.to_string(),
        model: MODEL.to_string(),
        state: br#"{"type":"thinking","thinking":"","signature":"s"}"#.to_vec(),
    });
    let body = render(&asked).unwrap();
    let blocks = &body["messages"][1]["content"];
    assert_eq!(blocks[0]["cache_control"], json!({"type": "ephemeral"}));
    assert!(blocks[1].get("cache_control").is_none());
}

#[test]
fn t_c0_usage_cache_fields() {
    let reply = answer(
        json!([{"type": "text", "text": "hi"}]),
        "end_turn",
        json!({
            "input_tokens": 5,
            "cache_read_input_tokens": 2000,
            "cache_creation_input_tokens": 300,
            "output_tokens": 9
        }),
    );
    let (url, _) = mock(vec![(200, reply)]);
    let (_, outcome) = backend(url, Some(KEY)).run(&request());
    let (stop, usage) = completed(&outcome);
    assert_eq!(*stop, StopReason::EndTurn);
    assert_eq!(
        usage,
        &Usage {
            input_tokens: 5,
            cache_read_tokens: 2000,
            cache_write_tokens: 300,
            output_tokens: 9,
            reasoning_tokens: None,
        }
    );
}

#[test]
fn every_stop_reason_the_api_names_maps() {
    for (name, expected) in [
        ("end_turn", StopReason::EndTurn),
        ("tool_use", StopReason::ToolUse),
        ("max_tokens", StopReason::MaxOutputTokens),
        ("stop_sequence", StopReason::StopSequence),
        ("refusal", StopReason::Refusal),
        ("model_context_window_exceeded", StopReason::ContextWindow),
    ] {
        let reply = answer(json!([]), name, plain_usage());
        let done =
            parse(reply.as_bytes(), false).unwrap_or_else(|_| panic!("{name} did not parse"));
        assert_eq!(done.stop_reason, expected);
    }
    let unknown = parse(
        answer(json!([]), "pause_turn", plain_usage()).as_bytes(),
        false,
    );
    let failure = unknown.err().unwrap();
    assert_eq!(failure.kind, FailureKind::Provider);
    assert_eq!(failure.usage.unwrap().output_tokens, 7);
}

#[test]
fn t_c0_schema_by_forced_tool() {
    let schema = r#"{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}"#;
    let reply = answer(
        json!([{"type": "text", "text": "{\"ok\":true}"}]),
        "end_turn",
        plain_usage(),
    );
    let (url, seen) = mock(vec![(200, reply)]);
    let mut asked = request();
    asked.output_schema_json = Some(schema.to_string());
    asked.reasoning_effort = Some(ReasoningEffort::Low);
    let (events, outcome) = backend(url, Some(KEY)).run(&asked);

    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].payload,
        TransportEventPayload::TextDelta {
            text: "{\"ok\":true}".to_string()
        }
    );
    assert_eq!(completed(&outcome).0, &StopReason::EndTurn);
    let seen = seen.lock().unwrap();
    let body = &seen[0].body;
    // The models this connector serves reject a forced tool, so the schema is
    // the response format and no tool is named, forced or otherwise.
    assert_eq!(
        body["output_config"],
        json!({
            "effort": "low",
            "format": {"type": "json_schema", "schema": serde_json::from_str::<Value>(schema).unwrap()}
        })
    );
    assert!(body.get("tools").is_none() && body.get("tool_choice").is_none());
}

#[test]
fn model_row_policies_gate_forced_tool_choice_output_schema_and_efforts() {
    // 1. ForcedToolChoice::Always accepts Required even when thinking is active.
    let mut always_row = default_row(MODEL);
    always_row.forced_tool_choice = ForcedToolChoice::Always;
    let mut asked = request();
    asked.tools = vec![weather_tool()];
    asked.tool_choice = ToolChoice::Required;
    asked.reasoning_effort = Some(ReasoningEffort::Low);
    asked.parallel_tool_calls = true;
    let auto = {
        let mut a = asked.clone();
        a.tool_choice = ToolChoice::Auto;
        super::render(&a, PROVIDER, &always_row).unwrap()
    };
    let body = super::render(&asked, PROVIDER, &always_row).unwrap();
    assert_eq!(body["tool_choice"], json!({"type": "any"}));
    assert_eq!(body["system"], auto["system"]);
    asked.parallel_tool_calls = false;
    assert_eq!(
        super::render(&asked, PROVIDER, &always_row).unwrap()["tool_choice"],
        json!({"type": "any", "disable_parallel_tool_use": true})
    );

    // 2. ForcedToolChoice::Never refuses Required before sending.
    let mut never_row = default_row(MODEL);
    never_row.forced_tool_choice = ForcedToolChoice::Never;
    let (url, seen) = mock(vec![(200, answer(json!([]), "end_turn", plain_usage()))]);
    let mut asked = request();
    asked.tools = vec![weather_tool()];
    asked.tool_choice = ToolChoice::Required;
    let (events, outcome) = backend(url, Some(KEY)).run_model(&asked, &never_row);
    assert!(events.is_empty());
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);
    assert!(seen.lock().unwrap().is_empty());

    // 3. ForcedToolChoice::WithoutThinking refuses Required iff resolved effort is Some.
    let mut without_thinking = default_row(MODEL);
    without_thinking.forced_tool_choice = ForcedToolChoice::WithoutThinking;
    without_thinking.unset_effort = Some("default-think".to_string());

    // Active via explicit reasoning_effort -> refused before sending.
    let (url, seen) = mock(vec![]);
    let mut asked = request();
    asked.tools = vec![weather_tool()];
    asked.tool_choice = ToolChoice::Required;
    asked.reasoning_effort = Some(ReasoningEffort::Low);
    let (_, outcome) = backend(url, Some(KEY)).run_model(&asked, &without_thinking);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);
    assert!(seen.lock().unwrap().is_empty());

    // Active via unset_effort -> refused before sending.
    let (url, seen) = mock(vec![]);
    asked.reasoning_effort = None;
    let (_, outcome) = backend(url, Some(KEY)).run_model(&asked, &without_thinking);
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);
    assert!(seen.lock().unwrap().is_empty());

    // Thinking inactive (unset_effort is None and request effort is None) -> accepted.
    without_thinking.unset_effort = None;
    asked.parallel_tool_calls = true;
    let body = super::render(&asked, PROVIDER, &without_thinking).unwrap();
    assert_eq!(body["tool_choice"], json!({"type": "any"}));

    // 4. OutputSchemaSupport::None refuses output_schema_json before sending.
    let mut no_schema_row = default_row(MODEL);
    no_schema_row.output_schema = OutputSchemaSupport::None;
    let (url, seen) = mock(vec![]);
    let mut asked = request();
    asked.output_schema_json = Some(r#"{"type":"object"}"#.to_string());
    let (events, outcome) = backend(url, Some(KEY)).run_model(&asked, &no_schema_row);
    assert!(events.is_empty());
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);
    assert!(seen.lock().unwrap().is_empty());

    // 5. EffortMap maps efforts to custom wire values, refuses unmapped, and uses unset_effort.
    let mut effort_row = default_row(MODEL);
    effort_row.efforts = EffortMap {
        low: Some("lo-wire".to_string()),
        medium: None,
        high: Some("hi-wire".to_string()),
        max: None,
    };
    effort_row.unset_effort = Some("default-wire".to_string());

    let mut asked = request();
    asked.reasoning_effort = Some(ReasoningEffort::Low);
    let rendered = super::render(&asked, PROVIDER, &effort_row).unwrap();
    assert_eq!(rendered["thinking"], json!({"type": "adaptive"}));
    assert_eq!(rendered["output_config"]["effort"], "lo-wire");

    // Unmapped effort refuses before sending.
    let (url, seen) = mock(vec![]);
    asked.reasoning_effort = Some(ReasoningEffort::Medium);
    let (events, outcome) = backend(url, Some(KEY)).run_model(&asked, &effort_row);
    assert!(events.is_empty());
    assert_eq!(failure_of(&outcome).0, FailureKind::InvalidRequest);
    assert!(seen.lock().unwrap().is_empty());

    // Request effort None -> applies unset_effort when Some, omits when None.
    asked.reasoning_effort = None;
    let with_unset = super::render(&asked, PROVIDER, &effort_row).unwrap();
    assert_eq!(with_unset["thinking"], json!({"type": "adaptive"}));
    assert_eq!(with_unset["output_config"]["effort"], "default-wire");

    effort_row.unset_effort = None;
    let without_unset = super::render(&asked, PROVIDER, &effort_row).unwrap();
    assert!(without_unset.get("thinking").is_none());
    assert!(without_unset.get("output_config").is_none());
}

#[test]
fn a_required_turn_without_a_tool_call_fails_and_is_never_completed() {
    let mut asked = request();
    asked.model = "claude-haiku-5-5".to_string();
    asked.tools = vec![weather_tool()];
    asked.tool_choice = ToolChoice::Required;
    let (url, _) = mock(vec![(
        200,
        answer(
            json!([{"type": "text", "text": "No tool needed."}]),
            "end_turn",
            plain_usage(),
        ),
    )]);
    let (events, outcome) = backend(url, Some(KEY)).run(&asked);
    assert!(events.is_empty());
    let (kind, message, usage) = failure_of(&outcome);
    assert_eq!(kind, FailureKind::Provider);
    assert!(message.contains("required tool call did not come"));
    assert_eq!(usage.as_ref().map(|u| u.output_tokens), Some(7));

    // With the call present it completes; an Auto turn without one completes too.
    let (url, _) = mock(vec![(
        200,
        answer(
            json!([{"type": "tool_use", "id": "toolu_1", "name": "get_weather", "input": {"city": "Oslo"}}]),
            "tool_use",
            plain_usage(),
        ),
    )]);
    let (_, outcome) = backend(url, Some(KEY)).run(&asked);
    assert_eq!(*completed(&outcome).0, StopReason::ToolUse);
    let (url, _) = mock(vec![(
        200,
        answer(
            json!([{"type": "text", "text": "hi"}]),
            "end_turn",
            plain_usage(),
        ),
    )]);
    asked.tool_choice = ToolChoice::Auto;
    let (_, outcome) = backend(url, Some(KEY)).run(&asked);
    assert_eq!(*completed(&outcome).0, StopReason::EndTurn);
}

#[test]
fn t_c0_http_errors_typed() {
    for (status, kind, body) in [
        (
            401,
            FailureKind::Authentication,
            r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#,
        ),
        (
            403,
            FailureKind::Authentication,
            r#"{"type":"error","error":{"type":"permission_error","message":"no"}}"#,
        ),
        (
            429,
            FailureKind::RateLimited,
            r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
        ),
        (
            529,
            FailureKind::Unavailable,
            r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
        ),
        (
            503,
            FailureKind::Unavailable,
            r#"{"type":"error","error":{"type":"api_error","message":"down"}}"#,
        ),
        (
            400,
            FailureKind::InvalidRequest,
            r#"{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens must be positive"}}"#,
        ),
        (
            402,
            FailureKind::Authentication,
            r#"{"type":"error","error":{"type":"billing_error","message":"credit exhausted"}}"#,
        ),
        (
            500,
            FailureKind::Unavailable,
            r#"{"type":"error","error":{"type":"api_error","message":"internal"}}"#,
        ),
        (502, FailureKind::Unavailable, "<html>bad gateway</html>"),
        (
            504,
            FailureKind::Timeout,
            r#"{"type":"error","error":{"type":"timeout_error","message":"slow"}}"#,
        ),
        (
            404,
            FailureKind::Provider,
            r#"{"type":"error","error":{"type":"not_found_error","message":"no model"}}"#,
        ),
    ] {
        let (url, _) = mock(vec![(status, body.to_string())]);
        let (events, outcome) = backend(url, Some(KEY)).run(&request());
        assert!(events.is_empty());
        let (got, message, usage) = failure_of(&outcome);
        assert_eq!(got, kind, "status {status}");
        assert!(message.starts_with(&format!("anthropic-messages: HTTP {status}")));
        assert!(usage.is_none());
        assert!(!message.contains(KEY));
    }
    // The provider's own words survive, so a drained balance reads as one.
    let (url, _) = mock(vec![(
        400,
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low"}}"#
            .to_string(),
    )]);
    let (_, outcome) = backend(url, Some(KEY)).run(&request());
    assert!(failure_of(&outcome).1.contains("credit balance is too low"));
}

#[test]
fn a_spent_balance_or_a_reached_spend_limit_is_not_a_strike() {
    let body = |kind: &str, message: &str| {
        json!({"type": "error", "error": {"type": kind, "message": message}}).to_string()
    };
    for (kind, message, expected) in [
        (
            "invalid_request_error",
            "Your credit balance is too low",
            FailureKind::Authentication,
        ),
        (
            "invalid_request_error",
            "Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing.",
            FailureKind::Authentication,
        ),
        (
            "invalid_request_error",
            "You have reached your specified API usage limits",
            FailureKind::Authentication,
        ),
        (
            "invalid_request_error",
            "You have reached your specified API usage limits. You will regain access on 2026-12-01 at 00:00 UTC.",
            FailureKind::Authentication,
        ),
        (
            "invalid_request_error",
            "YOU HAVE REACHED YOUR SPECIFIED API USAGE LIMITS. Later.",
            FailureKind::Authentication,
        ),
        (
            "invalid_request_error",
            "prompt is too long: 300000 tokens",
            FailureKind::InvalidRequest,
        ),
        (
            "invalid_request_error",
            "Note: your credit balance is too low is not how this starts",
            FailureKind::InvalidRequest,
        ),
        (
            "api_error",
            "Your credit balance is too low",
            FailureKind::Unavailable,
        ),
    ] {
        let status = if kind == "api_error" { 500 } else { 400 };
        let (url, _) = mock(vec![(status, body(kind, message))]);
        let (_, outcome) = backend(url, Some(KEY)).run(&request());
        assert_eq!(failure_of(&outcome).0, expected, "{message}");
    }
    // The same words on another status keep that status's kind.
    let (_, outcome) = http_failure(
        404,
        body("invalid_request_error", "Your credit balance is too low").as_bytes(),
    );
    assert_eq!(failure_of(&outcome).0, FailureKind::Provider);
}

#[test]
fn a_dead_endpoint_and_a_slow_one_are_typed() {
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let (_, outcome) = backend(url, Some(KEY)).run(&request());
    assert_eq!(failure_of(&outcome).0, FailureKind::Unavailable);

    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", silent.local_addr().unwrap());
    let slow = MessagesBackend::with_parts(
        MessagesConfig {
            provider_id: PROVIDER.to_string(),
            base_url: url,
            key_credential: Some("claude-key".to_string()),
            deadline: Duration::from_millis(200),
            max_response_bytes: 1 << 20,
        },
        Some(Box::new(Fixed(Some(KEY)))),
    );
    let (_, outcome) = slow.run(&request());
    assert_eq!(failure_of(&outcome).0, FailureKind::Timeout);
    drop(silent);
}

#[test]
fn an_endpoint_that_is_no_uri_is_a_provider_failure_not_an_outage() {
    let (events, outcome) = backend("not a uri".to_string(), Some(KEY)).run(&request());
    assert!(events.is_empty());
    let (kind, message, _) = failure_of(&outcome);
    assert_eq!(kind, FailureKind::Provider);
    assert_eq!(
        message,
        "anthropic-messages: the request could not be built"
    );
}

#[test]
fn a_response_over_its_cap_is_a_provider_failure() {
    let reply = answer(
        json!([{"type": "text", "text": "x".repeat(4096)}]),
        "end_turn",
        plain_usage(),
    );
    let (url, _) = mock(vec![(200, reply)]);
    let small = MessagesBackend::with_parts(
        MessagesConfig {
            provider_id: PROVIDER.to_string(),
            base_url: url,
            key_credential: Some("claude-key".to_string()),
            deadline: Duration::from_secs(10),
            max_response_bytes: 1024,
        },
        Some(Box::new(Fixed(Some(KEY)))),
    );
    let (_, outcome) = small.run(&request());
    let (kind, message, _) = failure_of(&outcome);
    assert_eq!(kind, FailureKind::Provider);
    assert_eq!(
        message,
        "anthropic-messages: the response passed its size cap"
    );
}

#[test]
fn a_receipt_message_is_bounded_on_a_char_boundary() {
    let at_cap = "a".repeat(MESSAGE_BYTES);
    assert_eq!(bounded(at_cap.clone()), at_cap);
    assert_eq!(bounded("a".repeat(MESSAGE_BYTES + 1)), at_cap);
    assert_eq!(bounded("short".to_string()), "short");
    // A three-byte char straddling the cap is dropped whole, one byte in or two.
    for lead in [MESSAGE_BYTES - 1, MESSAGE_BYTES - 2] {
        let text = format!("{}{}", "a".repeat(lead), "\u{20ac}\u{20ac}");
        let cut = bounded(text);
        assert_eq!(cut, "a".repeat(lead));
    }
    // A char that ends exactly on the cap is kept.
    let text = format!("{}\u{20ac}tail", "a".repeat(MESSAGE_BYTES - 3));
    assert_eq!(
        bounded(text),
        format!("{}\u{20ac}", "a".repeat(MESSAGE_BYTES - 3))
    );
    // A provider's long message reaches the receipt bounded.
    let long =
        json!({"type": "error", "error": {"type": "api_error", "message": "x".repeat(5000)}});
    let (_, outcome) = http_failure(500, long.to_string().as_bytes());
    assert_eq!(failure_of(&outcome).1.len(), MESSAGE_BYTES);
}

#[test]
fn a_redirect_is_a_failure_and_the_key_goes_nowhere_else() {
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    let elsewhere = format!("http://{}/stolen", target.local_addr().unwrap());
    target.set_nonblocking(true).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url2 = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(Mutex::new(0_u32));
    let counted = hits.clone();
    let location = elsewhere.clone();
    thread::spawn(move || {
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            *counted.lock().unwrap() += 1;
            let mut chunk = [0_u8; 8192];
            let _ = stream.read(&mut chunk);
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            );
        }
    });
    let (events, outcome) = backend(url2, Some(KEY)).run(&request());
    assert!(events.is_empty());
    let (kind, message, _) = failure_of(&outcome);
    assert_eq!(kind, FailureKind::Unavailable);
    assert!(message.starts_with("anthropic-messages: HTTP 302"));
    assert_eq!(*hits.lock().unwrap(), 1);
    assert!(
        target.accept().is_err(),
        "the redirect target was contacted"
    );
}

#[test]
fn thinking_tokens_are_reasoning_tokens() {
    let reply = answer(
        json!([{"type": "text", "text": "hi"}]),
        "end_turn",
        json!({
            "input_tokens": 5,
            "output_tokens": 90,
            "output_tokens_details": {"thinking_tokens": 64}
        }),
    );
    let (url, _) = mock(vec![(200, reply)]);
    let (_, outcome) = backend(url, Some(KEY)).run(&request());
    let (_, usage) = completed(&outcome);
    assert_eq!(usage.output_tokens, 90);
    assert_eq!(usage.reasoning_tokens, Some(64));
}

#[test]
fn tool_results_come_first_in_their_user_message() {
    let mut asked = request();
    asked.input = vec![
        InputItem::UserText {
            text: "go".to_string(),
        },
        InputItem::ToolCall {
            call_id: "toolu_01X".to_string(),
            name: "get_weather".to_string(),
            arguments: r#"{"city":"Oslo"}"#.to_string(),
        },
        InputItem::UserText {
            text: "first, text".to_string(),
        },
        InputItem::ToolResult {
            call_id: "toolu_01X".to_string(),
            output: "cold".to_string(),
        },
        InputItem::UserText {
            text: "then, more text".to_string(),
        },
    ];
    asked.tools = vec![weather_tool()];
    let body = render(&asked).unwrap();
    let last = body["messages"][2]["content"].as_array().unwrap();
    let types: Vec<&str> = last.iter().map(|b| b["type"].as_str().unwrap()).collect();
    assert_eq!(types, ["tool_result", "text", "text"]);
    assert_eq!(last[1]["text"], "first, text");
    assert_eq!(last[2]["text"], "then, more text");
    // An assistant message is never reordered.
    let mut asked = request();
    asked.input = vec![
        InputItem::AssistantText {
            text: "a".to_string(),
        },
        InputItem::ToolCall {
            call_id: "toolu_01X".to_string(),
            name: "get_weather".to_string(),
            arguments: "{}".to_string(),
        },
        InputItem::AssistantText {
            text: "b".to_string(),
        },
    ];
    let body = render(&asked).unwrap();
    let types: Vec<&str> = body["messages"][0]["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["type"].as_str().unwrap())
        .collect();
    assert_eq!(types, ["text", "tool_use", "text"]);
}

#[test]
fn no_key_means_no_request_and_no_readiness() {
    let (url, seen) = mock(vec![(200, answer(json!([]), "end_turn", plain_usage()))]);
    let missing_key = backend(url, None);
    assert_eq!(missing_key.ready(), Err("token_credential"));
    let (events, outcome) = missing_key.run(&request());
    assert!(events.is_empty());
    let (kind, _, usage) = failure_of(&outcome);
    assert_eq!(kind, FailureKind::Authentication);
    assert!(usage.is_some());
    assert!(seen.lock().unwrap().is_empty());
    assert_eq!(backend("http://x".to_string(), Some(KEY)).ready(), Ok(()));

    // Keyless loopback (`keys: None`) is ready and sends no `x-api-key` header.
    let (url, seen) = mock(vec![(
        200,
        answer(
            json!([{"type": "text", "text": "local ok"}]),
            "end_turn",
            plain_usage(),
        ),
    )]);
    let keyless = MessagesBackend::with_parts(
        MessagesConfig {
            provider_id: PROVIDER.to_string(),
            base_url: url,
            key_credential: None,
            deadline: Duration::from_secs(10),
            max_response_bytes: 1 << 20,
        },
        None,
    );
    assert_eq!(keyless.ready(), Ok(()));
    let (_, outcome) = keyless.run(&request());
    assert_eq!(*completed(&outcome).0, StopReason::EndTurn);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].header("x-api-key"), None);
}

#[test]
fn the_key_is_in_the_header_only() {
    let (url, seen) = mock(vec![(
        200,
        answer(
            json!([{"type": "text", "text": "hi"}]),
            "end_turn",
            plain_usage(),
        ),
    )]);
    let backend = backend(url, Some(KEY));
    let (events, outcome) = backend.run(&request());
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].header("x-api-key"), Some(KEY));
    assert!(!seen[0].body.to_string().contains(KEY));
    assert!(!format!("{events:?} {outcome:?}").contains(KEY));
}

#[test]
fn a_call_through_the_serve_loop_reaches_the_caller_as_a_valid_result() {
    use model_connector::{
        CallerAdmission, ConnectorClient, ProviderRoutes, ServeLimits, TransportDisposition,
        TransportInvocation, frame_bytes_for_payload, provider_request_sha256, serve,
    };

    const FRAME: usize = 2 << 20;
    const CALLER: &str = "persona-a";
    const CALLER_KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    let reply = answer(
        json!([
            {"type": "thinking", "thinking": "", "signature": "sig=="},
            {"type": "tool_use", "id": "toolu_01X", "name": "get_weather", "input": {"city": "Oslo"}}
        ]),
        "tool_use",
        json!({"input_tokens": 3, "cache_read_input_tokens": 10, "output_tokens": 4}),
    );
    let (url, _) = mock(vec![(200, reply)]);
    let router = Arc::new(
        RouterBackend::from_backends(
            [backend(url, Some(KEY))],
            [],
            None,
            vec![default_row(MODEL)],
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap();
    let admission = CallerAdmission::new(
        CALLER,
        CALLER_KEY,
        1,
        [MODEL.to_string()],
        4,
        1 << 20,
        4_096,
    )
    .unwrap();
    let limits = ServeLimits {
        max_frame_bytes: FRAME.max(frame_bytes_for_payload(1 << 20)),
        max_connections: 8,
        socket_timeout_ms: 5_000,
        max_expiry_skew_ms: 300_000,
    };
    let store = std::env::temp_dir().join(format!("messages-serve-{}.cc", std::process::id()));
    let _ = std::fs::remove_file(&store);
    let frame = limits.max_frame_bytes;
    let routes = ProviderRoutes::new([(MODEL.to_string(), PROVIDER.to_string())]).unwrap();
    thread::spawn(move || serve(listener, limits, vec![admission], &store, routes, router));

    let mut asked = request();
    asked.tools = vec![weather_tool()];
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let invocation = TransportInvocation::new(
        CALLER,
        now + 60_000,
        provider_request_sha256(&asked).unwrap(),
        asked,
    )
    .unwrap();
    let client =
        ConnectorClient::new(endpoint, CALLER_KEY, frame, Some(Duration::from_secs(5))).unwrap();
    let result = client.execute(&invocation).unwrap();
    result.validate_against(&invocation).unwrap();
    let TransportDisposition::Transported { receipt, .. } = &result.disposition else {
        panic!("not transported: {:?}", result.disposition);
    };
    assert_eq!(receipt.provider, PROVIDER);
    let (stop, usage) = completed(&receipt.outcome);
    assert_eq!(*stop, StopReason::ToolUse);
    assert_eq!(usage.cache_read_tokens, 10);
    // The transcript the caller appends is exactly what replays.
    let items = result.transcript_items();
    assert!(
        matches!(&items[0], InputItem::ReasoningState { provider, .. } if provider == PROVIDER)
    );
    assert!(matches!(&items[1], InputItem::ToolCall { call_id, .. } if call_id == "toolu_01X"));
}
