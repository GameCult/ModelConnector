use std::collections::BTreeMap;
use std::sync::Arc;

use model_connector::{
    FailureKind, PlanQuotaSnapshot, ProviderBackend, ProviderCall, TransportOutcome,
    TransportResult,
};

use crate::backend::ClaudeCodeBackend;
#[cfg(unix)]
use crate::backend::StderrSink;
use crate::config::ModelRow;
#[cfg(unix)]
use crate::config::ProviderWire;
use crate::daemon::ConfigError;
#[cfg(unix)]
use crate::daemon::{
    ClaudeConnectorConfig, backend_config_for, messages_config_for, openai_chat_config_for,
};
use crate::messages::MessagesBackend;
use crate::openai_chat::OpenAiChatBackend;

enum RouteBackend {
    Messages(MessagesBackend),
    OpenAiChat(OpenAiChatBackend),
    Cli(Arc<ClaudeCodeBackend>),
}

/// The connector's sole [`ProviderBackend`]: dispatches each call by
/// [`ModelRow`], rewrites `wire_request.model` to `row.upstream` on the wire,
/// and leaves caller-facing `model` and `entry.id` on receipts.
pub struct RouterBackend {
    providers: BTreeMap<String, RouteBackend>,
    models: BTreeMap<String, ModelRow>,
    cli: Option<Arc<ClaudeCodeBackend>>,
}

impl RouterBackend {
    #[cfg(unix)]
    pub(crate) fn from_config(
        config: &ClaudeConnectorConfig,
        cli_sink: Box<dyn StderrSink>,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let mut cli_sink = Some(cli_sink);
        let mut messages = Vec::new();
        let mut openai_chats = Vec::new();
        let mut cli = None;
        for entry in &config.providers {
            match &entry.wire {
                ProviderWire::AnthropicMessages { .. } => {
                    let cfg =
                        messages_config_for(entry).ok_or(ConfigError::Unusable("providers"))?;
                    let backend = MessagesBackend::new(cfg);
                    if backend.provider_id() != entry.id {
                        return Err(ConfigError::Invalid("providers"));
                    }
                    messages.push(backend);
                }
                ProviderWire::ClaudeCodeCli { .. } => {
                    let sink = cli_sink.take().ok_or(ConfigError::Invalid("providers"))?;
                    let cfg = backend_config_for(entry, &config.models)
                        .ok_or(ConfigError::Unusable("providers"))?;
                    let backend = Arc::new(ClaudeCodeBackend::new(cfg, sink));
                    if backend.provider_id() != entry.id {
                        return Err(ConfigError::Invalid("providers"));
                    }
                    cli = Some(backend);
                }
                ProviderWire::OpenAiChat { .. } => {
                    let cfg =
                        openai_chat_config_for(entry).ok_or(ConfigError::Unusable("providers"))?;
                    let backend = OpenAiChatBackend::new(cfg);
                    if backend.provider_id() != entry.id {
                        return Err(ConfigError::Invalid("providers"));
                    }
                    openai_chats.push(backend);
                }
            }
        }
        Self::from_backends(messages, openai_chats, cli, config.models.clone())
    }

    pub fn from_backends(
        messages: impl IntoIterator<Item = MessagesBackend>,
        openai_chats: impl IntoIterator<Item = OpenAiChatBackend>,
        cli: Option<Arc<ClaudeCodeBackend>>,
        models: Vec<ModelRow>,
    ) -> Result<Self, ConfigError> {
        let mut providers = BTreeMap::new();
        for backend in messages {
            let id = backend.provider_id();
            if id.is_empty()
                || id.trim() != id
                || providers
                    .insert(id.to_string(), RouteBackend::Messages(backend))
                    .is_some()
            {
                return Err(ConfigError::Invalid("providers"));
            }
        }
        for backend in openai_chats {
            let id = backend.provider_id();
            if id.is_empty()
                || id.trim() != id
                || providers
                    .insert(id.to_string(), RouteBackend::OpenAiChat(backend))
                    .is_some()
            {
                return Err(ConfigError::Invalid("providers"));
            }
        }
        if let Some(cli_backend) = &cli {
            let id = cli_backend.provider_id();
            if id.is_empty()
                || id.trim() != id
                || providers
                    .insert(id.to_string(), RouteBackend::Cli(cli_backend.clone()))
                    .is_some()
            {
                return Err(ConfigError::Invalid("providers"));
            }
        }
        if models.is_empty() {
            return Err(ConfigError::Invalid("models"));
        }
        let mut model_map = BTreeMap::new();
        for row in models {
            if !providers.contains_key(&row.provider) {
                return Err(ConfigError::Invalid("model_provider"));
            }
            if model_map.insert(row.id.clone(), row).is_some() {
                return Err(ConfigError::Invalid("models"));
            }
        }
        Ok(Self {
            providers,
            models: model_map,
            cli,
        })
    }

    pub fn cli_backend(&self) -> Option<&Arc<ClaudeCodeBackend>> {
        self.cli.as_ref()
    }
}

impl ProviderBackend for RouterBackend {
    fn ready(&self) -> Result<(), &'static str> {
        for backend in self.providers.values() {
            match backend {
                RouteBackend::Messages(messages) => messages.ready()?,
                RouteBackend::OpenAiChat(openai) => openai.ready()?,
                RouteBackend::Cli(cli) => cli.ready()?,
            }
        }
        Ok(())
    }

    fn plan_quota(&self) -> Option<(&str, PlanQuotaSnapshot)> {
        self.cli.as_deref().map(ClaudeCodeBackend::plan_quota)
    }

    fn execute(&self, call: &ProviderCall) -> TransportResult {
        let caller_request = call.request();
        let Some(row) = self.models.get(&caller_request.model) else {
            return call.transported(
                Vec::new(),
                TransportOutcome::Failed {
                    kind: FailureKind::InvalidRequest,
                    message: "router: unknown model".to_string(),
                    usage: None,
                },
            );
        };
        let Some(backend) = self.providers.get(&row.provider) else {
            return call.transported(
                Vec::new(),
                TransportOutcome::Failed {
                    kind: FailureKind::Provider,
                    message: "router: missing provider".to_string(),
                    usage: None,
                },
            );
        };
        let mut wire_request = caller_request.clone();
        wire_request.model = row.upstream.clone();
        let (events, outcome) = match backend {
            RouteBackend::Messages(messages) => messages.run_model(&wire_request, row),
            RouteBackend::OpenAiChat(openai) => openai.run_model(&wire_request, row),
            RouteBackend::Cli(cli) => cli.run_model(&wire_request, call.caller_runtime_id(), row),
        };
        call.transported(events, outcome)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use model_connector::{
        CallerAdmission, ProviderBackend, ProviderRequest, ProviderRoutes, TransportAdmission,
        TransportDisposition, TransportInvocation, TransportKey, TransportService, decrypt_result,
        encrypt_invocation,
    };
    use zeroize::Zeroizing;

    use super::*;
    use crate::config::{EffortMap, ForcedToolChoice, OutputSchemaSupport};
    use crate::credential::TokenSource;
    use crate::messages::MessagesConfig;
    use crate::openai_chat::OpenAiChatConfig;

    struct FixedKey(&'static str);
    impl TokenSource for FixedKey {
        fn read(&self) -> Option<Zeroizing<String>> {
            Some(Zeroizing::new(self.0.to_string()))
        }
    }

    struct MissingKey;
    impl TokenSource for MissingKey {
        fn read(&self) -> Option<Zeroizing<String>> {
            None
        }
    }

    fn msg_backend(id: &str, url: &str, key: Option<Box<dyn TokenSource>>) -> MessagesBackend {
        MessagesBackend::with_parts(
            MessagesConfig {
                provider_id: id.to_string(),
                base_url: url.to_string(),
                key_credential: key.as_ref().map(|_| format!("{id}-cred")),
                deadline: Duration::from_secs(5),
                max_response_bytes: 1 << 20,
            },
            key,
        )
    }

    fn oai_backend(id: &str, url: &str, key: Option<Box<dyn TokenSource>>) -> OpenAiChatBackend {
        OpenAiChatBackend::with_parts(
            OpenAiChatConfig {
                provider_id: id.to_string(),
                base_url: url.to_string(),
                key_credential: key.as_ref().map(|_| format!("{id}-cred")),
                strict_unsupported: Vec::new(),
                deadline: Duration::from_secs(5),
                max_response_bytes: 1 << 20,
            },
            key,
        )
    }

    fn row(id: &str, provider: &str, upstream: &str) -> ModelRow {
        ModelRow {
            id: id.to_string(),
            provider: provider.to_string(),
            upstream: upstream.to_string(),
            efforts: EffortMap::default(),
            unset_effort: None,
            forced_tool_choice: ForcedToolChoice::Never,
            output_schema: OutputSchemaSupport::Native,
            strict_tools: false,
            price: None,
        }
    }

    #[test]
    fn from_backends_validates_providers_models_and_readiness() {
        let ok = msg_backend("entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends([ok], [], None, vec![]),
            Err(ConfigError::Invalid("models"))
        ));

        let dup_a = msg_backend("entry-a", "http://127.0.0.1:9", None);
        let dup_b = msg_backend("entry-a", "http://127.0.0.1:10", None);
        assert!(matches!(
            RouterBackend::from_backends(
                [dup_a, dup_b],
                [],
                None,
                vec![row("m1", "entry-a", "u1")]
            ),
            Err(ConfigError::Invalid("providers"))
        ));

        let untrimmed_msg = msg_backend(" entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends(
                [untrimmed_msg],
                [],
                None,
                vec![row("m1", "entry-a", "u1")]
            ),
            Err(ConfigError::Invalid("providers"))
        ));

        let untrimmed_oai = oai_backend("entry-oai ", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends(
                [],
                [untrimmed_oai],
                None,
                vec![row("m1", "entry-oai", "u1")]
            ),
            Err(ConfigError::Invalid("providers"))
        ));

        let dup_cross_msg = msg_backend("shared-id", "http://127.0.0.1:9", None);
        let dup_cross_oai = oai_backend("shared-id", "http://127.0.0.1:10", None);
        assert!(matches!(
            RouterBackend::from_backends(
                [dup_cross_msg],
                [dup_cross_oai],
                None,
                vec![row("m1", "shared-id", "u1")]
            ),
            Err(ConfigError::Invalid("providers"))
        ));

        let ok = msg_backend("entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends([ok], [], None, vec![row("m1", "unknown-entry", "u1")]),
            Err(ConfigError::Invalid("model_provider"))
        ));

        let ok = msg_backend("entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends(
                [ok],
                [],
                None,
                vec![row("m1", "entry-a", "u1"), row("m1", "entry-a", "u2")]
            ),
            Err(ConfigError::Invalid("models"))
        ));

        let failing = msg_backend(
            "entry-b",
            "https://example.test",
            Some(Box::new(MissingKey)),
        );
        let ready = msg_backend(
            "entry-a",
            "https://example.test",
            Some(Box::new(FixedKey("k"))),
        );
        let oai_ready = oai_backend(
            "entry-oai",
            "https://oai.example.test/v1",
            Some(Box::new(FixedKey("k2"))),
        );
        let router = RouterBackend::from_backends(
            [ready, failing],
            [oai_ready],
            None,
            vec![
                row("m1", "entry-a", "u1"),
                row("m2", "entry-b", "u2"),
                row("m3", "entry-oai", "u3"),
            ],
        )
        .unwrap();
        assert_eq!(router.ready(), Err("token_credential"));
        assert!(router.plan_quota().is_none());
        assert!(router.cli_backend().is_none());

        let oai_failing = oai_backend(
            "entry-oai-missing",
            "https://oai.example.test/v1",
            Some(Box::new(MissingKey)),
        );
        let oai_router = RouterBackend::from_backends(
            [],
            [oai_failing],
            None,
            vec![row("m1", "entry-oai-missing", "u1")],
        )
        .unwrap();
        assert_eq!(oai_router.ready(), Err("token_credential"));
    }

    #[test]
    fn execute_rewrites_upstream_and_keeps_caller_model_and_entry_id_on_receipt() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::Mutex;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_body = Arc::new(Mutex::new(None::<serde_json::Value>));
        let seen_clone = seen_body.clone();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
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
            *seen_clone.lock().unwrap() =
                Some(serde_json::from_slice(&buf[end..end + content_len]).unwrap());
            let resp = serde_json::json!({
                "id": "msg_router_1",
                "content": [{"type": "text", "text": "ok"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 2, "output_tokens": 1}
            })
            .to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                resp.len(),
                resp
            )
            .unwrap();
        });

        let backend = msg_backend(
            "custom-entry",
            &format!("http://{addr}"),
            Some(Box::new(FixedKey("secret-k"))),
        );
        let router = RouterBackend::from_backends(
            [backend],
            [],
            None,
            vec![row("caller-alias", "custom-entry", "wire-upstream-name")],
        )
        .unwrap();

        let dir = std::env::temp_dir().join(format!("router-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let admission = CallerAdmission::new(
            "caller-1",
            "caller-1-secret-0123456789abcdef0123456789",
            1,
            ["caller-alias".to_string()],
            2,
            1 << 20,
            4_096,
        )
        .unwrap();
        let routes =
            ProviderRoutes::new([("caller-alias".to_string(), "custom-entry".to_string())])
                .unwrap();
        let mut service =
            TransportService::open(&dir.join("replay.cc"), routes, [admission], 5_000).unwrap();
        let key =
            TransportKey::from_connection_secret("caller-1-secret-0123456789abcdef0123456789")
                .unwrap();
        let mut req = ProviderRequest::new("r1", "c1", "caller-alias", "Be brief.", 128);
        req.input = vec![model_connector::InputItem::UserText {
            text: "hi".to_string(),
        }];
        let inv = TransportInvocation::new("caller-1", 2_000, [9; 32], req).unwrap();
        let env = encrypt_invocation(&inv, &key).unwrap();
        let TransportAdmission::Execute(claim) = service.begin(&env, 1_000, None, 1 << 20).unwrap()
        else {
            panic!("expected execute");
        };
        let result = router.execute(claim.call());
        let sealed = service.complete(*claim, result, 1 << 20).unwrap();
        let opened = decrypt_result(&sealed, &key, &inv).unwrap();
        let TransportDisposition::Transported { receipt, .. } = opened.disposition else {
            panic!("expected transported");
        };
        assert_eq!(receipt.provider, "custom-entry");
        assert_eq!(receipt.model, "caller-alias");
        assert_eq!(
            seen_body.lock().unwrap().as_ref().unwrap()["model"],
            "wire-upstream-name"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn from_config_accepts_and_routes_openai_chat_through_service() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::Mutex;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<(String, serde_json::Value)>::new()));
        let seen_clone = seen.clone();
        let responses = vec![
            serde_json::json!({
                "id": "oai_resp_1",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": null,
                        "reasoning_content": "thought line",
                        "tool_calls": [{
                            "id": "call_r1",
                            "type": "function",
                            "function": {"name": "ping", "arguments": "{\"x\":1}"},
                            "extra_content": {"google": {"thought_signature": "sig-router"}}
                        }]
                    },
                    "finish_reason": "tool_calls"
                }],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5}
            }),
            serde_json::json!({
                "id": "oai_resp_2",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "done"},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 20, "completion_tokens": 3}
            }),
        ];
        std::thread::spawn(move || {
            for resp in responses {
                let (mut stream, _) = listener.accept().unwrap();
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
                let path = String::from_utf8_lossy(&buf[..end])
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_string();
                let body: serde_json::Value =
                    serde_json::from_slice(&buf[end..end + content_len]).unwrap();
                seen_clone.lock().unwrap().push((path, body));
                let payload = resp.to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    payload.len(),
                    payload
                )
                .unwrap();
            }
        });

        let dir = std::env::temp_dir().join(format!("router-oai-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let caller_key_file = dir.join("c1.key");
        let caller_secret = "caller-1-secret-0123456789abcdef0123456789";
        std::fs::write(&caller_key_file, caller_secret).unwrap();

        let cfg = ClaudeConnectorConfig {
            listen: "127.0.0.1:4110".to_string(),
            replay_store: dir.join("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![crate::ProviderEntry {
                id: "oai-entry".to_string(),
                credential: None,
                wire: ProviderWire::OpenAiChat {
                    base_url: format!("http://{addr}/v1"),
                    strict_unsupported: vec![],
                    deadline_ms: 10_000,
                    max_response_bytes: 1 << 20,
                },
            }],
            models: vec![row("ds-flash", "oai-entry", "deepseek-chat")],
            callers: vec![model_connector::CallerConfig {
                caller_runtime_id: "c1".to_string(),
                connection_key_file: caller_key_file,
                connection_key_epoch: 1,
                allowed_models: vec!["ds-flash".to_string()],
                max_concurrent_requests: 2,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 4_096,
            }],
            lease_socket: None,
            lease_holders: vec![],
            lease_max_ms: 60_000,
        };
        let router = RouterBackend::from_config(&cfg, Box::new(NoSink)).unwrap();

        let admission = CallerAdmission::new(
            "c1",
            caller_secret,
            1,
            ["ds-flash".to_string()],
            2,
            1 << 20,
            4_096,
        )
        .unwrap();
        let routes =
            ProviderRoutes::new([("ds-flash".to_string(), "oai-entry".to_string())]).unwrap();
        let mut service =
            TransportService::open(&cfg.replay_store, routes, [admission], 5_000).unwrap();
        let key = TransportKey::from_connection_secret(caller_secret).unwrap();

        let mut req1 = ProviderRequest::new("r1", "c1", "ds-flash", "Be brief.", 128);
        req1.input = vec![model_connector::InputItem::UserText {
            text: "ping".to_string(),
        }];
        req1.tools = vec![model_connector::ToolDefinition {
            name: "ping".to_string(),
            description: "ping".to_string(),
            parameters_json: r#"{"type":"object","properties":{"x":{"type":"integer"}}}"#
                .to_string(),
        }];
        let inv1 = TransportInvocation::new("c1", 2_000, [1; 32], req1.clone()).unwrap();
        let env1 = encrypt_invocation(&inv1, &key).unwrap();
        let TransportAdmission::Execute(claim1) =
            service.begin(&env1, 1_000, None, 1 << 20).unwrap()
        else {
            panic!("expected execute");
        };
        let res1 = router.execute(claim1.call());
        let sealed1 = service.complete(*claim1, res1, 1 << 20).unwrap();
        let opened1 = decrypt_result(&sealed1, &key, &inv1).unwrap();
        let TransportDisposition::Transported {
            receipt: ref receipt1,
            ..
        } = opened1.disposition
        else {
            panic!("expected transported");
        };
        assert_eq!(receipt1.provider, "oai-entry");
        assert_eq!(receipt1.model, "ds-flash");

        let mut req2 = req1;
        req2.request_id = "r2".to_string();
        req2.input.extend(opened1.transcript_items());
        req2.input.push(model_connector::InputItem::ToolResult {
            call_id: "call_r1".to_string(),
            output: "pong".to_string(),
        });
        let inv2 = TransportInvocation::new("c1", 2_000, [2; 32], req2).unwrap();
        let env2 = encrypt_invocation(&inv2, &key).unwrap();
        let TransportAdmission::Execute(claim2) =
            service.begin(&env2, 1_000, None, 1 << 20).unwrap()
        else {
            panic!("expected execute");
        };
        let res2 = router.execute(claim2.call());
        let sealed2 = service.complete(*claim2, res2, 1 << 20).unwrap();
        let opened2 = decrypt_result(&sealed2, &key, &inv2).unwrap();
        assert!(matches!(
            opened2.disposition,
            TransportDisposition::Transported { .. }
        ));

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, "/v1/chat/completions");
        assert_eq!(seen[0].1["model"], "deepseek-chat");
        assert_eq!(seen[1].1["model"], "deepseek-chat");
        assert_eq!(
            seen[1].1["messages"][2]["reasoning_content"],
            "thought line"
        );
        assert_eq!(
            seen[1].1["messages"][2]["tool_calls"][0]["extra_content"],
            serde_json::json!({"google": {"thought_signature": "sig-router"}})
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn strict_tool_schema_rewrite_preserves_provider_request_digest() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::Mutex;

        use model_connector::{FailureKind, TransportOutcome};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let seen_clone = seen.clone();
        let reply = serde_json::json!({
            "id": "oai_strict_1",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "done"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 8, "completion_tokens": 2}
        })
        .to_string();
        std::thread::spawn(move || {
            for _ in 0..1 {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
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
                let body: serde_json::Value =
                    serde_json::from_slice(&buf[end..end + content_len]).unwrap();
                seen_clone.lock().unwrap().push(body);
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    reply.len(),
                    reply
                )
                .unwrap();
            }
        });

        let dir = std::env::temp_dir().join(format!("router-strict-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let caller_key_file = dir.join("c1.key");
        let caller_secret = "caller-1-secret-0123456789abcdef0123456789";
        std::fs::write(&caller_key_file, caller_secret).unwrap();

        let mut strict_row = row("ds-flash", "oai-entry", "deepseek-chat");
        strict_row.strict_tools = true;
        strict_row.output_schema = OutputSchemaSupport::None;

        let cfg = ClaudeConnectorConfig {
            listen: "127.0.0.1:4111".to_string(),
            replay_store: dir.join("replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![crate::ProviderEntry {
                id: "oai-entry".to_string(),
                credential: None,
                wire: ProviderWire::OpenAiChat {
                    base_url: format!("http://{addr}/v1"),
                    strict_unsupported: vec!["maxLength".into(), "minItems".into()],
                    deadline_ms: 10_000,
                    max_response_bytes: 1 << 20,
                },
            }],
            models: vec![strict_row],
            callers: vec![model_connector::CallerConfig {
                caller_runtime_id: "c1".to_string(),
                connection_key_file: caller_key_file,
                connection_key_epoch: 1,
                allowed_models: vec!["ds-flash".to_string()],
                max_concurrent_requests: 2,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 4_096,
            }],
            lease_socket: None,
            lease_holders: vec![],
            lease_max_ms: 60_000,
        };
        let router = RouterBackend::from_config(&cfg, Box::new(NoSink)).unwrap();

        let admission = CallerAdmission::new(
            "c1",
            caller_secret,
            1,
            ["ds-flash".to_string()],
            2,
            1 << 20,
            4_096,
        )
        .unwrap();
        let routes =
            ProviderRoutes::new([("ds-flash".to_string(), "oai-entry".to_string())]).unwrap();
        let mut service =
            TransportService::open(&cfg.replay_store, routes, [admission], 5_000).unwrap();
        let key = TransportKey::from_connection_secret(caller_secret).unwrap();

        let mut req1 = ProviderRequest::new("r1", "c1", "ds-flash", "Be brief.", 128);
        req1.input = vec![model_connector::InputItem::UserText {
            text: "search".to_string(),
        }];
        req1.tools = vec![model_connector::ToolDefinition {
            name: "search".to_string(),
            description: "Search".to_string(),
            parameters_json: serde_json::json!({
                "type": "object",
                "properties": {
                    "q": {"type": "string", "description": "Query", "maxLength": 80, "pattern": "^[a-z]+$"},
                    "tags": {"type": "array", "minItems": 1}
                }
            })
            .to_string(),
        }];
        let inv1 = TransportInvocation::new("c1", 2_000, [3; 32], req1).unwrap();
        let env1 = encrypt_invocation(&inv1, &key).unwrap();
        let TransportAdmission::Execute(claim1) =
            service.begin(&env1, 1_000, None, 1 << 20).unwrap()
        else {
            panic!("expected execute");
        };
        let res1 = router.execute(claim1.call());
        let sealed1 = service.complete(*claim1, res1, 1 << 20).unwrap();
        let opened1 = decrypt_result(&sealed1, &key, &inv1).unwrap();
        let TransportDisposition::Transported {
            receipt: ref receipt1,
            ..
        } = opened1.disposition
        else {
            panic!("expected transported");
        };
        receipt1.validate_against(&inv1).unwrap();
        assert_eq!(
            receipt1.provider_request_sha256,
            inv1.provider_request_sha256
        );
        assert!(matches!(
            receipt1.outcome,
            TransportOutcome::Completed { .. }
        ));

        // Second request with structural allOf is refused pre-send without hitting the mock.
        let mut req2 = ProviderRequest::new("r2", "c1", "ds-flash", "Be brief.", 128);
        req2.input = vec![model_connector::InputItem::UserText {
            text: "bad".to_string(),
        }];
        req2.tools = vec![model_connector::ToolDefinition {
            name: "bad_allof".to_string(),
            description: "Bad".to_string(),
            parameters_json: serde_json::json!({
                "type": "object",
                "allOf": [{"type": "object"}]
            })
            .to_string(),
        }];
        let inv2 = TransportInvocation::new("c1", 2_000, [4; 32], req2).unwrap();
        let env2 = encrypt_invocation(&inv2, &key).unwrap();
        let TransportAdmission::Execute(claim2) =
            service.begin(&env2, 1_000, None, 1 << 20).unwrap()
        else {
            panic!("expected execute");
        };
        let res2 = router.execute(claim2.call());
        let sealed2 = service.complete(*claim2, res2, 1 << 20).unwrap();
        let opened2 = decrypt_result(&sealed2, &key, &inv2).unwrap();
        let TransportDisposition::Transported {
            receipt: ref receipt2,
            ..
        } = opened2.disposition
        else {
            panic!("expected transported receipt with failure");
        };
        assert!(matches!(
            &receipt2.outcome,
            TransportOutcome::Failed {
                kind: FailureKind::InvalidRequest,
                message,
                ..
            } if message.contains("bad_allof") && message.contains("allOf")
        ));

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let params = &seen[0]["tools"][0]["function"]["parameters"];
        assert_eq!(seen[0]["tools"][0]["function"]["strict"], true);
        assert_eq!(
            params["properties"]["q"],
            serde_json::json!({
                "type": "string",
                "description": "Query (at most 80 characters)",
                "pattern": "^[a-z]+$"
            })
        );
        assert_eq!(
            params["properties"]["tags"],
            serde_json::json!({
                "type": "array",
                "description": "(at least 1 item)"
            })
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn from_backends_rejects_untrimmed_cli_provider_id() {
        let cli = ClaudeCodeBackend::new(
            crate::config::ClaudeCodeConfig {
                provider_id: " cli-space".to_string(),
                claude_binary: std::path::PathBuf::from("/usr/bin/false"),
                claude_binary_sha256: [0xaa; 32],
                work_dir: std::path::PathBuf::from("/tmp"),
                config_dir: std::path::PathBuf::from("/tmp"),
                prompt_dir: std::path::PathBuf::from("/tmp"),
                token_credential: "tok".to_string(),
                handle_secret_credential: "sec".to_string(),
                instance: "inst".to_string(),
                meter_model: None,
                limits: crate::config::ClaudeCodeLimits {
                    deadline: Duration::from_secs(5),
                    max_line_bytes: 1024,
                    max_total_bytes: 4096,
                    stderr_tail_bytes: 256,
                },
            },
            Box::new(NoSink),
        );
        assert!(matches!(
            RouterBackend::from_backends(
                [],
                [],
                Some(Arc::new(cli)),
                vec![row("m1", "cli-space", "u1")]
            ),
            Err(ConfigError::Invalid("providers"))
        ));
    }

    #[cfg(unix)]
    struct NoSink;
    #[cfg(unix)]
    impl StderrSink for NoSink {
        fn stderr_tail(&self, _: &[u8]) {}
    }
}
