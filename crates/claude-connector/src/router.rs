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
use crate::daemon::{ClaudeConnectorConfig, backend_config_for, messages_config_for};
use crate::messages::MessagesBackend;

enum RouteBackend {
    Messages(MessagesBackend),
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
                    return Err(ConfigError::Invalid("providers"));
                }
            }
        }
        Self::from_backends(messages, cli, config.models.clone())
    }

    pub fn from_backends(
        messages: impl IntoIterator<Item = MessagesBackend>,
        cli: Option<Arc<ClaudeCodeBackend>>,
        models: Vec<ModelRow>,
    ) -> Result<Self, ConfigError> {
        let mut providers = BTreeMap::new();
        for backend in messages {
            let id = backend.provider_id().trim();
            if id.is_empty()
                || providers
                    .insert(id.to_string(), RouteBackend::Messages(backend))
                    .is_some()
            {
                return Err(ConfigError::Invalid("providers"));
            }
        }
        if let Some(cli_backend) = &cli {
            let id = cli_backend.provider_id().trim();
            if id.is_empty()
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
            RouteBackend::Cli(cli) => cli.run_model(&wire_request, call.caller_runtime_id(), row),
        };
        call.transported(events, outcome)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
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
        }
    }

    #[test]
    fn from_backends_validates_providers_models_and_readiness() {
        let ok = msg_backend("entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends([ok], None, vec![]),
            Err(ConfigError::Invalid("models"))
        ));

        let dup_a = msg_backend("entry-a", "http://127.0.0.1:9", None);
        let dup_b = msg_backend("entry-a", "http://127.0.0.1:10", None);
        assert!(matches!(
            RouterBackend::from_backends([dup_a, dup_b], None, vec![row("m1", "entry-a", "u1")]),
            Err(ConfigError::Invalid("providers"))
        ));

        let ok = msg_backend("entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends([ok], None, vec![row("m1", "unknown-entry", "u1")]),
            Err(ConfigError::Invalid("model_provider"))
        ));

        let ok = msg_backend("entry-a", "http://127.0.0.1:9", None);
        assert!(matches!(
            RouterBackend::from_backends(
                [ok],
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
        let router = RouterBackend::from_backends(
            [ready, failing],
            None,
            vec![row("m1", "entry-a", "u1"), row("m2", "entry-b", "u2")],
        )
        .unwrap();
        assert_eq!(router.ready(), Err("token_credential"));
        assert!(router.plan_quota().is_none());
        assert!(router.cli_backend().is_none());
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
    fn from_config_refuses_openai_chat_until_cut_3() {
        let cfg = ClaudeConnectorConfig {
            listen: "127.0.0.1:4110".to_string(),
            replay_store: PathBuf::from("/tmp/replay.cc"),
            max_frame_bytes: 2 << 20,
            max_connections: 8,
            socket_timeout_ms: 10_000,
            max_expiry_skew_ms: 300_000,
            providers: vec![crate::ProviderEntry {
                id: "oai".to_string(),
                credential: None,
                wire: ProviderWire::OpenAiChat {
                    base_url: "http://127.0.0.1:8080/v1".to_string(),
                    strict_unsupported: vec![],
                    deadline_ms: 10_000,
                    max_response_bytes: 1 << 20,
                },
            }],
            models: vec![row("m1", "oai", "u1")],
            callers: vec![model_connector::CallerConfig {
                caller_runtime_id: "c1".to_string(),
                connection_key_file: PathBuf::from("/tmp/c1.key"),
                connection_key_epoch: 1,
                allowed_models: vec!["m1".to_string()],
                max_concurrent_requests: 2,
                max_payload_bytes: 1 << 20,
                max_output_tokens: 4_096,
            }],
            lease_socket: None,
            lease_holders: vec![],
            lease_max_ms: 60_000,
        };
        assert!(matches!(
            RouterBackend::from_config(&cfg, Box::new(NoSink)),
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
