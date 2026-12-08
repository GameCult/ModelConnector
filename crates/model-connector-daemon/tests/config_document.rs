//! The model-connector daemon's configuration document and binary: what the
//! document accepts, what it refuses, and that older documents fail closed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

use cultcache_rs::{CultCache, DatabaseEntry, SingleFileMessagePackBackingStore};
use model_connector::{
    CallerConfig, LeaseScope, MAX_IDENTITY_BYTES, PriceBand, PriceRow, ReasoningEffort, TokenRates,
    Weekday,
};
use model_connector_daemon::{
    ConfigError, ConnectorConfig, EffortMap, ForcedToolChoice, LeaseHolderConfig, ModelRow,
    OutputSchemaSupport, ProviderEntry, ProviderWire, load_config, write_config,
};

const OPUS: &str = "claude-opus-5-1";
const HAIKU: &str = "claude-haiku-5-5";

static SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "model-connector-config-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn cli_provider(id: &str) -> ProviderEntry {
    ProviderEntry {
        id: id.to_string(),
        credential: Some("claude-token".to_string()),
        wire: ProviderWire::ClaudeCodeCli {
            binary: "/opt/claude/bin/claude".into(),
            binary_sha256: [7; 32],
            work_dir: "/var/lib/model-connector/work".into(),
            config_dir: "/var/lib/model-connector/home".into(),
            prompt_dir: "/var/lib/model-connector/prompts".into(),
            handle_secret_credential: "claude-handle-secret".to_string(),
            instance: "persona-a".to_string(),
            deadline_ms: 600_000,
            max_line_bytes: 4 << 20,
            max_total_bytes: 64 << 20,
            stderr_tail_bytes: 8192,
            meter_model: None,
        },
    }
}

fn http_provider(id: &str, base_url: &str, credential: Option<&str>) -> ProviderEntry {
    ProviderEntry {
        id: id.to_string(),
        credential: credential.map(String::from),
        wire: ProviderWire::AnthropicMessages {
            base_url: base_url.to_string(),
            deadline_ms: 600_000,
            max_response_bytes: 64 << 20,
        },
    }
}

fn model_row(id: &str, provider: &str) -> ModelRow {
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

fn valid() -> ConnectorConfig {
    ConnectorConfig {
        listen: "127.0.0.1:7443".to_string(),
        replay_store: "/var/lib/model-connector/replay.cc".into(),
        max_frame_bytes: 2 << 20,
        max_connections: 8,
        socket_timeout_ms: 10_000,
        max_expiry_skew_ms: 300_000,
        providers: vec![cli_provider("claude-code")],
        models: vec![
            model_row(HAIKU, "claude-code"),
            model_row(OPUS, "claude-code"),
        ],
        callers: vec![CallerConfig {
            caller_runtime_id: "persona-a-caller".to_string(),
            connection_key_file: "/etc/model-connector/caller.key".into(),
            connection_key_epoch: 1,
            allowed_models: vec![HAIKU.to_string(), OPUS.to_string()],
            max_concurrent_requests: 4,
            max_payload_bytes: 1 << 20,
            max_output_tokens: 32_768,
        }],
        lease_socket: Some("/run/model-connector/lease.sock".into()),
        lease_holders: vec![LeaseHolderConfig {
            unix_user: "agent-alice".to_string(),
            caller_id: "persona-a-caller".to_string(),
            provider: "claude-code".to_string(),
            unit: "agent@alice.service".to_string(),
            scope: LeaseScope::PerCaller,
        }],
        lease_max_ms: 3_600_000,
    }
}

fn refused(config: &ConnectorConfig) -> &'static str {
    match config.validate() {
        Err(ConfigError::Invalid(field)) => field,
        other => panic!("expected a refusal naming a field, got {other:?}"),
    }
}

#[test]
fn config_round_trips_through_cultcache() {
    let scratch = Scratch::new();
    let path = scratch.path("connector.cc");
    let config = valid();
    write_config(&path, &config).unwrap();
    assert_eq!(load_config(&path).unwrap(), config);
}

#[test]
fn a_valid_document_validates() {
    assert!(valid().validate().is_ok());
}

/// A document of the dollar era: the first type id, carrying a price table.
#[derive(Clone, Debug, PartialEq, Eq, DatabaseEntry)]
#[cultcache(type = "gamecult.model_connector.claude_connector_config.v1")]
struct DollarEraConfig {
    #[cultcache(key = 0)]
    listen: String,
    #[cultcache(key = 18)]
    prices: BTreeMap<String, u64>,
}

#[test]
fn a_dollar_era_config_is_refused_at_load() {
    let scratch = Scratch::new();
    let path = scratch.path("old.cc");
    {
        let mut cache = CultCache::new();
        cache.register_entry_type::<DollarEraConfig>().unwrap();
        cache
            .add_generic_backing_store(SingleFileMessagePackBackingStore::new(&path))
            .unwrap();
        cache
            .put(
                "runtime".to_string(),
                &DollarEraConfig {
                    listen: "127.0.0.1:7443".to_string(),
                    prices: BTreeMap::from([(OPUS.to_string(), 5_000_000)]),
                },
            )
            .unwrap();
    }
    let err = load_config(&path).unwrap_err();
    assert!(matches!(err, ConfigError::Store), "{err:?}");
    assert!(
        err.to_string().contains("model connector document"),
        "{err}"
    );
}

#[derive(Clone, Debug, PartialEq, Eq, DatabaseEntry)]
#[cultcache(type = "gamecult.model_connector.claude_connector_config.v2")]
struct V2Config {
    #[cultcache(key = 0)]
    listen: String,
}

#[test]
fn v2_config_is_refused_at_load() {
    let scratch = Scratch::new();
    let path = scratch.path("v2.cc");
    {
        let mut cache = CultCache::new();
        cache.register_entry_type::<V2Config>().unwrap();
        cache
            .add_generic_backing_store(SingleFileMessagePackBackingStore::new(&path))
            .unwrap();
        cache
            .put(
                "runtime".to_string(),
                &V2Config {
                    listen: "127.0.0.1:7443".to_string(),
                },
            )
            .unwrap();
    }
    let err = load_config(&path).unwrap_err();
    assert!(matches!(err, ConfigError::Store), "{err:?}");
    assert!(
        err.to_string().contains("model connector document"),
        "{err}"
    );
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct V3ModelRow {
    id: String,
    provider: String,
    upstream: String,
    efforts: EffortMap,
    unset_effort: Option<String>,
    forced_tool_choice: ForcedToolChoice,
    output_schema: OutputSchemaSupport,
    strict_tools: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, DatabaseEntry)]
#[cultcache(type = "gamecult.model_connector.connector_config.v3")]
struct V3Config {
    #[cultcache(key = 0)]
    listen: String,
    #[cultcache(key = 1)]
    replay_store: PathBuf,
    #[cultcache(key = 2)]
    max_frame_bytes: usize,
    #[cultcache(key = 3)]
    max_connections: usize,
    #[cultcache(key = 4)]
    socket_timeout_ms: u64,
    #[cultcache(key = 5)]
    max_expiry_skew_ms: u64,
    #[cultcache(key = 6)]
    providers: Vec<ProviderEntry>,
    #[cultcache(key = 7)]
    models: Vec<V3ModelRow>,
    #[cultcache(key = 8)]
    callers: Vec<CallerConfig>,
    #[cultcache(key = 9)]
    lease_socket: Option<PathBuf>,
    #[cultcache(key = 10)]
    lease_holders: Vec<LeaseHolderConfig>,
    #[cultcache(key = 11)]
    lease_max_ms: u64,
}

#[test]
fn v3_config_is_refused_at_load() {
    assert_eq!(
        ConnectorConfig::TYPE,
        "gamecult.model_connector.connector_config.v4"
    );

    let scratch = Scratch::new();
    let v3_path = scratch.path("v3.cc");
    let base = valid();
    let v3 = V3Config {
        listen: base.listen,
        replay_store: base.replay_store,
        max_frame_bytes: base.max_frame_bytes,
        max_connections: base.max_connections,
        socket_timeout_ms: base.socket_timeout_ms,
        max_expiry_skew_ms: base.max_expiry_skew_ms,
        providers: base.providers,
        models: base
            .models
            .into_iter()
            .map(|row| V3ModelRow {
                id: row.id,
                provider: row.provider,
                upstream: row.upstream,
                efforts: row.efforts,
                unset_effort: row.unset_effort,
                forced_tool_choice: row.forced_tool_choice,
                output_schema: row.output_schema,
                strict_tools: row.strict_tools,
            })
            .collect(),
        callers: base.callers,
        lease_socket: base.lease_socket,
        lease_holders: base.lease_holders,
        lease_max_ms: base.lease_max_ms,
    };
    {
        let mut cache = CultCache::new();
        cache.register_entry_type::<V3Config>().unwrap();
        cache
            .add_generic_backing_store(SingleFileMessagePackBackingStore::new(&v3_path))
            .unwrap();
        cache.put("runtime".to_string(), &v3).unwrap();
    }
    assert!(matches!(load_config(&v3_path), Err(ConfigError::Store)));

    let v4_path = scratch.path("v4.cc");
    let mut config = valid();
    config.models[0].price = Some(PriceRow {
        base: TokenRates {
            input: 270_000,
            cache_read: 27_000,
            cache_write: 0,
            output: 1_100_000,
        },
        bands: vec![PriceBand {
            weekdays: vec![
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri,
            ],
            utc_hours: vec![1, 2, 3, 6, 7, 8, 9],
            rates: TokenRates {
                input: 540_000,
                cache_read: 54_000,
                cache_write: 0,
                output: 2_200_000,
            },
        }],
    });
    write_config(&v4_path, &config).unwrap();
    assert_eq!(load_config(&v4_path).unwrap(), config);
}

#[test]
fn allowed_models_must_be_subset_of_configured_models() {
    for good in [
        "deepseek-flash",
        "gpt-5",
        "custom/model-1",
        "claude-sonnet-5-5",
    ] {
        let mut config = valid();
        config.models.push(model_row(good, "claude-code"));
        config.callers[0].allowed_models = vec![good.to_string()];
        assert!(config.validate().is_ok(), "{good}");
    }
    for bad in ["unconfigured-model", "deepseek-v4-pro", ""] {
        let mut config = valid();
        config.callers[0].allowed_models = vec![bad.to_string()];
        assert_eq!(refused(&config), "allowed_models", "{bad}");
    }
    let mut twice = valid();
    twice.callers[0].allowed_models = vec![OPUS.to_string(), OPUS.to_string()];
    assert_eq!(refused(&twice), "allowed_models");

    let mut none = valid();
    none.callers[0].allowed_models.clear();
    assert_eq!(refused(&none), "allowed_models");
}

#[test]
fn v4_validation_refuses_invalid_providers_models_and_urls() {
    // Valid HTTPS and loopback HTTP URLs (with and without credential).
    for (url, cred) in [
        ("https://api.example.com", Some("k1")),
        ("https://api.example.com/v1beta/openai", Some("k1")),
        ("http://127.0.0.1:8080", None),
        ("http://127.0.0.1:8080/v1", Some("k1")),
        ("http://[::1]:8080", None),
        ("http://[::1]:8080/v1", Some("k1")),
    ] {
        let mut config = valid();
        config.providers.push(http_provider("http-p", url, cred));
        config.models.push(model_row("m-http", "http-p"));
        assert!(config.validate().is_ok(), "{url} cred={cred:?}");
    }

    // Invalid base_urls.
    for bad_url in [
        "http://api.example.com",
        "http://localhost:8080",
        "http://192.168.1.10:8080",
        "http://[fe80::1]:8080",
        "ftp://api.example.com",
        "https://user:pass@api.example.com",
        "https://a@b.example.com/v1",
        "https://api.example.com?foo=bar",
        "https://api.example.com#frag",
        "https://api.example.com ",
        " https://api.example.com",
        "https://api.example.com/",
        "https://api.example.com//v1",
        "https://",
        "",
        "https://api.example.com:+80",
        "http://127.0.0.1:+8080",
        "https://[::1]:+80",
        "https://api.example.com:0",
        "http://127.0.0.1:0",
        "https://[::1]:0",
        "https://api.example.com:",
        "https://api.example.com:99999",
        "https://api.example.com/v1 x",
        "https://api.example.com/v1\x00",
        "https://api.example.com/v1?x=1",
        "https://api.example.com/v1#frag",
        "https://api.example.com/v1\\x",
        "https://.a.test",
        "https://a.test.",
        "https://a..b.test",
        "https://a_b.test",
        "https://[::1",
    ] {
        let mut config = valid();
        config
            .providers
            .push(http_provider("http-p", bad_url, Some("k1")));
        assert_eq!(refused(&config), "base_url", "{bad_url:?}");
    }

    // Keyless non-loopback refused.
    let mut keyless_remote = valid();
    keyless_remote
        .providers
        .push(http_provider("remote", "https://api.example.com", None));
    assert_eq!(refused(&keyless_remote), "credential");

    // Duplicate credential names across entries refused.
    let mut dup_cred = valid();
    dup_cred.providers.push(http_provider(
        "remote",
        "https://api.example.com",
        Some("claude-token"),
    ));
    assert_eq!(refused(&dup_cred), "credential");

    // Provider credential colliding with CLI handle_secret_credential refused.
    let mut collide_handle = valid();
    collide_handle.providers.push(http_provider(
        "remote",
        "https://api.example.com",
        Some("claude-handle-secret"),
    ));
    assert_eq!(refused(&collide_handle), "credential");

    // Model naming unknown provider refused.
    let mut unknown_provider = valid();
    unknown_provider
        .models
        .push(model_row("m-unknown", "nobody"));
    assert_eq!(refused(&unknown_provider), "model_provider");

    // Second ClaudeCodeCli entry refused.
    let mut two_cli = valid();
    two_cli.providers.push(ProviderEntry {
        id: "cli-two".to_string(),
        credential: Some("claude-token-two".to_string()),
        wire: ProviderWire::ClaudeCodeCli {
            binary: "/opt/claude/bin/claude".into(),
            binary_sha256: [7; 32],
            work_dir: "/var/lib/model-connector/work2".into(),
            config_dir: "/var/lib/model-connector/home2".into(),
            prompt_dir: "/var/lib/model-connector/prompts2".into(),
            handle_secret_credential: "claude-handle-secret-2".to_string(),
            instance: "persona-b".to_string(),
            deadline_ms: 600_000,
            max_line_bytes: 4 << 20,
            max_total_bytes: 64 << 20,
            stderr_tail_bytes: 8192,
            meter_model: None,
        },
    });
    assert_eq!(refused(&two_cli), "providers");

    // Valid keyed HTTPS and keyless loopback OpenAiChat entries pass validate().
    let mut oai_https = valid();
    oai_https.providers.push(ProviderEntry {
        id: "deepseek".to_string(),
        credential: Some("ds-key".to_string()),
        wire: ProviderWire::OpenAiChat {
            base_url: "https://api.deepseek.com".to_string(),
            strict_unsupported: vec!["minLength".to_string(), "maxItems".to_string()],
            deadline_ms: 600_000,
            max_response_bytes: 64 << 20,
        },
    });
    assert!(oai_https.validate().is_ok());

    let mut oai_loopback = valid();
    oai_loopback.providers.push(ProviderEntry {
        id: "local-oai".to_string(),
        credential: None,
        wire: ProviderWire::OpenAiChat {
            base_url: "http://127.0.0.1:8080/v1".to_string(),
            strict_unsupported: Vec::new(),
            deadline_ms: 60_000,
            max_response_bytes: 16 << 20,
        },
    });
    assert!(oai_loopback.validate().is_ok());

    // OpenAiChat validation refuses bad base_url, keyless non-loopback, zero HTTP limits, and empty/untrimmed strict_unsupported.
    let mut oai_bad_url = valid();
    oai_bad_url.providers.push(ProviderEntry {
        id: "deepseek".to_string(),
        credential: Some("ds-key".to_string()),
        wire: ProviderWire::OpenAiChat {
            base_url: "http://api.deepseek.com".to_string(),
            strict_unsupported: Vec::new(),
            deadline_ms: 600_000,
            max_response_bytes: 64 << 20,
        },
    });
    assert_eq!(refused(&oai_bad_url), "base_url");

    let mut oai_keyless_remote = valid();
    oai_keyless_remote.providers.push(ProviderEntry {
        id: "deepseek".to_string(),
        credential: None,
        wire: ProviderWire::OpenAiChat {
            base_url: "https://api.deepseek.com".to_string(),
            strict_unsupported: Vec::new(),
            deadline_ms: 600_000,
            max_response_bytes: 64 << 20,
        },
    });
    assert_eq!(refused(&oai_keyless_remote), "credential");

    let mut oai_zero_limit = valid();
    oai_zero_limit.providers.push(ProviderEntry {
        id: "deepseek".to_string(),
        credential: Some("ds-key".to_string()),
        wire: ProviderWire::OpenAiChat {
            base_url: "https://api.deepseek.com".to_string(),
            strict_unsupported: Vec::new(),
            deadline_ms: 0,
            max_response_bytes: 64 << 20,
        },
    });
    assert_eq!(refused(&oai_zero_limit), "http limits");

    for bad_kw in ["", " ", " minLength", "minLength "] {
        let mut oai_bad_kw = valid();
        oai_bad_kw.providers.push(ProviderEntry {
            id: "deepseek".to_string(),
            credential: Some("ds-key".to_string()),
            wire: ProviderWire::OpenAiChat {
                base_url: "https://api.deepseek.com".to_string(),
                strict_unsupported: vec![bad_kw.to_string()],
                deadline_ms: 600_000,
                max_response_bytes: 64 << 20,
            },
        });
        assert_eq!(refused(&oai_bad_kw), "strict_unsupported");
    }

    // Reserved stand-in provider id and oversized ids refused.
    let mut stand_in = valid();
    stand_in.providers = vec![http_provider(
        "model-connector",
        "https://api.example.com",
        Some("k1"),
    )];
    assert_eq!(refused(&stand_in), "provider_id");

    let mut oversized_provider = valid();
    oversized_provider.providers.push(http_provider(
        &"p".repeat(MAX_IDENTITY_BYTES + 1),
        "https://api.example.com",
        Some("k1"),
    ));
    assert_eq!(refused(&oversized_provider), "provider_id");

    let mut oversized_model = valid();
    oversized_model.models.push(model_row(
        &"m".repeat(MAX_IDENTITY_BYTES + 1),
        "claude-code",
    ));
    assert_eq!(refused(&oversized_model), "model_id");

    // Empty providers, empty models, duplicate ids, empty/whitespace ids, untrimmed upstream/efforts/unset_effort, meter_model, and zero HTTP limits refused.
    let mut empty_providers = valid();
    empty_providers.providers.clear();
    assert_eq!(refused(&empty_providers), "providers");

    let mut empty_models = valid();
    empty_models.models.clear();
    assert_eq!(refused(&empty_models), "models");

    let mut dup_provider = valid();
    dup_provider.providers.push(http_provider(
        "claude-code",
        "https://api.example.com",
        Some("k-dup-provider"),
    ));
    assert_eq!(refused(&dup_provider), "providers");

    let mut dup_model = valid();
    dup_model.models.push(model_row(HAIKU, "claude-code"));
    assert_eq!(refused(&dup_model), "models");

    for bad_id in ["", " ", " p", "p "] {
        let mut bad_provider = valid();
        bad_provider.providers.push(http_provider(
            bad_id,
            "https://api.example.com",
            Some("k-bad-provider"),
        ));
        assert_eq!(refused(&bad_provider), "provider_id", "{bad_id:?}");

        let mut bad_model = valid();
        bad_model.models.push(model_row(bad_id, "claude-code"));
        assert_eq!(refused(&bad_model), "model_id", "{bad_id:?}");
    }

    for bad_upstream in ["", " ", " u", "u "] {
        let mut bad = valid();
        bad.models[0].upstream = bad_upstream.to_string();
        assert_eq!(refused(&bad), "upstream", "{bad_upstream:?}");
    }

    for bad_unset in ["", " ", " none", "none "] {
        let mut bad = valid();
        bad.models[0].unset_effort = Some(bad_unset.to_string());
        assert_eq!(refused(&bad), "unset_effort", "{bad_unset:?}");
    }
    let mut valid_unset = valid();
    valid_unset.models[0].unset_effort = Some("none".to_string());
    assert!(valid_unset.validate().is_ok());

    for edit in [
        |m: &mut ModelRow| m.efforts.low = Some(" low".to_string()),
        |m: &mut ModelRow| m.efforts.medium = Some(" medium".to_string()),
        |m: &mut ModelRow| m.efforts.high = Some("high ".to_string()),
        |m: &mut ModelRow| m.efforts.max = Some("".to_string()),
    ] {
        let mut untrimmed_effort = valid();
        edit(&mut untrimmed_effort.models[0]);
        assert_eq!(refused(&untrimmed_effort), "efforts");
    }

    // Valid PriceRow with base + overlapping bands validates (first-match-wins).
    let mut priced = valid();
    priced.models[0].price = Some(PriceRow {
        base: TokenRates {
            input: 270_000,
            cache_read: 27_000,
            cache_write: 0,
            output: 1_100_000,
        },
        bands: vec![
            PriceBand {
                weekdays: vec![Weekday::Mon, Weekday::Tue],
                utc_hours: vec![1, 2],
                rates: TokenRates {
                    input: 540_000,
                    cache_read: 54_000,
                    cache_write: 0,
                    output: 2_200_000,
                },
            },
            PriceBand {
                weekdays: vec![Weekday::Mon],
                utc_hours: vec![1, 3],
                rates: TokenRates {
                    input: 999_999,
                    cache_read: 99_999,
                    cache_write: 0,
                    output: 4_444_444,
                },
            },
        ],
    });
    assert!(priced.validate().is_ok());

    let rate = TokenRates {
        input: 123_456,
        cache_read: 0,
        cache_write: 0,
        output: 654_321,
    };
    for bad_band in [
        PriceBand {
            weekdays: Vec::new(),
            utc_hours: vec![0],
            rates: rate.clone(),
        },
        PriceBand {
            weekdays: vec![Weekday::Mon, Weekday::Mon],
            utc_hours: vec![0],
            rates: rate.clone(),
        },
        PriceBand {
            weekdays: vec![Weekday::Mon],
            utc_hours: Vec::new(),
            rates: rate.clone(),
        },
        PriceBand {
            weekdays: vec![Weekday::Mon],
            utc_hours: vec![5, 5],
            rates: rate.clone(),
        },
        PriceBand {
            weekdays: vec![Weekday::Mon],
            utc_hours: vec![24],
            rates: rate.clone(),
        },
        PriceBand {
            weekdays: vec![Weekday::Sat],
            utc_hours: vec![255],
            rates: rate.clone(),
        },
    ] {
        let mut bad = valid();
        bad.models[0].price = Some(PriceRow {
            base: rate.clone(),
            bands: vec![bad_band],
        });
        let err = bad.validate().unwrap_err();
        let rendered = format!("{err} {err:?}");
        assert!(matches!(err, ConfigError::Invalid("price")), "{rendered}");
        assert!(!rendered.contains("123456"), "{rendered}");
        assert!(!rendered.contains("654321"), "{rendered}");
    }

    let mut with_meter_model = valid();
    with_meter_model.providers.push(http_provider(
        "remote",
        "https://api.example.com",
        Some("k-remote"),
    ));
    with_meter_model.models = vec![model_row(HAIKU, "remote"), model_row(OPUS, "remote")];
    if let ProviderWire::ClaudeCodeCli { meter_model, .. } = &mut with_meter_model.providers[0].wire
    {
        *meter_model = Some(HAIKU.to_string());
    }
    assert!(with_meter_model.validate().is_ok());

    for bad_meter in ["", " ", " m", "m "] {
        let mut bad = valid();
        if let ProviderWire::ClaudeCodeCli { meter_model, .. } = &mut bad.providers[0].wire {
            *meter_model = Some(bad_meter.to_string());
        }
        assert_eq!(refused(&bad), "meter_model", "{bad_meter:?}");
    }

    for (deadline_ms, max_response_bytes) in [(0, 64 << 20), (600_000, 0)] {
        let mut bad = valid();
        bad.providers.push(ProviderEntry {
            id: "http-zero".to_string(),
            credential: Some("k-http-zero".to_string()),
            wire: ProviderWire::AnthropicMessages {
                base_url: "https://api.example.com".to_string(),
                deadline_ms,
                max_response_bytes,
            },
        });
        assert_eq!(
            refused(&bad),
            "http limits",
            "deadline_ms={deadline_ms} max_response_bytes={max_response_bytes}"
        );
    }
}

#[test]
fn caller_bounds_are_required_nonzero() {
    let edits: [fn(&mut ConnectorConfig); 3] = [
        |c| c.callers[0].max_concurrent_requests = 0,
        |c| c.callers[0].max_output_tokens = 0,
        |c| c.callers[0].max_payload_bytes = 0,
    ];
    for edit in edits {
        let mut config = valid();
        edit(&mut config);
        assert_eq!(refused(&config), "caller bounds");
    }
}

#[test]
fn cli_child_limits_are_bounded() {
    let bad_edits: [fn(&mut ProviderWire); 4] = [
        |w| {
            if let ProviderWire::ClaudeCodeCli { deadline_ms, .. } = w {
                *deadline_ms = 0;
            }
        },
        |w| {
            if let ProviderWire::ClaudeCodeCli { max_line_bytes, .. } = w {
                *max_line_bytes = 0;
            }
        },
        |w| {
            if let ProviderWire::ClaudeCodeCli {
                max_line_bytes,
                max_total_bytes,
                ..
            } = w
            {
                *max_line_bytes = 1024;
                *max_total_bytes = 1023;
            }
        },
        |w| {
            if let ProviderWire::ClaudeCodeCli {
                stderr_tail_bytes, ..
            } = w
            {
                *stderr_tail_bytes = 0;
            }
        },
    ];
    for edit in bad_edits {
        let mut config = valid();
        edit(&mut config.providers[0].wire);
        assert_eq!(refused(&config), "child limits");
    }

    let mut equal_total = valid();
    if let ProviderWire::ClaudeCodeCli {
        max_line_bytes,
        max_total_bytes,
        ..
    } = &mut equal_total.providers[0].wire
    {
        *max_line_bytes = 1024;
        *max_total_bytes = 1024;
    }
    assert!(equal_total.validate().is_ok());
}

#[test]
fn effort_map_get_returns_configured_wire_values() {
    let populated = EffortMap {
        low: Some("l".to_string()),
        medium: Some("m".to_string()),
        high: Some("h".to_string()),
        max: Some("x".to_string()),
    };
    assert_eq!(populated.get(ReasoningEffort::Low), Some("l"));
    assert_eq!(populated.get(ReasoningEffort::Medium), Some("m"));
    assert_eq!(populated.get(ReasoningEffort::High), Some("h"));
    assert_eq!(populated.get(ReasoningEffort::Max), Some("x"));

    let empty = EffortMap::default();
    assert_eq!(empty.get(ReasoningEffort::Low), None);
    assert_eq!(empty.get(ReasoningEffort::Medium), None);
    assert_eq!(empty.get(ReasoningEffort::High), None);
    assert_eq!(empty.get(ReasoningEffort::Max), None);
}

#[test]
fn a_lease_holder_names_a_configured_caller_and_valid_unit_and_provider() {
    let mut stranger = valid();
    stranger.lease_holders[0].caller_id = "nobody".to_string();
    assert_eq!(refused(&stranger), "lease_holders");

    let mut no_holders = valid();
    no_holders.lease_holders.clear();
    assert_eq!(refused(&no_holders), "lease_holders");

    let mut no_socket = valid();
    no_socket.lease_socket = None;
    assert_eq!(refused(&no_socket), "lease_holders");
    no_socket.lease_holders.clear();
    assert!(no_socket.validate().is_ok());

    let mut twice = valid();
    twice.lease_holders.push(twice.lease_holders[0].clone());
    assert_eq!(refused(&twice), "lease_holders");

    let mut plain_unit = valid();
    plain_unit.lease_holders[0].unit = "worker.service".to_string();
    assert!(plain_unit.validate().is_ok());

    let mut instanced_unit = valid();
    instanced_unit.lease_holders[0].unit = "agent@alice.service".to_string();
    instanced_unit.lease_holders[0].scope = LeaseScope::PerInvocation;
    assert!(instanced_unit.validate().is_ok());

    // Custom CLI provider entry id binds lease_holders.provider.
    let mut custom_cli = valid();
    custom_cli.providers = vec![cli_provider("sub-cli")];
    for model in &mut custom_cli.models {
        model.provider = "sub-cli".to_string();
    }
    custom_cli.lease_holders[0].provider = "sub-cli".to_string();
    assert!(custom_cli.validate().is_ok());

    for bad_unit in [
        "agent@.service",
        "@a.service",
        "a@b@c.service",
        ".service",
        "agent",
        "a/b.service",
        "a..b.service",
        "a b.service",
    ] {
        let mut bad = valid();
        bad.lease_holders[0].unit = bad_unit.to_string();
        assert_eq!(refused(&bad), "lease_holders", "{bad_unit:?}");
    }

    let mut bad_provider = valid();
    bad_provider.lease_holders[0].provider = "deepseek".to_string();
    assert_eq!(refused(&bad_provider), "lease_holders");

    // Lease with CLI provider lacking both meter_model and any CLI ModelRow is refused.
    let mut no_cli_model = valid();
    no_cli_model.providers.push(http_provider(
        "remote",
        "https://api.example.com",
        Some("k"),
    ));
    no_cli_model.models = vec![model_row(HAIKU, "remote"), model_row(OPUS, "remote")];
    assert_eq!(refused(&no_cli_model), "meter_model");
}

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args(args)
        .output()
        .unwrap()
}

fn cli_init_flags(scratch: &Scratch, extra: &[&str]) -> Vec<String> {
    let path = |name: &str| scratch.path(name).to_string_lossy().into_owned();
    let mut flags: Vec<String> = [
        "--listen",
        "127.0.0.1:0",
        "--replay-store",
        &path("replay.cc"),
        "--provider",
        "claude-code",
        "--wire",
        "claude-code-cli",
        "--credential",
        "claude-token",
        "--claude-binary",
        &path("claude"),
        "--claude-sha256",
        &"ab".repeat(32),
        "--work-dir",
        &path("work"),
        "--config-dir",
        &path("home"),
        "--prompt-dir",
        &path("prompts"),
        "--instance",
        "persona-a",
        "--handle-secret-credential",
        "claude-handle-secret",
        "--handle-secret-file",
        &path("handle.secret"),
        "--model",
        HAIKU,
        "--upstream",
        HAIKU,
        "--forced-tool-choice",
        "never",
        "--output-schema",
        "native",
        "--strict-tools",
        "false",
        "--caller-id",
        "persona-a-caller",
        "--connection-key-file",
        &path("caller.key"),
        "--connection-key-epoch",
        "1",
        "--allowed-model",
        HAIKU,
    ]
    .map(String::from)
    .to_vec();
    flags.extend(extra.iter().map(|flag| flag.to_string()));
    flags
}

fn http_init_flags(scratch: &Scratch, extra: &[&str]) -> Vec<String> {
    let path = |name: &str| scratch.path(name).to_string_lossy().into_owned();
    let mut flags: Vec<String> = [
        "--listen",
        "127.0.0.1:0",
        "--replay-store",
        &path("replay.cc"),
        "--provider",
        "anthropic-a",
        "--wire",
        "anthropic-messages",
        "--base-url",
        "https://api.example.test",
        "--credential",
        "cred-one",
        "--model",
        HAIKU,
        "--upstream",
        "claude-haiku-upstream",
        "--effort-low",
        "low",
        "--forced-tool-choice",
        "always",
        "--output-schema",
        "native",
        "--strict-tools",
        "false",
        "--caller-id",
        "persona-a-caller",
        "--connection-key-file",
        &path("caller.key"),
        "--connection-key-epoch",
        "1",
        "--allowed-model",
        HAIKU,
    ]
    .map(String::from)
    .to_vec();
    flags.extend(extra.iter().map(|flag| flag.to_string()));
    flags
}

fn init(scratch: &Scratch, flags: &[String]) -> Output {
    let config = scratch.path("connector.cc");
    let mut args = vec!["config", "init", config.to_str().unwrap()];
    args.extend(flags.iter().map(String::as_str));
    run(&args)
}

#[test]
fn config_init_writes_the_flags_into_the_document() {
    let scratch = Scratch::new();
    let made = init(&scratch, &cli_init_flags(&scratch, &[]));
    assert!(made.status.success(), "{:?}", made);
    let config = load_config(&scratch.path("connector.cc")).unwrap();
    assert_eq!(config.providers.len(), 1);
    assert_eq!(config.providers[0].id, "claude-code");
    assert_eq!(config.models.len(), 1);
    assert_eq!(config.models[0].id, HAIKU);
    assert_eq!(config.models[0].forced_tool_choice, ForcedToolChoice::Never);
    assert_eq!(config.models[0].output_schema, OutputSchemaSupport::Native);
    assert!(!config.models[0].strict_tools);
    assert_eq!(config.callers[0].allowed_models, [HAIKU]);
    assert!(matches!(
        config.providers[0].wire,
        ProviderWire::ClaudeCodeCli {
            binary_sha256,
            ..
        } if binary_sha256 == [0xab; 32]
    ));
    assert!(config.lease_holders.is_empty());
}

#[test]
fn config_init_without_provider_fails_naming_the_flag() {
    let scratch = Scratch::new();
    let config = scratch.path("connector.cc");
    let p = config.to_str().unwrap();

    // Bare `config init` without `--provider`.
    let bare = run(&["config", "init", p]);
    assert!(!bare.status.success(), "{bare:?}");
    let bare_err = String::from_utf8_lossy(&bare.stderr);
    assert!(bare_err.contains("--provider"), "{bare_err}");
    assert!(!config.exists());

    // Full flags except `--provider` omitted.
    let all = http_init_flags(&scratch, &[]);
    let mut without_provider = Vec::new();
    let mut iter = all.iter();
    while let Some(flag) = iter.next() {
        if flag == "--provider" {
            let _ = iter.next();
            continue;
        }
        without_provider.push(flag.clone());
    }
    let out = init(&scratch, &without_provider);
    assert!(!out.status.success(), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--provider"), "{stderr}");
    assert!(!config.exists());
}

#[test]
fn config_init_rejects_v2_auth_and_conflicting_wire_flags() {
    for bad in [
        vec!["--auth", "oauth-token"],
        vec!["--token-credential", "claude-token"],
    ] {
        let scratch = Scratch::new();
        let made = init(&scratch, &cli_init_flags(&scratch, &bad));
        assert!(!made.status.success(), "{bad:?}");
        assert!(!scratch.path("connector.cc").exists());
    }

    let scratch = Scratch::new();
    let secret = scratch.path("handle.secret").to_string_lossy().into_owned();
    let http_with_cli_flag = init(
        &scratch,
        &http_init_flags(&scratch, &["--handle-secret-file", &secret]),
    );
    assert!(!http_with_cli_flag.status.success());
    assert!(
        String::from_utf8_lossy(&http_with_cli_flag.stderr).contains("--handle-secret-file"),
        "{}",
        String::from_utf8_lossy(&http_with_cli_flag.stderr)
    );
    assert!(!scratch.path("connector.cc").exists());

    let scratch = Scratch::new();
    let cli_with_http_flag = init(
        &scratch,
        &cli_init_flags(&scratch, &["--base-url", "https://api.example.test"]),
    );
    assert!(!cli_with_http_flag.status.success());
    assert!(
        String::from_utf8_lossy(&cli_with_http_flag.stderr).contains("--base-url"),
        "{}",
        String::from_utf8_lossy(&cli_with_http_flag.stderr)
    );
    assert!(!scratch.path("connector.cc").exists());

    // `--strict-unsupported` is rejected on AnthropicMessages and ClaudeCodeCli.
    let scratch = Scratch::new();
    let anthropic_strict = init(
        &scratch,
        &http_init_flags(&scratch, &["--strict-unsupported", "minLength"]),
    );
    assert!(!anthropic_strict.status.success());
    assert!(
        String::from_utf8_lossy(&anthropic_strict.stderr).contains("--strict-unsupported"),
        "{}",
        String::from_utf8_lossy(&anthropic_strict.stderr)
    );
    assert!(!scratch.path("connector.cc").exists());

    let scratch = Scratch::new();
    let cli_strict = init(
        &scratch,
        &cli_init_flags(&scratch, &["--strict-unsupported", "minLength"]),
    );
    assert!(!cli_strict.status.success());
    assert!(
        String::from_utf8_lossy(&cli_strict.stderr).contains("--strict-unsupported"),
        "{}",
        String::from_utf8_lossy(&cli_strict.stderr)
    );
    assert!(!scratch.path("connector.cc").exists());

    // `--wire openai-chat --strict-unsupported` persists keywords and rejects invalid keywords without writing.
    let oai_flags = |scratch: &Scratch, extra: &[&str]| -> Vec<String> {
        let mut flags: Vec<String> = http_init_flags(scratch, extra)
            .into_iter()
            .map(|f| {
                if f == "anthropic-messages" {
                    "openai-chat".to_string()
                } else {
                    f
                }
            })
            .collect();
        flags.shrink_to_fit();
        flags
    };

    let scratch = Scratch::new();
    let oai_bad = init(
        &scratch,
        &oai_flags(&scratch, &["--strict-unsupported", " bad"]),
    );
    assert!(!oai_bad.status.success(), "{oai_bad:?}");
    assert!(!scratch.path("connector.cc").exists());

    let scratch = Scratch::new();
    let oai_ok = init(
        &scratch,
        &oai_flags(
            &scratch,
            &[
                "--strict-unsupported",
                "minLength",
                "--strict-unsupported",
                "maxItems",
            ],
        ),
    );
    assert!(oai_ok.status.success(), "{oai_ok:?}");
    let loaded = load_config(&scratch.path("connector.cc")).unwrap();
    assert!(matches!(
        &loaded.providers[0].wire,
        ProviderWire::OpenAiChat {
            strict_unsupported,
            ..
        } if strict_unsupported == &vec!["minLength".to_string(), "maxItems".to_string()]
    ));
}

#[test]
fn config_add_provider_and_add_model_append_and_validate() {
    let scratch = Scratch::new();
    let made = init(&scratch, &http_init_flags(&scratch, &[]));
    assert!(made.status.success(), "{made:?}");
    let config_path = scratch.path("connector.cc");
    let p = config_path.to_str().unwrap();

    let added_provider = run(&[
        "config",
        "add-provider",
        p,
        "--provider",
        "local-stub",
        "--wire",
        "anthropic-messages",
        "--base-url",
        "http://127.0.0.1:8080",
    ]);
    assert!(added_provider.status.success(), "{added_provider:?}");

    let added_model = run(&[
        "config",
        "add-model",
        p,
        "--model",
        "deepseek-flash",
        "--provider",
        "local-stub",
        "--upstream",
        "deepseek-chat",
        "--effort-low",
        "low",
        "--effort-high",
        "high",
        "--unset-effort",
        "none",
        "--forced-tool-choice",
        "without-thinking",
        "--output-schema",
        "none",
        "--strict-tools",
        "true",
    ]);
    assert!(added_model.status.success(), "{added_model:?}");

    let loaded = load_config(&config_path).unwrap();
    assert_eq!(loaded.providers.len(), 2);
    assert_eq!(loaded.providers[1].id, "local-stub");
    assert_eq!(loaded.providers[1].credential, None);
    assert_eq!(loaded.models.len(), 2);
    assert!(!loaded.models[0].strict_tools);
    assert_eq!(loaded.models[1].id, "deepseek-flash");
    assert_eq!(loaded.models[1].provider, "local-stub");
    assert_eq!(loaded.models[1].upstream, "deepseek-chat");
    assert_eq!(loaded.models[1].unset_effort.as_deref(), Some("none"));
    assert_eq!(
        loaded.models[1].forced_tool_choice,
        ForcedToolChoice::WithoutThinking
    );
    assert_eq!(loaded.models[1].output_schema, OutputSchemaSupport::None);
    assert!(loaded.models[1].strict_tools);

    let added_oai = run(&[
        "config",
        "add-provider",
        p,
        "--provider",
        "ds",
        "--wire",
        "openai-chat",
        "--base-url",
        "https://api.deepseek.com",
        "--credential",
        "ds-cred",
        "--strict-unsupported",
        "minLength",
        "--strict-unsupported",
        "maxItems",
    ]);
    assert!(added_oai.status.success(), "{added_oai:?}");

    let added_oai_model = run(&[
        "config",
        "add-model",
        p,
        "--model",
        "ds-chat",
        "--provider",
        "ds",
        "--upstream",
        "deepseek-chat",
        "--unset-effort",
        "none",
        "--forced-tool-choice",
        "without-thinking",
        "--output-schema",
        "none",
        "--strict-tools",
        "true",
    ]);
    assert!(added_oai_model.status.success(), "{added_oai_model:?}");

    let loaded_oai = load_config(&config_path).unwrap();
    assert_eq!(loaded_oai.providers.len(), 3);
    assert_eq!(
        loaded_oai.providers[2],
        ProviderEntry {
            id: "ds".to_string(),
            credential: Some("ds-cred".to_string()),
            wire: ProviderWire::OpenAiChat {
                base_url: "https://api.deepseek.com".to_string(),
                strict_unsupported: vec!["minLength".to_string(), "maxItems".to_string()],
                deadline_ms: 600_000,
                max_response_bytes: 64 << 20,
            },
        }
    );

    std::fs::write(scratch.path("caller.key"), "k".repeat(48)).unwrap();
    let creds = scratch.path("creds");
    std::fs::create_dir_all(&creds).unwrap();
    std::fs::write(creds.join("cred-one"), "k1").unwrap();
    std::fs::write(creds.join("ds-cred"), "k2").unwrap();
    let check_ok = Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args(["config", "check", p])
        .env("CREDENTIALS_DIRECTORY", &creds)
        .output()
        .unwrap();
    assert!(check_ok.status.success(), "{check_ok:?}");

    let before_invalid = std::fs::read(&config_path).unwrap();
    for bad_args in [
        // Duplicate credential refused.
        vec![
            "config",
            "add-provider",
            p,
            "--provider",
            "dup",
            "--wire",
            "anthropic-messages",
            "--base-url",
            "https://two.example.test",
            "--credential",
            "cred-one",
        ],
        // Unknown provider on model refused.
        vec![
            "config",
            "add-model",
            p,
            "--model",
            "m-bad",
            "--provider",
            "nobody",
            "--upstream",
            "u",
            "--forced-tool-choice",
            "never",
            "--output-schema",
            "native",
            "--strict-tools",
            "false",
        ],
        // Invalid bool flag refused.
        vec![
            "config",
            "add-model",
            p,
            "--model",
            "m-bad-bool",
            "--provider",
            "local-stub",
            "--upstream",
            "u",
            "--forced-tool-choice",
            "never",
            "--output-schema",
            "native",
            "--strict-tools",
            "maybe",
        ],
    ] {
        let out = run(&bad_args);
        assert!(!out.status.success(), "{bad_args:?} unexpectedly succeeded");
        assert_eq!(
            std::fs::read(&config_path).unwrap(),
            before_invalid,
            "{bad_args:?} modified config"
        );
    }
}

#[test]
fn config_init_and_add_model_price_flags() {
    let scratch = Scratch::new();
    let config_path = scratch.path("connector.cc");
    let p = config_path.to_str().unwrap();

    // 1. `config init` persists --price-* and repeated --price-band (covering all 7 weekdays, mixed case).
    let made = init(
        &scratch,
        &http_init_flags(
            &scratch,
            &[
                "--price-input",
                "100000",
                "--price-cache-read",
                "10000",
                "--price-cache-write",
                "125000",
                "--price-output",
                "500000",
                "--price-band",
                "MON,TUE,Wed:0,1:200000:20000:250000:1000000",
                "--price-band",
                "Thu,FRI,SaT,SuN:22,23:150000:15000:0:750000",
            ],
        ),
    );
    assert!(made.status.success(), "{made:?}");
    let loaded = load_config(&config_path).unwrap();
    assert_eq!(
        loaded.models[0].price,
        Some(PriceRow {
            base: TokenRates {
                input: 100_000,
                cache_read: 10_000,
                cache_write: 125_000,
                output: 500_000,
            },
            bands: vec![
                PriceBand {
                    weekdays: vec![Weekday::Mon, Weekday::Tue, Weekday::Wed],
                    utc_hours: vec![0, 1],
                    rates: TokenRates {
                        input: 200_000,
                        cache_read: 20_000,
                        cache_write: 250_000,
                        output: 1_000_000,
                    },
                },
                PriceBand {
                    weekdays: vec![Weekday::Thu, Weekday::Fri, Weekday::Sat, Weekday::Sun],
                    utc_hours: vec![22, 23],
                    rates: TokenRates {
                        input: 150_000,
                        cache_read: 15_000,
                        cache_write: 0,
                        output: 750_000,
                    },
                },
            ],
        })
    );

    // 2. `config add-model` persists DeepSeek off-peak base + peak band.
    let added = run(&[
        "config",
        "add-model",
        p,
        "--model",
        "deepseek-v3",
        "--provider",
        "anthropic-a",
        "--upstream",
        "deepseek-chat",
        "--forced-tool-choice",
        "without-thinking",
        "--output-schema",
        "none",
        "--strict-tools",
        "true",
        "--price-input",
        "270000",
        "--price-cache-read",
        "27000",
        "--price-cache-write",
        "0",
        "--price-output",
        "1100000",
        "--price-band",
        "mon,tue,wed,thu,fri:1,2,3,6,7,8,9:540000:54000:0:2200000",
    ]);
    assert!(added.status.success(), "{added:?}");
    let loaded = load_config(&config_path).unwrap();
    assert_eq!(loaded.models.len(), 2);
    assert_eq!(
        loaded.models[1].price,
        Some(PriceRow {
            base: TokenRates {
                input: 270_000,
                cache_read: 27_000,
                cache_write: 0,
                output: 1_100_000,
            },
            bands: vec![PriceBand {
                weekdays: vec![
                    Weekday::Mon,
                    Weekday::Tue,
                    Weekday::Wed,
                    Weekday::Thu,
                    Weekday::Fri,
                ],
                utc_hours: vec![1, 2, 3, 6, 7, 8, 9],
                rates: TokenRates {
                    input: 540_000,
                    cache_read: 54_000,
                    cache_write: 0,
                    output: 2_200_000,
                },
            }],
        })
    );

    // 3. Partial --price-*, malformed --price-band, and invalid band bounds are refused
    // without modifying the existing document and without echoing input values.
    let before = std::fs::read(&config_path).unwrap();
    let base_model_args = [
        "config",
        "add-model",
        p,
        "--model",
        "bad-price-model",
        "--provider",
        "anthropic-a",
        "--upstream",
        "u",
        "--forced-tool-choice",
        "never",
        "--output-schema",
        "native",
        "--strict-tools",
        "false",
    ];
    let bad_cases: &[(&[&str], &str)] = &[
        // Partial base rates (each of the 4 missing or --price-band alone).
        (
            &[
                "--price-cache-read",
                "11",
                "--price-cache-write",
                "22",
                "--price-output",
                "33",
            ],
            "11",
        ),
        (
            &[
                "--price-input",
                "11",
                "--price-cache-write",
                "22",
                "--price-output",
                "33",
            ],
            "22",
        ),
        (
            &[
                "--price-input",
                "11",
                "--price-cache-read",
                "22",
                "--price-output",
                "33",
            ],
            "33",
        ),
        (
            &[
                "--price-input",
                "11",
                "--price-cache-read",
                "22",
                "--price-cache-write",
                "33",
            ],
            "33",
        ),
        (&["--price-band", "mon:1:100:200:300:400"], "100"),
        // Non-numeric base rate.
        (
            &[
                "--price-input",
                "canary-bad-rate",
                "--price-cache-read",
                "0",
                "--price-cache-write",
                "0",
                "--price-output",
                "10",
            ],
            "canary-bad-rate",
        ),
        // Malformed --price-band (wrong field count, bad day, bad hour, bad rate fields).
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "canary-only-five:1:2:3:4",
            ],
            "canary-only-five",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:1:2:3:4:5:canary-seventh",
            ],
            "canary-seventh",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "monday:1:2:3:4:5",
            ],
            "monday",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                ":1:2:3:4:5",
            ],
            "2:3:4:5",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:canary-hour:2:3:4:5",
            ],
            "canary-hour",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:1:canary-in:3:4:5",
            ],
            "canary-in",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:1:2:canary-cr:4:5",
            ],
            "canary-cr",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:1:2:3:canary-cw:5",
            ],
            "canary-cw",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:1:2:3:4:canary-out",
            ],
            "canary-out",
        ),
        // Invalid band bounds (duplicate day, hour >= 24, duplicate hour) caught by PriceRow::validate.
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon,mon:1:987654:3:4:5",
            ],
            "987654",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:24:987654:3:4:5",
            ],
            "987654",
        ),
        (
            &[
                "--price-input",
                "1",
                "--price-cache-read",
                "1",
                "--price-cache-write",
                "1",
                "--price-output",
                "1",
                "--price-band",
                "mon:5,5:987654:3:4:5",
            ],
            "987654",
        ),
    ];
    for &(extra, secret_canary) in bad_cases {
        let mut args = base_model_args.to_vec();
        args.extend_from_slice(extra);
        let out = run(&args);
        assert!(!out.status.success(), "{extra:?} unexpectedly succeeded");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !stderr.contains(secret_canary),
            "error echoed input {secret_canary:?}: {stderr}"
        );
        assert_eq!(
            std::fs::read(&config_path).unwrap(),
            before,
            "{extra:?} modified config"
        );
    }

    // Also verify init refuses partial price flags without writing config.
    let init_scratch = Scratch::new();
    let init_bad = init(
        &init_scratch,
        &http_init_flags(&init_scratch, &["--price-input", "12345"]),
    );
    assert!(!init_bad.status.success());
    assert!(!init_scratch.path("connector.cc").exists());
}

#[test]
fn readiness_names_failing_entry_id_and_never_leaks_secret() {
    const SECRET_1: &str = "canary-secret-value-one-73a9";
    const SECRET_2: &str = "canary-secret-value-two-88f1";

    let scratch = Scratch::new();
    std::fs::write(scratch.path("caller.key"), "k".repeat(48)).unwrap();
    let creds = scratch.path("creds");
    std::fs::create_dir_all(&creds).unwrap();
    std::fs::write(creds.join("cred-one"), SECRET_1).unwrap();
    std::fs::write(creds.join("cred-two"), SECRET_2).unwrap();

    let made = init(&scratch, &http_init_flags(&scratch, &[]));
    assert!(made.status.success(), "{made:?}");
    let config_path = scratch.path("connector.cc");
    let p = config_path.to_str().unwrap();

    let added = run(&[
        "config",
        "add-provider",
        p,
        "--provider",
        "anthropic-b",
        "--wire",
        "anthropic-messages",
        "--base-url",
        "https://b.example.test",
        "--credential",
        "cred-two",
    ]);
    assert!(added.status.success(), "{added:?}");

    let ok = Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args(["config", "check", p])
        .env("CREDENTIALS_DIRECTORY", &creds)
        .output()
        .unwrap();
    assert!(ok.status.success(), "{ok:?}");
    let stdout = String::from_utf8_lossy(&ok.stdout);
    assert!(
        stdout.contains("model connector configuration is valid and ready to serve"),
        "{stdout}"
    );
    assert!(stdout.contains("providers: 2"), "{stdout}");
    assert!(stdout.contains("models: 1"), "{stdout}");

    // Remove the second entry's credential -> must fail naming `anthropic-b`, never the secret.
    std::fs::remove_file(creds.join("cred-two")).unwrap();
    let fail = Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args(["config", "check", p])
        .env("CREDENTIALS_DIRECTORY", &creds)
        .output()
        .unwrap();
    assert!(!fail.status.success(), "{fail:?}");
    let stderr = String::from_utf8_lossy(&fail.stderr);
    assert!(stderr.contains("anthropic-b"), "{stderr}");
    for secret in [SECRET_1, SECRET_2, "cred-one", "cred-two"] {
        assert!(!stderr.contains(secret), "leaked {secret}: {stderr}");
    }
}

#[test]
fn the_dollar_flags_are_not_flags() {
    let dollar_flags: [&[&str]; 3] = [
        &["--spend-ceiling-micro-usd", "50000000"],
        &["--spend-window-ms", "3600000"],
        &["--lease-reservation-micro-usd", "5000000"],
    ];
    for extra in dollar_flags {
        let scratch = Scratch::new();
        let made = init(&scratch, &cli_init_flags(&scratch, extra));
        assert!(!made.status.success(), "{extra:?} was accepted");
        assert!(
            !Path::new(&scratch.path("connector.cc")).exists(),
            "{extra:?}"
        );
    }
}

#[test]
fn serve_refuses_a_document_that_is_not_there() {
    let scratch = Scratch::new();
    let missing = scratch.path("missing.cc");
    let served = run(&["serve", "--config", missing.to_str().unwrap()]);
    assert!(!served.status.success(), "{served:?}");
    assert!(!String::from_utf8_lossy(&served.stderr).is_empty());
}

#[test]
fn add_lease_holder_and_unit_validation() {
    let scratch = Scratch::new();
    let config_path = scratch.path("connector.cc");
    let made = init(
        &scratch,
        &cli_init_flags(
            &scratch,
            &[
                "--lease-socket",
                "/run/model-connector/lease.sock",
                "--lease-user",
                "agent-a",
                "--unit",
                "worker.service",
                "--scope",
                "per-caller",
            ],
        ),
    );
    assert!(made.status.success(), "{made:?}");
    let p = config_path.to_str().unwrap();

    let added = run(&[
        "config",
        "add-lease-holder",
        p,
        "--lease-user",
        "agent-b",
        "--caller-id",
        "persona-a-caller",
        "--provider",
        "claude-code",
        "--unit",
        "agent@b.service",
        "--scope",
        "per-invocation",
    ]);
    assert!(added.status.success(), "{added:?}");
    let config = load_config(&config_path).unwrap();
    assert_eq!(config.lease_holders.len(), 2);
    assert_eq!(config.lease_holders[0].unit, "worker.service");
    assert_eq!(config.lease_holders[0].scope, LeaseScope::PerCaller);
    assert_eq!(config.lease_holders[1].unit, "agent@b.service");
    assert_eq!(config.lease_holders[1].scope, LeaseScope::PerInvocation);

    for bad_args in [
        vec![
            "config",
            "add-lease-holder",
            p,
            "--lease-user",
            "agent-c",
            "--caller-id",
            "persona-a-caller",
            "--provider",
            "claude-code",
            "--unit",
            "agent@.service",
            "--scope",
            "per-caller",
        ],
        vec![
            "config",
            "add-lease-holder",
            p,
            "--lease-user",
            "agent-c",
            "--caller-id",
            "persona-a-caller",
            "--provider",
            "other",
            "--unit",
            "agent@c.service",
            "--scope",
            "per-caller",
        ],
        vec![
            "config",
            "add-lease-holder",
            p,
            "--lease-user",
            "agent-c",
            "--caller-id",
            "persona-a-caller",
            "--provider",
            "claude-code",
            "--unit",
            "agent@c.service",
            "--scope",
            "invalid",
        ],
        vec![
            "config",
            concat!("add-lease-", "caller"),
            p,
            "--lease-user",
            "agent-c",
            "--caller-id",
            "persona-a-caller",
            "--turn",
            "self",
            "--lease-unit-instance",
            "c",
        ],
    ] {
        let out = run(&bad_args);
        assert!(!out.status.success(), "{bad_args:?} unexpectedly succeeded");
    }
    assert_eq!(load_config(&config_path).unwrap().lease_holders.len(), 2);
}

#[test]
fn serve_and_check_refuse_a_lease_without_cli_provider() {
    let scratch = Scratch::new();
    let path = scratch.path("handmade.cc");
    let bad = ConnectorConfig {
        providers: vec![http_provider(
            "anthropic-messages",
            "https://api.example.test",
            Some("api-key"),
        )],
        models: vec![model_row(HAIKU, "anthropic-messages")],
        callers: vec![CallerConfig {
            allowed_models: vec![HAIKU.to_string()],
            ..valid().callers.into_iter().next().unwrap()
        }],
        lease_holders: vec![LeaseHolderConfig {
            provider: "anthropic-messages".to_string(),
            ..valid().lease_holders.into_iter().next().unwrap()
        }],
        ..valid()
    };
    assert!(write_config(&path, &bad).is_err());
    {
        // Written around write_config, which would refuse it.
        let mut cache = CultCache::new();
        cache.register_entry_type::<ConnectorConfig>().unwrap();
        cache
            .add_generic_backing_store(SingleFileMessagePackBackingStore::new(&path))
            .unwrap();
        cache.put("runtime".to_string(), &bad).unwrap();
    }
    let p = path.to_str().unwrap();
    for args in [vec!["serve", "--config", p], vec!["config", "check", p]] {
        let out = run(&args);
        assert!(!out.status.success(), "{args:?}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("lease_socket"), "{args:?}: {stderr}");
    }
}

#[test]
fn config_allow_model_grants_added_models_and_refuses_bad_inputs() {
    let scratch = Scratch::new();
    let config_path = scratch.path("connector.cc");
    let p = config_path.to_str().unwrap();

    // 1. Initialize with one model (`HAIKU`) and one caller (`persona-a-caller`).
    let made = init(&scratch, &http_init_flags(&scratch, &[]));
    assert!(made.status.success(), "{made:?}");

    // 2. Add 2nd (`OPUS`) and 3rd (`deepseek-v3`) models.
    for (model_id, upstream) in [
        (OPUS, "claude-opus-upstream"),
        ("deepseek-v3", "deepseek-chat"),
    ] {
        let added = run(&[
            "config",
            "add-model",
            p,
            "--model",
            model_id,
            "--provider",
            "anthropic-a",
            "--upstream",
            upstream,
            "--forced-tool-choice",
            "never",
            "--output-schema",
            "native",
            "--strict-tools",
            "false",
        ]);
        assert!(added.status.success(), "{model_id}: {added:?}");
    }

    // Duplicate within a single `allow-model` invocation is refused without modifying config.
    let before_dup = std::fs::read(&config_path).unwrap();
    let dup_in_call = run(&[
        "config",
        "allow-model",
        p,
        "--caller-id",
        "persona-a-caller",
        "--allowed-model",
        OPUS,
        "--allowed-model",
        OPUS,
    ]);
    assert!(!dup_in_call.status.success(), "{dup_in_call:?}");
    assert_eq!(std::fs::read(&config_path).unwrap(), before_dup);
    assert!(
        !String::from_utf8_lossy(&dup_in_call.stderr).contains(OPUS),
        "{:?}",
        String::from_utf8_lossy(&dup_in_call.stderr)
    );

    // 3. Grant both added models to `persona-a-caller` in one call.
    let granted = run(&[
        "config",
        "allow-model",
        p,
        "--caller-id",
        "persona-a-caller",
        "--allowed-model",
        OPUS,
        "--allowed-model",
        "deepseek-v3",
    ]);
    assert!(granted.status.success(), "{granted:?}");

    let loaded = load_config(&config_path).unwrap();
    assert_eq!(
        loaded.callers[0].allowed_models,
        vec![
            HAIKU.to_string(),
            OPUS.to_string(),
            "deepseek-v3".to_string()
        ]
    );

    // 4. `config check` accepts the updated document.
    std::fs::write(scratch.path("caller.key"), "k".repeat(48)).unwrap();
    let creds = scratch.path("creds");
    std::fs::create_dir_all(&creds).unwrap();
    std::fs::write(creds.join("cred-one"), "k1").unwrap();
    let check_ok = Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args(["config", "check", p])
        .env("CREDENTIALS_DIRECTORY", &creds)
        .output()
        .unwrap();
    assert!(check_ok.status.success(), "{check_ok:?}");

    // 5. Refusal cases: none modify connector.cc or echo typed caller/model/canary inputs.
    let before = std::fs::read(&config_path).unwrap();
    let bad_cases: &[(&[&str], &[&str])] = &[
        // Missing --allowed-model.
        (
            &[
                "config",
                "allow-model",
                p,
                "--caller-id",
                "persona-a-caller",
            ],
            &["persona-a-caller"],
        ),
        // Missing --caller-id.
        (
            &["config", "allow-model", p, "--allowed-model", OPUS],
            &[OPUS],
        ),
        // Unknown --caller-id.
        (
            &[
                "config",
                "allow-model",
                p,
                "--caller-id",
                "canary-unknown-caller",
                "--allowed-model",
                OPUS,
            ],
            &["canary-unknown-caller", OPUS],
        ),
        // Unknown model.
        (
            &[
                "config",
                "allow-model",
                p,
                "--caller-id",
                "persona-a-caller",
                "--allowed-model",
                "canary-unknown-model",
            ],
            &["persona-a-caller", "canary-unknown-model"],
        ),
        // Duplicate already-allowed model.
        (
            &[
                "config",
                "allow-model",
                p,
                "--caller-id",
                "persona-a-caller",
                "--allowed-model",
                HAIKU,
            ],
            &["persona-a-caller", HAIKU],
        ),
        // Unknown flag.
        (
            &[
                "config",
                "allow-model",
                p,
                "--caller-id",
                "persona-a-caller",
                "--allowed-model",
                OPUS,
                "--bogus",
                "canary-bogus-val",
            ],
            &["persona-a-caller", OPUS, "canary-bogus-val"],
        ),
    ];

    for (args, canaries) in bad_cases {
        let out = run(args);
        assert!(!out.status.success(), "{args:?} unexpectedly succeeded");
        assert_eq!(
            std::fs::read(&config_path).unwrap(),
            before,
            "{args:?} modified config"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        for canary in *canaries {
            assert!(
                !stderr.contains(canary),
                "{args:?} leaked {canary} on stderr: {stderr}"
            );
            assert!(
                !stdout.contains(canary),
                "{args:?} leaked {canary} on stdout: {stdout}"
            );
        }
    }
}
