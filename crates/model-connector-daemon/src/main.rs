//! The model-connector binary.
//!
//!   model-connector serve --config PATH.cc
//!   model-connector config init PATH.cc --flag value ...
//!   model-connector config add-provider PATH.cc --provider ID --wire KIND ...
//!   model-connector config add-model PATH.cc --model ID --provider ID --upstream NAME ...
//!   model-connector config add-caller PATH.cc --caller-id ID --connection-key-file F ...
//!   model-connector config allow-model PATH.cc --caller-id ID --allowed-model M [--allowed-model M2 ...]
//!   model-connector config add-lease-holder PATH.cc --lease-user U --caller-id ID --provider P --unit NAME --scope per-caller|per-invocation
//!   model-connector config check PATH.cc
//!   model-connector ask --caller-id ID --connection-key-file F --model M (--system TEXT | --system-file F) < prompt
//!   model-connector lease run --socket PATH [--ttl-secs N] -- PROGRAM [ARGS...]
//!
//! `serve` takes its configuration from the typed document alone. The flags of
//! `config init`, `add-provider`, `add-model`, `add-caller`, `allow-model`, and
//! `add-lease-holder` exist only to author that document.
//! No message here echoes a value that was typed or stored; refusals name a field or a flag.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;

use model_connector::{
    CallerConfig, LeaseScope, PriceBand, PriceRow, TokenRates, Weekday, frame_bytes_for_payload,
};
use model_connector_daemon::ask::{self, AskArgs, AskError};
use model_connector_daemon::{
    ConfigError, ConnectorConfig, EffortMap, ForcedToolChoice, LeaseHolderConfig, MIN_SECRET_BYTES,
    ModelRow, OutputSchemaSupport, ProviderEntry, ProviderWire, check_ready, load_config,
    write_config,
};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args.as_slice() {
        ["serve", "--config", path] => serve(path).map(|()| ExitCode::SUCCESS),
        ["config", "init", path, flags @ ..] => init(path, flags).map(|()| ExitCode::SUCCESS),
        ["config", "add-provider", path, flags @ ..] => {
            add_provider(path, flags).map(|()| ExitCode::SUCCESS)
        }
        ["config", "add-model", path, flags @ ..] => {
            add_model(path, flags).map(|()| ExitCode::SUCCESS)
        }
        ["config", "add-caller", path, flags @ ..] => {
            add_caller(path, flags).map(|()| ExitCode::SUCCESS)
        }
        ["config", "allow-model", path, flags @ ..] => {
            allow_model(path, flags).map(|()| ExitCode::SUCCESS)
        }
        ["config", "add-lease-holder", path, flags @ ..] => {
            add_lease_holder(path, flags).map(|()| ExitCode::SUCCESS)
        }
        ["config", "check", path] => check(path).map(|()| ExitCode::SUCCESS),
        ["ask", flags @ ..] => run_ask(flags).map(|()| ExitCode::SUCCESS),
        ["lease", "run", rest @ ..] => run_lease(rest),
        _ => Err(Failure::Usage),
    };
    match result {
        Ok(code) => code,
        Err(failure) => {
            eprintln!("model-connector: {failure}");
            ExitCode::FAILURE
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error(
        "usage: serve --config PATH | config init PATH --flag value ... | config add-provider PATH --flag value ... | config add-model PATH --flag value ... | config add-caller PATH --flag value ... | config allow-model PATH --flag value ... | config add-lease-holder PATH --flag value ... | config check PATH | ask --caller-id ID --connection-key-file FILE --model MODEL (--system TEXT | --system-file FILE) [--endpoint HOST:PORT] [--effort low|medium|high|max] [--max-output-tokens N] [--timeout-secs N] | lease run --socket PATH [--ttl-secs N] -- PROGRAM [ARGS...] (prompt on stdin, answer on stdout) (check reads the credentials from the environment it runs in: run it in the unit's environment)"
    )]
    Usage,
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("flag {0} is missing")]
    Missing(&'static str),
    #[error("flag {0} is malformed")]
    Malformed(&'static str),
    #[error("flag {0} conflicts with --wire")]
    Conflict(&'static str),
    #[error("a flag is unknown, repeated or has no value")]
    Flags,
    #[error("{0}")]
    Ask(#[from] AskError),
    #[cfg(target_os = "linux")]
    #[error("{0}")]
    LeaseRun(#[from] model_connector_daemon::lease_run::LeaseRunError),
}

#[cfg(unix)]
fn serve(path: &str) -> Result<(), Failure> {
    Ok(model_connector_daemon::serve_config(path.as_ref())?)
}

#[cfg(not(unix))]
fn serve(_: &str) -> Result<(), Failure> {
    Err(Failure::Usage)
}

fn check(path: &str) -> Result<(), Failure> {
    let config = load_config(path.as_ref())?;
    check_ready(&config)?;
    println!("model connector configuration is valid and ready to serve");
    println!("providers: {}", config.providers.len());
    println!("models: {}", config.models.len());
    println!("callers: {}", config.callers.len());
    println!("lease_holders: {}", config.lease_holders.len());
    Ok(())
}

const ASK: [&str; 9] = [
    "--endpoint",
    "--caller-id",
    "--connection-key-file",
    "--model",
    "--system",
    "--system-file",
    "--effort",
    "--max-output-tokens",
    "--timeout-secs",
];

/// One no-tools completion: the prompt is all of stdin, the answer is stdout.
fn run_ask(args: &[&str]) -> Result<(), Failure> {
    use std::io::{Read, Write};

    let flags = Flags::parse(args, &[&ASK], &[])?;
    let instructions = match (
        flags.single.get("--system"),
        flags.single.get("--system-file"),
    ) {
        (Some(text), None) => text.clone(),
        (None, Some(path)) => ask::read_system_file(std::path::Path::new(path))?,
        _ => return Err(Failure::Missing("--system or --system-file (exactly one)")),
    };
    let effort = match flags.single.get("--effort").map(String::as_str) {
        None => None,
        Some("low") => Some(model_connector::ReasoningEffort::Low),
        Some("medium") => Some(model_connector::ReasoningEffort::Medium),
        Some("high") => Some(model_connector::ReasoningEffort::High),
        Some("max") => Some(model_connector::ReasoningEffort::Max),
        Some(_) => return Err(Failure::Malformed("--effort")),
    };
    let endpoint = flags
        .single
        .get("--endpoint")
        .map_or(ask::DEFAULT_ENDPOINT, String::as_str)
        .parse()
        .map_err(|_| Failure::Malformed("--endpoint"))?;
    let mut raw = Vec::new();
    std::io::stdin()
        .take(ask::PAYLOAD_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| AskError::StdinRead)?;
    let prompt = String::from_utf8(raw).map_err(|_| AskError::StdinNotText)?;
    let answer = ask::ask(&AskArgs {
        endpoint,
        caller_id: flags.text("--caller-id")?,
        key_file: flags.path("--connection-key-file")?,
        model: flags.text("--model")?,
        instructions,
        effort,
        max_output_tokens: flags.number_or("--max-output-tokens", 8192)?,
        timeout: std::time::Duration::from_secs(flags.number_or("--timeout-secs", 300)?),
        prompt,
    })?;
    let mut out = std::io::stdout();
    out.write_all(answer.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|_| AskError::StdoutWrite.into())
}

/// The flags of one config verb: each single flag at most once, each list
/// flag any number of times.
struct Flags {
    single: BTreeMap<&'static str, String>,
    lists: BTreeMap<&'static str, Vec<String>>,
}

/// The flags that describe one caller, shared by `config init` (which writes
/// the first caller) and `config add-caller`.
const CALLER: [&str; 5] = [
    "--caller-id",
    "--connection-key-file",
    "--connection-key-epoch",
    "--max-concurrent-requests",
    "--max-output-tokens",
];

const INIT: [&str; 8] = [
    "--listen",
    "--replay-store",
    "--max-payload-bytes",
    "--socket-timeout-ms",
    "--lease-socket",
    "--lease-max-ms",
    "--unit",
    "--scope",
];

const PROVIDER: [&str; 18] = [
    "--provider",
    "--wire",
    "--credential",
    "--base-url",
    "--deadline-ms",
    "--max-response-bytes",
    "--claude-binary",
    "--claude-sha256",
    "--work-dir",
    "--config-dir",
    "--prompt-dir",
    "--handle-secret-credential",
    "--handle-secret-file",
    "--instance",
    "--max-line-bytes",
    "--max-total-bytes",
    "--stderr-tail-bytes",
    "--meter-model",
];

const MODEL: [&str; 15] = [
    "--model",
    "--provider",
    "--upstream",
    "--effort-low",
    "--effort-medium",
    "--effort-high",
    "--effort-max",
    "--unset-effort",
    "--forced-tool-choice",
    "--output-schema",
    "--strict-tools",
    "--price-input",
    "--price-cache-read",
    "--price-cache-write",
    "--price-output",
];

const LEASE_HOLDER: [&str; 4] = ["--caller-id", "--provider", "--unit", "--scope"];

#[derive(Clone, Copy)]
enum WireKind {
    AnthropicMessages,
    OpenAiChat,
    ClaudeCodeCli,
}

impl Flags {
    fn parse(
        args: &[&str],
        singles: &[&[&'static str]],
        lists: &[&'static str],
    ) -> Result<Self, Failure> {
        let mut flags = Flags {
            single: BTreeMap::new(),
            lists: BTreeMap::new(),
        };
        let mut args = args.iter();
        while let Some(&name) = args.next() {
            let Some(&value) = args.next() else {
                return Err(Failure::Flags);
            };
            if let Some(list) = lists.iter().find(|known| **known == name) {
                flags
                    .lists
                    .entry(*list)
                    .or_default()
                    .push(value.to_string());
                continue;
            }
            let Some(known) = singles
                .iter()
                .flat_map(|set| set.iter())
                .find(|k| **k == name)
            else {
                return Err(Failure::Flags);
            };
            if flags.single.insert(*known, value.to_string()).is_some() {
                return Err(Failure::Flags);
            }
        }
        Ok(flags)
    }

    fn list(&self, name: &'static str) -> &[String] {
        self.lists.get(name).map_or(&[], Vec::as_slice)
    }

    fn optional_text(&self, name: &'static str) -> Option<String> {
        self.single.get(name).cloned()
    }

    fn text(&self, name: &'static str) -> Result<String, Failure> {
        self.single.get(name).cloned().ok_or(Failure::Missing(name))
    }

    fn path(&self, name: &'static str) -> Result<PathBuf, Failure> {
        self.text(name).map(PathBuf::from)
    }

    fn number<T: std::str::FromStr>(&self, name: &'static str) -> Result<T, Failure> {
        self.text(name)?
            .parse()
            .map_err(|_| Failure::Malformed(name))
    }

    fn reject_any(&self, conflicting: &[&'static str]) -> Result<(), Failure> {
        for &flag in conflicting {
            if self.single.contains_key(flag) || self.lists.contains_key(flag) {
                return Err(Failure::Conflict(flag));
            }
        }
        Ok(())
    }

    fn wire(&self) -> Result<WireKind, Failure> {
        match self.text("--wire")?.as_str() {
            "anthropic-messages" => Ok(WireKind::AnthropicMessages),
            "openai-chat" => Ok(WireKind::OpenAiChat),
            "claude-code-cli" => Ok(WireKind::ClaudeCodeCli),
            _ => Err(Failure::Malformed("--wire")),
        }
    }

    fn forced_tool_choice(&self) -> Result<ForcedToolChoice, Failure> {
        match self.text("--forced-tool-choice")?.as_str() {
            "always" => Ok(ForcedToolChoice::Always),
            "without-thinking" => Ok(ForcedToolChoice::WithoutThinking),
            "never" => Ok(ForcedToolChoice::Never),
            _ => Err(Failure::Malformed("--forced-tool-choice")),
        }
    }

    fn output_schema(&self) -> Result<OutputSchemaSupport, Failure> {
        match self.text("--output-schema")?.as_str() {
            "native" => Ok(OutputSchemaSupport::Native),
            "none" => Ok(OutputSchemaSupport::None),
            _ => Err(Failure::Malformed("--output-schema")),
        }
    }

    fn bool_flag(&self, name: &'static str) -> Result<bool, Failure> {
        match self.text(name)?.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(Failure::Malformed(name)),
        }
    }

    fn provider_entry(&self, provider_id: &str) -> Result<ProviderEntry, Failure> {
        const CLI_ONLY: &[&str] = &[
            "--claude-binary",
            "--claude-sha256",
            "--work-dir",
            "--config-dir",
            "--prompt-dir",
            "--handle-secret-credential",
            "--handle-secret-file",
            "--instance",
            "--max-line-bytes",
            "--max-total-bytes",
            "--stderr-tail-bytes",
            "--meter-model",
        ];
        const HTTP_ONLY: &[&str] = &["--base-url", "--max-response-bytes", "--strict-unsupported"];

        let wire = match self.wire()? {
            WireKind::AnthropicMessages => {
                self.reject_any(CLI_ONLY)?;
                self.reject_any(&["--strict-unsupported"])?;
                ProviderWire::AnthropicMessages {
                    base_url: self.text("--base-url")?,
                    deadline_ms: self.number_or("--deadline-ms", 600_000)?,
                    max_response_bytes: self.number_or("--max-response-bytes", 64 << 20)?,
                }
            }
            WireKind::OpenAiChat => {
                self.reject_any(CLI_ONLY)?;
                ProviderWire::OpenAiChat {
                    base_url: self.text("--base-url")?,
                    strict_unsupported: self.list("--strict-unsupported").to_vec(),
                    deadline_ms: self.number_or("--deadline-ms", 600_000)?,
                    max_response_bytes: self.number_or("--max-response-bytes", 64 << 20)?,
                }
            }
            WireKind::ClaudeCodeCli => {
                self.reject_any(HTTP_ONLY)?;
                ProviderWire::ClaudeCodeCli {
                    binary: self.path("--claude-binary")?,
                    binary_sha256: sha256(&self.text("--claude-sha256")?)
                        .ok_or(Failure::Malformed("--claude-sha256"))?,
                    work_dir: self.path("--work-dir")?,
                    config_dir: self.path("--config-dir")?,
                    prompt_dir: self.path("--prompt-dir")?,
                    handle_secret_credential: self.text("--handle-secret-credential")?,
                    instance: self.text("--instance")?,
                    deadline_ms: self.number_or("--deadline-ms", 600_000)?,
                    max_line_bytes: self.number_or("--max-line-bytes", 4 << 20)?,
                    max_total_bytes: self.number_or("--max-total-bytes", 64 << 20)?,
                    stderr_tail_bytes: self.number_or("--stderr-tail-bytes", 8192)?,
                    meter_model: self.optional_text("--meter-model"),
                }
            }
        };
        Ok(ProviderEntry {
            id: provider_id.to_string(),
            credential: self.optional_text("--credential"),
            wire,
        })
    }

    fn model_row(&self, provider_id: &str) -> Result<ModelRow, Failure> {
        const PRICE_RATES: [&str; 4] = [
            "--price-input",
            "--price-cache-read",
            "--price-cache-write",
            "--price-output",
        ];
        let raw_bands = self.list("--price-band");
        let has_price = PRICE_RATES
            .iter()
            .any(|flag| self.single.contains_key(flag))
            || !raw_bands.is_empty();
        let price = if has_price {
            let base = TokenRates {
                input: self.number("--price-input")?,
                cache_read: self.number("--price-cache-read")?,
                cache_write: self.number("--price-cache-write")?,
                output: self.number("--price-output")?,
            };
            let bands = raw_bands
                .iter()
                .map(|raw| parse_price_band(raw))
                .collect::<Result<Vec<_>, _>>()?;
            Some(PriceRow { base, bands })
        } else {
            None
        };
        Ok(ModelRow {
            id: self.text("--model")?,
            provider: provider_id.to_string(),
            upstream: self.text("--upstream")?,
            efforts: EffortMap {
                low: self.optional_text("--effort-low"),
                medium: self.optional_text("--effort-medium"),
                high: self.optional_text("--effort-high"),
                max: self.optional_text("--effort-max"),
            },
            unset_effort: self.optional_text("--unset-effort"),
            forced_tool_choice: self.forced_tool_choice()?,
            output_schema: self.output_schema()?,
            strict_tools: self.bool_flag("--strict-tools")?,
            price,
        })
    }

    /// The exclusivity scope a leasing account holds: `per-caller` or `per-invocation`.
    fn scope(&self) -> Result<LeaseScope, Failure> {
        match self.text("--scope")?.as_str() {
            "per-caller" => Ok(LeaseScope::PerCaller),
            "per-invocation" => Ok(LeaseScope::PerInvocation),
            _ => Err(Failure::Malformed("--scope")),
        }
    }

    fn number_or<T: std::str::FromStr>(
        &self,
        name: &'static str,
        default: T,
    ) -> Result<T, Failure> {
        match self.single.get(name) {
            None => Ok(default),
            Some(text) => text.parse().map_err(|_| Failure::Malformed(name)),
        }
    }

    /// The caller these flags describe. Its payload bound comes from
    /// `--max-payload-bytes` when the verb takes one.
    fn caller(&self) -> Result<CallerConfig, Failure> {
        Ok(CallerConfig {
            caller_runtime_id: self.text("--caller-id")?,
            connection_key_file: self.path("--connection-key-file")?,
            connection_key_epoch: self.number("--connection-key-epoch")?,
            allowed_models: self.list("--allowed-model").to_vec(),
            max_concurrent_requests: self.number_or("--max-concurrent-requests", 4)?,
            max_payload_bytes: self.number_or("--max-payload-bytes", 1 << 20)?,
            max_output_tokens: self.number_or("--max-output-tokens", 32_768)?,
        })
    }
}

fn parse_weekday(raw: &str) -> Option<Weekday> {
    if raw.eq_ignore_ascii_case("mon") {
        Some(Weekday::Mon)
    } else if raw.eq_ignore_ascii_case("tue") {
        Some(Weekday::Tue)
    } else if raw.eq_ignore_ascii_case("wed") {
        Some(Weekday::Wed)
    } else if raw.eq_ignore_ascii_case("thu") {
        Some(Weekday::Thu)
    } else if raw.eq_ignore_ascii_case("fri") {
        Some(Weekday::Fri)
    } else if raw.eq_ignore_ascii_case("sat") {
        Some(Weekday::Sat)
    } else if raw.eq_ignore_ascii_case("sun") {
        Some(Weekday::Sun)
    } else {
        None
    }
}

fn parse_price_band(raw: &str) -> Result<PriceBand, Failure> {
    let parts: Vec<&str> = raw.split(':').collect();
    let [
        days_raw,
        hours_raw,
        input_raw,
        cache_read_raw,
        cache_write_raw,
        output_raw,
    ] = parts.as_slice()
    else {
        return Err(Failure::Malformed("--price-band"));
    };
    let weekdays = days_raw
        .split(',')
        .map(|day| parse_weekday(day).ok_or(Failure::Malformed("--price-band")))
        .collect::<Result<Vec<_>, _>>()?;
    let utc_hours = hours_raw
        .split(',')
        .map(|hour| {
            hour.parse::<u8>()
                .map_err(|_| Failure::Malformed("--price-band"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let rates = TokenRates {
        input: input_raw
            .parse::<u64>()
            .map_err(|_| Failure::Malformed("--price-band"))?,
        cache_read: cache_read_raw
            .parse::<u64>()
            .map_err(|_| Failure::Malformed("--price-band"))?,
        cache_write: cache_write_raw
            .parse::<u64>()
            .map_err(|_| Failure::Malformed("--price-band"))?,
        output: output_raw
            .parse::<u64>()
            .map_err(|_| Failure::Malformed("--price-band"))?,
    };
    Ok(PriceBand {
        weekdays,
        utc_hours,
        rates,
    })
}

fn sha256(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 || !hex.is_ascii() {
        return None;
    }
    let mut digest = [0_u8; 32];
    for (byte, pair) in digest.iter_mut().zip(hex.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(digest)
}

/// Writes 32 random bytes as 64 hex characters, mode 0600, unless the file is
/// already there: the secret is never read back or shown, and a file that
/// exists is the secret handles already depend on, so it is kept as it is when
/// it is a regular file, mode 0600, owned by this user and at least
/// `MIN_SECRET_BYTES` long, and refused untouched otherwise.
#[cfg(unix)]
fn ensure_secret_file(path: &std::path::Path) -> Result<(), Failure> {
    use std::io::{Read, Write};
    use std::os::unix::fs::OpenOptionsExt;

    if !path.is_absolute() {
        return Err(Failure::Malformed("--handle-secret-file"));
    }
    let mut file = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(file) => file,
        Err(_) => return existing_secret_is_usable(path),
    };
    let mut bytes = [0_u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut random| random.read_exact(&mut bytes))
        .map_err(|_| Failure::Malformed("--handle-secret-file"))?;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    file.write_all(hex.as_bytes())
        .map_err(|_| Failure::Malformed("--handle-secret-file"))
}

/// An existing secret file is accepted only as the connector would use it: not
/// a link, a regular file, readable by no one else, ours and long enough.
#[cfg(unix)]
fn existing_secret_is_usable(path: &std::path::Path) -> Result<(), Failure> {
    let metadata =
        std::fs::symlink_metadata(path).map_err(|_| Failure::Malformed("--handle-secret-file"))?;
    // SAFETY: geteuid has no preconditions and cannot fail.
    let uid = unsafe { libc::geteuid() };
    if secret_file_usable(&metadata, uid) {
        Ok(())
    } else {
        Err(Failure::Malformed("--handle-secret-file"))
    }
}

#[cfg(unix)]
fn secret_file_usable(metadata: &std::fs::Metadata, uid: u32) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    metadata.is_file()
        && metadata.permissions().mode() & 0o7777 == 0o600
        && metadata.uid() == uid
        && metadata.len() >= MIN_SECRET_BYTES as u64
}

#[cfg(not(unix))]
fn ensure_secret_file(_: &std::path::Path) -> Result<(), Failure> {
    Err(Failure::Usage)
}

fn init(path: &str, args: &[&str]) -> Result<(), Failure> {
    let flags = Flags::parse(
        args,
        &[&INIT, &PROVIDER, &MODEL, &CALLER],
        &[
            "--allowed-model",
            "--lease-user",
            "--strict-unsupported",
            "--price-band",
        ],
    )?;
    let provider_id = flags.text("--provider")?;
    let provider = flags.provider_entry(&provider_id)?;
    let model = flags.model_row(&provider_id)?;
    let first = flags.caller()?;
    let lease_holders = flags
        .list("--lease-user")
        .iter()
        .map(|unix_user| {
            Ok(LeaseHolderConfig {
                unix_user: unix_user.clone(),
                caller_id: first.caller_runtime_id.clone(),
                provider: provider_id.clone(),
                unit: flags.text("--unit")?,
                scope: flags.scope()?,
            })
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let secret_file = matches!(provider.wire, ProviderWire::ClaudeCodeCli { .. })
        .then(|| flags.single.get("--handle-secret-file").map(PathBuf::from))
        .flatten();
    let config = ConnectorConfig {
        listen: flags.text("--listen")?,
        replay_store: flags.path("--replay-store")?,
        max_frame_bytes: frame_bytes_for_payload(first.max_payload_bytes),
        max_connections: first.max_concurrent_requests.max(8),
        socket_timeout_ms: flags.number_or("--socket-timeout-ms", 10_000)?,
        max_expiry_skew_ms: 300_000,
        providers: vec![provider],
        models: vec![model],
        callers: vec![first],
        lease_socket: flags.single.get("--lease-socket").map(PathBuf::from),
        lease_holders,
        lease_max_ms: flags.number_or("--lease-max-ms", 3_600_000)?,
    };
    // Validate before the secret file exists: a refused document leaves nothing.
    config.validate()?;
    if let Some(secret_file) = secret_file {
        ensure_secret_file(&secret_file)?;
    }
    write_config(path.as_ref(), &config)?;
    Ok(())
}

/// Appends one provider entry to an existing document.
fn add_provider(path: &str, args: &[&str]) -> Result<(), Failure> {
    let flags = Flags::parse(args, &[&PROVIDER], &["--strict-unsupported"])?;
    let provider_id = flags.text("--provider")?;
    let provider = flags.provider_entry(&provider_id)?;
    let secret_file = matches!(provider.wire, ProviderWire::ClaudeCodeCli { .. })
        .then(|| flags.single.get("--handle-secret-file").map(PathBuf::from))
        .flatten();
    let mut config = load_config(path.as_ref())?;
    config.providers.push(provider);
    config.validate()?;
    if let Some(secret_file) = secret_file {
        ensure_secret_file(&secret_file)?;
    }
    write_config(path.as_ref(), &config)?;
    Ok(())
}

/// Appends one model row to an existing document.
fn add_model(path: &str, args: &[&str]) -> Result<(), Failure> {
    let flags = Flags::parse(args, &[&MODEL], &["--price-band"])?;
    let provider_id = flags.text("--provider")?;
    let model = flags.model_row(&provider_id)?;
    let mut config = load_config(path.as_ref())?;
    config.models.push(model);
    write_config(path.as_ref(), &config)?;
    Ok(())
}

/// Appends one caller to an existing document. The serve limits grow to carry
/// it: the frame to its payload bound, the connections to every caller's slots.
fn add_caller(path: &str, args: &[&str]) -> Result<(), Failure> {
    let flags = Flags::parse(
        args,
        &[&CALLER, &["--max-payload-bytes"]],
        &["--allowed-model"],
    )?;
    let caller = flags.caller()?;
    let mut config = load_config(path.as_ref())?;
    config.max_frame_bytes = config
        .max_frame_bytes
        .max(frame_bytes_for_payload(caller.max_payload_bytes));
    config.callers.push(caller);
    let slots: usize = config
        .callers
        .iter()
        .map(|caller| caller.max_concurrent_requests)
        .sum();
    config.max_connections = config.max_connections.max(slots);
    write_config(path.as_ref(), &config)?;
    Ok(())
}

/// Grants one or more configured models to an existing caller.
fn allow_model(path: &str, args: &[&str]) -> Result<(), Failure> {
    let flags = Flags::parse(args, &[&["--caller-id"]], &["--allowed-model"])?;
    let caller_id = flags.text("--caller-id")?;
    let models = flags.list("--allowed-model");
    if models.is_empty() {
        return Err(Failure::Missing("--allowed-model"));
    }
    let mut config = load_config(path.as_ref())?;
    let Some(caller) = config
        .callers
        .iter_mut()
        .find(|caller| caller.caller_runtime_id == caller_id)
    else {
        return Err(Failure::Malformed("--caller-id"));
    };
    caller.allowed_models.extend_from_slice(models);
    write_config(path.as_ref(), &config)?;
    Ok(())
}

/// Appends one lease holder to an existing document that lends a token.
fn add_lease_holder(path: &str, args: &[&str]) -> Result<(), Failure> {
    let flags = Flags::parse(args, &[&LEASE_HOLDER, &["--lease-user"]], &[])?;
    let mut config = load_config(path.as_ref())?;
    config.lease_holders.push(LeaseHolderConfig {
        unix_user: flags.text("--lease-user")?,
        caller_id: flags.text("--caller-id")?,
        provider: flags.text("--provider")?,
        unit: flags.text("--unit")?,
        scope: flags.scope()?,
    });
    write_config(path.as_ref(), &config)?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn run_lease(args: &[&str]) -> Result<ExitCode, Failure> {
    use std::os::unix::process::ExitStatusExt;
    use std::time::Duration;

    use model_connector_daemon::lease_run::{DEFAULT_TTL_SECS, LeaseRunArgs, lease_run};

    let Some(sep) = args.iter().position(|arg| *arg == "--") else {
        return Err(Failure::Usage);
    };
    let (flag_args, cmd_args) = (&args[..sep], &args[sep + 1..]);
    let Some((&program, program_args)) = cmd_args.split_first() else {
        return Err(Failure::Usage);
    };
    if program.is_empty() {
        return Err(Failure::Usage);
    }
    let flags = Flags::parse(flag_args, &[&["--socket", "--ttl-secs"]], &[])?;
    let socket = flags.path("--socket")?;
    let ttl_secs: u64 = flags.number_or("--ttl-secs", DEFAULT_TTL_SECS)?;
    if ttl_secs == 0 {
        return Err(Failure::Malformed("--ttl-secs"));
    }
    let status = lease_run(&LeaseRunArgs {
        socket,
        ttl: Duration::from_secs(ttl_secs),
        program: program.to_string(),
        args: program_args.iter().map(|arg| (*arg).to_string()).collect(),
    })?;
    let code = status
        .code()
        .or_else(|| status.signal().map(|signal| 128 + signal))
        .unwrap_or(1);
    Ok(ExitCode::from(u8::try_from(code).unwrap_or(1)))
}

#[cfg(not(target_os = "linux"))]
fn run_lease(_: &[&str]) -> Result<ExitCode, Failure> {
    Err(Failure::Usage)
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    use super::*;

    #[test]
    fn a_secret_file_owned_by_someone_else_is_not_usable() {
        let dir = std::env::temp_dir().join(format!("model-connector-main-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("handle.secret");
        std::fs::write(&path, "k".repeat(64)).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        let owner = metadata.uid();
        assert!(secret_file_usable(&metadata, owner));
        assert!(!secret_file_usable(&metadata, owner.wrapping_add(1)));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
