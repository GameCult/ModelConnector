# ModelConnector

The connector kit for GameCult minds: one typed, encrypted, replay-safe contract
between a caller that needs a model turn and a daemon that holds the provider
credential, so no project wires its own provider calls.

The connector gates nothing in dollars. It holds the provider credentials and subscription token, lends leases, derives optional per-call micro-USD visibility on receipts, and publishes communal monthly caller/model spend alongside the plan's usage windows (`usage_readout`, `claude_usage_readout` on the lease socket, and `plan_quota` on every lease grant) for the minds to read and decide their own burn. The one usage-derived refusal is the provider's own (`ProviderRejected`), repeated until its reset.

Status: the `model-connector` kit crate and the `model-connector-daemon` crate and `model-connector` binary are live
(`model-connector serve|config|ask|lease run`), with `RouterBackend` serving `ClaudeCodeBackend`,
`MessagesBackend`, and `OpenAiChatBackend`.

## Entry points

Crate `crates/model-connector`:

- `src/contract.rs` - the v5 wire contract (`gamecult.model.*.v5`): `ProviderRequest`, `TransportInvocation`,
  `TransportResult`, `TransportReceipt` (with optional `cost_micro_usd` visibility), the typed `StopReason`, `FailureKind` and `Refusal`,
  `InputItem::ReasoningState` (a provider's opaque reasoning block, replayed by callers
  verbatim via `TransportResult::transcript_items`; the service refuses another provider's
  state in the in-flight tool exchange and drops it from earlier turns),
  and the canonical byte and digest functions that bind a result to its request. Every
  document is named MessagePack with unknown fields refused.
- `src/envelope.rs` - the AES-256-GCM `TransportEnvelope` (binary ciphertext), its
  identity-binding AAD, the length-prefixed framing, and the CultNet carriage: each frame is a
  `cultnet.operation_request.v0` / `operation_response.v0` for service
  `gamecult.model.connector`, operation `invoke` (or `usage_readout`), its `message_id` the
  request id and its payload the base64 of the sealed envelope. `usage_readout` answers a
  `UsageReadout` (`gamecult.model.usage_readout.v2`): communal monthly `CallerModelSpend` rows
  and the backend's plan quota windows, each with utilization, reset, status and age;
  `ConnectorClient::usage_readout` asks.
- `schemas/` - one JSON Schema per v5 document, generated from the types.
- `src/client.rs` - `ConnectorClient`, the one-request caller side.
- `src/price.rs` - pure-integer UTC `PriceRow` (`base` plus ordered `PriceBand` overrides) and
  `TokenRates` cost calculation for non-gating visibility.
- `src/service.rs` (feature `daemon`) - `TransportService`: caller admission, durable
  replay (a retried request is answered byte-identically and the provider runs once),
  per-call `cost_micro_usd` derivation, lock-free `SpendSnapshot` projection,
  in-flight and capacity refusals.
- `src/serve.rs` (feature `daemon`) - `serve()` and `serve_service()`, the loopback accept loops over the
  `ProviderBackend` trait. A connector binary implements `ProviderBackend` for its
  provider and calls `serve()` or `serve_service()`; the kit names no provider.

Crate `crates/model-connector-daemon` (library `model_connector_daemon` and the `model-connector` binary wiring `RouterBackend` to `serve_service()` via `ConnectorConfig`):

- `RouterBackend` is the connector's sole `ProviderBackend` implementation: it routes each configured `ModelRow` in the CultCache `gamecult.model_connector.connector_config.v4`
  document to its configured `ProviderEntry` (`ProviderWire::AnthropicMessages`, `ProviderWire::OpenAiChat`, or
  `ProviderWire::ClaudeCodeCli`), enforces per-model `ModelRow` policies (`upstream`, `efforts`, `unset_effort`,
  `forced_tool_choice`, `output_schema`, `strict_tools`), and isolates `ReasoningState` by provider entry id.
- `ClaudeCodeBackend` serves `ProviderWire::ClaudeCodeCli` (dispatched by `RouterBackend`) by driving the
  unmodified `claude` binary, one child per call, in print stream-json mode with no tools, no MCP
  servers, no settings sources and the system prompt replaced. Tool-less turns only: a request
  with tools or a final tool result is refused before any spawn. A request's output schema goes
  to the CLI as `--json-schema` and the result's structured output is the one assistant text.
- Reasoning state is a session handle (`ClaudeCodeHandle`) authenticated with a connector secret
  and bound to the caller it was minted for; a handle that cannot be proven to match the request
  and its caller re-seeds from the caller's transcript, and every resume forks.
- `MessagesBackend` serves `ProviderWire::AnthropicMessages` (one
  non-streaming `POST /v1/messages` per call: tools, tool calls and results, thinking blocks,
  `cache_control`, and cache read/write usage; optional `x-api-key` credential). `OpenAiChatBackend`
  serves `ProviderWire::OpenAiChat` (non-streaming chat completions with
  `reasoning_content` replay and `Bearer` credential when configured). Neither HTTP wire has a
  plan: `plan_quota` comes only from a `ClaudeCodeCli` meter, and only a config with a `ClaudeCodeCli`
  provider lends token leases.
- `config init` and `config add-model` accept optional per-model pricing flags (`--price-input`,
  `--price-cache-read`, `--price-cache-write`, `--price-output`, and repeated
  `--price-band WEEKDAYS:UTC_HOURS:INPUT:CACHE_READ:CACHE_WRITE:OUTPUT`) populating `ModelRow.price`
  for non-gating receipt and readout visibility only.
- `ProcessPort` is the one OS seam (`StdProcessPort`, unix, kills the child's whole process
  group); `SessionStore` and `StderrSink` are the other ports. `ClaudeCodeConfig` is what the
  binary hands in; the subscription token is read from a systemd credential and reaches the child on a
  pipe, never in an environment (`CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR`). `QuotaCell` keeps the
  plan windows the CLI's `rate_limit_event`s report, served alongside `SpendSnapshot` in `usage_readout`
  and `ClaudeUsageReadout` without taking the `TransportService` lock.

## Asking for one no-tools completion

`model-connector ask` is a caller of a running connector for a Mind's Self run: the prompt is all
of stdin, the answer text is stdout.

```
model-connector ask --caller-id ID --connection-key-file FILE --model MODEL (--system TEXT | --system-file FILE) [--endpoint HOST:PORT] [--effort low|medium|high|max] [--max-output-tokens N] [--timeout-secs N] < prompt > answer
```

Defaults: endpoint `127.0.0.1:4110`, 8192 output tokens, 300 s. The key is read from the file (the
same text the connector reads for the caller; never argv or environment). There is no tools flag,
no working-directory flag and no other endpoint: the request is built by `ProviderRequest::new`
(no tools) and the model child's cwd and environment stay the connector's. Any failure (refused,
over a cap, model not allowed, wrong key or caller, timeout, provider failure, empty answer, empty
stdin) exits nonzero with one `model-connector: <cause>` line on stderr and nothing on stdout;
the line never carries the key, the prompt or the provider's message. Each run uses a fresh request
id. Code: `crates/model-connector-daemon/src/ask.rs`; tests: `crates/model-connector-daemon/tests/ask.rs`.

`model-connector lease run --socket PATH [--ttl-secs N] -- PROGRAM [ARGS...]` acquires a
subscription-token lease on the Unix socket and delivers the token pipe on fd 3 while holding the
socket open until the child exits (`crates/model-connector-daemon/src/lease_run.rs`).

Frame arithmetic is public in `src/envelope.rs`, measured on the carriage frame: `frame_bytes_for_payload(n)` is the frame a
caller payload bound of `n` needs, `payload_bytes_for_frame(frame)` is the largest payload bound
a frame allows, and `MAX_IDENTITY_BYTES` (256) bounds caller ids, request ids and model names.
`serve` refuses a frame/payload pair that violates them (`ServeError::FrameBound` states the frame
needed); the smallest legal frame is `frame_bytes_for_payload(MIN_PAYLOAD_BYTES)`. A request id past
the bound is refused on the wire as `Refusal::Malformed`, the reply echoing the id (the connection is dropped only if that reply cannot fit the frame); `ConnectorClient` refuses such an id locally with `RequestIdTooLong`.

The default feature set compiles contract, envelope and client only. The kit speaks v5
only: a v4 frame gets no answer.

## Verify

```
cargo test --locked --workspace
cargo test --locked --workspace --features model-connector/daemon
```

`crates/model-connector/tests/wire_golden_v5.rs` pins the v5 documents and one sealed carriage
frame to the fixtures in `crates/model-connector/tests/fixtures/wire_v5` (regenerate with
`WIRE_V5_REGENERATE=1`; see the fixtures' README), and
`crates/model-connector/tests/published_schemas.rs` fails when `schemas/` differs from the types
(`MODEL_CONNECTOR_REGENERATE_SCHEMAS=1` rewrites it).

## Provenance and license

AGPL-3.0-only. See `LICENSE`.

The contract, envelope, client, replay service and serve loop were lifted from
[CodexConnector](https://github.com/GameCult/CodexConnector) at fd7cec4, formerly
PolyForm Noncommercial. Its sole copyright holder relicensed the lifted material as
AGPL-3.0-only for this repository.
