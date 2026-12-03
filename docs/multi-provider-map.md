# Multi-provider connector: cut map

Imagination pass `multi-provider-map`, 2026-12-03, against ModelConnector main `898779f`.
Revision 2, 2026-12-03: Q1 and Q4 are ruled, the subscription route becomes a provider entry,
an inventory and slimming cut is added, and Q8 is new. This is a map, not an adopted plan.
The forks in "Open questions" are open until ruled.

## Directions in force

- Operator, relayed by Weksa's Self, decides direction: "We have a single point pluggable provider
  abstraction in the ModelConnector, no? Why would we throw out any provider? We want to share our
  work, after all, and let people bring their own keys." Every provider is a table entry. Nothing
  is thrown out.
- Operator, earlier, decides direction: inference for our own lanes moves to the cheapest
  provider, probably DeepSeek. The cheapest provider is only what our lanes point at. The
  Anthropic credit is gone.
- Operator, relayed by the coordinator on 2026-12-03, rules out a separate BYOK design: "No need
  to overthink the BYOK thing right now. We're bringing our own key when we run our own harness
  code on Yggdrasil, whether that's through Ghostlight or Eureka. Other people can run our
  harnesses and our connector, we're not including our API keys in the repo". So BYOK is not a
  new authority. Whoever deploys the connector supplies its provider keys as that deployment's
  own credentials. The repo and its defaults carry no key, no GameCult endpoint and no GameCult
  model choice.
- `eureka-substrate:ruling:operator-provider-portable-connector`: callers reach providers only
  through the typed connector. A new backend sits behind the same contract, and no caller code
  changes.
- `eureka-body:ruling:connector-opaque-state-item`: reasoning state is one opaque transcript item
  `{provider, model, bytes}`. Callers replay it and never inspect it.
- Operator, relayed by the coordinator on 2026-12-03, rules Q1: "don't remove the sub route,
  it's a useful thing for the connector to be able to do. Remember, again, we're not just
  building for our immediate needs. That being said 5800 lines is a bit much for that". The
  subscription CLI route stays as an ordinary provider entry, slimmed to what a stranger
  deploying it with their own subscription needs (Cut 0, Q8).
- Operator, relayed by the coordinator on 2026-12-03, rules Q4: "on spending, provider's own
  limit is fine. We want connector usage to be visible, but it's up to the caller to monitor
  quota." The provider's own limit is the only governor. Each call's cost is computed from the
  model table and shown; the connector gates nothing on it (Cut 5). Soul finding
  `mb-spend-unbounded` closes by this ruling, not by a cap.
- `eureka-body:ruling:tear-out-dollar-metering` (Operator, 2026-10-31): "no dollar figure can
  refuse, delay or bill anything". The Q4 ruling keeps this: costs become visible and stay
  powerless.
- `eureka-body:ruling:connector-owner` (Defaulted, 2026-10-02) chose one kit and several
  daemons, and did not adopt LiteLLM. The operator's new direction ("single point pluggable
  provider abstraction") replaces "several daemons" with one daemon and many entries. Its
  LiteLLM rejection still holds, and Weksa agrees (point 4 below).

## What the code says that the brief did not

1. **No spend ledger exists.** The ledger, price table and ceilings were removed by
   `tear-out-dollar-metering` (commit `06a47bb`). `tests/config_document.rs` refuses a
   "dollar-era" document. On the API-key path, Soul finding
   `eureka-body:finding:cut-connector-messages-backend.s1.mb-spend-unbounded` is still in force:
   a key's spend has no bound in the connector. "The connector stays the only spend ledger"
   therefore means "the connector stays the only place a ledger could live". Q4 (ruled) makes
   it a visible record with no power to refuse.
2. **The deepest Anthropic-only point is in the kit, not in `messages.rs`.**
   `TransportService` holds one `provider: String`, which `serve` takes from
   `ProviderBackend::provider()`
   (`model-connector/src/service.rs` ~230, `serve.rs` 35, 167). That one tag decides which
   reasoning state is foreign (`partition_reasoning`, service.rs ~730) and which tag every
   receipt must carry (`admits_result`, ~635). With DeepSeek and Anthropic behind one service,
   a DeepSeek `reasoning_content` would pass as "own" state on an Anthropic call. The tag must
   become per-model.
3. **There is a second family-name table.** `rejects_forced_tool_choice` (`messages.rs` ~62) is
   a hand-kept list of `claude-*` bases. It becomes a model-table column.
4. **The auth mode reaches further than one flag.** `ClaudeAuth` is the backend switch in
   `serve_config_with`, it gates leases in `validate_leases`, and it picks the readiness path.
   `token_credential` holds either the OAuth token or the key.
5. **DeepSeek facts have moved since Weksa's notes** (all read 2026-12-03):
   - Models are `deepseek-flash` (V4.1-Flash-1017) and `deepseek-v4-pro`. Both have a 1M
     context and 384K max output. Prices are banded: peak hours (01:00-04:00 and 06:00-10:00
     UTC, Mon-Fri) cost twice the off-peak rate.
     https://api-docs.deepseek.com/quick_start/pricing
   - Strict tool mode needs base URL `https://api.deepseek.com/beta` and `"strict": true` on
     every function. It **documents `pattern` and `format` as supported**. `minLength`,
     `maxLength`, `minItems` and `maxItems` are unsupported. Every object needs
     `additionalProperties: false` and every property listed in `required`.
     https://api-docs.deepseek.com/guides/tool_calls
   - `response_format` takes only `text` or `json_object`. There is **no `json_schema`**.
     https://api-docs.deepseek.com/guides/json_mode,
     https://api-docs.deepseek.com/api/create-chat-completion
   - Thinking is on by default at effort `high`. `reasoning_effort` takes `none|low|high|max`,
     and `medium` maps to `high`. `tool_choice` `required` or a named function returns 400 in
     thinking mode. With tools present, `reasoning_content` from earlier turns "must be fully
     passed back", or the API answers 400.
     https://api-docs.deepseek.com/guides/thinking_mode
   - Usage has `prompt_cache_hit_tokens` and `prompt_cache_miss_tokens`, and also the OpenAI
     names `prompt_tokens_details.cached_tokens` and
     `completion_tokens_details.reasoning_tokens`. `finish_reason` adds
     `insufficient_system_resource` and `aborted`.
   - `GET /user/balance` reports `is_available` and balances per currency.
     https://api-docs.deepseek.com/api/get-user-balance
6. **Ghostlight's lowering cannot move as written.** `lower_request`
   (`Ghostlight/crates/ghostlight/src/local_inference.rs` ~331) emits one assistant message per
   tool call and refuses any `ReasoningState`. Parallel calls from one turn have to share one
   assistant message, and DeepSeek's `reasoning_content` has to ride on that message. It also
   appends `/v1/chat/completions` to the base URL. Gemini's OpenAI-compatible base already
   carries its version (`https://generativelanguage.googleapis.com/v1beta/openai/`), so the
   connector should append `/chat/completions` only and the base URL should name the version.
   https://aistudio.google.com/docs/openai
7. **OpenAI and Gemini facts.**
   - OpenAI Chat Completions: `reasoning_effort` takes
     `none|minimal|low|medium|high|xhigh|max`, and not every model accepts every value.
     `max_completion_tokens` replaces the deprecated `max_tokens`, which o-series models
     reject. Usage has `prompt_tokens_details.cached_tokens` and
     `completion_tokens_details.reasoning_tokens`. No reasoning text comes back.
     https://developers.openai.com/api/reference/resources/chat
   - OpenAI strict structured outputs support `pattern`, `format`, numeric bounds, `minItems` and
     `maxItems`. They require `additionalProperties: false` and every field in `required`. A
     root `anyOf` and `allOf`/`not`/`if` are unsupported. `minLength` and `maxLength` are not in
     the supported list.
     https://developers.openai.com/api/docs/guides/structured-outputs
   - Gemini (OpenAI-compatible, beta): `reasoning_effort` maps to a thinking level or budget per
     model family. `max` is not accepted. Thinking cannot be turned off on Gemini 3 or 4.
     Function calls carry `tool_calls[].extra_content.google.thought_signature`. Replayed history
     without it is answered 400 ("Function call is missing a thought_signature"). That is
     documented on the Gemini forum and in client bug reports, not on the compatibility page:
     https://discuss.ai.google.dev/t/openai-api-compatibility-broken-due-to-thought-signature-on-gemini-3-pro-preview/109823,
     https://forum.inductiveautomation.com/t/catalyst-gemini-3-x-via-openai-compatible-provider-tool-calls-fail-with-missing-thought-signature-400/117979.
     Structured output is supported through `response_format` (the page shows SDK `parse` only).
     The page does not document a cached-token usage field.
8. **The provider's own refusal is service-wide.** `provider_rejects` (`service.rs` ~107, used
   ~451) refuses every new request while any plan window reports a rejection. With a
   subscription entry beside DeepSeek, an exhausted plan would refuse the DeepSeek lanes too.
   The refusal has to apply only to the models routed to the provider whose plan it is (Cut 1).
9. **Cost on the receipt is a contract change.** `TransportReceipt` and `Usage` are
   `deny_unknown_fields` v4 documents, and the kit speaks v4 only. A cost field means a v5
   contract and a coordinated kit-rev bump in every caller: Ghostlight, and the Huginn and
   Bifrost Persona path. Callers' code does not change, because they can ignore the field. Their
   dependency pin does. The usage readout likewise becomes `usage_readout.v2` (Cut 5).

## Pre-implementation statement

- **Objective.** Any deployment names its own providers, models and keys in its config. Our
  Yggdrasil deployment points its lanes at DeepSeek. Callers keep the v4 contract unchanged.
- **Current mechanism.** One document picks one backend for the whole connector by `auth`. The
  kit service carries that backend's single provider tag. Model ids must look like `claude-*`.
  The Messages backend posts to a constant Anthropic origin.
- **Invariants.**
  - The connector is the only holder of provider keys.
  - Callers never see or branch on the provider.
  - Reasoning state reaches only the provider that made it.
  - A request is answered byte-identically on replay.
  - Nothing in the repo or its defaults names a key, a GameCult endpoint or a GameCult model
    choice.
  - A redirect never carries a key.
- **Intended change.**
  - A typed provider and model table owns routing.
  - The kit derives the provider tag per model.
  - One backend serves each wire format.
  - The auth switch, the `claude-` id shape and the forced-tool-choice family list are deleted
    and become table data.
- **Cut line.** In every case: `ClaudeAuth`, `MODEL_PREFIX`, `has_model_id_form`,
  `rejects_forced_tool_choice`, the `ENDPOINT` const and `ProviderBackend::provider()`. If Q8
  rules leases and the meter out: about 3,700 lines of the subscription route (Cut 0 inventory).
- **Subtraction budget.** New code: `openai_chat.rs` at about the size of `messages.rs` (650
  lines), and Cut 5's price rows and spend totals. Against it: two code tables, the auth switch,
  the lease and meter groups if Q8 rules them out, and Ghostlight's `local_inference.rs` (2,270
  lines with tests) with its prefix router. Across the two repos the change is net subtractive.

## Target shape

### Config document

The document gets a new type id, `gamecult.model_connector.connector_config.v3`. A v2 document
is refused at load, as v2 refused the dollar era, and the installer authors the document again.

```
providers: [ProviderEntry]
  id           provider tag; also the ReasoningState.provider and receipt tag ("deepseek")
  credential   Option<systemd credential name>: an API key, or for ClaudeCodeCli the
               subscription's OAuth token; None only for a loopback HTTP base_url
  wire         one of:
    AnthropicMessages { base_url }
    OpenAiChat        { base_url, strict_unsupported: [JSON Schema keyword] }   // Q6
    ClaudeCodeCli     { binary, binary_sha256, work_dir, config_dir, prompt_dir,
                        handle_secret_credential, instance, child limits }
               base_url: https://... including any version path; http only to loopback.
               At most one ClaudeCodeCli entry per document (see Cut 1: one plan per
               deployment keeps the usage readout's plan windows unambiguous).

models: [ModelRow]
  id                  what a caller names in ProviderRequest.model and allowed_models
  provider            ProviderEntry.id
  upstream            the provider's own model name sent on the wire
  efforts             {low, medium, high, max} -> Option<wire value>; unmapped = refused
  unset_effort        Option<wire value> sent when the request names none (see Q7)
  forced_tool_choice  Always | WithoutThinking | Never
  output_schema       Native | None                 // see Q5
  strict_tools        bool                          // OpenAiChat: tools sent "strict": true
  price               Option<PriceRow>              // Cut 5; shown, never a governor

PriceRow
  base     {input, cache_read, cache_write, output}  micro-USD per million tokens
  bands    [{weekdays, utc_hours, rates}]            first match at the call's UTC hour wins,
                                                     else base (DeepSeek: base = off-peak,
                                                     one band = Mon-Fri 01-04 and 06-10 at peak)

callers: [CallerConfig]   unchanged; every allowed_models entry must be a ModelRow.id
listen, replay_store, serve and socket bounds   unchanged
```

ClaudeCodeCli rows: `upstream` is the claude model name, `efforts` map to `--effort` values,
`forced_tool_choice = Never` (the route is tool-less), and `output_schema = Native`
(`--json-schema`). `price` is usually absent, because a subscription has no per-token price.
The plan windows are its visible usage.

Nothing in the table has a default. `config init` takes the providers and models as flags, or
`config add-provider` and `config add-model` verbs, and refuses a document with no provider. No
base URL, model or credential name is compiled into the binary. The installer in gamecult-ops
holds our values. Two pieces stay as test fixtures only: the hard-coded `ENDPOINT` and the
`claude-` id shape.

### Code

```
crates/model-connector (kit)
  service.rs   TransportService::open(store, routes: ProviderRoutes, admissions, skew)
               ProviderRoutes: model id -> provider tag; tag derived per invocation
               partition_reasoning(request, tag_of(request.model)); admits_result compares
               the receipt to that same derived tag
               provider_rejects applies only to invocations routed to the plan's owner tag
  serve.rs     ProviderBackend loses provider(); plan_quota names its owner tag;
               serve takes ProviderRoutes
crates/<daemon> (claude-connector today; Q2)
  config.rs / daemon.rs   v3 document, validation, readiness per provider entry
  router.rs    the one ProviderBackend: model row -> provider entry -> wire backend;
               rewrites model to upstream for the wire, keeps the caller id everywhere else
  credential.rs  TokenSource and CredentialTokenSource, moved out of backend.rs
  messages.rs  parameterised by (base_url, credential); no ENDPOINT const
  openai_chat.rs  new
  cli/         the subscription route as one wire: backend, handle, launch, process,
               stream, quota (Cut 0 decides what else stays)
  ask.rs       unchanged
```

### `openai_chat.rs`

- **Request.**
  - `system` comes from the instructions.
  - Consecutive assistant-side items (text, tool calls, reasoning state) form **one** assistant
    message. Its `tool_calls` are in order, and any captured fields are restored onto it.
  - Tool results become `role: tool` messages.
  - Tools carry `"strict": strict_tools`.
  - `parallel_tool_calls` is sent when tools are present.
  - `Required` becomes `tool_choice: "required"`, gated by `forced_tool_choice`.
  - Effort is set from the row's `efforts` and `unset_effort`.
  - An output schema becomes `response_format: {type: json_schema, json_schema: {name, schema,
    strict: true}}` when `output_schema = Native`, and is refused before sending when `None`.
- **Reasoning state is captured generically, not by vendor.** The provider's own non-standard
  fields are captured from the assistant message (`reasoning_content`) and from each tool call
  (`extra_content`). They come back as one `ReasoningState`, tagged with the provider entry id,
  whose bytes are `{"message": {...captured message fields}, "tool_calls": {call_id:
  {...captured call fields}}}`. On replay they are restored onto the same message and calls.
  Because the kit drops other providers' state, a field only ever returns to the provider that
  sent it. This covers DeepSeek `reasoning_content` and Gemini `thought_signature` without a
  dialect switch.
- **Usage.**
  - `cache_read` is `prompt_tokens_details.cached_tokens`, or `prompt_cache_hit_tokens` when
    absent.
  - `input` is `prompt_tokens - cache_read`.
  - `cache_write` is 0.
  - `output` is `completion_tokens`.
  - `reasoning` is `completion_tokens_details.reasoning_tokens`.
- **Stop reasons.**
  - `stop` becomes `EndTurn`, `tool_calls` becomes `ToolUse`, `length` becomes
    `MaxOutputTokens`, and `content_filter` becomes `Refusal`.
  - `insufficient_system_resource` becomes the failure `Unavailable`, and `aborted` becomes the
    failure `Provider`.
- **Failures.** The status map is the same as `messages.rs`. A 402 or a spent balance becomes
  `Authentication`.
- **Transport.** No redirects and no environment proxy. These are carried over from both
  existing clients.

## Authority map

- **Owner.** The connector's v3 document owns which providers exist, where they live, which key
  each uses, and what each caller-facing model id means. The router is its only reader on the
  request path.
- **Inputs.** The router reads the request's `model` and the document's model and provider rows.
  A wire backend reads only its provider entry and the request with `model` rewritten to
  `upstream`.
- **Outputs.** One `TransportResult` per call, whose receipt carries the provider entry's id as
  its tag. The kit gets one `ProviderRoutes` derived from the document at serve start.
- **Derived state.** The kit's provider tag is no longer an owner: it is derived from
  `ProviderRoutes[request.model]`. `allowed_models` checks are membership in the model table.
  `ReasoningState.model` stays the caller-facing id, and the upstream name appears only on the
  wire.
- **Forbidden writers. After the cuts, these must not decide:**
  - `ProviderBackend::provider()`, which is deleted.
  - `ClaudeAuth` and `validate_leases`'s auth gate, which are deleted. The CLI route is chosen
    per model by the table, never per connector.
  - The service-wide `provider_rejects`, which becomes per-route.
  - Any cost figure, as a refusal, delay or retry input (Q4 ruling).
  - `has_model_id_form` and `MODEL_PREFIX`, which are deleted.
  - `rejects_forced_tool_choice`, which is deleted and replaced by the column.
  - `messages::ENDPOINT`, which is deleted; tests pass a loopback base URL.
  - Ghostlight's `names_connector_model` and prefix routing (`open_inference`), which are
    Weksa's to delete.
  - Any installer default that names a GameCult value inside the binary.
- **Shared paths.** `serve`, `config check` and `config init` validate through one
  `validate()`, and readiness checks every provider entry's credential. The replay path answers
  recorded results without consulting the table, so a table edit never changes a recorded
  answer.
- **Spend totals.** These are derived, notification-only state. They are written in the same
  replay-store transaction that records a result, so a replayed answer is never counted twice.
  They are read only by the usage readout.
- **Deletion line.** Cut 0's slimming (as Q8 rules) and the deletions in Cuts 1-2 land before
  `openai_chat.rs` exists.

## Cuts

Each cut is one Hands pass on a branch off forge main. Builds and tests run on Yggdrasil:
`cargo test --locked --workspace` and `cargo test --locked --workspace --features
model-connector/daemon`, scoped to the touched crate where possible.

### Cut 0: inventory and slim the subscription route (Q1 ruled; deletions as Q8 rules)

The route stays. The question is how much of it a stranger running it on their own
subscription needs. The earlier "about 5,800 lines" undercounted. Measured at `898779f`, the
route is about 8,330 lines: about 2,980 of code and about 5,350 of tests, plus about 200 lines
of lease wiring in `daemon.rs`, `main.rs` and the kit's `service.rs`. "Code" below is each file
above its test module. Tests are the inline test module plus the external test files.

| Group | Files (code + tests) | Invariant it protects | Needed by a stranger's route? |
|---|---|---|---|
| Child seam | `process.rs` (284 + 78) | One child per call, never retried. The child's whole process group dies with the call. Output reads are bounded by line, total and deadline. Stderr is kept only as a size. | **Yes.** Without it a hung or chatty CLI can pin the daemon or leak children. |
| Argv and environment | `launch.rs` (163 + 52) | The child sees exactly the named variables and nothing inherited. The token reaches it on fd 3 (`CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR`), never in env or argv. The system prompt is staged in a 0600 file removed on every exit. Every flag lives in one place to re-probe after a CLI upgrade. | **Yes.** This is the token's custody on the route. |
| Stream reader | `stream.rs` (402 + 45) | The CLI's stream-json, which moves with the CLI, is read tolerantly. Usage is the turn's own since-last report. Failures are typed. A malformed window costs only itself. | **Yes.** |
| Backend | `backend.rs` (473; most of the 2,811 lines of `backend/tests.rs`) | Tool-less turns only: tools or a final tool result are refused before any spawn. The binary must match its pinned SHA-256 before `ready`. The output schema goes to `--json-schema`. | **Yes**, minus `read_meter` and its constants (~25 lines, meter group). |
| Session handle | `handle.rs` (308, tested in `backend/tests.rs`) | A resumed CLI session continues only the caller and transcript prefix it was minted for. The handle is HMAC-bound to caller, instructions, model, session and instance by the handle secret, so one caller cannot resume another's session. Anything unprovable re-seeds from the caller's transcript, which stays the truth. | **Yes, as quality and cost**, not correctness. Without it every turn re-seeds: earlier turns are flattened into one quoted text block (the model loses its own turn structure), and each call starts a fresh session (more plan usage on long conversations). Kept in the recommendation. |
| Plan cell | `quota.rs` (187 + 218) | The plan's own windows as the CLI's `rate_limit_event` reports them, kept as the latest reading. They feed `usage_readout` and the provider's own refusal (`provider_rejects`), so the connector stops spawning into a plan the provider is refusing, until the provider's reset. | **Yes.** It is the route's visible usage, which the Q4 ruling asks for: "connector usage to be visible". Every real call refreshes it. |
| Plan meter | `meter.rs` (221 + 430); `read_meter` in `backend.rs`; the meter fixture `claude-2.1.312-meter-call.jsonl` | Keeps the weekly reading fresh while leased Self runs and Persona turns burn the plan outside the connector. Leased runs report nothing back, so the meter makes the smallest real call when the reading is stale, and only while a lease is held or recently asked for. | **No. Our swarm only.** Its own doc says it is driven by lease state. Without leases every plan-spending call runs through the backend and refreshes the cell itself. |
| Credential lease | `lease.rs` (685 + 321), `unit.rs` (136 + 225), `tests/lease.rs` (728), `tests/lease_wire_golden.rs` (134) and `fixtures/lease_v2/`; kit `service/lease.rs` (117 + 312) and the lease fields in `service.rs`; `validate_leases`, `lease_callers_of`, `start_leases`, `config add-lease-caller`, and config fields `lease_socket`, `lease_callers` and `lease_max_ms` | Lends the raw subscription token on a pipe fd to a process in a named systemd unit (`mind-self@` or `mind-persona@`). The peer is identified by kernel uid and unit invocation id. The lease lasts while the socket is open, one Self lease per caller. The same socket answers a usage readout to the `claude-lease` group. | **No. Our Self-run topology only.** It exists so a Mind's Self run can drive a full agentic `claude` with tools in its own unit. It assumes systemd, named unix accounts and our unit names. A stranger's route is the connector's own tool-less backend, which needs none of it. |

**Smallest correct body for a stranger:** child seam, argv and environment, stream reader,
backend, session handle and plan cell. That is about 1,790 lines of code and about 3,200 of
tests, roughly 5,000 lines with the tests.

**Removed under the recommendation (Q8 option a):** the meter, the lease and the unit groups
with their kit and daemon wiring. That is about 1,380 lines of code and about 2,300 of tests,
roughly 3,700 lines.

What each removal gives up:
- **Meter.** Our usage readout goes stale while anything burns the plan outside the connector.
  With no leases, nothing does.
- **Leases.** Minds can no longer run an agentic Claude Code session with tools on the shared
  subscription. A Self run would need its own credential (its own login or key) or the
  connector's tool-less route. The lease socket's usage readout for the `claude-lease` group
  also goes; the kit's `usage_readout` over a caller key remains.
- **Unit lookup.** This has no consumer once leases go.

**Test weight is a separate finding.** `backend/tests.rs` is 2,811 lines for about 1,400 lines
of backend, handle and launch code. That is not a topology question and is not cut here. Name
it as a follow-up for a Soul read: which of its 64 tests pin behaviour that the slim body still
promises.

- **Change (Q8 option a).**
  - Delete `meter.rs`, `lease.rs`, `unit.rs`, `read_meter`, the kit's `service/lease.rs`, the
    lease fields and entry points in `service.rs`, `LeaseTurn`, the lease config fields and
    verbs, the lease tests and fixtures, and the meter fixture.
  - Move the CLI files under `cli/`. Move `TokenSource` and `CredentialTokenSource` to
    `credential.rs`.
  - Keep `quota.rs`, `handle.rs` and the handle secret.
- **Proof.**
  - `rg -n "lease|Lease|meter|PeerUnit|systemctl" crates` is empty outside CHANGELOG and README
    history.
  - A subscription document with no lease fields passes `config check` against a fake
    credential directory and a pinned fake binary.
  - The CLI backend's remaining tests pass unchanged.
  - A rate-limit rejection in a fake child's stream refuses the next request without a spawn,
    then admits again after the reported reset.
  - The kit wire goldens and `published_schemas.rs` are unchanged.
- **Ops follow-up** (gamecult-ops, separate pass): drop `Group=claude-lease` and
  `RuntimeDirectory` from the connector unit, and `CLAUDE_LEASE_SOCKET` from
  `mind-self@.service`. `mind-self@` then needs a credential of its own, or it stops.

If Q8 keeps leases, Cut 0 is only the move into `cli/` and `credential.rs`. The lease rows then
bind to the `ClaudeCodeCli` entry's id instead of the connector-wide `auth`.

### Cut 1: provider tag per model in the kit

- **Change.**
  - `ProviderRoutes` (a validated `BTreeMap<String, String>`, with no blank or stand-in tag) is
    added.
  - `TransportService::open` and `with_store` take it in place of `provider: &str`.
  - `partition_reasoning` and `admits_result` use the tag derived from the invocation's model.
  - `ProviderBackend::provider()` is deleted.
  - `ProviderBackend::plan_quota()` returns the snapshot together with the tag of the provider
    whose plan it is. `provider_rejects` refuses only invocations routed to that tag.
  - The daemon passes routes built from its allowed models, all mapping to its current tag, so
    there is no behaviour change yet.
- **Proof (negative tests in `service.rs`).**
  - A request for model A (tag `p`) carrying in-flight state tagged `q` is refused
    `ForeignReasoningState`.
  - The same state on a model routed to `q` passes.
  - A result whose receipt names the other route's tag is answered as the typed stand-in
    failure.
  - A model with no route is refused as not allowed.
  - A rejecting plan owned by tag `p` refuses a model routed to `p` and admits a model routed
    to `q`.
  - Wire goldens are unchanged: the contract does not move.

### Cut 2: the v3 document and the router, two wires

- **Change.**
  - Adds the `providers` and `models` rows (without `price`, which is Cut 5) and new type id
    v3, and the `config add-provider` and `add-model` verbs.
  - `allowed_models` must be a subset of the model ids.
  - Deletes `ClaudeAuth`, `MODEL_PREFIX`, `has_model_id_form`, `rejects_forced_tool_choice` and
    `ENDPOINT`.
  - `MessagesBackend` is built per provider entry from `(base_url, credential)`.
  - The CLI backend is built from its `ClaudeCodeCli` entry.
    - Its provider tag is the entry id, no longer the `claude-code` const.
    - Its `credential` is the OAuth token.
    - The handle binds the entry id where it bound `PROVIDER`.
    - At most one `ClaudeCodeCli` entry is allowed.
    - CLI rows map `efforts` to `--effort` values.
  - `router.rs` dispatches by model row and rewrites `model` to `upstream`.
  - `forced_tool_choice`, `efforts` and `output_schema` apply in `messages.rs` from the row.
  - Readiness reads every entry's credential and names the entry id on failure, never the
    value.
  - Validation refuses all of these:
    - a non-https base URL that is not loopback;
    - a keyless entry on a non-loopback URL;
    - two entries sharing a credential name;
    - a row naming an unknown provider;
    - an `OpenAiChat` entry, until Cut 3.
- **Proof.**
  - A v2 document is refused.
  - A document with two `AnthropicMessages` entries (two loopback fakes) sends each model to its
    own fake, with its own key header and the upstream name in the body. The receipts carry each
    entry id.
  - A model row with `forced_tool_choice = Never` refuses `Required` before sending.
  - One document holding a `ClaudeCodeCli` entry (fake pinned binary) and an
    `AnthropicMessages` entry (loopback fake) answers a CLI model through a child and a Messages
    model through HTTP. Each receipt carries its own entry id. A CLI handle replayed to the
    Messages model is dropped as foreign, and the reverse holds too.
  - A second `ClaudeCodeCli` entry is refused.
  - `rg -n "api.anthropic.com|claude-" crates/*/src` is empty outside test fixtures and doc
    comments that cite docs.
  - `config init` with no provider flag fails, naming the flag.

### Cut 3: `openai_chat.rs`

- **Change.** As specified under Target shape. `OpenAiChat` entries are accepted.
- **Proof** (loopback fake; no live key):
  - Golden request bodies: a DeepSeek-shaped row (thinking off, strict tools, parallel calls) and
    an OpenAI-shaped row (`json_schema` output, `max_completion_tokens`, which depends on pending
    verification V3).
  - Two tool calls from one reply replay as one assistant message with both calls.
  - `reasoning_content` and a tool call's `extra_content` round-trip byte-exact through
    `ReasoningState` onto the same message and call.
  - State tagged with another entry never reaches the body.
  - Usage maps both the `cached_tokens` and the `prompt_cache_hit_tokens` forms.
  - Every `finish_reason` maps; an unknown one is a `Provider` failure.
  - A 302 is a failure and the redirect target is never contacted.
  - The bearer appears in no failure message.
  - A keyless loopback entry sends no `Authorization` header.

### Cut 4: schema keywords for strict tools (after Q6)

- **Change.** For an `OpenAiChat` entry with `strict_tools`, the keywords in the entry's
  `strict_unsupported` list are handled as Q6 rules. Recommended handling: remove the keyword
  and append its constraint to that property's `description`, for example "(at most 80
  characters)". Structural keywords (`allOf`, `not`, `if`/`then`/`else`, `dependent*`) are
  refused before sending. If `pattern` proves unsupported, it goes in the list (V2).
- **Proof.**
  - A schema with `maxLength`, `minItems` and `pattern` is sent to a DeepSeek-shaped entry with
    the first two moved into descriptions and `pattern` kept.
  - A schema using `allOf` is refused with the tool's name and never sent.
  - The request digest (`provider_request_sha256`) is unchanged: the rewrite happens below the
    contract.

### Cut 5: price rows, cost on the receipt, spend totals in the readout (Q4 ruled)

This cut touches the contract, so it lands as the v5 contract with every caller's kit rev bumped
together (see note 9).

- **Change.**
  - `ModelRow.price` is a `PriceRow`: base rates in micro-USD per million tokens, plus UTC
    weekday and hour bands with their own rates, evaluated at the call's UTC hour. DeepSeek's
    base is its off-peak rate, and one band covers Mon-Fri 01-04 and 06-10 UTC at the peak
    rate. Chinese public holidays are not modelled; on those days the readout overstates by up
    to 2x in the peak hours.
  - The router computes `cost_micro_usd` from the provider-reported `Usage` and the row at the
    hour the call started. It is `None` when the row has no price or the call reported no usage.
  - `TransportReceipt` v5 carries `cost_micro_usd: Option<u64>`, bound into the receipt as every
    other field is, so a replayed answer carries the same cost.
  - The kit keeps totals per caller and per model in the replay store. They are written in the
    same transaction that records the result, keyed by UTC calendar month, and a replay never
    adds again.
  - `usage_readout.v2` adds rows of `{caller, model, month, calls, cost_micro_usd,
    calls_without_price}` beside the plan windows. Every admitted caller reads every row, which
    follows the communal readout ruling `spend-readout-communal`.
  - Nothing reads a cost or a total to refuse, delay, retry or reorder a request.
  - There is no family-name price lookup anywhere.
- **Proof.**
  - The cost for a fixture usage at 02:30 UTC on a Tuesday (peak) and at 12:00 UTC (off-peak)
    matches hand arithmetic.
  - A model with no price row reads `None` and counts in `calls_without_price`, not as zero.
  - Replaying a recorded request leaves the totals unchanged and returns the same cost.
  - Negative check: `rg` finds no comparison of `cost_micro_usd` or a total outside the readout
    and the receipt builder. A test with a total far over any figure still admits and executes.
  - The v5 goldens and schemas are regenerated. A v4 frame gets no answer, as v2 does now.
- **Finding.** Self records `eureka-body:finding:cut-connector-messages-backend.s1.mb-spend-unbounded`
  as resolved by the Q4 ruling: the provider's own limit governs. This cut adds visibility only.

### Cut 6: rename (only if Q2 rules a rename)

In the ModelConnector repo: the crate dir, package and binary names, `SyslogIdentifier`,
messages and README. The ops follow-up is its own pass (see Q2). Proof: `cargo test` green and
`rg claude-connector` empty in ModelConnector outside CHANGELOG.

### Deployment (Self or the ops steward, after Cuts 1-3)

- The operator supplies the DeepSeek key. It goes to `/etc/gamecult/<daemon>/deepseek.key` as a
  `LoadCredential=`, never in either repo.
- The installer writes the providers and models for Yggdrasil.
- Caller rows' `allowed_models` are re-pointed. This is caller config, not caller code.

### What the connector offers Ghostlight (Weksa writes the Ghostlight side)

- Every model Ghostlight names is a row on the connector. That includes a local loopback server,
  as a keyless `OpenAiChat` entry with an `http://127.0.0.1:<port>/v1` base URL.
- Strict tools, parallel tool calls and reasoning state are carried through the existing
  `ConnectorInferencePort`.
- Usage carries `cache_read_tokens`, which Ghostlight's `TokenUsage.cached_prompt` reads.
- Ghostlight then deletes `local_inference.rs`, `HostedBinding`, `LocalBinding`,
  `names_connector_model` and the prefix router. Its own key file
  (`HostedBinding.key_path`) stops existing: the connector holds the key.
- Ghostlight's tool schemas currently use `pattern`. DeepSeek documents it as supported, so
  nothing changes unless V2 says otherwise.

## Pending verifications (need a live DeepSeek key; none run)

- **V1.** DeepSeek with tools, where earlier assistant turns come from another provider (so they
  have no `reasoning_content`). Is the request accepted, or 400? If it is 400, a conversation
  cannot change provider mid-stream on DeepSeek with tools, and the router must refuse that
  with a typed refusal rather than let the provider fail.
- **V2.** DeepSeek strict mode: are `pattern` and `format` actually enforced, and does the beta
  base URL also accept non-strict requests unchanged? If not, `strict_tools` needs its own base
  URL.
- **V3.** Does DeepSeek accept `max_completion_tokens`? If yes, `openai_chat.rs` sends only
  that. If no, the provider entry needs an `output_cap_field` column.
- **V4.** Gemini over the OpenAI-compatible endpoint:
  - `response_format` `json_schema` with `strict`;
  - the cached-token usage field;
  - `thought_signature` round-trip through Cut 3's generic capture.
- **V5.** Does DeepSeek's `reasoning_effort: none` turn thinking off as `thinking: {type:
  disabled}` does? The docs say yes for both. Cut 3 sends `reasoning_effort` only.

## Open questions

### Q1. The subscription CLI path. RULED 2026-12-03

Operator, relayed by the coordinator: "don't remove the sub route, it's a useful thing for the
connector to be able to do. Remember, again, we're not just building for our immediate needs.
That being said 5800 lines is a bit much for that".

The route stays as an ordinary provider entry: wire `ClaudeCodeCli`, the OAuth token as its
credential, and its model ids in the table like any other. My recommendation was cut-now, and
it is overruled. The size concern becomes Cut 0's inventory and question Q8.

### Q2. Rename `claude-connector`?

- **keep.** Costs nothing, but the name now lies on every path: 16 files and about 200 lines in
  gamecult-ops name it, along with `/etc/gamecult/claude-connector`, the user `claude-connector`
  and the group `claude-lease`.
- **rename-with-v3.** Crate `model-connector-daemon`, binary `model-connector` (`model-connector
  serve|config|ask`), unit `model-connector.service`, `/etc/gamecult/model-connector`, user
  `model-connector`. Done in the same deployment that re-authors the v3 document anyway.
  - Costs: the ops pass (unit, two install scripts and their tests, two runbooks, the inventory,
    the swarm and usage-window scripts, `mind-persona@`'s credential path), three Ghostlight
    references (two comments and `playtest-yggdrasil.sh`'s key path), and Huginn docs.
  - The replay store starts fresh: a request retried across the deploy runs twice. That is
    acceptable while the brake holds.
- **rename-later.** Pay the ops cost in a second deployment.
- **Recommendation: rename-with-v3 (confidence high on renaming, moderate on the name).** The
  binary and kit crate sharing a name is fine, because Cargo keeps package and binary names
  apart.
- **Depends on it:** Cut 6 and the ops pass. A rename also wants the gamecult-ops installer
  rewritten rather than patched.

### Q3. What do callers name: real provider models or lane aliases?

- **provider-qualified** (`deepseek/deepseek-flash`). The id says what runs, and reasoning state
  never silently changes provider. Moving a lane to a new provider is a caller-config edit
  (`allowed_models` plus the caller's own model setting).
- **lane aliases** (`gamecult/cheap`). The connector re-points a lane with no caller-config
  edit. The cost: an edit silently moves live conversations to another provider, their
  in-flight reasoning state turns foreign (refused) and their history state is dropped. The
  alias also hides which model answered from anyone who reads only the caller.
- **Recommendation: provider-qualified (moderate).** "The cheapest is only what our lanes point
  at" places the pointing in the lanes' own config, where Ghostlight and the Persona seeds
  already keep it. The table does not forbid aliases, since the id is free text, so a
  deployment can choose them.
- **Depends on it:** installer row ids, and Weksa's Ghostlight model config.

### Q4. Spend on keys. RULED 2026-12-03

Operator, relayed by the coordinator: "on spending, provider's own limit is fine. We want
connector usage to be visible, but it's up to the caller to monitor quota."

The provider's own limit is the only governor: the DeepSeek balance, the Console spend limit, an
OpenAI project budget. A refusal from that limit is already typed as `Authentication`. The
connector makes usage visible and gates nothing on it. Cut 5 carries cost on each receipt from
the model table's price row at the call's UTC hour, and totals per caller and per model in the
usage readout. Monitoring quota is the caller's job. `mb-spend-unbounded` closes by this ruling,
not by a cap. The options not taken: a fail-closed ledger with ceilings (the shape torn out on
2026-10-31), and no price rows at all.

### Q5. A model with no schema-constrained output (DeepSeek), when a request carries `output_schema_json`

- **refuse.** A typed refusal before sending; the caller's lane routes schema turns to a `Native`
  row.
- **json-object + instructions.** Send `json_object` and append the schema to the system prompt.
  The connector then edits the caller's prompt, and conformance is not guaranteed.
- **json-object + validate.** As above, plus validating the answer against the schema in the
  connector. This adds a JSON Schema validator dependency and a new failure kind.
- **forced strict tool.** Carry the schema as a strict tool with `tool_choice: required`. This
  is 400 in thinking mode, so it works only with thinking off.
- **Recommendation: refuse (moderate).** No lane on DeepSeek is known to need `output_schema`
  (Ghostlight uses tools; the Persona turn is being rebuilt).
- **Ask first:** does the rebuilt Persona turn need a schema on the cheap lane? If yes, choose
  forced-strict-tool with thinking off.
- **Depends on it:** the `output_schema` column's values.

### Q6. Strict-tool schema keywords a provider rejects

- **refuse.** Name the tool and keyword. Callers must author per provider, which breaks "no
  caller changes".
- **strip-and-describe.** Remove the listed keywords and append each constraint to the
  property's description. Callers keep one schema, and the caller's own validator (Ghostlight's
  evaluator) stays authoritative. The model is guided rather than forced.
- **non-strict.** Send `strict: false` for any tool carrying a listed keyword. All keywords stay,
  but nothing is enforced.
- **Recommendation: strip-and-describe** with a per-provider list, refusing structural keywords
  (high).
- **Depends on it:** Cut 4.

### Q7. What does an unset `reasoning_effort` mean?

- **thinking off where the model allows.** This is today's `messages.rs` meaning: no effort, no
  `thinking`. It is DeepSeek's `none`, OpenAI's `none` where accepted, and on Gemini 3 and 4 the
  lowest level, since they cannot turn it off.
- **provider default.** DeepSeek then thinks at `high` by default, which costs output tokens and
  makes `Required` tool choice a 400.
- **Recommendation: off where allowed (high).** Each row's `unset_effort` writes the wire value
  explicitly, so the degrade is visible in config, not in code.
- **Depends on it:** the installer's rows and Cut 3's goldens.

### Q8. Do the credential lease and the plan meter stay?

They serve only our own swarm. The lease lends the raw subscription token to a `mind-self@` or
`mind-persona@` unit, so a Mind can run agentic Claude Code with tools on the shared
subscription. It identifies the borrower by uid and systemd unit invocation, and it assumes our
account and unit names. The meter exists only because leased runs burn the plan without
reporting back. A stranger's subscription route is the connector's own tool-less backend and
needs neither. Together with the unit lookup and their wiring, they are about 3,700 of the
route's 8,330 lines. Cut 0 has the line-by-line inventory.

- **a. cut both.** The route keeps the child seam, argv and env, stream, backend, session handle
  and plan cell: about 5,000 lines with tests. We give up Minds running agentic Claude Code on
  the shared subscription. Every Self run then needs its own login, its own key, or the
  tool-less route. We also give up the lease socket's group readout.
- **b. keep both, rebound to the CLI entry.** Nothing is lost. The route stays about 8,330
  lines, and the swarm-specific lease rows sit in a config a stranger also reads.
- **c. move them out.** Leases and the meter become a separate optional crate or binary
  feature (`lease`) that our deployment enables. The default build is the slim route, and our
  topology keeps working. The cost: a feature seam through `daemon.rs` and the kit's
  `service.rs`, and a second build configuration to test.
- **Recommendation: a (moderate).** No lease caller has run since the swarm ended on
  2026-11-17, and the subscription is ending. The terms note on people-facing automation also
  weighs against lending a consumer subscription to Minds. If you expect Minds to run agentic
  Claude Code on a subscription again, choose c, not b. It keeps strangers' builds slim at the
  price of one feature seam.
- **Depends on it:** what Cut 0 deletes, whether Cut 2 carries lease rows, the gamecult-ops
  `claude-lease` group and `mind-self@`'s lease socket, and the Q2 rename's scope.

## Considered and not placed on a question

- **LiteLLM or any second gateway.** Rejected: it would be a second key holder and a second
  ledger (Weksa's point 4; `connector-owner`).
- **DeepSeek's Anthropic-compatible endpoint.** Rejected for the four reasons Weksa gives:
  name-prefix routing, ignored `cache_control`, a 400 on `tool_choice` any under thinking, and
  no `output_config.format`.
- **A vendor dialect enum in `openai_chat.rs`.** Rejected in favour of generic capture and
  replay of the provider's own extra fields.
- **DeepSeek's Responses API as the wire.** Not chosen: Gemini's compatibility layer is Chat
  Completions, so one wire serves all three providers.
- **One daemon per provider.** The old `connector-owner` shape. Superseded by the operator's
  "single point" direction.
