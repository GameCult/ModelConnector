# wire_v5 fixtures

The named-MessagePack bytes of the v5 documents and one sealed carriage frame,
kept so a format drift breaks a test instead of passing silently:

- `provider_request.mp`: `ProviderRequest`.
- `transport_invocation.mp`: `TransportInvocation` over the same request.
- `input_reasoning_state.mp`: `InputItem::ReasoningState` carrying bytes `0x80..=0xff`.
- `transport_result_transported.mp`: `TransportResult` with `Transported` disposition and priced `cost_micro_usd`.
- `transport_result_refused.mp`: `TransportResult` with `Refused` disposition.
- `transport_receipt_failed.mp`: `TransportReceipt` with `Failed` outcome, usage, and `cost_micro_usd: Some(0)`.
- `transport_receipt_failed_no_usage.mp`: `TransportReceipt` with `Failed` outcome, `usage: None`, and `cost_micro_usd: None`.
- `transport_envelope.mp`: `TransportEnvelope` with non-ASCII nonce and ciphertext.
- `carriage_invocation.frame`: `cultnet.operation_request.v0` wrapping the v5 envelope sealed under the fixed test key in `tests/wire_golden_v5.rs`.

Generator: `tests/wire_golden_v5.rs` itself. Run it with `WIRE_V5_REGENERATE=1` to rewrite the files from the types, then review the diff: a changed byte is a wire change.
