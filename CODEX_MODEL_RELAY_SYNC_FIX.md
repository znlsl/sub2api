# Fourth maintained patch: Codex model capabilities and truthful outbound effort

## Effort observation follow-up (0.2.28-drainfix.3)

This remains part of the fourth maintained patch, not a fifth feature.
The native Responses forwarding path in the previous deployed source preserved
`reasoning.effort=max` in its constructed request but its usage extractor reused
a model-family compatibility normalizer. For a newly declared model outside
that list, it recorded `xhigh`. A local transport capture against the exact
deployed source reproduces this discrepancy for GPT-6.3 while GPT-6.2 preserves
max. Production usage rows corroborate the recorded discrepancy, but no claim
is made that historical production outbound bodies were captured.

Observation now uses the existing canonical effort vocabulary, independent of
model names. Responses body/view/map readers and Chat Completions observation
retain `max`; effective Responses configuration updates are read consistently.
Only the explicit Anthropic compatibility converter uses model-family rules.
The compact converter and real group downgrade/deny/mapping policies are unchanged.
No request bytes are rewritten to make the logs look correct.

The contract is: native outbound max → persisted max → a single Max in admin
usage; requested max with a real outbound xhigh → persisted xhigh and Max → XHigh
in admin usage. The existing user-facing main field is the requested value;
admin's second field exposes an actual difference. No UI cosmetic override or
historical usage rewrite is introduced. An explicitly configured max pricing
multiplier now receives max rather than the incorrectly classified xhigh;
the pricing rules, Fast tier and Free Fast policy are not changed.

Regression tests capture real constructed HTTP requests (stream/non-stream,
OAuth/API key), two local HTTP relay hops with RecordUsage and price assertions,
and real client WebSocket sessions with captured upstream frames in pool and
passthrough modes. Multi-turn metadata is checked against each turn's outbound
frame. Additional tests check DTO fields, genuine downgrades, format variants,
configuration updates and a deliberately unknown model, not a GPT-6.3 whitelist.
Compatibility and all four maintained behaviors remain regression targets.

This asserts the parameter sent by the gateway, not the provider's hidden
internal compute policy or a native ARM64 production load-test guarantee.
The model-capability sync results below are retained as the earlier .2 record;
the .3 release BUILD_INFO contains its fresh baseline, full tests and build hashes.

## Root cause and invariant

An OAuth account can fetch a Codex model manifest containing reasoning levels,
modalities, context limits and tool declarations. The existing API-key admin
sync instead consumed the ordinary OpenAI `/v1/models` list. That projection
normally contains IDs rather than capability fields. Consequently a second
relay could save the new model name but regenerate a client catalog without its
upstream reasoning levels. Pinning an OAuth account upstream did not fix this
protocol boundary: the standard projection still stripped those fields.

The invariant is that an admin sync should retain complete capabilities declared
by the authenticated upstream for each mapped model, independent of whether
another compatible relay is in between. Model IDs are not a capability source.

## Implementation

- Keep the existing ordinary model discovery request and public response contract.
- For a custom OpenAI API-key base URL with incomplete model capabilities, also
  request `/v1/models?format=codex&client_version=...`, using the existing validated
  URL/auth/header builder and transport. Canonical or configured Codex client
  version, a 15-second child context and existing response-size limits apply.
- Parse raw upstream metadata, not the client-facing adapter that synthesizes local
  defaults. Union manifest-only IDs with the standard IDs (including media models).
- Merge capabilities through the existing normalized type. Explicit standard-list
  fields take precedence; fill absent tool declarations without replacing explicit
  `false`. Preserve aliases through the existing model-mapping owner.
- Reuse the existing complete-per-model snapshot save, partial/incomplete warnings,
  retained previous snapshots and models.dev enrichment. Optional negotiation
  failures are logged explicitly; parent-context cancellation and persistence
  errors remain errors. Unsupported Codex discovery does not invalidate an otherwise
  successful ordinary model list or invent a successful capability snapshot.
- Retain upstream-declared `persistent` in the model-capability normalizer and its
  display description. This does not rewrite inference requests, choose a reasoning
  mode for users or claim to implement the provider's persistent execution protocol.

There is no model-name special case for GPT-6.3. The regression uses a deliberately
unknown `gpt-99-fixture` model. No new schema, settings, dependencies, timers,
forwarding/billing rules, scheduling semantics or rotation source changes.
Official OpenAI API endpoints, other provider types, OAuth discovery and already
complete direct catalogs do not receive the new optional request.

## Operational use and limits

1. Install the new binary using a normal maintenance window.
2. On each API-key relay account, run **Sync upstream supported models**. Save any
   intended whitelist/model-mapping edits via Update as usual.
3. Refresh the client's model catalog / reopen the client window.

This fills missing snapshots on the existing sync action, not automatically during
startup and not on every inference. An upstream must expose its capabilities;
failed/incomplete discovery still produces the existing warning instead of guessed
reasoning levels. A future entirely new protocol or client-only feature may need
adaptation. Stored metadata refresh invalidates the generated catalog ETag.

## Verification (2026-12-12)

Validation is against the previous deployed fork source `945aaa0797065dabec17a6d9f0394d8418936d99`,
which is based on official v0.2.28 `aa5d53fe81509314f371d53e3b3aa6495ac88b00`.
It is not presented as a new pristine-upstream baseline run.

- Regression-before: the previous fork fails the new relay-capability test because
  it performs only the ordinary request; a complete direct catalog remains valid.
- Real loopback HTTP tests cover sync, persisted snapshots, media IDs, aliases,
  manifest-only IDs, three-hop propagation, tool fields and repeated-sync ETag changes.
- Failure tests cover nine HTTP status codes, malformed/empty/oversized documents,
  ignored negotiation, incomplete fields, cancellation and failed database saves.
- Boundary tests cover official API / other platforms, direct metadata precedence,
  no invented reasoning and an unchanged ordinary request/response contract.
- Admin HTTP tests cover existing-account sync and new-account preview responses.
  Eight pre-existing sequence fixtures explicitly add the now-optional unsupported
  Codex response; their original registry, persistence and warning assertions remain.
- The full previous-fork and patched unit manifests, selected race suites (including
  the first three patches), frontend tests, static checks, local PostgreSQL/Redis
  integration and embedded-frontend checks are recorded in release BUILD_INFO.json.
  Backend execution batches use both the Go and process-group 60-second timeouts.

Final local results: baseline 14,253 top-level /
33,196 including subtests passed; patched
14,262 top-level / 33,226
including subtests passed across 61 packages and
116 bounded batches. The same
40 existing conditional skips remain,
with no baseline passing cases omitted. Model-capability race checks pass all
93 selected cases three times, without skips.
Frontend: 3,325 passed. Local PostgreSQL/Redis:
6 passed. The first three patches' core,
Fast/Free Fast and v0.2.28 interaction race suites also pass. Release metadata
records the final embedded-build and ARM64 hash/version verification separately.

Initial sequence-fixture failures are retained in the workspace audit records;
no nil-response fallback was added to production to disguise an exhausted stub.
Tests use local/mock upstreams; no paid model inference or production mutation is
required. The binary is cross-compiled for static Linux ARM64 with its complete UI;
remote version/hash checks are not a native ARM64 full-test or load-test claim.
The first three patches remain independently covered and unchanged by this diff.
