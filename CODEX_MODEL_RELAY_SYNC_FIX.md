# Fourth maintained requirement: Codex relay capabilities and effective effort

## v0.2.30 port

The standard OAuth model list now includes context sizes. A context size is
not a list of reasoning levels. Keep those fields and negotiate the Codex
manifest for incomplete custom OpenAI API-key catalogs. Do not hard-code a
model name or guess a tier.

Keep upstream's native recognized-turn selector and Responses-to-Chat fallback.
For Responses-shaped input on the Chat endpoint, read the final Responses body
after policy and transformations. A literal max that was not converted stays max
in usage; a real conversion or policy downgrade keeps its effective value.

Persistent is not inferred from a blank usage cell. With Codex CLI 0.177.4 the
local two-hop HTTP test sees the same disabled marker, mode instructions and
clock/deadline data at ingress and at the decompressed final receiver. This
does not claim that every client uses that representation or that an external
provider executed it. See [validation](V0.2.30_PORT_VALIDATION.md).

## v0.2.29 port

This port retains the previous API-key discovery negotiation when ordinary model
lists omit capabilities. It reuses the official v0.2.29 Persistent catalog value
and description, GPT-6.3 templates, pricing, sampling cleanup and reasoning policy.
It does not restore the old positive list for max-capable models. The official
legacy model conversion still applies on actual conversion and suffix inference.

For explicitly forwarded fields, usage is an observation rather than another
compatibility transform. Active configuration updates take precedence over the
top-level cache prefix. The policy and raw observation use the same recognized
update selector, so a stale entry or a trailing bogus string does not supersede a
known effective effort. Unknown-only values are not assigned a guessed fixed
effort. An error writing a required active policy update is returned, not hidden.

The Chat bridge reads the final outgoing Responses body. The opposite fallback
reads the converted Chat request: its wire format lacks the Responses input
history, so a discarded update must not be reported as forwarded. The upstream
conversion itself is not changed. For example, top-level low with an in-turn
max update remains max on native Responses but the stock forced Chat fallback
sends low; the admin details expose the difference instead of inventing max.

Existing configured per-effort pricing sees the corrected value. Neither
client-selected effort nor the upstream's internal computation is inferred from
the model name when explicit outbound effort is available. No history rewrite,
new automatic sync timer, database migration or production UI override.

The historical sync description below concerns the original fourth patch.
See [current validation](V0.2.29_PORT_VALIDATION.md) for this release.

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
