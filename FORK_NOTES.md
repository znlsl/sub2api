# Sub2API v0.2.30 fork: four maintained requirements

Base: official `v0.2.30`, `bbdd6de93857a7c3c1a678488f9a963ba4406896`. Previous fork: `v0.2.29-drainfix`, `591fe35ee1aeefe55e8ed9f244bc46f8338a4d43`. No later main. [Validation and boundaries](V0.2.30_PORT_VALIDATION.md).

1. Disabling scheduling closes admission after slot acquisition, including new turns on an open WebSocket, without aborting work already admitted.
2. The explicit administrator disconnect operation cancels the selected account's tracked OpenAI work and upstream connections in the current instance. A drain receipt is distinct from a cancellation signal.
3. Chained Codex Fast billing remains correct on existing relay setups, without requiring the optional API-key billing setting introduced in v0.2.29. The upstream option remains available and its default and scope are unchanged. Real flex/public API downgrades and Free Fast customer discounts remain in effect.
4. [Model capabilities and outbound effort](CODEX_MODEL_RELAY_SYNC_FIX.md) are one maintained requirement. Preserve upstream catalog negotiation for newly declared models and audit the effective outgoing effort, including active turn updates. Keep v0.2.30's native turn selector, Chat fallback, GPT-6.3 metadata, pricing, sampling cleanup, Persistent enforcement, family-specific protocol conversion and explicit policy decisions.

## Historical v0.2.28 capability sync (.2, before the effort follow-up)

Custom OpenAI API-key accounts now negotiate the upstream Codex model catalog when the ordinary model list lacks capabilities. This preserves upstream-declared reasoning levels, context limits and tool capabilities across another Sub2API group or multiple relays, without hardcoding new model IDs. Ordinary model-list discovery and media IDs are retained. The existing complete-metadata persistence, explicit warnings and registry fallback remain authoritative; optional-protocol failures are logged rather than turned into fabricated capabilities.

See [CODEX_MODEL_RELAY_SYNC_FIX.md](CODEX_MODEL_RELAY_SYNC_FIX.md) for the protocol boundary, regression coverage and release limits. After installing, resync the API-key relay accounts and refresh the client's model catalog. This is synchronization on the existing admin action, not a new background job. No production forwarding, billing, admission, database migration or rotation-source changes are part of this fourth patch. Future ports must retain **four** behavioral requirements until incorporated upstream.

## Original v0.2.28 port validation (2026-12-08)

See [V0.2.28_PORT_VALIDATION.md](V0.2.28_PORT_VALIDATION.md). The port repairs force-signal propagation through new attempt-local contexts and attaches new cross-family OpenAI forwarding to the same registry and authoritative admission gate. Existing upstream routing, compression, continuation, moderation and billing policies remain. The ordinary toggle stays graceful; the explicit API stays forceful. No rotation source or fork-specific migration changes. Upstream adds migration 243 (two additive monitor-provider CHECK changes), covered by local PostgreSQL verification. Build metadata identifies the release commit/hash; historical records below do not.

## Historical v0.2.27 validation (2026-12-02)

See [V0.2.27_PORT_VALIDATION.md](V0.2.27_PORT_VALIDATION.md) for fresh official-versus-fork results and the conflict/interaction review. This port preserves upstream connection-reset recovery, bounded WS replay history, selected-account moderation, privacy stripping and model-catalog ETag rewriting. New tests exercise these boundaries with cancellation, admission and Fast response tiers. No new production behavior is added beyond the three maintained patches, and no rotation source or database migration is changed. Build metadata identifies the final source commit and artifact hash; historical hashes below do not identify this release.

## Historical v0.2.26 validation (2026-11-29)

See [V0.2.26_PORT_VALIDATION.md](V0.2.26_PORT_VALIDATION.md) for the previous port, including incomplete terminal relaying and the GPT-6.2 Astra Free Fast customer-charge fixture. Backup-retention statements in older validation records describe their historical tasks, not current retention policy.

## Third maintained patch: chained Codex Fast billing (2026-11-25)

The branch now also normalizes Codex OAuth client-facing `service_tier` declarations to the final outbound processing tier when the Codex echo is `default`, `auto` or missing. This prevents an API-key relay, including a loopback relay into another group on the same instance, from mistaking that placeholder for a genuine Standard downgrade. It does not change the canonical billing rules, raw upstream observations, group multipliers, Free Fast discounts or public API downgrade handling.

See [SERVICE_TIER_RELAY_FIX.md](SERVICE_TIER_RELAY_FIX.md) for the causal chain, HTTP/WS boundaries, upstream PR provenance and historical v0.2.25 validation. The graceful scheduling toggle and explicit disconnect endpoint retain their original behavior. No new configuration switch, database migration or `multi_browser_rotation` change is required. Future upstream ports must retain these three behavioral requirements and the fourth capability-sync requirement above until each is incorporated upstream; do not apply an already-merged patch twice.

## Behavior

When an operator disables scheduling for an account, new OpenAI gateway requests and subsequent Responses WebSocket turns must not be admitted to that account. Requests already admitted before the disable continue until they finish.

- HTTP admission checks the database after acquiring an account slot, including slots obtained after waiting. If the account is disabled, paused or deleted, release the newly acquired slot and select another account.
- Check the first Responses WebSocket turn and every subsequent turn. An existing connection does not authorize another request after scheduling is disabled. Refused subsequent turns close with code 1013 and request reconnection.
- Read only the account's active/deleted/schedulable gate directly from the database, independently of cached scheduler snapshots. Fail closed if that read fails.
- Scheduling disable and gate lookup errors do not count as upstream account health failures.
- Preserve the existing release of per-turn WebSocket concurrency slots; an idle connection does not need to hold a request slot.

## Scope and limits

The original graceful-drain patch covers the shared OpenAI gateway admission paths and their callers, including Responses, Messages, Chat Completions, Embeddings, Images, Alpha Search and the related Grok paths. It does not introduce account-wide force-disconnect or cancellation APIs, change administrative account tests/credential refresh semantics, or change database schemas, billing rules, or quota rules.

The admission boundary is the authoritative gate check after slot acquisition. A request that passed that check before disable is already in flight. Idle WebSockets may stay connected, but a new turn is refused while the account remains disabled. Client reconnection behavior belongs to the client.

Each request/turn admission adds one lightweight database lookup by account primary key. This patch does not establish a permanent retirement generation across later account re-enablement.

## Optional force disconnect API

The follow-up adds `POST /api/v1/admin/accounts/:id/disconnect`. It explicitly disables scheduling and cancels this instance's OpenAI gateway work, including idle Responses WebSockets. The original scheduling toggle remains graceful. See [ACCOUNT_DISCONNECT_API.md](ACCOUNT_DISCONNECT_API.md) for the contract, completion checks and instance scope.

## Historical v0.2.25 validation (2026-11-24)

See [V0.2.25_PORT_VALIDATION.md](V0.2.25_PORT_VALIDATION.md) for the source comparison, actual test results and known upstream test/race findings. This port retains identity header variables, WS identity isolation, group metadata synchronization, structured passthrough errors and compact retryable error codes. Core admission/disconnect race checks and all listed backend unit tests pass. Expanded race checks are not entirely green: two independent upstream race categories reproduce on the unmodified official tag. No upstream production code was changed to hide them. Full static analysis also identified an early-return path before prewarm cancellation ownership was transferred to the pool; allocation now occurs only after that generation check, with a real-socket regression proving completed prewarms remain usable and can later be aborted. A stale frontend layout assertion was updated to match the new official markup, without altering the page.

## Historical v0.2.24 validation (2026-11-21)

See [V0.2.24_PORT_VALIDATION.md](V0.2.24_PORT_VALIDATION.md) for the upstream comparison, exact tests and release limits. The API contract is unchanged. This port retains upstream duplicate-field validation, 408 failover and OAuth/scheduler updates. The build records below are historical and do not identify the current binary.

## Historical v0.2.23 validation (2026-11-18)

See [V0.2.23_PORT_VALIDATION.md](V0.2.23_PORT_VALIDATION.md) for the upstream comparison, test results and deployment limits. The API contract is unchanged. All build hashes and test results below are historical; they do not describe the current release.

## Historical v0.2.22 validation (2026-11-17)

See [V0.2.22_PORT_VALIDATION.md](V0.2.22_PORT_VALIDATION.md) for the Go 1.27.4 test results, the added pre-output keepalive cancellation regressions, ARM64 compilation scope, and upstream migration considerations. The API contract is unchanged.

The remaining build records below are historical v0.2.21 records. Their version strings, binary hashes and test totals do not describe a v0.2.22 release artifact.

## Historical v0.2.21 force-disconnect build (2026-11-14)

The following results were recorded before publication using Linux amd64 (WSL Ubuntu 22.04), Go 1.27.3 and `GOMAXPROCS=4`:

- Targeted disconnect and admission regressions: 4 packages, 36 top-level tests and 115 passes including subtests; no failures.
- Race detection: 4 packages, 104 top-level tests and 202 passes including subtests; no failures.
- Full backend `go test -tags unit ./... -count=1`: all 61 packages with tests passed; 12,820 top-level tests and 26,989 passes including subtests, with 41 existing environment-dependent skips. No new targeted tests were skipped and no existing assertions were relaxed.
- Coverage includes real local HTTP/SSE and Responses WS cancellation, all four WS modes, idle WS sessions, queued requests, pool prewarming/dial cancellation, HTTP/2 stream isolation, asynchronous image task isolation, accurate concurrency accounting, retries selecting another eligible account, and normal graceful drain. Local upstreams were used; these results are not a production traffic replay or a guarantee that the upstream provider stops remote computation.
- Cross-compiled Linux ARM64 with `CGO_ENABLED=0`, `GOARM64=v8.0`, `-tags embed` and `-trimpath`. The artifact is `0.2.21-drainfix.3-local`, 117,440,672 bytes. All 28 changed Go files and `go.mod`/`go.sum` match the validated build's source SHA-256 manifest. Only these publication notes were updated afterwards.

The force-disconnect ARM64 binary SHA-256 is:

```text
b02df89937a3ee5b18c0933750e5270ce72842ff0c14e9dd3e6c0d4585ec253b
```

This binary was built before the follow-up commit, so its embedded commit metadata is `1a1bdf5-dirty`; the `-local` version suffix does not indicate a different code branch. The older `.2-local` artifact lacks the final cancellation and connection-pool fixes and must not be substituted. Tests ran on amd64; this record does not establish an ARM64 test-suite pass or production load testing.

The validation below is retained for the earlier graceful-drain build.

## Historical v0.2.21 graceful-drain ARM64 build (2026-11-13)

- Built natively for Linux ARM64 with Go 1.27.3, `CGO_ENABLED=0`, `GOARM64=v8.0`, and embedded frontend assets (`-tags embed`).
- Targeted service, handler and repository regressions passed. Cases include selected/fast/queued HTTP admission, lookup failures, already-admitted work, account re-enablement, and both WebSocket modes completing turn one while refusing turn two after disable.
- Complete handler unit tests passed (63.713s), and repository unit tests passed (10.990s).
- The complete service suite was not fully green: the patched suite hit the pre-existing `TestFilterThinkingBlocksSignedHistorySkipsDecode` allocation threshold (40 allocations, expected below 16). The unmodified official baseline hit a different pre-existing performance threshold, `TestInflightEstimate_AccountMappingNoDBAndBoundedMemory` (8,716,192 bytes, expected below 8,388,608). Both tests passed individually on both versions. No assertions were removed or relaxed; these results do not establish a fully passing service suite.
- Frontend frozen-lockfile installation, i18n checks, type checking and production build passed.
- Before publishing this branch, all 15 modified Go files were verified against the source SHA-256 manifest from that ARM64 build. Source code was not changed during publication.

To run the targeted regressions from the backend directory:

```sh
go test -tags unit ./internal/service ./internal/handler ./internal/repository \
  -run 'TestCheckAccountScheduling|TestAccountSchedulingAdmissionReadsDatabaseGate|TestOpenAIAccountAdmission_|TestOpenAIResponsesWebSocket_DisableDrainsCurrentTurnAndRejectsNext' \
  -count=1
```

The originally built ARM64 binary SHA-256 is:

```text
8b33a8bf0ec5fbb763d20b2d668f1dd36aa70a3e205b9bb2dd707762df715032
```

This repository commit contains source, regression tests and these notes. Local deployment configuration, credentials, server inspection reports, build logs and binaries are not included.
