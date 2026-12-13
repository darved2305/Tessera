# Tessera engineering guide

Read [product.md](product.md) for the guarantees and [plan.md](plan.md) for the current milestone. This repository starts with a design. A task to edit documentation does not authorize building the services it describes.

## Before changing anything

1. Check the working tree. Read the caller, the implementation and the nearest tests. Preserve unrelated edits.
2. State the behavior that should change and the failure that would prove it wrong. For a bug, reproduce it and keep the smallest regression test.
3. Make one reviewable change. Keep unrelated renames, formatting, dependency upgrades and refactors out of the diff.
4. Read the result from the caller's side. Remove any option, abstraction or dependency the change does not need.

## Write Go that reads in execution order

- Use the vocabulary in the protocol. A job can have several attempts. A worker can have several sessions. Keep `jobID`, `attemptID` and `sessionID` distinct. Use separate types where mixing them up would compile and corrupt state.
- Choose names that explain the action. Prefer `reserveSlot`, `expireLease` and `remainingTokens` over `processData`, `handleLogic` and `value`. Short names work in small scopes. Keep initialisms consistent, as in `workerID`, `HTTPClient` and `gpuBytes`.
- Keep the ordinary path easy to follow. Reject invalid input early. Use a straightforward loop when order, cancellation or error handling matters. Extract a function when the caller can name a distinct operation.
- Start with concrete types. Define a small interface in the consuming package when the caller needs a boundary. Keep transport conversion in adapters and scheduling decisions independent of sockets, clocks and databases.
- Pass dependencies explicitly. Keep constructors free of background work. Avoid mutable package state, implicit registration and generic `utils` packages.
- Use `time.Duration` for elapsed time. Include units in wire fields such as `deadline_ms`. Keep money in integer microdollars. Distinguish missing measurements from zero.
- **No comments in handwritten code**, including tests. This is a Tessera convention. Use precise names, explicit branches and tests for behavior. Put design rationale, operating limits and protocol guarantees in Markdown. Remove dead code. Preserve required legal notices, compiler directives and generated output. Never edit generated files by hand.

## Imports and dependencies

- Format Go with `goimports`. Keep standard library imports first, then one blank line, then all other packages. Let the formatter sort each group and remove unused imports. Use the module path declared in `go.mod`.
- Use package names directly. Alias only to resolve ambiguity, usually on the more local import. Avoid dot imports. Use a blank import only for a required side effect at the entry point.
- Keep dependencies pointing inward. The scheduler can work with worker snapshots and return a placement. It must be possible to exercise that decision without starting gRPC, PostgreSQL or a model server.
- Prefer an existing package or the standard library. Before adding a module, identify the capability it provides, check its maintenance and license, and review the resulting module and checksum changes.
- For Python benchmark tools, group standard library, third-party and project imports in that order. Prefer absolute imports, keep distinct modules on separate lines and avoid wildcard imports.

## Backend correctness

- Pass `ctx context.Context` first on request-scoped calls. Carry the remaining deadline through queueing, RPC and inference. A durable job gets its own bounded execution lifetime after acceptance.
- Give each goroutine an owner, an exit condition and a way to wait for it. Bound queues by items and bytes. A slow stream must leave enough capacity for heartbeats and cancellation. Never hold a lock during network or disk I/O.
- Return errors with the failed operation and safe identifiers. Use `%w` when callers should inspect the cause. Match with `errors.Is` or `errors.As`. Log once where the outcome is decided. Avoid panics for bad input, overload and ordinary worker failures.
- Authenticate before looking up work. Scope reads, writes and cancellation to the caller's pool. Exclude credentials, prompts, generated text and raw token IDs from logs and traces. Keep request IDs out of metric labels.
- Enforce limits again on the worker. Reserve capacity before dispatch. Keep the reservation until the worker confirms release or the session is fenced. A successful stream write alone cannot prove acceptance or completion.
- Give retries one owner. Retry only eligible transient failures within the original deadline and attempt budget. Use bounded backoff with jitter. If a stream fails after the first visible output, report the interruption and never retry it silently.
- When durable jobs ship, commit the state change and outbox event together. Check the current owner epoch, session and attempt before accepting a result. Never hold the transaction open across an RPC. Treat a failed conditional update as a possible stale attempt.
- Change protobuf contracts additively. Reserve removed field numbers and names. Check an older worker against the new coordinator before shipping a protocol change.

## Inference decisions

1. **Filter first.** Check owner availability, tenant policy, cloud permission, model digest, tokenizer, template, context, memory, slots and budget. A fast worker that fails any hard constraint is ineligible.
2. **Compare time estimates.** Keep queue delay, network, model loading, uncached prompt processing and generation separate. Measure prefill and decode under the actual concurrency bucket. Compare eligible workers against a simple baseline.
3. **Verify at admission.** Render and tokenize with the selected model. Check the full context and requested output allowance. Never silently truncate, substitute weights or change quantization to improve a benchmark.
4. **Treat cache reuse as a prediction.** Scope hints to the tenant, model configuration, engine session and slot. Send the full input. Invalidate stale hints on restart or eviction. Record measured reuse separately.
5. **Keep the engine responsible for batching and KV allocation.** The coordinator assigns requests. Instrument engine behavior before changing either side of that boundary.

## Tests that catch real mistakes

| Change | Exercise | Required observation |
|---|---|---|
| Worker recovery | Let attempt 1 finish after attempt 2 commits | One terminal outcome. The stale reply cannot release another attempt's slot. |
| Streaming | Drop the worker just before output, then just after the first visible text | Only the first case can retry. The second ends explicitly incomplete. |
| Admission | Race two offers for the final slot and revoke cloud permission | At most one reservation. No new paid dispatch after revocation. |
| Cache routing | Restart a warm worker and present its old hint | The stale hint is ignored. The selected worker receives the full input and the approved model profile. |
| Backpressure | Stall one reader during a burst | Buffers stay bounded, other workers keep heartbeating and cancellation completes. |

Use table-driven tests for policy decisions. Drive lease expiry with a controlled clock and synchronize on observable events. Avoid sleeping to guess when a goroutine finished. Fuzz framing and request validation. Use real PostgreSQL and a real engine for claims about locking, tokenization, reuse or memory.

For performance changes, save the revision, hardware, runtime, model hash, prompt mix, output caps, concurrency and seed. Separate cold and warm runs. Report first visible output, inter-chunk gaps, queue time, completed requests within deadline, failures and spend. Report token intervals only with token timestamps. State what was simulated and what ran on physical machines.

## Review and commits

- For documentation, check links, names and `git diff --cached --check`. Once Go code exists, format touched files and run `go vet ./...`, `go test ./...` and `go test -race ./...` on a supported host. Report skipped checks honestly.
- Stage only the intended files. Read `git diff --cached` in full. Check for leaked data, debug output, accidental generated files and unrelated changes.
- Write a short imperative subject that names the change. Aim for about 50 characters when practical. Use an optional body to explain a failure or trade-off that the diff cannot show. Skip boilerplate, emoji, forced prefixes and a trailing period.
- Good subjects include `Reject results from expired worker sessions`, `Stop retrying after the first streamed token` and `Measure queue time separately from prefill`.
- Use the repository's configured Git identity. Never add AI or tool attribution, generated-by footers, bot signatures or automated co-author trailers. Never invent authorship or remove genuine contributor credit.
- Inspect `git log -1 --format=fuller` and `git status --short` after committing. Verify the author, committer, subject, body and trailers before pushing.

## Maintainer references

- [Go code review guidance](https://go.dev/wiki/CodeReviewComments), [Uber's Go style guide](https://github.com/uber-go/guide/blob/master/style.md) and [Dave Cheney on clarity](https://dave.cheney.net/2019/07/09/clear-is-better-than-clever) informed naming, imports and package boundaries. Tessera's comment and attribution rules are local choices.
- [Go error wrapping](https://go.dev/blog/go1.13-errors), [testing time](https://go.dev/blog/testing-time), [the race detector](https://go.dev/doc/articles/race_detector) and [PEP 8 imports](https://peps.python.org/pep-0008/#imports) cover implementation and testing details.
- [gRPC deadlines](https://grpc.io/docs/guides/deadlines/), [flow control](https://grpc.io/docs/guides/flow-control/), [protobuf compatibility](https://protobuf.dev/best-practices/dos-donts/) and [Amazon's retry guidance](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/) inform the worker protocol.
- [llama.cpp server contract](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md), [llm-d routing experiments](https://llm-d.ai/blog/sticky-until-saturated-token-aware-routing) and [vLLM metrics](https://docs.vllm.ai/en/stable/design/metrics/) guide inference measurements.
- [Google on small changes](https://google.github.io/eng-practices/review/developer/small-cls.html) and [Git's patch guide](https://git-scm.com/docs/SubmittingPatches) inform review and commit style.
