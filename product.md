# Tessera

**Connect your team's computers to one address and Tessera picks the best available machine for each AI request.**

A lab has an idle gaming PC, two laptops and occasionally a rented GPU. One student wants a quick code explanation. Another needs 800 examples scored by morning. Today they need to know which machine is free, where the model lives and what to rerun when a laptop sleeps. Tessera makes those decisions for a private group of machines.

The first customer to look for is a university lab or small development team with two to ten machines, workloads that can use the same open model, and permission to share those machines. The owner can take a computer back. The caller keeps the same API address.

**Status · Design proposal, 13 December 2026.** No software, infrastructure or benchmarks are delivered here. Numbers below are assumptions, examples, budgets or acceptance targets. [The build plan](plan.md) covers scope, infrastructure files, tests, operations and the live demo.

## A. The bet

Keep **one complete copy of a model on each eligible machine**. Let independent requests run in parallel. Three computers can finish a batch sooner even if none can make a single answer faster. Three 8 GB devices do not become a 24 GB accelerator.

The interesting decision happens when a new request arrives. Should it stay on a Mac that remembers the conversation, wait for the desktop that's faster at long answers, or use a paid GPU? An idle but cold GPU can be the slowest choice. A busy machine can still be the fastest. A technically fast machine may be forbidden from handling the prompt.

Build the part that makes and enforces that decision. Measure the actual performance of each machine under competing work. Give owners control over memory, availability and spend. Keep a record of what the scheduler predicted and what happened. **The product succeeds if the same hardware finishes more useful work within deadlines, or needs fewer paid GPU hours to achieve the same service level.**

The strongest reasons to pursue it are engineering depth, a legible failure demo and the ability to start on one laptop. Differentiation and access to representative mixed hardware are the weakest points. A 16 GB Mac can establish correctness. A throughput claim requires independent machines.

### The three-minute demo to build toward

1. A Mac and a gaming PC have the same small model loaded. An L4 registers with a different artifact and is excluded. Show the exact reason. Load the approved digest and finish a short calibration.
2. Release 100 independent, non-streaming requests with fixed IDs, mixed lengths and a shared-prefix subgroup. Watch admitted work, queues and predicted finish times. Only a few requests may actually decode at once.
3. Power down the PC while it has jobs. The coordinator fences its attempts, moves eligible work and ignores a delayed result from the old process. Show requests that would miss their deadline, too.
4. Join a replacement worker. Show its transition from unmeasured to ready and the queue draining. Reconcile every ID against one final outcome. Separately interrupt a visible stream to demonstrate the explicit failure boundary.

A warm, pre-staged small model keeps this demo short. Include setup and model download time in the cold-start benchmark. A simulated worker should be visibly labelled.

## B. Research and the opportunity

### Closest systems

The common features in the left column already exist. The right column contains design judgments. Live documentation and repositories were checked on 13 December 2026. Dates below refer to publications, revisions or issue events where given.

| Original source | What the source documents | Consequence for Tessera |
|---|---|---|
| [GPUStack scheduler, v2.0](https://docs.gpustack.ai/2.0/scheduler/) and [project](https://github.com/gpustack/gpustack) | Filters placements by backend and fit, including single-device, multi-device and distributed cases. Supports operational management of inference clusters. | Closest platform competitor. Separate placing a model from selecting a replica for one request. Skip its management UI and breadth of accelerators. |
| [Olla](https://github.com/thushan/olla) and [LocalAI](https://github.com/mudler/LocalAI) | Olla discovers models and balances local and remote inference endpoints with failover. LocalAI includes distributed operation. | An endpoint and retries alone offer little differentiation. Use Olla as an off-the-shelf baseline. |
| [exo](https://github.com/exo-explore/exo), [HiveLink](https://github.com/Kikobuf/hivelink) and [Petals](https://github.com/bigscience-workshop/petals) | Projects for combining devices to run models. Petals routes through distributed blocks. HiveLink describes a mixed-platform cluster and a roadmap. | Pooling machines is established. Optimize many requests to full replicas first. Treat advertised roadmap items as unverified. |
| [Ray Serve prefix routing](https://github.com/ray-project/ray/blob/master/doc/source/serve/llm/user-guides/prefix-aware-routing.md) | Checks load imbalance and can fall back to power-of-two choices when affinity is too expensive. | First strong baseline. Sample two compatible replicas and compare outstanding work. |
| [NVIDIA Dynamo](https://docs.nvidia.com/dynamo/knowledge-base/concepts/system-architecture/kv-aware-routing) and [migration](https://docs.nvidia.com/dynamo/kubernetes/fault-tolerance/request-migration) | Weighs reusable KV state against active load. Supports configurable request migration. | Borrow the comparison in units of time. Cache hints from laptops are weaker than engine events. Migration requires a separate contract. |
| [llm-d, 17 Aug 2026](https://llm-d.ai/blog/sticky-until-saturated-token-aware-routing) and [Mistral's router repository](https://github.com/mistralai/llm-d-router-public) | Token pressure and active-stream count can matter differently for prompt-heavy and generation-heavy work. The router separates endpoint selection from proxying. | Track both outstanding prompt work and active sequences. Do not compress them into an arbitrary hardware score. |
| [llm-d batch gateway](https://github.com/llm-d/llm-d-batch-gateway) and [LumiOpen Dispatcher](https://github.com/LumiOpen/dispatcher) | Adaptive batch dispatch and resumable distributed inference already exist in Kubernetes and HPC settings. | The useful comparison is setup effort and performance on intermittent, owner-controlled devices. |
| [Apple ML Research, 15 Oct 2026](https://machinelearning.apple.com/research/mlx-distributed-inference) and [llama.cpp RPC](https://github.com/ggml-org/llama.cpp/blob/master/tools/rpc/README.md) | Distributed execution introduces communication and sequential pipeline stages. Remote device access has different operational requirements from serving HTTP. | Keep raw engine and RPC ports private. Test splitting only for a model that otherwise fails to fit. |

**What remains uncertain.** A small operator may already be well served by GPUStack or a few fixed Olla priorities. Tessera's testable advantage is a five-minute join for a preconfigured worker, measured predictions under changing desktop load, and an explicit choice between waiting and paying. No claim of first invention. If simple routing matches it, keep the simple policy and publish the result.

### Recurring failures that influence the design

- [exo #957, opened 22 Dec 2025](https://github.com/exo-explore/exo/issues/957) discusses bandwidth and latency in placement. [exo #2430, opened 13 Oct and closed 29 Oct 2026](https://github.com/exo-explore/exo/issues/2430) describes an uneven-memory placement that looked feasible in aggregate. Validate **per-device** fit and run a real canary.
- [llama.cpp #22942, opened 11 May and closed 9 Jun 2026](https://github.com/ggml-org/llama.cpp/issues/22942) documents a slot-local reuse problem. A previous request on the same host is only a hint. Measure actual reuse.
- [LiteLLM #30244, 11–16 Jun 2026](https://github.com/BerriAI/litellm/issues/30244) and [SGLang #20623, 15–23 Mar 2026](https://github.com/sgl-project/sglang/issues/20623) describe work persisting after disconnects. Keep a slot charged until the worker confirms release. These are historical reports, not claims that current versions remain broken.
- [llm-d's migration proposal, 10 Aug 2026](https://github.com/llm-d/llm-d-router/issues/2345) outlines continuing from token IDs. Adopt the simpler retry-before-output rule first. A proposal is weaker evidence than a shipped feature.

### Research translated into engineering choices

| Paper and date | Problem and implementation | Limitation, usable idea and public material |
|---|---|---|
| [Distributed Inference and Fine-tuning, 13 Dec 2023](https://arxiv.org/html/2312.08361v1) | Unreliable volunteers host pieces of a model. Clients choose routes through blocks and recover from failures. | Network hops affect every generated token. Borrow failure-aware routing, defer partitioning. [Petals code](https://github.com/bigscience-workshop/petals) is public. |
| [PagedAttention, 12 Sep 2023](https://arxiv.org/abs/2309.06180) | Dynamic KV allocations waste memory. vLLM maps sequences to reusable blocks. | A worker's block allocator is engine-specific. Consume capacity metrics and leave allocation to [vLLM](https://github.com/vllm-project/vllm). |
| [Mélange, 22 Jul 2024 revision](https://arxiv.org/html/2404.14527v4) | A cost-efficient GPU mix depends on request lengths and latency goals. Profiles feed an allocation optimizer. | The four GPU types studied do not predict a Mac's speed. Borrow length-bucket profiling and derive a local cost curve. Paper public, matching full trace and code bundle unverified. |
| [Sarathi-Serve, OSDI July 2024](https://www.usenix.org/conference/osdi24/presentation/agrawal) | A long prefill can stall active decodes. Chunks and scheduling interleave the two. | A cluster router lacks control over individual kernel launches. Test mixed-length interference. [Research implementation](https://github.com/microsoft/sarathi-serve) available. |
| [JITServe, NSDI 4–6 May 2026](https://www.usenix.org/conference/nsdi26/presentation/zhang-wei) | Different callers have different deadlines and uncertain remaining work. Estimates evolve during generation. | Port residual-time estimates and measure on-time completions. Skip the full scheduler. [Code](https://github.com/UIUC-MLSys/JITServe) and talk available. |
| [Towards Distributed Inference on a P2P Network, 7 May 2026](https://arxiv.org/html/2606.17059v1) | Peers gossip summaries of cached prefixes and use approximate radix-tree matches. | Simulation with skew and network sensitivity. Use expiring hints at one coordinator. Paper public, executable artifact unverified. |
| [LUMEN, 16 Jun 2026](https://arxiv.org/html/2606.17787v1) | Recovery floods survivors after a failure. It coordinates checkpoint placement and load-aware redistribution. | Borrow a retry admission budget. A GPU checkpoint protocol is excessive for independent requests. Prototype and simulation described, public package unverified. |
| [Vesta, 10 Oct 2026](https://arxiv.org/html/2610.14686v1) | Sticking to cached sessions creates queues. It separates the cache holder from the executor and weighs transfer and backlog. | Assume no portable KV on mixed runtimes. Adopt the break-even calculation for recomputation. Public preprint, code and production trace access unverified. |
| [TOPAS, 7 Dec 2026 revision](https://arxiv.org/html/2608.25523v2) | Keeping agent prefixes competes with batch memory. A workflow-aware SGLang scheduler evaluates graph workloads. | Tessera cannot assume knowledge of future agent steps. Test repeating prompt families and measure eviction. Public paper, matching artifact unverified. |
| [Prism, 9 Dec 2026](https://arxiv.org/html/2612.14893v1) | A prefill pass yields semantic and output-length signals for separate prefill and decode pools. | Extra inference and separate hardware pools are unjustified here. Start with empirical output distributions. Public preprint, exact evaluation package unverified. |

Recent preprints are design leads. None of their speedups are estimates for Tessera. The 30-day and 90-day scans were anchored to 13 December 2026. The [withdrawn retry study](https://arxiv.org/abs/2611.08684) is excluded from the evidence.

### What companies sell and what that changes

| Source | Buyer and product | Design implication |
|---|---|---|
| [OpenRelay, YC Summer 2026, launch listed 12 Nov 2026](https://www.ycombinator.com/companies/openrelay) | Teams buy access across accelerators and providers through a single endpoint. | A single endpoint is table stakes. Give small groups control over which owned computers can run a request. |
| [Nodus Compute, YC Fall 2026](https://www.ycombinator.com/companies/nodus-compute) and [OneTriangle, YC Summer 2026](https://www.ycombinator.com/companies/onetriangle) | The first markets utilization across jobs. The second targets prefill through cache transfer. | Test idle work and cache reuse separately. Both can hurt interactive users under load. |
| [Lucebox, YC directory lists Winter 2027](https://www.ycombinator.com/companies/lucebox) and [Magnitude](https://www.ycombinator.com/companies/magnitude) | Local inference appliances and software for everyday hardware. The future batch label is a listing, not a completed cohort. | A Mac owner values being able to reclaim the machine. Joining a pool has to be reversible. |
| [Baseten stack](https://www.baseten.co/resources/guide/the-baseten-inference-stack/) · [3 Dec 2026, $3B Series G announcement](https://www.baseten.co/blog/announcing-our-series-g/) | Managed inference for companies paying for performance, capacity and operations. | Compare deployment effort, queue time and cost per successful request against simply renting service. |
| [Modal cold starts](https://modal.com/docs/guide/cold-start) · [14 Oct 2026, $750M Series D](https://modal.com/blog/1-billion-annualized-run-rate-series-d) | Developers pay for serverless compute and fast startup. | Measure download, load and warm-up separately. Never count provisioning capacity as ready. |
| [Fireworks](https://docs.fireworks.ai/) · [15 Jul 2026, $1.505B Series D](https://fireworks.ai/blog/fireworks-series-d-funding) | Per-token service or dedicated capacity for teams running open models. | Show both incremental job cost and the full cost of keeping a GPU allocated. |
| [Inferact, January 2026 announcement](https://inferact.ai/news/introducing-inferact-building-the-future-of-ai-inference) | Commercial inference infrastructure around vLLM. Reports $150M raised as of that month. | Adopt a mature engine. Do not spend the first six weeks porting kernels. |

Funding amounts are issuer reports. The primary announcements include investors such as a16z, Sequoia, Lightspeed, Accel, General Catalyst, Redpoint, Amplify, Lux, Greylock, Bessemer, Index and NVIDIA. [Founders Fund's Crusoe listing](https://foundersfund.com/company/crusoe/) and [NEA's Positron investment](https://www.nea.com/blog/nea-investment-in-positron-ai) concern other parts of the stack. Searches for Benchmark and Khosla did not yield a comparably useful primary source for this design. No adoption, speed or technical-quality inference follows from funding.

### Competition results worth learning from

- **Closest match.** Robots with Redundant Inference received NVIDIA’s Choice at the Google DeepMind and AGI House Gemma Hardware Hackathon on 24 October 2026. The [LiteRT community write-up, 24 November](https://huggingface.co/blog/litert-community/gemma-hardware-hackathon-from-trails-to-robots) describes local failover using context reconstruction, with demo and code links. Its timing is a team report. Borrow the live unplug test and break recovery time into detection, requeue, prefill and first output.
- **Distributed model execution.** [ComputePool at ETHGlobal Open Agents](https://ethglobal.com/showcase/computepool-cxb6m) split model layers across devices. The organizer lists a KeeperHub Builder Feedback Bounty. This was a sponsor award. The useful experiment is measuring bytes and delay per generated token when a model spans hosts.
- **Evaluation discipline.** [ICML 2026 AdaptFM Efficient LLM Challenge](https://adaptfm.gitlab.io/competition-results/) lists Saisamarth Taluri first. The organizers fixed a model and A10G, imposed quality checks and varied prompt length. Apply this design before comparing schedulers. This was a single-GPU competition.
- [ShardCompute](https://devpost.com/software/shardcompute) was a Hack@Brown 2026 submission. I could not verify a win. No claim of a global grand prize for this exact kind of scheduler is supported by the material reviewed.

## C. Five things a team can do

These are proposed capabilities. The first three define a useful release. The last two must earn their place in experiments.

| User action | System behavior and why it matters | Acceptance test |
|---|---|---|
| **Lend a machine for an hour** | Join outbound, set a memory ceiling, slot count and end time. Benchmark a known model. Stop offering work before the owner's cutoff. A local override always wins. This makes borrowing a workstation practical. | Set a short window, start work, suspend and wake. No new work after cutoff. A new session cannot revive old assignments. Measure time until memory is returned. |
| **Send a request with a deadline and a spending limit** | Filter on model digest, permissions and capacity. Predict completion for eligible workers. Prefer local work that meets the target. Pay only with explicit permission. Expose the alternatives in milliseconds and cents. | Hold out mixed traces. Compare deadline attainment and billed hours with fastest-only and least-loaded policies. Enforce a zero-cloud policy even when local machines fail. |
| **Run a batch through a failure** | Give each item an ID. Retry unfinished items under a bounded budget. Return one terminal record per ID with attempt history. Let the owner drain a machine without losing accepted results. | Kill a busy worker, return its stale result, then join a replacement. Reconcile 100 unique IDs including failures. Restart the coordinator only after durable jobs ship. |
| **Run evaluations in spare capacity** | A second queue sends small, prefix-related groups when foreground latency has headroom. If the owner starts using their GPU, reduce admissions and then drain. This trades batch speed for interactive responsiveness. | Sweep 0–90% foreground load. Measure completed background items with a predeclared foreground p95 regression limit. Include starvation and long non-preemptible generations. |
| **Ask whether another GPU would help before renting it** | Replay a sanitized trace against a measured candidate device profile. Report latency, likely misses, billed runtime and uncertainty. Suggest no purchase when evidence is too weak. | Hide one real worker from a trace, predict its contribution, then repeat the workload with it. Suppress recommendations outside the calibration range. |

### The three differentiators to prove

**1. A deadline with a price tag.** Ask whether tonight's evaluation can finish by 08:00 on donated capacity and what the smallest paid extension would cost. Replay each allowed scenario, including startup time and the worker's leave window. Return a range and the expected number of late items. [Vidur, revised 21 May 2024](https://arxiv.org/abs/2405.05465) uses profiling and simulation for deployment choices. Its [public implementation](https://github.com/microsoft/vidur) does not validate Tessera's simpler estimator. [ShuntServe, 17 Jun 2026](https://arxiv.org/html/2606.18600v1) models heterogeneous spot availability and placement. Use correlated outage scenarios, defer partition optimization. Its exact trace bundle was not verified.

**2. Give owners their machines back.** Reserve an end time and a maximum uninterrupted batch item duration. If an unrelated app starts consuming the GPU, lower concurrency immediately on measured slowdown. [ConServe, revised 3 Sep 2025](https://arxiv.org/html/2410.01228v2) mixes latency-sensitive and offline work using engine-level techniques. [Edro, 10 Dec 2026](https://arxiv.org/html/2612.16178v1) senses memory-bandwidth contention on GPU and gates execution. Tessera can only react between requests without modifying the engine. Report that delay. Public papers, matching code packages unverified.

**3. Send related work together until it hurts.** Group an evaluation by tenant-scoped token prefix and offer short runs to a warm replica. Break a group when the queue cost exceeds saved prefill or another customer waits too long. [BatchLLM, revised 22 Apr 2026](https://arxiv.org/html/2412.03594v3) reorders groups and optimizes batching inside the engine. Borrow ordering only. The actual code package was not verified. This becomes a useful open-source contribution if a policy that runs outside the engine reliably beats fixed affinity on mixed devices.

## D. System architecture

### First release

```text
              trusted team network, one scheduling owner
  API caller ── HTTP POST / SSE ──► tessera serve
                                    ├─ API, auth, bounded queues
                                    ├─ scheduler, leases, admission
                                    └─ in-memory results and event ring
                                      ▲          ▲          ▲
                    outbound gRPC/TLS │          │          │
                               Mac worker   PC worker   GPU worker
                               Metal        CUDA        CUDA
                                  │            │            │
                               loopback HTTP to each local llama-server
                                  └────────────┬────────────┘
                                pinned GGUF files on local disk
                                               ▲
                            authorized HTTPS download on cache miss
                                 signed manifest + model store
```

One Go binary, two long-running roles, plus CLI subcommands. Workers open the connections so a laptop can sit behind NAT. Only private-network participants with explicit permission join. Serve model files directly from a trusted source. The coordinator never relays weight downloads or receives shell commands. Metal runs natively on macOS. Linux CUDA workers can use a pinned container later.

| State | Authority | Lifetime and recovery |
|---|---|---|
| Owner limits, model files, engine process, real capacity | Worker | Local config and content-addressed disk cache. Refuse work locally even if a remote estimate is wrong. |
| Session generation, reserved slots, queue, current attempt | One scheduler loop per pool | RAM first. A restart closes sessions and fails outstanding requests explicitly. Rejoin and issue new session IDs. |
| Public result, idempotency and cancellation | Coordinator | First terminal transition wins. The first release retains results for a bounded time in memory. Durable batch version moves these transitions to PostgreSQL. |
| Prefix hint, observed speeds, RTT | Scheduler estimates, worker observations | Soft state. Forget on unload, session change, model revision or expiry. Never skip sending input on a hint. |
| Token KV blocks, continuous batch | Inference engine | Engine-local. Do not replicate pointers or rely on block layout across builds. |
| Versioned model manifest | Administrator | Immutable digest, source, license, tokenizer, template and accepted runtime builds. Revoke a manifest to stop new work. |

### A request in order

1. The caller posts a message, a model alias, an output cap and an optional deadline. Resolve the immutable model profile. Validate allowed machines, input bytes, authentication, body fingerprint and quota before joining a bounded queue.
2. Estimate tokens using a calibrated length bucket. The selected worker renders the pinned template, calls its local tokenizer and checks the exact context bound before inference. On an underestimate it declines with the exact size. Re-pick once or return a typed context error.
3. The scheduler reserves a slot synchronously and creates an offer with a unique attempt, worker session and deadline. A worker accepts only if its local slot and memory checks pass. No prompt leaves the coordinator before policy evaluation.
4. After acceptance send a start message. The worker sends one local completion request. The engine owns tensor computation, KV placement and continuous batching. Each chunk carries the attempt and increasing sequence number. An acknowledgement alone cannot publish output.
5. The coordinator checks the active attempt and forwards bounded SSE events or buffers a capped non-stream result. First external data commits the stream to that attempt. A successful non-stream result is committed before returning it. Release the reservation only after terminal confirmation or session fencing.
6. Write observed queue, startup, prefill, generation, reuse and transfer metrics. Refit only the matching hardware and runtime bucket. The next decision can use that sample.

### A failure at request 47

```text
T0   PC session 8 accepts item 47, attempt 1. Output is buffered.
T1   PC sleeps. No progress or heartbeat arrives.
T2   After three missed 2 s heartbeats, stop dispatch and fence session 8.
T3   Advance item 47 to attempt 2 if time and retry budget remain.
T4   Mac session 3 accepts it. A replacement GPU joins and calibrates.
T5   A late result from PC session 8 fails the attempt check.
T6   Mac commits item 47. PC rejoins with a fresh session and empty hints.
```

A transport close can cause faster detection. A partition can duplicate computation. A fenced attempt cannot commit. Never grant another slot on the isolated PC until it reconnects and reconciles or stops old work. For a stream that has already emitted data, terminate with a documented incomplete-stream error and no normal success marker. A separate opt-in continuation experiment belongs after the correctness suite. Tools, payments and other external side effects are outside the retry contract.

## E. Implementation contracts

### What to build

Use **Go** for the coordinator, worker and CLI. One compiled program supports macOS and Linux with straightforward packaging. Goroutines and cancellation contexts suit long connections. Python is optional for offline analysis. Use a separate native llama.cpp process to avoid mixing GPU library lifetimes with the coordinator. A TypeScript server could handle the HTTP workload, but Go gives you one deployment artifact and a chance to learn concurrency through real failure cases. Rust, CUDA, Java and new model training can wait.

Build the admission policy, profiling, session fencing, replay, scheduler and fault harness. Reuse llama.cpp, its tokenizer and templates, gRPC, standard TLS, PostgreSQL, OpenTelemetry and a proven object store. The engineering contribution is distributed inference serving. Model execution remains inside an existing engine.

| Interface | Contract |
|---|---|
| `POST /v1/chat/completions` | OpenAI-style text subset. Single choice, fixed model, bounded messages, output cap, temperature and streaming. Reject unsupported tools, images, arbitrary adapters and extra fields explicitly. No blanket compatibility claim. |
| `POST /v1/jobs` and `GET /v1/jobs/{id}` | Non-stream jobs. Return 202 with ID, deadline and retention. A repeated tenant and idempotency key with the same canonical body returns the same job, changed body returns 409. Add bulk JSONL ingestion later. |
| `DELETE /v1/jobs/{id}` | Idempotent cancel. A terminal result stays terminal. Cancel supersedes uncommitted output, releases only after worker cleanup and prevents retry. |
| `GET /v1/workers` and `GET /v1/jobs/{id}/placement` | Operator-scoped, stable cursor by creation time and ID. Include eligible estimates, rejection reasons, observed times and model digest. No prompt text. |
| `Worker.Connect` | Outbound bidirectional gRPC control stream with register, heartbeat, offer, accept, reject, cancel and drain. Version, pool, session, monotonically increasing sequence, worker generation and limits on all mutable messages. |
| `Worker.Run` | Worker opens a bidirectional stream for an accepted attempt. Coordinator validates the reservation then sends input. Worker returns progress, chunks and terminal outcome. Reserve bounded buffers and isolate control from data backpressure. |
| Local engine adapter | Restrict to loopback. Probe health and properties, then local tokenization, generation, timings and slot state. Use native completion for exact token arrays only after testing template rendering. For chat, validate against the engine's rendered template. |

Proposed headers are `Idempotency-Key`, `Tessera-Deadline-Ms` (relative at entry) and `Tessera-Cloud` (deny by default). The authenticated pool policy can tighten limits. Send 400 for schema errors, 413 for size, 422 for model or context incompatibility, 429 with a retry delay for quota, 503 for unavailable eligible capacity and 504 for expiry. Once headers are sent, errors use SSE and the connection closes. A partial stream cannot become a retryable whole job.

### Scheduling in units of time

**Two separate decisions.** Model placement determines what to preload when a worker joins. Request routing chooses among ready replicas. The MVP serves one preloaded digest. Later, cold placement uses a per-device single-flight loader, verified temporary downloads, atomic rename, bounded disk LRU and a no-evict rule for active models. Only load on demand if permitted and predicted to beat waiting. The manifest belongs in a small registry. The data belongs on workers' disks.

**Calibration.** A new worker measures cold load and warm service. Start with short and long prompts at one active slot, then test two and four slots if the owner permits. Keep observations by hardware, engine build, quantization, prompt bucket, output bucket, active sequences and model digest. Measure actual memory high-water marks and throughput. Memory bandwidth is a diagnostic, never a proxy for end-to-end speed. A Mac's unified memory is shared with the OS. Use a conservative owner limit and refuse admissions under memory pressure.

For a conventional decoder an initial KV estimate in bytes per token is `2 × layers × KV heads × head dimension × bytes per element`. For 24 layers, 8 KV heads, dimension 128 and FP16 this is 98,304 bytes per token or 384 MiB for 4,096 tokens. Confirm with real engine allocations. Sliding windows, hybrid layers, quantized KV, scratch space and shared blocks change this. When a runtime preallocates an arena, account for its physical memory once and track logical token occupancy separately.

**Hard eligibility.** Filter by tenant, owner window, consent to cloud, session freshness, exact weights and tokenizer, runtime features, context, slot availability, memory and permitted spend. A configured limit is a hard ceiling. A prediction never overrides one. A worker repeats the check. Maintain one bounded queue at the coordinator, with no hidden unbounded worker backlog.

**Decision procedure, in order**

1. Pick a tenant by deficit round robin, charging estimated service time. Age waiting items within each class. Protect a minimum interactive allocation and limit retries. Use a plain FIFO in the first working prototype.
2. For each compatible worker, estimate milliseconds until the next slot, network RTT and upload time, load time if allowed, prompt processing and generation. Only dispatch to a free slot. If the best future slot is busy, wait for a completion or short timer and reconsider. Bound deliberate waiting so an unstable estimate cannot strand work.
3. Use `finish = wait + network + load + (input − expected_reuse) / prefill_rate + expected_output / decode_rate`, with rates in tokens per second and all terms converted to seconds. Estimate time to first token separately with one decode step. Derive output from observed quantiles bounded by the caller's cap. Reserve memory against the cap. Add a measured upper residual margin for deadline checks. A sum of component p95s is not an end-to-end p95.
4. Select the cheapest eligible placement within the target, then earliest predicted finish, then stable worker ID. If none can meet a soft target, pick earliest permitted finish and mark predicted late. Reject a hard deadline that cannot be met with a reason. Paid placements require an atomic remaining-budget reservation. Never silently start a rental.
5. Reserve the slot, logical context and attempt in the same scheduler turn before any network I/O. Send through a bounded mailbox. A failed offer releases only its own reservation. Update service estimates on completion, excluding retries and cold loads from warm buckets.

**Worked example, illustrative inputs.** A 2,000-token prompt needs 80 output tokens. All three workers are warm. The deadline is 5 seconds. Assume no uncertainty margin just for this arithmetic.

| Worker | Queue + network | Expected reuse | Prefill / decode tok/s | Predicted finish |
|---|---:|---:|---:|---:|
| Mac | 0.10 s | 1,800 | 400 / 20 | 4.60 s |
| Desktop | 2.40 s | 0 | 1,000 / 50 | 6.00 s |
| Rented GPU | 0.15 s | 0 | 2,000 / 80 | 2.15 s |

Choose the Mac when local use costs less and the target is met. Invalidate its cache and it becomes 9.10 s. A paid worker can now earn its keep if the user opted in. With cloud forbidden, reject a hard 5 s deadline or disclose the desktop's predicted delay. At actual rollout apply an uncertainty margin learned from held-out runs.

**Cache evidence.** Start with zero reuse. Later use keyed, cumulative hashes over exact rendered token blocks scoped to tenant, digest, template, adapter, engine generation and slot. Send token counts and keyed hashes only when the adapter can produce them. Apply an empirical hit probability, expiry and upper bound. Confirm against the engine's cache counters. Drop hints on mismatch. Always send full input. Separate tenants onto different engine processes when the runtime cannot isolate shared prefix caches.

**Implementation checks.** The [llama.cpp server API](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) documents slots, context, health and timings. At the reviewed source revision, [the response reader posts cancellation at the front of the queue](https://github.com/ggml-org/llama.cpp/blob/6790357d4f99d81e3ead72b4e7f64e33467d6066/tools/server/server-queue.cpp#L618-L636) and [the server releases a matching slot](https://github.com/ggml-org/llama.cpp/blob/6790357d4f99d81e3ead72b4e7f64e33467d6066/tools/server/server-context.cpp#L3099-L3109). Confirm behavior on the selected release, including when cancellation races natural completion. The [vLLM token API](https://docs.vllm.ai/en/stable/serving/online_serving/token_in_token_out/) is useful for a later separate backend profile. Do not interchange weights merely because their display names match.

### Concurrency, durability and ownership

One event loop owns mutable scheduling state per pool. HTTP handlers, gRPC readers and timers post typed events. Never block the loop on disk, model loading or a slow stream. Use a bounded outbound writer per connection, one reader and a cancellation context per attempt. Limit each stream to 64 KiB of pending data, then cancel a stalled client. A gRPC send completing does not acknowledge execution.

| PostgreSQL relation, introduced with durable jobs | Important columns and constraints |
|---|---|
| pools / workers | tenant, pool, worker ID, key fingerprint, policy, generation, revoked_at. Unique identity per pool. Heartbeat samples stay in memory. |
| models | digest primary key, tokenizer and template hashes, quantization, context, artifact location, approved runtime, license. |
| jobs | tenant, job ID, idempotency key, fingerprint, model digest, state, active attempt, deadline, encrypted input reference, result reference, expires_at. Unique tenant and key. Partial index on pool, priority, created_at for queued rows. |
| attempts | job ID, ordinal, worker ID, session, owner epoch, lease expiry, estimates, measured durations, failure reason. Primary key on job and ordinal. |
| budgets / reservations | Pool, billing window, allocated cap, reserved amount and settled amount in integer microdollars. Unique attempt reservation. Reconcile leases and actual provider runtime. |
| outbox | Event ID, tenant, job, sequence, payload version, created and published times. Unique job and sequence. Partial index on unpublished items. |

For batch work, write a job and its initial event in one transaction. Claim a small ordered page with row locking and [SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html). Use database time for lease expiry. Before dispatch, atomically reserve the budget and advance the attempt. Commit before the RPC. A completion transaction must match running state, active attempt, owner epoch, worker session and valid lease. Compare the pool epoch under lock, record success and enqueue the outbox event together. Zero affected rows means stale or redundant work. Store large output under a unique attempt key before committing its reference. Garbage collect unreferenced objects.

Retry short transactions on conflicts with bounded jitter. Keep a consistent lock order of pool, budget, job and attempt. A reaper returns expired uncommitted jobs to the queue subject to deadline and retry limit. Use a new owner epoch after coordinator failover. A partitioned scheduler that cannot renew ownership stops dispatching. At-least-once execution and one committed terminal outcome are compatible. Exactly-once physical inference is not promised.

**Kafka at scale.** When pricing, fleet analysis and simulator replay need independent consumers with longer retention, publish the outbox to `tessera.job-events.v1`, keyed by tenant and job. Include attempt, event ID, sequence, bucketed token counts, prediction, latency and outcome. No raw prompts, tokens or secrets. Use idempotent producers, replication across three failure domains, acknowledgements from all in-sync replicas and a minimum of two in sync. Consumers deduplicate and detect gaps by job sequence. Store replay traces in object storage. If Kafka stalls, the outbox accumulates to a cap, pause optional analytics and throttle new durable intake before disk fills. Live token delivery never waits on Kafka. Until that fan-out exists, a PostgreSQL poller and local trace files suffice.

## F. Engineering decisions

The [implementation matrix](plan.md#engineering-matrix) assigns each technology to a stage and test. The first deployment has a single scheduling owner, bounded memory and an explicit restart boundary. Durable batch jobs change the authority to PostgreSQL. Cache state remains disposable throughout.

### Security boundaries

Tessera is a private pool. **Anyone administering a worker can potentially read the prompts, outputs and model material sent to it.** TLS protects traffic in transit. It cannot solve that problem. Reject anonymous peers, use a separate pool for sensitive workloads and require explicit permission for remote execution. A cloud-hosted coordinator also sees plaintext. A local-only deployment keeps the coordinator local.

- Enroll via an expiring, single-use secret bound to a pool. Generate worker keys locally, authenticate with mutual TLS, rotate and revoke identities. Only operators approve model manifests. A caller key can submit and read its own jobs. Tenant identity comes from credentials. Scope every lookup, including cancellation and logs. Test cross-tenant ID swaps and worker revocation during a job.
- Private networking first. Bind llama-server to loopback. Restrict worker egress to coordinator and approved artifact origins. Refuse user-provided model URLs, redirects, filesystem paths, binaries and launch flags. Verify model size, digest and license before activation. Limit disk use, run unprivileged and sign releases. Never mount a Docker socket.
- Limit input, context, output, queue bytes, active streams, concurrency and cost per tenant. Recheck before start. No tools, MCP servers or shell execution. Treat prompts and output as untrusted data. A prompt cannot change scheduling policy. Escape control sequences in terminal output.
- Retain zero prompt content in logs. Memory-only results expire after ten minutes or earlier under the published admission bound. Durable inputs and outputs expire within 24 hours by default, encrypted with tenant-scoped access. Retain compact operational records seven days. Scope backups and document delayed deletion. No medical, customer or fleet records in benchmarks.
- Validate against [OWASP API Security Top 10](https://owasp.org/API-Security/editions/2023/en/0x11-t10/) with bounds, authorization tests, dependency scanning and egress tests. Malicious hosts can lie about speed or output. Trust approved operators only. A public GPU exchange would require a different product.

## G. Capacity, cost and limits

### Unit of scale

Users here are **end users of applications served by Tessera**, not ten million cluster operators. The large deployment is a fleet of isolated pools. A three-machine private cluster does not serve ten million people. The workload is intentionally explicit so it can be replaced with measurements.

Assume 30% MAU, 10% DAU, six inference calls per DAU per day, one call per 60-second active session on average and one response stream per call. Peak is six times the daily mean. A request averages 512 input and 128 generated tokens. Mean time in service is assumed to be eight seconds, including initial processing. Estimates below ignore retry amplification. Decimal GB and KB are used except where noted.

| Registered | MAU / DAU | Calls/day | Mean / peak RPS | Peak active sessions | Concurrent inference | Bidirectional peak Mbps |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 30 / 10 | 60 | .00069 / .0042 | .25 | .033 | .00053 |
| 1,000 | 300 / 100 | 600 | .0069 / .042 | 2.5 | .33 | .0053 |
| 10,000 | 3k / 1k | 6,000 | .069 / .417 | 25 | 3.33 | .053 |
| 100,000 | 30k / 10k | 60k | .694 / 4.17 | 250 | 33.3 | .533 |
| 1,000,000 | 300k / 100k | 600k | 6.94 / 41.7 | 2,500 | 333 | 5.33 |
| 10,000,000 | 3M / 1M | 6M | 69.44 / 416.7 | 25,000 | 3,333 | 53.33 |

Mean = calls/day ÷ 86,400. Peak sessions and in-flight requests use arrival rate × residence time. Fractions are expectations. Every live deployment still needs at least one worker. Assume 16 KB per call across both legs combined, including batched streaming framing. At peak multiply RPS by 0.128 for Mbps. Measure actual framing, TLS, keepalive, telemetry, artifact distribution and retransmissions separately.

### Capacity worksheet

One **reference worker** is a planning unit for a small quantized model at a calibrated batch size. Assume 1,500 aggregate prompt tokens/s or 200 aggregate decode tokens/s, additive service demand and 70% utilization. These are placeholders, not L4 or Mac benchmarks. Service demand is 512/1500 + 128/200 = 0.9813 worker-seconds. Hence a worker sustains about 0.713 requests/s at the target. Check that eight simultaneous slots fit and that the assumed eight-second average is consistent with measured per-stream speeds. If not, recalculate.

| Registered | DB GB | Peak logical reads / writes per s | Queue cap, items | App tasks | Reference workers | KV allowance, GiB | First bottleneck to test |
|---:|---:|---:|---:|---:|---:|---:|---|
| 100 | .00073 | .004 / .008 | 100 | 1 | 1 | 2 | Memory and thermal throttling |
| 1k | .0073 | .042 / .083 | 100 | 1 | 1 | 2 | Laptop availability and model startup |
| 10k | .073 | .417 / .833 | 100 | 1 | 1 | 2 | Concurrent long decodes and burst wait |
| 100k | .73 | 4.17 / 8.33 | 125 | 2 | 6 | 12 | Failover headroom and cold replicas |
| 1M | 7.3 | 41.7 / 83.3 | 1,250 | 2 | 59 | 118 | Prefix hot spots and pool imbalance |
| 10M | 73 | 416.7 / 833.3 | 12,500 | 10 | 585 | 1,170 | GPU supply, correlated losses and cost |

- Assume 1 KB/account plus seven days × calls/day × 1.5 KB including indexes for compact metadata. For durable operation count one read and two logical write transitions per call. Attempts, outbox rows, WAL, leases and retries increase physical I/O. Provision at least twice the estimate, minimum 20 GB on RDS. Payloads are extra. One day of 4 KB/job at 6M jobs/day adds 24 GB. The memory-only MVP has no DB writes.
- Queue cap = max(100, 30 seconds × peak RPS), plus a byte cap and stricter interactive deadlines. This is an emergency ceiling. A full queue at the 100-user stage would already be intolerable for chat. Keep excess durable work on disk. Reject when predicted wait breaks a hard target.
- Assume 100 new calls/s and 1,000 active streams per Go task, subject to load tests including slow readers. In the HA tier, provision twice the larger rounded requirement for two zones. Separate pool ownership across tasks. Each replica must handle its streams plus control traffic. Plan 64 KiB per output buffer, about 208 MiB fleet-wide at 3,333 streams before overhead. Cache hints are capped at 32 MiB/task. Redis allocation is zero.
- Assume 2 GiB KV memory per reference worker, in addition to weights and scratch. Eight slots × 2,048 tokens × 96 KiB = 1.5 GiB for the example decoder. Replace with measured model geometry. Do not transfer this number to a different model. Slot count also imposes a floor of ceil(concurrency/8) workers.
- At 10M, peak demand is about 213k prompt and 53k output tokens/s. The 585-worker result assumes a fleet that shares work perfectly. A 20% loss requires about 732 installed units to preserve the same planning headroom. Tenant restrictions, model diversity and failure domains may need more. Test double output length and a doubled peak separately. Doubling output alone raises demand to about 966 workers.

### Monthly cost model in USD

AWS us-east-1, checked 13 Dec 2026. No credits, discounts or commitments. The optional hosted coordinator below is separate from inference. Local testing on existing machines requires **$0 of rented capacity**, excluding electricity and ownership. Eight hours of a single on-demand g6.xlarge cost about **$6.44** in instance time, plus storage, access and network. Establish a shutdown timer before launching.

| Registered | Control and metadata estimate | All reference units rented continuously | Interpretation |
|---:|---:|---:|---|
| 100 | $0 local or $29 hosted | $588 | Prefer owned worker |
| 1k | $29 | $588 | A single warm rental dominates cost |
| 10k | $29 | $588 | Benchmark before buying another |
| 100k | $289 | $3,525 | HA is a service decision |
| 1M | $485 | $34,663 | Profile demand by time of day |
| 10M | $1,808 | $343,690 | Size from measured per-model curves |

**How to reproduce the estimate**

- [Lightsail Linux public IPv4](https://aws.amazon.com/lightsail/pricing/) at $24/month for 2 vCPUs, 4 GB RAM and 80 GB SSD plus $5 planning allowance. The first three rows can instead stay private and self-hosted. Hourly GPU rates use the [AWS EC2 price file](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/us-east-1/index.csv), Linux shared g6.xlarge SKU TPKUC6XYSUQ3VFK2, effective 1 Dec 2026 at $0.8048/hour. Multiply workers × 730 × $0.8048. This scenario assumes one reference unit per instance, pending calibration.
- HA uses [Fargate Linux x86](https://aws.amazon.com/fargate/pricing/) at $0.04048/vCPU-hour and $0.004445/GB-hour, 1 vCPU and 2 GB/task for 730 hours, using the [regional catalog](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonECS/current/us-east-1/index.json). [PostgreSQL Multi-AZ rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonRDS/current/us-east-1/index.json) for db.t4g.medium, db.m7g.large and db.m7g.2xlarge respectively at $0.129, $0.337 and $1.348/hour, plus $0.23/GB-month gp3. These illustrative instance choices need SQL load testing.
- [ALB](https://aws.amazon.com/elasticloadbalancing/pricing/) $0.0225/hour plus $0.008/LCU-hour, modeled as mean RPS × 0.0576 LCUs from bytes. Price the highest actual dimension in production. [VPC](https://aws.amazon.com/vpc/pricing/) includes two $0.045/hour NAT gateways and four $0.005/hour public IPv4 addresses. Assume 8 KB internet egress/call × 30 days at a conservative $0.09/GB allowance. Budget a further $20/$50/$180 for logs, DNS, backups and incidental processing. Verify quotes before deployment.
- For the last row, tasks cost about $360, RDS $1,018, networking before egress $120, egress $130 and incidentals $180. Excludes taxes, staff, electricity, GPU disks, unused capacity beyond stated assumptions, large model transfers, paid Kafka, cross-region traffic and premium support. [S3 Standard](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json) starts at $0.023/GB-month here, plus requests and transfer. Avoid distributing the same weights repeatedly.
- Peak-sized rentals are a comparison scenario. A fleet that scaled perfectly with the mean would require roughly one sixth the worker-hours before warm capacity and startup delays. Neither scenario is a forecast. At the assumed rates one fully utilized reference unit at the 70% target processes about 2,568 calls/hour, or $0.00031/call in GPU time. Show idle rent, failed attempts and electricity separately.

### Evolution triggers

At 100–1k, run one private coordinator. At 10k, add durable job storage if restart loss matters. At 100k, the table assumes two-zone control-plane availability. At 1M, distribute pools by ownership, partition retained events by time when deletion or vacuum dominates and add read replicas only for proven reporting pressure. At 10M, shard independent pools by tenant when a writer or owner fails its benchmark. Add regions for measured latency, residency or recovery needs. Each pool has one write home. A second region must fence the old owner before accepting writes. No automatic cross-region forwarding of restricted prompts.

## H–M. Build, evaluation and adoption

See [plan.md](plan.md) for the benchmark protocol, milestones, infrastructure layout, API experience, demo, interview material, adoption plan and additional reading. The [README](README.md) contains the 350-word public introduction.

**Open questions before spending money.** Will two operators actually lend their desktops? How variable is their throughput after 30 minutes? Do repeated prefixes survive real slot turnover? Can the estimator beat least outstanding work on unseen traffic? Does a useful cloud decision survive model startup and minimum billing? Treat negative answers as reasons to simplify.
