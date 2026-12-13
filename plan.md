# Tessera implementation plan

Tessera will run independent AI requests across computers that a team already owns. [Product and system design](product.md) defines the workload, competitors, architecture, capacity assumptions and limits. This plan describes future work. No installation commands, deployments or performance results are available yet.

## The first release decision

Spend the first two days discovering whether the extra computer actually helps. Measure the Mac alone, a second worker alone, then the pair. Use two processes on the Mac only to exercise the protocol. Two processes sharing memory and compute cannot establish horizontal scaling.

**Day 14 deliverable** — one private coordinator, one pinned GGUF model, a native worker, a text inference endpoint, a bounded queue and a terminal view. Show a worker leaving and another joining. Keep jobs in memory and disclose loss on coordinator restart. No public service, automatic cloud charges, cross-machine model splitting or browser UI.

**First six weeks** — measure scheduling against strong alternatives, survive coordinator restarts for batch jobs, enforce owner windows, and test mixed hardware. Paid routing is an opt-in experiment with an already running worker. A budget estimate must never be interpreted as provider-side enforcement.

## I. Build sequence

### Fourteen focused days

| Days | Work and reading | Experiment and completion gate |
|---|---|---|
| 1–2 | Pin [llama.cpp](https://github.com/ggml-org/llama.cpp/blob/master/docs/build.md), [Qwen2.5 0.5B Instruct GGUF](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/tree/main), Q4_K_M, context and chat template. Learn prefill, decode and KV memory. | Run natively with Metal, then a CPU path. Record load, actual context, slot limits and token timings for 128/512/2,048-token inputs. Keep one model and a small context if memory pressure appears. Save the direct-server baseline. |
| 3–4 | Specify versioned gRPC messages and session states. Read [gRPC flow control](https://grpc.io/docs/guides/flow-control/). Implement join, offer, acknowledgement, heartbeat and drain, starting on loopback. | Connect two labelled processes. Duplicate a message, expire a session, suspend one process and wake it. A stale session must fail to acquire work. |
| 5–6 | Add text-only HTTP input, stream forwarding, bounded output and cancellation. Read [the server contract](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md). | Compare fixed prompts through the coordinator and directly. Split UTF-8 and SSE frames, close the client, observe engine release, and test invalid model, context and output limits. |
| 7–8 | Build a single-owner queue and three selectors in order: round robin, least outstanding work, predicted finish. Read [Ray routing](https://docs.ray.io/en/latest/serve/llm/architecture/routing-policies.html) and [Mélange](https://arxiv.org/abs/2404.14527). | Inject a slow worker, a different model and a high RTT. Confirm a reservation prevents double assignment. Compare predicted and actual times. Freeze policy before the holdout. |
| 9–10 | Add job IDs, cancellation, attempt fencing, one retry and a bounded result map. Read [Stripe on idempotency](https://stripe.com/blog/idempotency) and [AWS on timeouts](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/). | Kill a worker before acceptance, after acceptance and after the first published chunk. Deliver an old success after reassignment. All outcomes must follow the failure contract. |
| 11–12 | Add an owner cutoff, private-network enrollment, TLS, a model digest allowlist, local slot checks and minimal terminal metrics. Use a second physical host if available. | Reject unauthorized, revoked and mismatched peers. Verify the worker can leave without opening an inbound port. Prove a packed queue cannot consume unbounded RAM. |
| 13–14 | Freeze versions, write setup notes and run the 100-request demonstration from a clean checkout. Read [Anthropic on infrastructure noise](https://www.anthropic.com/research/infrastructure-noise). | Show unique outcomes, queue time, retries, failures, policy baselines and hardware manifest. Repeat three times. If limited to one Mac, publish a process-failure demo only. |

If time slips, cut the prediction policy to a measured per-worker service rate, keep one slot, and defer prefix hints. Preserve the complete request path and failure tests. Use a 0.5B model for mechanics. Test a larger 1.5B or 3B quantized model separately before drawing workload conclusions.

### Four weeks after the MVP

| Week | Build and study | Practical experiment, tests and exit condition |
|---|---|---|
| 1. Durable jobs | Add PostgreSQL, conditional transitions, DB-time leases, fencing, recoverable inputs, owner epochs, outbox and expiry. Read [PostgreSQL locking](https://www.postgresql.org/docs/current/explicit-locking.html). | Crash before and after each transactional boundary. Simulate a stale owner returning. Restore a backup into a clean environment. Every acknowledged batch item eventually has one result, explicit failure or cancellation. |
| 2. Mixed hardware | Calibrate by model, prompt length and concurrency. Add cost reservations, worker limits, deadline classes and signed artifact fetching. Read [GPUStack](https://docs.gpustack.ai/2.0/scheduler/) and [JITServe](https://www.usenix.org/conference/nsdi26/presentation/zhang-wei). | Compare the Mac, a borrowed PC and an optional L4. Start a competing local workload. Verify no unauthorized placement, invalid artifact or over-budget reservation. Publish held-out error. |
| 3. Spare capacity | Try bounded background groups, fairness, prefix hints and owner reclaim. Read [ConServe](https://arxiv.org/abs/2410.01228) and [Vesta](https://arxiv.org/abs/2610.14686). | Compare affinity on/off, with repeated and random prompts. Measure foreground tail latency and background progress. Disable any optimization that loses on its intended workload. |
| 4. Operations | Package coordinator, instrument it, deploy a private AWS test if useful, then replay the trace. Read [Vidur](https://github.com/microsoft/vidur) and [Google SRE on cascading failures](https://sre.google/sre-book/addressing-cascading-failures/). | Eight-hour soak, network split, shutdown, staged rollback, replay validation. Publish an operator guide, cost breakdown and a failure recording. Tear down all rented capacity. |

### Beyond six weeks, only with evidence

1. **Several independent pools.** Split owners by pool ID, with a database lease and increasing epoch. Route clients and workers to the same pool owner. Test a lost availability zone, clock skew, reassignment and duplicate-owner prevention. Ship only after a fenced owner cannot commit or spend.
2. **A second engine.** Test vLLM on Linux CUDA. Compare [continuous batching](https://huggingface.co/docs/transformers/continuous_batching), engine-native cache counters and speculative decoding on a fixed model profile. Keep runtime-specific pools until output quality and policy compatibility pass. Publish the throughput and memory crossover.
3. **Fleet replay.** Add Kafka when multiple independent consumers require retained events. Study [Confluent delivery guarantees](https://docs.confluent.io/kafka/design/delivery-semantics.html). Prove a broker outage cannot stall inference. Compare predicted and measured cost when a machine joins. Keep file replay for private installs.
4. **Interrupted streams.** Study [Dynamo migration](https://docs.nvidia.com/dynamo/kubernetes/fault-tolerance/request-migration). In a separate opt-in API, persist exact acknowledged token IDs and attempt offsets. Pin the model, tokenizer, sampler and remaining token budget. Reject unsupported stop conditions and tool calls. Test no repeated visible prefix. A continued sample may diverge from the original. Do not call this transparent recovery.
5. **Models larger than one host.** Read [Petals](https://arxiv.org/abs/2312.08361) and [Apple's distributed MLX study](https://machinelearning.apple.com/research/mlx-distributed-inference). Start on an isolated wired LAN. Measure per-stage compute, activation bytes, serialization, round trips, pipeline bubbles and stage failure. Compare smaller quantization and host offload. At 4,096 hidden elements × 2 bytes a boundary transfers about 8 KiB per token or 16 MiB per 2,048-token prefill, before framing. A sequential 10 ms extra hop alone limits single-stream decode to at most 100 tokens/s before compute. Keep this experimental if communication dominates.

## Proposed repository boundaries

These paths describe the intended boundaries for future work.

| Future path | Responsibility |
|---|---|
| `cmd/tessera/` | CLI and composition of server or worker roles. Inject clock, storage, transport and runtime interfaces at startup. |
| `api/v1/` | Protobuf contracts, HTTP schema, error taxonomy, compatibility fixtures. Add fields compatibly and reserve deleted tags. |
| `internal/coordinator/` | Membership, queue ownership, admission, attempt state machine, cancellation and draining. |
| `internal/scheduler/` | Pure candidate filtering, time and cost estimators, fairness and replay. No network calls. |
| `internal/worker/` and `internal/engine/` | Local limits, model verification, process supervision, llama.cpp adapter, later vLLM. |
| `internal/store/` and `migrations/` | Memory store first. PostgreSQL transitions, leases, retention and outbox later. |
| `bench/` and `tests/faults/` | Seeded arrivals, synthetic worker, trace schema, golden contracts and fault schedules. |
| `deploy/` and `infra/` | Coordinator image, local dependencies, environment-specific OpenTofu and rollback notes. |
| `docs/` | Protocol, threat model, benchmark reports, limitations and incident runbooks. |

## Deployment and infrastructure plan

### Start private

On the 16 GB Mac, run the coordinator and a native Metal worker with one loaded model. Keep Postgres, Grafana and containers off until their milestone. The second host needs the worker and a compatible local runtime. Begin with a private LAN or a restricted Tailscale network. Measure direct versus relay latency using [Tailscale's diagnostics](https://tailscale.com/docs/reference/troubleshooting/poor-performance-tailnet). A relay can change the preferred worker.

Choose **AWS us-east-1** for the first repeatable deployment because the operator already knows AWS, EC2 offers a useful GPU comparison and the billing model is documented in [the capacity worksheet](product.md#g-capacity-cost-and-limits). GCP is reasonable if the lab already has credits or better local GPU availability. Use one provider. Place latency-sensitive deployments near their actual workers. For a team in India, benchmark a closer AWS region and reprice it before launch.

**Small hosted version.** One Linux Lightsail instance runs the Go coordinator under systemd or Docker. Use private access over the team VPN, internal DNS and TLS. Deny public management and inference ports. Keep workers outbound-only. No load balancer or NAT gateway here. If adding a private PostgreSQL instance on the same host, back it up off-host and disclose the single failure domain. An optional EC2 GPU worker connects like any other peer. Prefer an expiring instance with a separate cleanup alarm.

### When availability warrants two zones

```text
Clients and worker dials over TLS
        │
Route 53 + ACM → ALB, public subnets in AZ A/B
        │         HTTP and worker gRPC target groups
        ▼
Private ECS/Fargate coordinator tasks in A/B
        ├── isolated DB subnets → RDS PostgreSQL Multi-AZ
        ├── S3 gateway endpoint → manifests, artifacts, replay
        ├── telemetry collector → metrics, traces and logs
        └── optional outbox publisher → Kafka → analysis / billing / replay
```

- Use a VPC such as 10.42.0.0/16 with public 10.42.0.0/24 and 10.42.1.0/24, private tasks 10.42.10.0/24 and 10.42.11.0/24, and isolated DB 10.42.20.0/24 and 10.42.21.0/24. Public routes use an internet gateway. Private outbound access uses same-zone NAT or justified VPC endpoints. No default internet route for DB subnets.
- ALB terminates TLS. Separate application HTTP and worker gRPC target groups. Require worker identity at ingress, restrict task access to the ALB security group, prevent identity header spoofing and verify session authorization in the app. For private installations terminate mutual TLS at the coordinator. Only task security groups can reach port 5432.
- A load balancer cannot select the owner of a long-lived worker stream automatically. Add a pool directory with expiring ownership. A front task forwards a connection internally to the owner via service discovery or rejects with reconnect guidance. Bind every attempt to the owner epoch. Use a single owner per pool and shard by pool before dividing a hot pool by model.
- Scale on queued work-seconds, active streams, slot pressure and measured first-token latency. Scale in through drain, never by killing a busy owner. GPU scale-out also requires spending permission and a forecast longer than startup. If the cloud allocation cannot meet the deadline, reject or offer a later batch.
- ECS task roles allow only required S3 prefixes, telemetry, keys and secrets. Separate execution, runtime and CI roles. CI uses GitHub OIDC. Pin ECR images by digest, rotate secrets, enable encryption and keep raw prompts out of logs. Give workers short-lived [presigned downloads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html) for a specific object and verify content independently.

### Infrastructure file plan

| Proposed file or directory | Contents and validation |
|---|---|
| `deploy/Dockerfile`, `deploy/compose.yaml` | Non-root coordinator image, read-only filesystem, limits and health probes. Compose adds optional PostgreSQL and telemetry. Verify on arm64 and amd64. |
| `infra/bootstrap/` | Versioned, encrypted state bucket and state locking. Separate dev and production state. Test concurrent plans and recovery. |
| `infra/envs/lab/` | Optional Lightsail or EC2 test host, firewall, budget alerts, GPU expiration. Check a destroy plan for orphaned disks, IPs and NAT. |
| `infra/modules/network/` | VPC, subnets, route tables, endpoints, NAT and security groups. Test blocked public DB and worker access. |
| `infra/modules/service/` | ECR, ECS service, target groups, draining, DNS, ACM, roles and autoscaling. Verify gRPC health and active SSE during replacement. |
| `infra/modules/data/` | Optional RDS, backups, object policies, lifecycle, KMS and deletion safeguards. Restore to a temporary DB and reconcile job IDs. |
| `infra/modules/telemetry/` | Burn-rate alerts, log retention and cost thresholds. Trigger one alert in staging. |
| `.github/workflows/check.yml`, `release.yml` | Unit, race, protocol, image and IaC checks. Show plan before apply, promote immutable artifacts and verify rollback. |

Use additive migrations, dual-read only when needed, backfill in small batches, switch traffic, then remove old fields after the rollback window. Canary a small pool first. Abort on duplicate terminal outcomes, auth failures, abnormal queue growth or a sustained p95 regression. Shift new jobs back to the previous digest, drain accepted work and keep schema compatibility. A full blue-green GPU fleet is unaffordable for routine changes.

## Engineering matrix

**Build** means implement in Tessera. **Use** means rely on an existing implementation. **Lab** is a controlled experiment. **Scale** requires a measured need. **Skip** marks a concept outside the workload. The stages below qualify each decision.

| Concept | Where, why and approach | Trade-off and verification | Decision |
|---|---|---|---|
| Processes, threads, CPU and I/O | Isolate inference in its own process. Go goroutines wait on connections. Bound CPU-heavy hashing and profiling in a worker pool. | IPC overhead buys fault containment. Profile CPU, goroutines, descriptors and RSS after repeatedly killing a child. | Build, MVP |
| Concurrency, event loop, async I/O | One scheduler owner per pool, typed events, bounded channels and context cancellation. Parallel engines execute independently. | A slow handler stalls the pool. Inject a slow socket and run race tests. | Build, MVP |
| TCP, HTTP/1.1, HTTP/2, SSE | REST and SSE for callers. HTTP/2 gRPC workers, persistent channels and pooled loopback HTTP. | Slow readers and half-open connections consume slots. Fragment frames, delay reads, lose the network. | Use and build, MVP |
| UDP, HTTP/3, WebSockets | Compare a direct and relayed link under packet loss. SSE serves one-way output. No custom UDP discovery. | Protocol complexity buys little until network tests show a problem. | Lab or skip |
| RPC, Protobuf, versioning | Version envelopes, reserve removed tags, validate sizes and sequence. | Keep older workers working. Contract-test two releases and unknown fields. | Build, MVP |
| API auth, validation and quotas | Per-pool keys, scoped access, field allowlist, byte and token caps, rate limits and stable cursor pagination. | Token estimates drift. Test tenant isolation, saturation and boundary lengths. | Build, MVP |
| SDK, webhooks | Document supported OpenAI client calls. Add signed completion notices only for external durable-job consumers. | Duplicate callbacks need event IDs, retry caps and a dead-letter path. Test dropped acknowledgements. | Use, MVP. Webhooks later |
| Proxy, timeout, cancellation | Propagate residual deadlines, cancel local HTTP on disconnect, stop admission before shutdown. | Early cancellation may waste work. Test before, during and after output. | Build, MVP |
| ACID, MVCC, isolation and WAL | PostgreSQL READ COMMITTED with conditional transitions, row locks and unique constraints. Database supplies WAL and crash recovery. | Lock contention under duplicate submits. Race two claims, force rollback and restart the DB. | Use, week 1 |
| Optimistic and pessimistic locks | Compare attempt generation optimistically. Lock budget and claim rows briefly. Bound pool size. | Deadlocks remain possible. Enforce lock order and retry the full transaction on serialization or deadlock errors. | Build, week 1 |
| Indexes, query plans, lifecycle | Partial ready index, tenant lookup, keyset pagination, expiry sweeps. Inspect EXPLAIN ANALYZE in staging. | Extra writes for predictable reads. Load a week of rows and observe bloat, autovacuum and pool waits. | Build, week 1 |
| Replication, partitioning, sharding | Managed standby, time partitions for retention, then independent tenant pools. Object storage for large artifacts. | Replica reads can lag. Read authoritative writes on primary. Test restore, lag and failover. | Scale |
| Cache-aside, TTL, eviction | Local digest files fill on miss. Single-flight loader avoids stampede. Expiring prefix hints and idle-only LRU eviction. | Stale hints cost time. Evict a hot prefix, restart a worker, corrupt a partial download. | Build, weeks 2–3 |
| Write-through, write-back, Redis, CDN | Model files are immutable. Results commit directly. No write-back of correctness state. Consider Redis for shared quota counters only after measuring contention. CDN only for widely shared public weights. | Losing cache cannot lose a result or permit spending. Test a cold start without it. | Skip or scale |
| Consistency, CAP and PACELC | Strong job ownership, eventual telemetry. During partition stop new durable assignments when authority is lost. Accept extra commit latency in normal operation. | Compare a stale cache miss with a stale lease attempt. Only the latter must be rejected. | Build, week 1 |
| Leases, fencing, locks and election | DB-time owner lease, increasing epochs and session IDs. The database arbitrates failover. | Old workers may still compute. Return a delayed result through a network partition. | Build, week 1 and HA |
| Consensus, quorums, distributed transactions | Use the database's existing replication. No custom Raft, cross-store two-phase commit or distributed mutex. | Unreferenced blobs need cleanup. Crash after upload but before commit. | Use or skip |
| Service discovery, consistent hashing | Outbound registration to one owner. Later rendezvous hashing suggests placement of pools, with explicit leases for authority. | Hashing cannot fence old owners. Change membership during a stream. | Build, then scale |
| Queues, work stealing, backpressure | Pull free capacity from one shared queue. Workers can request new items. Only unstarted items move freely. | Fairness can reduce throughput. Saturate one tenant while another submits short work. | Build, MVP |
| Kafka, pub/sub, consumer groups, CDC | Outbox first, later partition by job and replay separately for billing and research. CDC can replace polling after measuring lag. | At-least-once transport requires idempotent consumers. Redeliver events and rebuild a projection. | Scale |
| Ordering, replay, saga, CQRS | Mutable job row plus immutable events. Reconcile orphaned objects and unused reservations. No whole-system event sourcing. | Separate analytical views may lag. Compare rebuilt counts to authoritative terminal rows. | Build, week 1. CQRS later |
| Retries, jitter, breakers, bulkheads | One retry owner, maximum two attempts initially. Quarantine repeated failures. Separate control, foreground and batch capacity. | Retry storms amplify outages. Remove half the fleet, measure recovery and excess attempts. | Build, MVP |
| GPU inference and batching | llama.cpp continuous batching within a worker. Scheduler handles placement. Experiment with dynamic groups for offline work. | More parallel slots can harm time between tokens. Sweep slot count and memory. | Use, MVP. Lab, week 3 |
| KV, quantization and context | Reserve a tested context envelope and compare Q4/Q8 profiles without substituting one for another. Reject oversized contexts. | Lower precision can alter quality. Check fixtures and model identity. No invisible compaction. | Use and lab |
| Speculation, tensor and pipeline parallelism | Test separately after whole-model serving. Compare per-link transfers, draft acceptance and TTFT. | More machines can slow one request. Require a memory-fit or measured throughput advantage. | Lab |
| Multi-model routing, GPU autoscaling | Route within exact model profiles. Add another model only after load, cost and idle eviction are observable. | Model churn and cold starts. Replay alternating hot models and startup delays. | Scale |
| Agent execution and prompt safety | Agents are callers. Infer only. Do not execute tools, accept MCP servers, run arbitrary code, compact context or manage agent memory. | No tool side effects to deduplicate. Test malicious text as inert input. | Skip |
| Container isolation, IAM, secrets | Non-root, bounded resources, no host mounts, least privilege, ephemeral credentials and approved egress. | Trusted workers remain a requirement. Test unauthorized artifact reads and revocation. | Use, first network deployment |
| OTel, Prometheus and Grafana | Trace request → offer → local inference → response. Structured logs by job ID, bounded labels for metrics. | Sampling loses detail. Keep all terminal counters, sample successful traces and redact payloads. Test collector loss. | Use, MVP then week 4 |
| Kubernetes, KServe, Kueue | Evaluate for a managed Linux GPU fleet once node provisioning and quotas dominate operations. Keep roaming personal devices external. | Heavy operational burden. Compare owner drain and deployment time against ECS. | Scale only |

## H. Evaluation protocol

### Reproducible experiments

1. Pin the repository revision, runtime commit, GGUF hash, tokenizer, chat template, OS, chip, driver, power mode, offload layers, context, slot count and network path. Generate public synthetic inputs from a saved seed. Record requested and actual token counts. Do not use customer data.
2. Measure a direct warm engine, a single worker through Tessera, round robin, least outstanding work, power-of-two choices with affinity fallback, and the proposed estimator. Include Olla if compatible. Same weights, quality floor, arrival trace, caps and eligible hardware for each. Include a separately tuned single fastest worker. Report all baselines.
3. Run cold-start blocks separately. Warm each condition with at least ten requests, randomize policy order across five or more independent blocks, and repeat after thermal stabilization. Hold out request mixes from calibration. [Sequential isolation, 7 Oct 2026](https://arxiv.org/html/2610.09778v1) motivates separating repeated runs. Its data statement describes a private repository. Use independent fixtures.
4. Use open-loop arrivals at 25%, 50%, 75%, 100% and 125% of measured sustainable arrival rate. Record dropped launch attempts. Add closed-loop clients at 1, 4, 16 and 32 sessions and one synchronized burst of 100. Use a separate load generator for claims about physical scaling.
5. Report absolute counts, distributions and differences with 95% bootstrap intervals over independent blocks. Include dropped, rejected and interrupted calls in the success denominator. Suppress p99 for tiny runs. Aim for at least 10,000 observations per condition before emphasizing tail behavior. Show a smaller pilot as preliminary.

| Trace | Shape | Question |
|---|---|---|
| Interactive | 128–512 input, 32–128 output, mixed single and follow-up turns | Does placement improve time to first visible text? |
| Evaluation | 100 independent items, 10 prompt families, 80% common prefix in each family, bounded 32-token answers | Does grouping save real prefill or just increase queueing? |
| Long prompts | 2,048 or 4,096 input, 64 output, only runs with verified context headroom | When does the warm slower worker beat a cold fast one? |
| Mixed | 70% short interactive, 20% prompt-heavy, 10% long generation, each tagged and measured separately | Does background work harm other users? |
| Volatile fleet | Controlled RTT changes, competing desktop workload, sleep, unplug, rejoin and simultaneous loss | How long before capacity returns, and how often is compute duplicated? |
| Stress and soak | Increase arrivals until rejection, return to half load, then run eight hours | Do queues drain, memory stabilize and slots return without restart? |

### Measurement definitions

| Metric | Collection |
|---|---|
| TTFT and end-to-end | Client monotonic submit to first nonempty answer and final success. Also expose server handling time. Exclude keepalives. |
| Queueing and dispatch | Coordinator timestamps at arrival, reservation, acknowledgement and first forwarded output. Worker reports its own local durations. Never subtract unsynchronized clocks across hosts. |
| TPOT and inter-token latency | For at least two tokens, (last token time − first token time)/(tokens − 1). Use genuine token timestamps for gap distributions. If a runtime batches chunks, label client observations inter-chunk latency. |
| Throughput and goodput | Count input tokens, output tokens, offered RPS, accepted RPS, completions/s and successful responses within deadline/s. Report useful output separately from retry work. |
| Memory and utilization | Process RSS, swap, pressure and engine slot occupancy. NVIDIA NVML or DCGM where available. Use Metal tools on the Mac. Publish unsupported measurements as unavailable. |
| Prefix reuse and prediction | Reused input tokens / total input tokens, request-level hit rate, predicted vs actual finish error by bucket. If no real counters exist, report hint matches separately. |
| Economics | Total provider bill plus any stated energy assumption divided by completed requests or actual tokens × one million. Include warm idle time, loading and failed work. Separate input and generated denominators. |
| Correctness | Per-ID ledger with attempt generations, terminal status, streamed chunk sequence and model digest. Verify no double commit, stale result, missing terminal row or unauthorized worker. |

**Provisional targets.** Direct versus one warm worker on a LAN should add under 25 ms p95 before first visible output. Profile with Go pprof, runtime traces, heap snapshots and socket counters if it does not. Aim to detect a silent worker within eight seconds with a two-second heartbeat and three misses. In the controlled 100-item run with enough spare capacity, require all 100 unique terminal records and zero duplicate commits. These targets are design gates.

An interesting scheduling result would be at least 15% more on-time completions at equal spend against the strongest simple baseline, or 20% less billed time at the same on-time rate. Require at most 5% foreground p95 regression for background work. Publish a negative result if improvement vanishes after equalizing admission or hardware. Reject improvements that depend on reducing output quality or dropping inconvenient requests.

## Reliability and incident handling

| Fault | Response | Recovery check |
|---|---|---|
| Burst or queue overload | Rate-limit per tenant, cap queued bytes and count, stop new batch offers, return 429 or 503. | Offered = accepted + rejected. Backlog drains without a retry wave. |
| Worker or GPU crash | Fence the session, quarantine the unhealthy profile, retry eligible jobs once elsewhere. | Reload and run an allocation canary before rejoining. No stale results. |
| Slow inference or client | Bound total and idle time. Cancel or drain. Do not retry after visible text. | Release resources and track the actual engine terminal event. |
| Network partition | Stop dispatch on missing ownership or stale session. Disallow isolated local starts. | Rejoin with fresh credentials and generation. Exercise delayed responses. |
| Database outage | Pause new durable writes and reservations. Keep independent local-only sessions separate. Expose unavailable status. | Reconcile old leases and orphaned blobs before draining at a limited rate. |
| No model store or cache | Use approved local copies. Mark cold workers unavailable. Ignore absent hints. | Retry the fetch with jitter and verify checksums. |
| Failed deployment or region | Stop rollout, route new work to healthy owners and fence the old region before disaster recovery. | Restore, reconcile and progressively reopen. Never replay visible streams. |

For an operated pilot, target 99.5% of otherwise valid requests completing without infrastructure error over 30 days. Count overload rejections and interrupted responses against that objective. Track deadline attainment separately by workload. A 0.5% error budget allows 500 failures per 100,000 eligible requests. Freeze risky rollouts if half the monthly budget disappears in a day. No contractual SLA. For durable jobs test a recovery-point target of 15 minutes and restoration within two hours using point-in-time backups. These are targets until an actual restoration drill. The memory-only prototype offers neither guarantee.

## J. Developer experience

The target first run assumes a release binary, permission to use both computers and a cached model. Time downloads separately. The following are proposed CLI names, not working commands.

| Elapsed | What the operator should do | What must be visible |
|---|---|---|
| 0–1 min | Start `tessera serve` privately and approve a model. | Address, digest and joining instructions. |
| 1–2 min | Use `tessera join` with a one-time enrollment flow on each worker. | Runtime, owner limits, calibration and explicit exclusion reasons. |
| 2–3 min | Run `tessera status`. | Ready slots, local vs paid, lease age, queue time and model. |
| 3–4 min | Point an existing client at the supported API subset and submit a short prompt. | Real streamed text, request ID and actual worker. |
| 4–5 min | Run `tessera explain` on that ID, then drain a worker. | Time estimate per candidate, rejection reasons and the next request moving. |

One terminal table and one placement explanation are sufficient. No bespoke dashboard. The most useful line in the interface is a concrete comparison such as “Mac chosen, 4.6 s estimated. Desktop queued, 6.0 s. Paid GPU disabled.” Label estimates, actuals and simulated profiles separately.

## K. Presenting the work

**GitHub About suggestion** — Tessera turns MacBooks, gaming PCs and cloud GPUs into one distributed AI cluster. Built around Go, gRPC and llama.cpp, it schedules inference across mixed hardware and reassigns unfinished jobs when workers drop out.

**Ten seconds** — Tessera lets a team share computers for AI workloads through one address, even when people take their machines offline.

**Thirty seconds** — A laptop that already processed a long prompt can sometimes beat a faster GPU. Tessera estimates how long a request would take on each allowed machine and whether using a paid GPU is worth it. The demo puts those estimates on screen and takes a busy machine offline.

**Two-minute walkthrough** — Start with one real request and explain why free memory alone is insufficient. Show the model digest, queue, prompt length and device profile. Compare a short follow-up with a fresh long answer. Explain why a worker repeats the scheduler's fit check. Point to the reservation that stops two simultaneous requests from claiming the same slot. Then follow a worker failure through its heartbeat timeout, expired session and new attempt. Explain how an old response can arrive after a retry and why only one result commits. Contrast that with a partially visible stream, which has a different guarantee. End with the strongest baseline, the measured error in the prediction, and a workload where the simpler policy wins.

**Three-minute live demo** — 0:00–0:35 show three physical workers and their measured profiles. 0:35–1:10 submit 100 items and inspect one route. 1:10–1:50 disconnect a busy worker. Show failed attempts, remaining IDs and the retry bound. 1:50–2:25 join a pre-staged replacement and observe calibration. 2:25–3:00 reconcile all IDs and compare the same trace with a saved, clearly labelled baseline. If a run exceeds three minutes, show remaining work and publish the final ledger.

**Resume templates, only after the corresponding milestones pass**

- Built a Go and gRPC inference scheduler for [measured number] independent machines running [validated runtimes].
- Improved deadline attainment from [baseline] to [result] at equal cost on [published workload and hardware].
- Recovered [count] interrupted batch items during [fault scenario], with [measured duplicate commits] across [trial count].
- Reduced paid GPU-hours by [measured amount] against [named baseline] while preserving [quality and latency threshold].

Until then, use “Designed a private inference cluster with per-device profiling, worker leases and bounded retries.” Keep the README ordered around purpose, current status, quick start when available, the unplug demo, architecture, reproducible benchmarks, limitations and contribution guide.

| Interview question | Defensible answer |
|---|---|
| Why would the slowest computer win? | Actual queue and avoided prompt work can exceed the difference in decode speed. Show the measured crossover. |
| Why centralize scheduling? | A single owner makes reservations atomic at this scale. Partition by pool after a measured bottleneck. |
| Can a job run twice? | Yes. A network partition can duplicate compute. A generation check protects the committed result. |
| Why avoid moving the KV cache? | Runtime layout, memory cost and network transfer can exceed recomputation. Measure that crossover first. |
| Why Kafka later? | Independent consumers need replay and ordering by job. The live scheduler needs fresh capacity and bounded latency. |
| Can a machine steal a prompt? | Its administrator can inspect local work. Only explicitly trusted machines may join a pool. |
| What would falsify the project? | A simple router matching performance with lower operating effort on representative workloads. |

## L. First ten users

Start with three university lab members running repeatable evaluations, three developers sharing a local coding model, two teams with idle GPU desktops and two maintainers of local model tools. Ask each for one real workload and one owner constraint. Count a user only after a second independent run. Publish setup time, opt-outs, failed joins and whether they chose to keep the worker installed.

Release a small open-source core with an explicit license, protocol fixtures, benchmark traces and an adapter guide. Publish a factual demo in the llama.cpp and local inference communities, relevant university groups and Show HN. Invite contributions for Windows support, hardware profiles and failure reproductions. Check existing projects before opening upstream issues.

Possible revenue comes from hosted private coordination, fleet policies, retained trace comparison and support. Keep local scheduling functional without an account. Adoption risks include machine-owner trust, model licensing, unpredictable home networks, existing GPUStack and Olla deployments, and the price of managed inference. If teams cannot keep two trusted devices online, recommend a single server for that workload.

## M. Study in this order

1. [llama.cpp server](https://github.com/ggml-org/llama.cpp/tree/master/tools/server) for tokenization, slot lifetime and continuous batching. [MLX-LM generation source](https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/generate.py) for a second view of Mac inference.
2. [PagedAttention](https://arxiv.org/abs/2309.06180) for KV memory, then the [Sarathi-Serve OSDI talk and slides](https://www.usenix.org/conference/osdi24/presentation/agrawal) for prefill interference.
3. [JITServe NSDI session, slides and video](https://www.usenix.org/conference/nsdi26/presentation/zhang-wei) for deadlines and incomplete knowledge. [NVIDIA Dynamo routing](https://docs.nvidia.com/dynamo/knowledge-base/concepts/system-architecture/kv-aware-routing) for comparing load and reuse.
4. [Etalon](https://arxiv.org/abs/2407.07000) and its [benchmark code](https://github.com/project-etalon/etalon) for visible stalls. [Grafana k6 arrival rates](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/arrival-rate-vu-allocation/) for independent request arrivals.
5. [AWS retries](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/), [Shopify on dropped connections](https://shopify.engineering/17489012-what-does-your-webserver-do-when-a-user-hits-refresh) and [Slack's incident review](https://slack.engineering/slacks-incident-on-2-22-22/) for recovery drills.
6. [SREcon talk on LLM observability](https://www.usenix.org/conference/srecon26americas/presentation/munaf), [OpenTelemetry HTTP conventions](https://opentelemetry.io/docs/specs/semconv/http/http-spans/) and [vLLM metrics](https://docs.vllm.ai/en/stable/design/metrics/) for telemetry and its limits.

Read the [research comparisons](product.md#b-research-and-the-opportunity) before adding a dependency. Research selection emphasizes material that changes an implementation decision. Some conference pages, the original Berkeley project page, individual repositories and a standalone lecture link were inaccessible through the research tools. Public code links indicate availability where checked, not independently reproduced results.
