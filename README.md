<p align="center">
  <img src="assets/hero.svg" alt="Tessera: turn the MacBooks, gaming PCs and cloud GPUs you already own into one AI inference cluster" width="100%">
</p>

<p align="center">
  <b>Your coding agents and overnight batches, on the computers you already own.</b><br>
  One private address for Codex, Claude Code, OpenCode and Aider. Chat stays fast while a batch runs.<br>
  Machines can crash, freeze or be taken back, and a saved batch still gets every answer exactly once.
</p>

<p align="center">
  <img src="assets/works-with.svg" alt="Works with Codex, Claude Code, OpenCode, Aider and curl. Runs on macOS, Linux and Android. Built on Go, gRPC, SQLite and llama.cpp." width="88%">
</p>

---

## The problem

Most developers own more compute than they use. A MacBook on the desk, a gaming PC under it, maybe a spare GPU box or a cloud instance. Meanwhile the coding agent pays for every token in the cloud, and the overnight job of 2,000 prompts crawls through one machine.

Running models locally should fix that, but today's local servers were built for one machine and one person:

- **They stop at one computer.** Ollama and `llama-server` serve the box they run on. The PC in the next room sits idle.
- **Chat waits behind batch work.** Start a batch and every slot fills up. Your next question queues behind it, and the conversation your agent had warmed up gets pushed out and read again from scratch.
- **Work dies with the machine.** A crash, a frozen laptop or a closed lid loses whatever was running, and you rerun the whole job to find out which answers are missing.
- **Lending a computer is all or nothing.** There is no clean way to say "use my laptop while I'm at lunch, and give it back the second I touch the keyboard."

Tessera is a small Go coordinator plus a worker for every machine you have. Your tools talk to one address. Tessera decides which machine answers, keeps chat ahead of batch work, survives machines leaving, and hands a laptop back to its owner in a third of a second.

## How it works

<p align="center">
  <img src="assets/architecture.svg" alt="Tessera architecture: coding tools call the coordinator's API; the coordinator queues, places and saves work; workers on a MacBook, gaming PC, cloud GPU and Android phone each run llama.cpp" width="100%">
</p>

1. **Your tools call one API.** [Chat Completions, Anthropic Messages and the OpenAI Responses API](internal/api/api.go) that Codex speaks, behind an API key. Requests with an idempotency key are [answered once even if the client retries](internal/api/idempotency.go).
2. **Every machine runs a whole model.** A worker starts `llama-server` from [llama.cpp](https://github.com/ggml-org/llama.cpp), measures its own speed and dials out to the coordinator over [one gRPC stream](api/v1/tessera.proto) with its own [revocable token](internal/access/token.go). Workers need no open port.
3. **The coordinator picks the machine that finishes first.** [Placement](internal/scheduler/scheduler.go) adds up the wait, the time to read the prompt, the time to write the answer and the cost of pushing someone else's conversation out of memory. Workers report [which conversations they still hold](internal/coordinator/prediction.go), so a follow-up goes back to the machine that remembers it.
4. **Chat first, batches in the background.** Batch requests [give way to conversations](internal/coordinator/conversations.go). Rest slots keep a resting conversation warm while its tool runs, without taking anything from the batch.
5. **Saved batches live in SQLite.** [`tessera batch submit`](cmd/tessera/saved.go) writes the batch to disk before it says yes, so the coordinator can be `kill -9`ed and carry on where it stopped.

## What's inside

| Feature | What it does |
|---|---|
| **Three APIs, one address** | `/v1/chat/completions`, `/v1/messages` with token counting, and [`/v1/responses`](internal/api/responses.go) for Codex, including its freeform `apply_patch` tool. |
| **Fastest-finish placement** | [Picks the machine](internal/scheduler/scheduler.go) by measured speed, queue, prompt length and what it already has cached. `least_busy` is there too. |
| **Conversation-aware queue** | Waiting requests [line up by conversation](internal/coordinator/conversations.go). Follow-ups find the slot that still holds them, and pushed-out chats are [saved to disk](internal/memory/archive.go) and loaded back. |
| **Failover** | If a worker dies or freezes before any text was shown, its requests [move to another machine](internal/coordinator/dispatch.go). Heartbeats, leases and session fencing live in [membership](internal/coordinator/membership.go). |
| **Crash-safe saved batches** | [`tessera batch submit`](cmd/tessera/saved.go) stores the batch in [SQLite](internal/jobs/store.go), then `list`, `status`, `fetch --wait` and `cancel`. Each answer is saved with its state in one write, so every request ends up answered exactly once. |
| **One-off batch client** | [`tessera batch --input FILE`](cmd/tessera/batch.go) streams a file of requests, sizes its own concurrency and [resumes from its results file](internal/batch/results.go), where every line carries the hash of the request it answers. |
| **Document grouping** | Requests that share a long document are [grouped into families](internal/batch/families.go) and run so the document is read once, with a hard cap on how long anything waits. |
| **Rest slots** | [`join --rest-slots 2`](cmd/tessera/join.go) adds engine slots that batch work never fills, so chat never waits for a batch. |
| **Give the laptop back** | [`tessera pause`](cmd/tessera/pause.go), `resume`, `pause --until 18:00`, `join --until 18:00`, and [`join --when-idle 5m`](internal/worker/lending.go) on macOS, which lends the machine after five idle minutes and takes it back at the first key press. |
| **`tessera explain`** | Tells you [why a follow-up was slow](cmd/tessera/explain.go): which field changed (say `system[0]`), or whether the conversation was evicted, saved to disk or lost. It keeps hashes and counters, never prompt text. |
| **`tessera check`** | [Tests a coding tool's setup](cmd/tessera/check.go) before you start it: key, model, context, a tool call and a follow-up. `--opencode` prints the config, `--codex` runs a tool round trip, `--codex-catalog FILE` [writes a model catalog](cmd/tessera/codex_catalog.go) that Codex accepts. |
| **Replay and benchmarks** | [`cmd/replay`](cmd/replay/main.go) replays multi-conversation traces against Tessera, Ollama, `llama-server` or Olla and accounts for every request. [`tessera bench`](cmd/tessera/bench.go) and [`tessera hardware`](internal/hardware/hardware.go) measure and describe a machine. |
| **Access control** | TLS, [per-worker tokens you can revoke](internal/access/coordinator.go), an API key for clients and an [approved model list](internal/access/models.go) by SHA-256. |
| **Runs almost anywhere** | Pure Go, no cgo. `make release` builds macOS arm64 and Linux amd64 and arm64. The Linux arm64 build ran as a worker on a Samsung Galaxy A55 under Termux. [systemd units](deploy/) for Linux servers. |

## Results against the market

<p align="center">
  <img src="assets/results.svg" alt="Results at a glance: 25x quicker chat during a batch, 39% shorter slow tail than Ollama, 12.5% better placement than Olla, 52% faster shared-document batches, 2,650 batch requests with 0 lost, 300/300 on Mac plus Android phone, 0.34 s to hand the laptop back, 120/120 slow follow-ups explained" width="100%">
</p>

Every number here was checked by a separate script that matched each answer to the hash of its own request. Unless noted, it ran on one MacBook (Apple M6, 16 GB) with the same model and the same memory for every server.

### Chat stays fast while a batch runs

This is the one you feel every day. Start a batch on Ollama or stock `llama-server` and your next question waits seconds for a free slot, then reads its whole conversation again. Tessera keeps rest slots for conversations, so the follow-up starts at once.

<p align="center">
  <img src="assets/chart-chat.svg" alt="Follow-up first word while a batch runs: Tessera 0.08 to 0.09 s, Ollama 2.1 to 2.5 s, llama-server 2.3 to 2.5 s with 6 slots each; with 4 slots each Tessera 0.08 to 0.09 s, Ollama 2.9 to 3.3 s, llama-server 3.1 to 3.4 s" width="100%">
</p>

<p align="center">
  <img src="assets/chat-vs-batch.svg" alt="Slot timelines: on Ollama the follow-up waits for a batch slot and then reads its prompt again; on Tessera it starts in its own rest slot" width="100%">
</p>

### 12 coding conversations at once

A replay of 12 agent-style coding conversations, 216 requests a run. With Qwen2.5 0.5B, Tessera beats Ollama on the typical turn and cuts its slow tail by 39%, while adding about 1.5 ms over the raw engine it drives.

<p align="center">
  <img src="assets/chart-replay.svg" alt="First word p50: Tessera 59 ms, Ollama 71 ms, llama-server 57 ms. p95: Tessera 352 ms, Ollama 581 ms, llama-server 310 ms" width="100%">
</p>

Now make the model six times bigger. With Qwen2.5 3B the engine is the bottleneck, and that is where scheduling pays off: Tessera finishes the typical answer **14% sooner than stock llama.cpp**, and wins in the tail too, while running placement, failover and crash-safe batches on top.

<p align="center">
  <img src="assets/chart-3b.svg" alt="Qwen2.5 3B, Tessera vs llama-server: full answer p50 4.07 s vs 4.72 s, p95 7.72 s vs 7.99 s, first text p50 2.20 s vs 2.38 s, slowest request 7.3 s vs 8.0 s" width="100%">
</p>

### Nothing gets lost

<p align="center">
  <img src="assets/failover.svg" alt="A killed phone's unstarted requests move to the Mac; the coordinator killed five times mid-batch still answers 2,650 requests exactly once" width="100%">
</p>

### Batches that share documents

Ask eight questions about each of 16 long documents and a plain queue reads every document eight times. Tessera reads it once.

<p align="center">
  <img src="assets/grouping.svg" alt="Arrival order reads each file per question; grouped order reads each file once. 128 questions: arrival 110 to 112 s, sorted 69.6 to 70.1 s, grouped 33.3 to 33.8 s" width="100%">
</p>

### Give the laptop back

<p align="center">
  <img src="assets/takeback.svg" alt="tessera pause stops the engine in 0.34 s and moves unseen work to another machine; tessera resume lends it again" width="100%">
</p>

### The scoreboard

Strongest first.

| Test | Tessera | The alternative | Setup |
|---|---|---|---|
| Follow-up while a batch runs, same memory | **0.08–0.09 s** to first text, 0.17 s worst | <img src="assets/logos/ollama.svg" height="16"> Ollama 0.40: 2.1–2.5 s, 2.9 s worst. `llama-server`: 2.3–2.5 s, 2.9 s worst | 6 slots each, 3 rounds: about **25×**. With 4 slots each, 0.08–0.09 s against 2.9–3.3 s and 3.1–3.4 s: about **38×** |
| Coordinator `kill -9` in the middle of saved batches | **2,650 / 2,650** answered exactly once | Ollama and `llama-server` have no saved batches. Cloud batch APIs run on someone else's computer | 7 runs, 6–12 kills each, one on the real engine. 20,000 requests accepted in 0.38 s |
| Mac + Android phone over Wi-Fi: kill, 20 s freeze, take back | **300 / 300** each time, exactly once | A single-machine server loses the work | Samsung Galaxy A55 under Termux, Qwen2.5 0.5B on both |
| `tessera explain` on seeded slow follow-ups | **120 / 120** causes named, 0 false alarms in 66 controls | No other tool tells you why a turn read its prompt again | Real engine, Qwen2.5 0.5B, no measurable overhead over 400 pairs |
| Batches that share documents | **52% faster** than the best plain order | First in, first out: 110–112 s. Sorted by document: 69.6–70.1 s. Grouped: 33.3–33.8 s | 128 requests on 2 workers with simulated engines |
| 12 coding conversations, Qwen2.5 3B | Full answer p50 **4.07 s**, p95 **7.72 s**, slowest 7.3 s | Stock `llama-server`: 4.72 s, 7.99 s, slowest 8.0 s | 3 rounds, 216 requests each, all completed, 80% prompt reuse on both |
| Give the laptop back | Engine gone **0.34 s** after `tessera pause` (0.42 s worst), 60 / 60 answers right | No pause button in Ollama or `llama-server`: you stop the server and lose the running work | Qwen3 4B, 15 pauses mid-batch. Lent half the time, the batch still ran at 37–40% of full speed |
| 12 coding conversations, Qwen2.5 0.5B | First text p50 **59 ms**, p95 **352 ms** | <img src="assets/logos/ollama.svg" height="16"> Ollama 71 / 581 ms. `llama-server` 57 / 310 ms | 216 requests a run. Tessera adds about 1.5 ms over the engine it wraps |
| Placement on unequal machines | **12.5% faster** than Olla | Olla routes between servers but has no saved batches or owner take-back | Four traces on simulated engines |
| Real coding tools through Tessera | <img src="assets/logos/opencode.svg" height="16"> OpenCode fixed **6 / 7** bugs, Aider **3 / 3** | <img src="assets/logos/openai.svg" height="16"> Codex 0.178: about 120 live requests, **0** Tessera errors, a worker killed mid-answer recovered in 6 s | Qwen3 4B on the M6. Fix rates measure the small model, not Tessera |

### Where Tessera sits

| Tool | Great at | Where Tessera is different | Measured here |
|---|---|---|---|
| <img src="assets/logos/ollama.svg" height="16"> **Ollama** | The easiest way to run a model on one machine | Spreads work over many machines, keeps chat ahead of batches, saves batches across crashes | Yes |
| **llama.cpp `llama-server`** | The fast engine underneath | Tessera drives it on every worker and adds placement, queueing, failover and batches for about 1.5 ms | Yes |
| **Olla** | Routing and failover between existing servers | Picks a machine by predicted finish time, knows which conversations each machine holds, saves batches | Yes, simulated engines |
| <img src="assets/logos/vllm.svg" height="16"> **vLLM, SGLang** | Highest throughput on data-centre GPUs | Built for a mixed pile of laptops, desktops and phones that come and go | |
| <img src="assets/logos/nvidia.svg" height="16"> **NVIDIA Dynamo, llm-d** | KV-aware routing for managed GPU clusters | No Kubernetes, no cluster to operate. One binary per machine | |
| **LiteLLM and other gateways** | One API in front of many providers, with budgets and keys | Tessera is the provider: it runs the model on your machines and owns the queue | |
| **exo, Petals** | Splitting one model too big for any single machine | Tessera runs a whole model per machine, so no request depends on the network between them | |
| **OpenAI and Anthropic batch APIs** | Half-price batches in someone else's data centre | Your hardware, your data stays home, results by morning instead of within 24 hours | |

## Quick start

You need Go 1.27 or newer and `llama-server` from [llama.cpp](https://github.com/ggml-org/llama.cpp). On a Mac, `brew install go llama.cpp` installs both.

Download a small model. This is [Qwen2.5 0.5B Instruct](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF), Apache 2.0, 491 MB.

```sh
mkdir -p models
curl -fL -o models/qwen2.5-0.5b-instruct-q4_k_m.gguf \
  https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/9217f5db79a29953eb74d5343926648285ec7e67/qwen2.5-0.5b-instruct-q4_k_m.gguf
```

Build Tessera, see what it finds on your machine, and ask something.

```sh
make build
./bin/tessera hardware
./bin/tessera run \
  --model models/qwen2.5-0.5b-instruct-q4_k_m.gguf \
  --model-sha256 74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db \
  "Explain what a load balancer does."
```

Measure the machine with `./bin/tessera bench --model models/qwen2.5-0.5b-instruct-q4_k_m.gguf`.

Start a coordinator, join a worker and look at the cluster, each in its own terminal.

```sh
./bin/tessera serve
./bin/tessera token create --id mac --output mac.token
./bin/tessera join --token-file mac.token --model models/qwen2.5-0.5b-instruct-q4_k_m.gguf
./bin/tessera status
```

Send a request. `serve` prints where it keeps `api.key`.

```sh
curl http://127.0.0.1:7421/v1/chat/completions \
  -H "Authorization: Bearer $(cat "$HOME/Library/Application Support/tessera/coordinator/api.key")" \
  -d '{"model":"qwen2.5-0.5b-instruct-q4_k_m.gguf","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

**More machines.** Create a token per machine with `tessera token create` and copy it over. Start the coordinator with `--listen 0.0.0.0:7420`, then on each machine run `tessera join --coordinator HOST:7420 --token-file worker.token`. Service files for Linux are in [`deploy/`](deploy/).

**Batches.** `tessera batch submit --input requests.jsonl` hands a file to the coordinator and returns. Come back for the answers with `tessera batch fetch --id ID --output results.jsonl --wait`.

**Lending.** `tessera join --when-idle 5m` lends a Mac only while you are away. `tessera join --until 18:00` lends it until six. `tessera pause` takes it back now.

`tessera join --simulate --id test-1` adds a worker without a model, handy for trying the protocol. `make check` runs the tests. Set `TESSERA_TEST_MODEL` to a model path to include real inference.

## Use it with your coding tools

Coding tools send long prompts, so start the worker with `--context 32768`. Run `tessera check` first and it will tell you if anything is off.

<details>
<summary><img src="assets/logos/claude.svg" height="16"> <b>Claude Code</b></summary>

```sh
export ANTHROPIC_BASE_URL=http://127.0.0.1:7421
export ANTHROPIC_AUTH_TOKEN="$(cat "$HOME/Library/Application Support/tessera/coordinator/api.key")"
export ANTHROPIC_MODEL=MODEL.gguf ANTHROPIC_DEFAULT_HAIKU_MODEL=MODEL.gguf
export CLAUDE_CODE_ATTRIBUTION_HEADER=0
claude
```

The last line keeps the start of the prompt identical between turns, so the conversation stays cached. Anthropic does not support pointing Claude Code at other models, so treat this as an experiment.
</details>

<details>
<summary><img src="assets/logos/openai.svg" height="16"> <b>Codex</b></summary>

Run `tessera check --codex` to test a tool round trip, and `tessera check --codex-catalog catalog.json` to write a model catalog that gives Codex its `apply_patch` tool. Then in `~/.codex/config.toml`:

```toml
model = "MODEL.gguf"
model_provider = "tessera"
model_context_window = 24576
model_auto_compact_token_limit = 22118

[model_providers.tessera]
name = "Tessera"
base_url = "http://127.0.0.1:7421/v1"
env_key = "TESSERA_API_KEY"
wire_api = "responses"
```

Workers need a llama.cpp build that answers `/v1/responses`.
</details>

<details>
<summary><img src="assets/logos/opencode.svg" height="16"> <b>OpenCode</b></summary>

`tessera check --opencode` prints this for you. In `opencode.json`:

```json
{
  "provider": {
    "tessera": {
      "npm": "@ai-sdk/openai-compatible",
      "options": {"baseURL": "http://127.0.0.1:7421/v1", "apiKey": "{env:TESSERA_API_KEY}"},
      "models": {"MODEL.gguf": {"limit": {"context": 32768, "output": 4096}}}
    }
  },
  "model": "tessera/MODEL.gguf"
}
```
</details>

<details>
<summary><b>Aider</b></summary>

```sh
export OPENAI_API_BASE=http://127.0.0.1:7421/v1 OPENAI_API_KEY="$TESSERA_API_KEY"
aider --model openai/MODEL.gguf --edit-format whole
```

Small models do much better with `--edit-format whole`.
</details>

## Limits

What isn't proven yet:

- **Batch throughput trades for chat speed.** With equal memory the batch runs about 27% slower than on Ollama, because 2 of the 6 slots wait for conversations. Change that with `--rest-slots`.
- **One tail number is behind.** With the 3B model the slowest 5% of first words arrive later than on stock `llama-server` (5.95 s against 5.23 s), even though full answers finish sooner.
- **No measured speed-up from a second machine yet.** The only second physical machine so far was a phone, about 45× slower than the Mac, so it proved correctness and placement, not scaling.
- **Small models so far.** Everything was tested with 0.5B to 4B models on one Apple M6, a Linux CI machine and one Android phone.
- **One coordinator.** Saved batches survive a crash, but the live queue is in memory and there is no standby coordinator. `--when-idle` is macOS only.
