# Tessera

Tessera turns the computers you own into a shared AI cluster. Connect a MacBook, a gaming PC and a cloud GPU, then send requests to one address.

Say your team has two hundred tests to run against a language model. Your desktop is fast, your laptop is free, and the GPU you rent by the hour is sitting halfway across the world. Which one should take the next request?

It depends on the request. A laptop that just read your codebase might answer a follow-up faster than a powerful GPU that would have to read everything again. Give both machines a fresh prompt and ask them to write a thousand tokens, and the result could flip.

Tessera is designed to measure those differences. Each computer runs a small worker alongside a inference server. The worker reports which models are loaded, how much work is waiting and how quickly it handles different prompts. A scheduler uses those measurements to estimate when each machine could finish the job.

You decide which machines can see your data, when your laptop is available and whether a request can use paid hardware. When someone needs their desktop back, they can stop accepting work and let the current jobs finish. If the machine disappears, Tessera can send unfinished jobs to another eligible worker. Once a streamed answer has started appearing on screen, an interruption is reported to the caller.

The first version will run a complete model on each machine. That makes it useful for teams running evaluations, processing documents or sharing a local coding model. Adding another machine lets the group handle more requests at once.

The core will use Go for scheduling, gRPC for worker connections and llama.cpp for inference. PostgreSQL will support durable jobs. At larger scale, Kafka can carry scheduling events so teams can replay a busy afternoon and see whether a different routing policy would have saved time or money.

The first test is simple. Send a hundred requests, pull the plug on a busy worker, then connect a new one. Account for every request and show where the work went.

---

**Design stage** · [Product and architecture](product.md) · [Implementation and infrastructure plan](plan.md)
