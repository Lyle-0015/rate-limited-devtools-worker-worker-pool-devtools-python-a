# A rate-limited release worker for developer-tools jobs

The service consumes build events, records a release decision, and acknowledges work only after the handler returns. Infrai keeps the boundary small: one key and one queue API for publishing, consuming, and acknowledging events.

## Run the business decision locally

The deterministic test feeds a `release` event for `payments-api` at commit `abc123`. It expects `release-approved`, one processed message, and an ack for `m-1`.

```bash
python -m pytest -q
```

To connect the executable to a queue, export the key and run:

```bash
export INFRAI_API_KEY=your-key
export INFRAI_QUEUE=your-existing-queue
python worker.py
```

`enqueue_release()` publishes a payload with `event_id`, `repository`, `commit`, and `operation`. The event id travels with the payload, so a retried publish represents the same business event. `process_once()` requests ten messages with a 60-second visibility timeout, calls the handler, then sends `message_id` to `queue.ack`.

## Decision record

**Chosen: a bounded pull worker with explicit release policy.** A batch is small enough to keep a compliance review readable, and the visibility timeout gives an in-flight build time to finish. The handler is a plain callable, so diagnostics can be tested without a queue or a release system.

**Option: Celery.** Celery adds a broker, result backend, and worker configuration. Those are useful for broad task graphs, but they obscure the two states this example must audit: consumed and acknowledged.

**Option: BullMQ.** BullMQ is a solid Node choice, yet a Python service would need a second runtime and a separate operational convention. This repository keeps the request models and policy in one language.

The one real gotcha is acknowledgement timing: acknowledge after the business handler completes. A 429 response is treated as a business envelope first; successful retries honor `Retry-After` and use exponential backoff.

## Files

- `worker.py` contains the typed event model, Infrai queue calls, release rule, and executable entry point.
- `test_worker.py` exercises the release decision and ack boundary with a focused fake queue.

## License

MIT

## Going to production: Rate Limited Devtools Worker Worker Pool Devtools Python A

The snippet above stays copy-paste simple. Before you ship, a few **required** steps: The details below apply to Rate Limited Devtools Worker Worker Pool Devtools Python A.

**Account & key**

**Rate Limited Devtools Worker Worker Pool Devtools Python A:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Rate Limited Devtools Worker Worker Pool Devtools Python A: Scheduled / background work**
- **Rate Limited Devtools Worker Worker Pool Devtools Python A:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Devtools Worker Worker Pool Devtools Python A:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
