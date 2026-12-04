# Plan: faithful task queue simulator

## Target stack

**Celery 5.x + RabbitMQ (AMQP 0-9-1) + Redis result backend.**

- Celery is by far the most widely used Python task queue.
- Brokers: Redis is probably deployed about as often as RabbitMQ, because teams already run it. RabbitMQ is the broker Celery documents as fully featured. It has real exchanges, bindings, prefetch and acks. With Redis, kombu only emulates these.
- The goals include routing and queue-level scaling. RabbitMQ shows those directly.
- Celery + Redis-as-broker is the second stack (phase 10). It reuses the Celery worker and producer models, so it tests whether the stack abstraction really works.

Every behaviour must be checked against the docs before it is implemented and registered in [`docs/semantics.md`](semantics.md) with its source, or declared there as an assumption. Code cites rules as `// ref: ID`, and `tests/refs.test.js` fails if an ID is not registered. Versions modelled (checked 2026-12-03): **Celery 5.7.0, kombu 5.7.0, RabbitMQ 4.4.1, Redis 8.12.0**.

The tables below were written from memory before any doc check. Each phase re-verifies its rows before implementing them.

## What the prototype gets wrong for this stack

These are fixed as part of the phases below. They are listed so nobody builds on them.

| Prototype | Celery + RabbitMQ reality |
|---|---|
| "Visibility timeout" redelivers slow tasks | RabbitMQ has no visibility timeout (that is Redis/SQS). Unacked messages are redelivered when the consumer's **channel or connection closes**: crash, missed heartbeat, network partition. **Verified (phase 1):** since 4.3 the delivery acknowledgement timeout (default 30 min) applies only to quorum queues. |
| `ack early` = ack on delivery | With `acks_late=False` Celery acks **just before execution**. Messages that are prefetched but not started are still unacked. |
| Retries wait in a "delayed" area in the broker | `self.retry()` publishes a **new message** with an ETA. Classic queues deliver it to a worker immediately. The worker holds it in memory, unacked, until the ETA (and raises prefetch to make room). **Verified (phase 4):** with quorum queues the worker cannot raise prefetch, so Celery uses native delayed delivery instead (modelled in phase 7). |
| Exhausted retries go to a DLQ | By default the task ends in `FAILURE` in the result backend and the message is **acked**. Dead-lettering only happens if a DLX is configured on the queue and the task raises `Reject(requeue=False)`, or on TTL expiry or length overflow. |
| Worker crash always redelivers (ack late) | There are two cases. If the **worker node** dies, the connection closes and everything unacked is requeued, prefetched messages included. If one **pool child** dies (OOM, hard time limit), the task fails with `WorkerLostError` and is **acked** unless `task_reject_on_worker_lost=True`. |
| Prefetch = concurrency | Prefetch = `worker_prefetch_multiplier` (default 4) × concurrency. This causes head-of-line blocking behind long tasks, a classic incident. |
| Random message drop on the network | AMQP runs over TCP. Packet loss means retransmission, not lost messages. Messages are lost only when a connection dies. **Fixed in phase 1.** |
| A full queue rejects publishes | Only with `x-max-length` and `overflow=reject-publish`. The default overflow, `drop-head`, silently discards the **oldest** messages. RabbitMQ memory and disk alarms **block** publishers rather than rejecting them. |
| Producer gives up on broker error | `task_publish_retry` (default on) retries the publish with a retry policy. Publisher confirms are optional. |

## Architecture for swappable stacks

Goal: brokers, workers and backends are separate modules. A **stack preset** chooses a compatible set and declares the constraints between them.

```
src/
  core/engine.js      clock, timers, seeded RNG, event log, job bookkeeping
  core/network.js     TCP-like connections: latency, partitions, FIN vs vanished host
  core/sim.js         builds a sim from a stack preset + scenario; metrics sampler
  amqp/client.js      shared AMQP 0-9-1 client process: heartbeats, reconnect, kill / host loss
  rabbitmq/node.js    broker node: default exchange, durable classic queue, prefetch, acks, crash/recovery
  rabbitmq/clients.js plain AMQP publisher and consumer, kept as test fixtures for raw broker semantics
  celery/worker.js    Celery worker node: main process, reserved requests, prefork pool, acks, shutdowns
  celery/producer.js  Celery client (apply_async): protocol 2 message, countdown/expires
  celery/pool.js      kombu producer pool shared by producers and workers (Task.retry): lazy connections, publish retry, confirms
  celery/beat.js      celery beat: one interval schedule entry, publishing through the producer pool
  k8s/autoscaler.js   KEDA RabbitMQ scaler + HPA scaling the worker Deployment
  celery/routing.js   task_routes, -Q, queue declaration and priorities for the two task types
  celery/backend.js   Redis result backend: state writes with the retry policy, AsyncResult.get() over pub/sub
  redis/server.js     Redis server: keys with TTLs, pub/sub, RDB/AOF persistence, crash/restart
  redis/client.js     redis-py style connection: lazy connect, socket timeout
  stacks/celery-rabbitmq-redis.js   preset: wiring, defaults, knobs, scenarios, inspectors, charts
  view/flat.js        2D canvas: column layout, connections, frames in flight, picking, zoom/pan
  view/drawers.js     one drawer per component kind
  refs.js             rule IDs -> doc URLs (mirrors docs/semantics.md)
  ui.js, main.js      panels and the frame loop
tests/                node --test, headless, no dependencies
```

Phase 10 adds Redis as a broker.

Contracts:

- **Components talk only through messages on `network` links.** No direct calls across process boundaries, so loss, latency and partitions apply everywhere automatically.
- **Each component kind has a drawer** in `view/drawers.js`, and the stack preset gives the column layout. A new broker needs a new drawer but no change to the renderer. This replaced the earlier generic `describe()` idea because it is simpler.
- **Drawers register clickable parts** (`v.hit(rect, ref)`), e.g. the queue, a connection row, a pool process. The stack's `inspect[ref.kind](sim, ref)` describes each one; it returns null when the part is gone.
- **The broker interface is protocol-shaped, not RabbitMQ-shaped:** `publish`, `subscribe(queue, prefetch)`, `ack`, `nack/reject(requeue)`, `onDisconnect`. RabbitMQ and Redis implement it differently. A stack can only combine components whose declared capabilities match, e.g. `priorities`, `nativeDelay`, `confirms`.
- **Seeded RNG** so a scenario replays identically, for teaching and for tests.

Tests run with `node --test`. That is a dev-only command and the site itself still has no build step. Every semantic rule gets a headless test, e.g. "node crash with acks_late requeues prefetched messages".

## Phases

Each phase ends with something that works in the browser, headless tests for the semantics it adds, and at least one scenario with a "what to watch" note. Do one phase at a time.

### Phase 0: Foundations (done)
- Renderer: 2D canvas. The 3D view and three.js are removed.
- Core engine, network, seeded RNG, per-kind drawers and `node --test` are in place.
- The prototype's simulation was **not** ported: its semantics were not doc-verified. Phase 1 was built directly on the new core instead.
- GitHub Pages: the site is static and serves from the repo root. Deploying needs a GitHub remote (pending).

### Phase 1: RabbitMQ core (done; see semantics.md for what is modelled)
- Default direct exchange, one durable queue, bindings.
- Connections and channels.
- `basic.qos` prefetch, `basic.ack/nack/reject`, and the `redelivered` flag.
- Requeue on channel close: unacked messages go back to their original position.
- Heartbeats (Celery `broker_heartbeat`, default 120s) detect dead peers.
- Persistent vs transient messages; durable vs non-durable queues; what survives a node restart.
- `consumer_timeout`: verified to apply only to quorum queues since 4.3, so it moves to phase 7.
- Inspector shows exchanges, bindings, queues, and channels with their unacked sets.
- Implemented with plain AMQP publisher and consumer apps standing in for Celery. Failure modes: process kill (FIN), host lost (heartbeat detection), network partition, broker crash/restart.
- Deferred: multiple channels per connection, and channel errors such as an unknown delivery tag. Nothing in phase 1 produces them.

### Phase 2: Celery worker internals (done; see semantics.md for what is modelled)
- Main process, consumer and **prefork pool** (concurrency, default = CPU count).
- Prefetch multiplier; reserved vs active tasks. `-O fair` is not modelled: the current docs do not explain its effect (CEL-NOT-MODELLED).
- Ack before execution vs `acks_late`, and `task_reject_on_worker_lost`.
- **Child crash vs node crash** as separate actions.
- Soft and hard time limits (a hard limit kills the child).
- `worker_max_tasks_per_child`; warm vs cold shutdown.
- Scenario: head-of-line blocking from prefetch with mixed long and short tasks.
- Also done: connection loss (duplicates, `worker_cancel_long_running_tasks_on_connection_loss`), reconnect with `broker_connection_max_retries`.
- Not modelled: soft shutdown, `task_acks_on_failure_or_timeout=False`, `worker_enable_prefetch_count_reduction`.
- UI: zoom/pan on the canvas, collapsible side panels, and clickable sub-components (exchange, queue, connection rows, reserved area, pool processes).

### Phase 3: Celery producer (done; see semantics.md for what is modelled)
- `apply_async`: message protocol v2 properties, headers and body, shown in the message inspector. `root_id`/`parent_id` stay unset until workflows (phase 9): the docs don't say what a client sets them to.
- Producer connection pool (`broker_pool_limit`, lazy connections, callers block when exhausted) and the default `task_publish_retry` policy, ending in `OperationalError`.
- Publisher confirms (`confirm_publish`, off by default) on vs off: silent loss without them, a slower call that holds its pool connection with them.
- Producer connections have no heartbeats (A11), so a partitioned producer goes unnoticed.
- Producer replicas, as a first scaling knob.
- Still publishes to queue "tasks" via the default exchange; Celery's "celery" exchange/queue arrive with routing in phase 6.
- Not modelled: custom retry policies and `retry_errors`, compression, nacks (`MessageNacked`), `broker_pool_acquire_timeout`.

### Phase 4: Retries, ETA, expiry (done; see semantics.md for what is modelled)
- `self.retry` / `autoretry_for` with backoff and jitter, `max_retries` (-1 = None), `default_retry_delay`, `task_retry_on_worker_lost`. A retry is a new message with the same id and `retries + 1`, published through the worker's own producer pool (A19).
- ETA/countdown held in worker memory, unacked, with prefetch raised per held task (`qos` frame); `worker_eta_task_limit`.
- `expires`: revoked (and acked, A14) on receipt, and checked again before the task starts (A16).
- Scenarios: retry storm, retry with backoff, ETA hoarding, expires, retry on worker lost.
- Classic queues only. Quorum queues and native delayed delivery move to phase 7.
- Not modelled: `retry_kwargs`, `throw=False`, `Reject`/`Ignore`, revoking by id (`revoke`), what happens when the retry publish itself fails beyond marking the task FAILURE.

### Phase 5: Redis result backend (done; see semantics.md for what is modelled)
- `celery-task-meta-<id>` keys; states STARTED (`task_track_started`) / RETRY / SUCCESS / FAILURE / REVOKED; PENDING is never stored.
- `result_expires` as a key TTL, `task_ignore_result`, `task_store_errors_even_if_ignored`.
- Caller `AsyncResult.get()`: subscribe, then read the key; resubscribe after a lost connection (A20).
- Backend outages: retry policy 20 x 1 s (A21), lost states (A22), partition and `redis_socket_timeout` (A24); Redis RDB/AOF persistence.
- Scenarios: results, result expired, Redis restart, Redis down long, Redis partition, ignore_result.
- Links to Redis have their own latency setting (0.1 s), since the AMQP latency is exaggerated to make frames visible.
- Not modelled: `result_backend_always_retry`, `result_extended`, `AsyncResult.forget`, Redis `maxmemory` eviction (phase 8).

### Phase 6: Routing and multiple queues (done; see semantics.md for what is modelled)
- Two task types: quick tasks and slow reports (drawn as circles). `task_routes` can send reports to queue "reports", created on first use with a direct exchange of the same name. Producers and workers declare what they use (A26).
- Direct, fanout and topic exchanges in the broker (tested; Celery's own routing uses direct only). Redeclaring with other arguments fails with PRECONDITION_FAILED.
- Workers `-Q`: default queue, both queues, or a dedicated reports worker. Each queue is its own consumer with the full prefetch (A27).
- Priorities: `task_queue_max_priority` (scenario setting only, since `x-max-priority` cannot change on an existing queue) and `priority=` per task type.
- Policy on task queues: max-length with drop-head / reject-publish / reject-publish-dlx, message TTL (head-only expiry), dead-letter exchange `dlx` into queue `dead-letters` (A29). A publish nack raises at once (A28).
- `raise Reject(exc, requeue=False)`: dead-lettered with acks_late, FAILURE stored either way.
- Scenarios: shared queue starvation, split queues, unconsumed queue, two queues double prefetch, priorities and prefetch, max-length, TTL + DLQ, Reject + DLQ.
- Not modelled: headers exchanges, per-message `expiration`, `task_default_priority`, `Reject(requeue=True)`, `apply_async(queue=)`. Open question: whether a later `basic.qos` reaches existing consumers (affects CEL-ETA-PREFETCH; see A27).

### Phase 7: Revoke, beat and autoscaling (done; see semantics.md for what is modelled)
- Revoke by task id (message inspector, or "revoke all ready" on a queue): a broadcast to connected workers, an in-memory revoked list, REVOKED marked in the backend, mingle at worker startup, `--statedb` written only at a normal exit (A31). "Restart in place" restarts a worker under the same node name.
- celery beat with one interval entry (`app.tasks.report`); a second beat sends every run twice.
- KEDA RabbitMQ scaler + HPA on queue "celery": 15 s sync, ceil(messages / value), 10% tolerance, scale-up limits, scale-down stabilization window, 15 s pod start (A32), SIGTERM then SIGKILL after the grace period. Over `amqp` prefetched messages are not counted. Settings live in the autoscaler's inspector; it exists only in its scenario.
- Scenarios: revoke + restart, revoke + mingle, beat twice, autoscaling.
- Not modelled: `revoke(terminate=True)`, revoke limits, crontab schedules, scale to zero.

### Next: UI cleanup
- Done: settings live in the inspector of the component they configure, in collapsible groups. Each app replica and worker has its own copy of its Celery settings and task code; "Apply to all" copies a group to its peers and to the template new instances start from. The left panel keeps component counts and the environment (incoming call rate, latencies, supervisor restart delay).
- Done: the scenario list is grouped by topic.

### Remaining candidates from the original phases 7–9 (not scheduled)
- Cheap enough, real lessons: RabbitMQ memory alarm blocking publishers (needs a memory estimate, an assumption); an idempotency-key toggle on tasks (app behaviour) as the fix for the duplicate scenarios.
- Heavy re-engineering: RabbitMQ cluster nodes, leader placement and failover; quorum queues (Celery 5.5+ switches ETA to native delayed delivery on them, so a partial model would mislead); Redis replica and failover; canvas (chain, group, chord) needs parent/child jobs and workflow drawing; in-worker `--autoscale` (overlaps the external autoscaler).
- Already covered elsewhere: producer replicas and bursts, queue splitting (phase 6), partitions per component, duplicates via partition or heartbeat, the classic redelivery loop.

### Phase 10: Second stack (Celery + Redis broker)
- Redis lists as queues, the unacked hash, **visibility timeout** (default 1h), and the ETA > visibility timeout duplicate problem.
- Priorities emulated with multiple lists.
- Proves the stack abstraction. Fix the abstraction here instead of special-casing.

### Later candidates
SQS (Celery), Dramatiq + RabbitMQ, RQ, Kafka-based consumers. Kafka needs a partition/offset model, not ack-per-message, so it is a different broker contract.

## Teaching layer (across phases)
- Every component's inspector shows the real config names (`worker_prefetch_multiplier`, `x-max-length`) with its explanation.
- Each scenario has a "what to watch" note and a "how you'd fix it" note.
- Guided lessons (step-by-step with pauses) come after phase 6, once there is enough material.
