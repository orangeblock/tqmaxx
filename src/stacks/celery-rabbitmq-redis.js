// Stack preset: Celery 5.7 + RabbitMQ 4.4 + Redis 8.
// Celery producers (apply_async) -> RabbitMQ node -> Celery workers, with task states
// written to a Redis result backend and read back by AsyncResult.get().

import { RabbitNode } from '../rabbitmq/node.js';
import { Downstream } from '../rabbitmq/clients.js';
import { CeleryWorker } from '../celery/worker.js';
import { CeleryProducer, RETRY_POLICY } from '../celery/producer.js';
import { rate } from '../core/sim.js';
import { heartbeatOf } from '../amqp/client.js';
import { RedisServer } from '../redis/server.js';
import { CeleryBeat } from '../celery/beat.js';
import { Autoscaler } from '../k8s/autoscaler.js';
import { metaKey, taskId } from '../celery/backend.js';
import { PROCESS, REPORT, DEFAULT_QUEUE, REPORTS_QUEUE } from '../celery/routing.js';

const defaults = {
  producerCount: 2,
  publishRate: 2.5,
  persistent: true, // ref: CEL-DELIVERY-MODE
  confirms: false, // ref: KOMBU-CONFIRM-PUBLISH
  publishRetry: true, // ref: CEL-PUBLISH-RETRY
  poolLimit: 10, // ref: CEL-POOL
  countdown: 0, // ref: CEL-ETA
  expires: 0, // ref: CEL-EXPIRES
  poisonRate: 0,
  poisonKind: 'raise',
  heartbeat: 60, // ref: RMQ-HEARTBEAT, A9
  reconnectInterval: 5,
  workerCount: 2,
  concurrency: 2, // ref: CEL-CONCURRENCY (defaults to CPU count; a 2-core machine here)
  prefetchMultiplier: 4, // ref: CEL-PREFETCH
  acksLate: false, // ref: CEL-ACK-EARLY
  rejectOnWorkerLost: false, // ref: CEL-WORKER-LOST
  cancelOnConnLoss: false, // ref: CEL-CONN-LOSS
  softTimeLimit: 0,
  hardTimeLimit: 0,
  maxTasksPerChild: 0,
  maxConnRetries: 100, // ref: CEL-RECONNECT
  onTaskError: 'fail', // app behaviour: 'fail' | 'retry' (self.retry) | 'autoretry' (autoretry_for)
  maxRetries: 3, // ref: CEL-MAX-RETRIES (-1 = None, retry forever)
  defaultRetryDelay: 180, // ref: CEL-RETRY
  retryBackoff: 0, // ref: CEL-RETRY-BACKOFF (0 = off, n = n, 2n, 4n...)
  retryBackoffMax: 600, // ref: CEL-RETRY-BACKOFF
  retryJitter: true, // ref: CEL-RETRY-BACKOFF
  retryOnWorkerLost: false, // ref: CEL-RETRY-ON-WORKER-LOST
  etaTaskLimit: 0, // ref: CEL-ETA-LIMIT (0 = no limit)
  resultExpires: 86400, // ref: CEL-RESULT-EXPIRES (1 day; 0 = never)
  ignoreResult: false, // ref: CEL-IGNORE-RESULT
  storeErrorsEvenIfIgnored: false, // ref: CEL-IGNORE-RESULT
  trackStarted: false, // ref: CEL-TRACK-STARTED
  redisSocketTimeout: 120, // ref: CEL-REDIS-TIMEOUTS
  redisPersistence: 'rdb', // ref: REDIS-RDB, REDIS-AOF ('rdb' | 'aof' | 'none')
  resultGet: 'off', // app behaviour: 'off' (fire and forget) | 'get' (AsyncResult.get() after apply_async)
  getTimeout: 0, // ref: CEL-GET (0 = None, wait forever)
  getDelay: 0, // app behaviour: seconds between apply_async returning and get()
  reportShare: 0, // app behaviour: share of apply_async calls that send app.tasks.report
  reportTime: 8, // app behaviour: mean duration of a report task
  reportRoute: 'off', // ref: CEL-TASK-ROUTES ('off' | 'reports': task_routes sends reports to queue 'reports')
  workerStateDb: false, // ref: CEL-STATEDB (celery worker --statedb)
  workerQueues: 'default', // ref: CEL-WORKER-QUEUES ('default' | 'reports' | 'both'; 'dedicated' = slot 1 reports, others default)
  maxPriority: 0, // ref: CEL-PRIORITY (task_queue_max_priority; 0 = no priority queues)
  processPriority: -1, // ref: CEL-PRIORITY (-1 = not set)
  reportPriority: -1,
  queueMaxLength: 0, // ref: RMQ-MAXLENGTH, RMQ-POLICY (0 = unlimited)
  queueOverflow: 'drop-head', // ref: RMQ-MAXLENGTH
  queueMessageTtl: 0, // ref: RMQ-TTL (seconds; 0 = none)
  deadLetter: false, // ref: RMQ-DLX, A29
  beatCount: 0, // celery beat processes (0 = none)
  slowFactor: 1, // app behaviour: a worker host's slowdown (noisy neighbour), x task work time
  beatInterval: 20, // ref: CEL-BEAT-INTERVAL (schedule entry 'report': every N seconds)
  autoscale: false, // KEDA ScaledObject on the worker Deployment (scenario setting)
  autoscaleTarget: 20, // ref: KEDA-RABBITMQ (value: messages per replica)
  autoscaleMin: 1,
  autoscaleMax: 8,
  autoscaleProtocol: 'amqp', // ref: KEDA-RABBITMQ ('amqp' counts ready only, 'http' adds unacked)
  scaleDownWindow: 300, // ref: HPA-BEHAVIOR
  podStartDelay: 15, // ref: A32
  terminationGrace: 30, // ref: K8S-TERMINATION
  taskTime: 0.8,
  taskErrorRate: 0.02,
  restartDelay: 10,
  latency: 0.35,
  redisLatency: 0.1,
  downstreamLatency: 0.2,
  downstreamErrorRate: 0,
};

function build(sim) {
  const c = sim.cfg;
  sim.broker = new RabbitNode(sim);
  sim.broker.declareDeadLettering();
  sim.redis = new RedisServer(sim);
  sim.downstream = new Downstream(sim);
  sim.producers = [];
  sim.beats = [];
  sim.beatRuns = [];
  sim.workers = [];
  sim.latencyByTask = { [PROCESS]: [], [REPORT]: [] };
  sim.stateDb = new Map(); // --statedb files, one per worker node name
  let pN = 0, wN = 0;

  sim.find = (id) => [sim.broker, sim.redis, sim.downstream, sim.autoscaler, ...sim.producers, ...sim.beats, ...sim.workers].find((x) => x?.id === id);
  let bN = 0;
  sim.addBeat = () => {
    const b = new CeleryBeat(sim, `beat-${++bN}`);
    sim.beats.push(b);
    sim.engine.log(sim.beats.filter((x) => x.process === 'running').length > 1 ? 'error' : 'info', `${b.name}: celery beat started`);
    return b;
  };
  sim.setBeatCount = (n) => {
    for (let i = sim.beats.length; i < n; i++) sim.addBeat();
    for (const b of sim.beats.slice(n)) {
      b.stop();
      sim.engine.log('info', `${b.name}: celery beat stopped`);
    }
    sim.beats = sim.beats.slice(0, n);
  };
  // Deleting the ScaledObject leaves the worker Deployment at its current replica count.
  // ref: KEDA-RESTORE-REPLICAS
  sim.setAutoscale = (on) => {
    if (on === !!sim.autoscaler) return;
    if (on) {
      sim.autoscaler = new Autoscaler(sim);
      sim.engine.log('info', `KEDA ScaledObject created: the HPA checks queue 'celery' every ${sim.autoscaler.syncPeriod}s`);
    } else {
      sim.autoscaler.stop();
      sim.autoscaler = null;
      sim.engine.log('info', 'KEDA ScaledObject deleted: the workers stay at their current count');
    }
  };
  // New instances copy their settings from `from`, or from the shared config (the template).
  sim.addProducer = (from) => {
    const p = new CeleryProducer(sim, `app-${++pN}`, 'producer', from);
    sim.producers.push(p);
    return p;
  };
  sim.addWorker = (from) => {
    // the slot is the worker's place among running workers; 'dedicated' -Q gives slot 1 the reports queue
    const slot = sim.workers.filter((x) => !x.shutdown).length + 1;
    const w = new CeleryWorker(sim, `worker-${++wN}`, slot, from);
    sim.workers.push(w);
    w.connect();
  };
  sim.removeWorker = (w) => {
    sim.workers = sim.workers.filter((x) => x !== w);
    sim.engine.log('info', `${w.name} exited`);
  };
  // Pod deletion: SIGTERM (Celery's warm shutdown), then SIGKILL if it is still running when
  // the grace period ends. ref: K8S-TERMINATION, CEL-WARM-SHUTDOWN, CEL-KILL
  sim.terminatePod = (w, onKill) => {
    const grace = sim.cfg.terminationGrace;
    w.warmShutdown();
    sim.engine.after(grace, () => {
      if (w.removed || w.process !== 'running') return;
      onKill?.();
      sim.engine.log('error', `${w.name} still busy after the ${grace}s grace period, SIGKILL`);
      w.removed = true;
      w.kill();
      sim.removeWorker(w);
    });
  };
  // A new worker pod connects once it has been scheduled and started. ref: A32
  sim.podsStarting = 0;
  sim.startPod = (from) => {
    sim.podsStarting++;
    sim.engine.after(sim.cfg.podStartDelay, () => {
      sim.podsStarting--;
      sim.addWorker(from);
    });
  };
  // kubectl delete pod: the ReplicaSet creates a replacement. ref: K8S-REPLICASET
  sim.deletePod = (w) => {
    if (w.shutdown || w.process !== 'running') return;
    sim.engine.log('warn', `pod ${w.name} deleted; ReplicaSet starts a replacement`);
    sim.terminatePod(w);
    sim.startPod(w.cfg);
  };
  sim.setWorkerCount = (n) => {
    const active = sim.workers.filter((w) => !w.shutdown);
    for (let i = active.length; i < n; i++) sim.addWorker();
    active.slice(n).forEach((w) => w.warmShutdown());
  };
  // Settings such as concurrency and prefetch only apply to a freshly started worker.
  // Each replacement starts with the settings of the worker it replaces.
  sim.restartAllWorkers = () => {
    const active = sim.workers.filter((w) => !w.shutdown);
    active.forEach((w) => w.warmShutdown());
    active.forEach((w) => sim.addWorker(w.cfg));
  };
  // Copies some settings of one instance to all its peers and to the template for new ones.
  sim.applyToAll = (from, keys) => {
    const peers = { worker: sim.workers, beat: sim.beats, producer: sim.producers }[from.kind];
    for (const x of [sim.cfg, ...peers.map((p) => p.cfg)]) for (const k of keys) x[k] = from.cfg[k];
    sim.engine.log('info', `${from.name}: settings applied to all ${PEERS[from.kind]} (${keys.length})`);
  };
  sim.setProducerCount = (n) => {
    for (let i = sim.producers.length; i < n; i++) sim.addProducer();
    for (const p of sim.producers.slice(n)) p.stop();
    sim.producers = sim.producers.slice(0, n);
  };
  // AsyncResult.revoke() / app.control.revoke([...]): a broadcast through the broker to the
  // workers connected at that moment. ref: CEL-REVOKE, A30
  sim.revoke = (jobs) => {
    if (!sim.broker.up) {
      sim.engine.log('error', 'revoke: broker unreachable, broadcast not sent');
      return;
    }
    const to = sim.workers.filter((x) => x.answersControl);
    to.forEach((x) => x.receiveRevoke(jobs));
    sim.engine.log('warn', `revoke: ${jobs.length} task id(s) broadcast to ${to.length} worker(s)`);
    for (const j of jobs) sim.engine.jobLog(j, `AsyncResult.revoke(): broadcast to ${to.map((x) => x.name).join(', ') || 'no worker'}`);
  };
  sim.spike = (mult, seconds) => {
    sim.rateMultiplier = mult;
    sim.engine.log('warn', `Traffic x${mult} for ${seconds}s`);
    sim.engine.after(seconds, () => {
      sim.rateMultiplier = 1;
      sim.engine.log('info', 'Traffic back to normal');
    });
  };

  for (let i = 0; i < c.producerCount; i++) sim.addProducer();
  for (let i = 0; i < c.workerCount; i++) sim.addWorker();
  for (let i = 0; i < c.beatCount; i++) sim.addBeat();
  sim.autoscaler = c.autoscale ? new Autoscaler(sim) : null;
}

const at = (sim, t, fn) => sim.engine.after(t, fn);

// Tasks not yet started, from one queue or all: still in the queue, or held in a worker (ETA or reserved).
const notStarted = (sim, queue = null) => [
  ...sim.workers.flatMap((w) => [...w.scheduled, ...w.reserved].filter((r) => !queue || r.queue === queue).map((r) => r.msg.job)),
  ...[...sim.broker.queues.values()].filter((q) => !q.dlq && (!queue || q.name === queue)).flatMap((q) => q.ready.map((m) => m.job)),
];
const w = (sim, i) => sim.workers[i];

const allScenarios = [
  {
    id: 'steady',
    name: 'Steady state',
    watch: 'Two Celery workers, each with a prefork pool of 2 processes. Each worker prefetches 4 x 2 = 8 messages (worker_prefetch_multiplier x concurrency); these sit "reserved" in the main process until a pool process is free. With default settings a message is acked just before its task starts, so the broker\'s unacked count covers only reserved tasks.',
    refs: ['CEL-CONCURRENCY', 'CEL-PREFETCH', 'CEL-RESERVED', 'CEL-ACK-EARLY', 'RMQ-ROUND-ROBIN'],
  },
  {
    id: 'kill-early',
    name: 'Worker killed (default early ack)',
    watch: 'worker-1 gets kill -9 at t=8s. Its executing tasks were already acked, so they are lost. Its reserved tasks were never acked, so the broker requeues them as soon as the socket closes. Celery\'s docs: executing tasks are lost unless they use acks_late.',
    cfg: { taskTime: 2, publishRate: 1.5, restartDelay: 15 },
    refs: ['CEL-KILL', 'CEL-ACK-EARLY', 'RMQ-AUTO-REQUEUE', 'OS-EXIT-CLOSES-FDS'],
    setup: (sim) => at(sim, 8, () => w(sim, 0)?.kill()),
  },
  {
    id: 'kill-late',
    name: 'Worker killed (acks_late)',
    watch: 'Same kill with task_acks_late=True. Executing tasks are still unacked, so the broker requeues them along with the reserved ones, and another worker runs them again. Nothing is lost, but interrupted tasks run twice, so they must be idempotent.',
    cfg: { taskTime: 2, publishRate: 1.5, restartDelay: 15, acksLate: true },
    refs: ['CEL-ACK-LATE', 'CEL-KILL', 'RMQ-AUTO-REQUEUE'],
    setup: (sim) => at(sim, 8, () => w(sim, 0)?.kill()),
  },
  {
    id: 'oom',
    name: 'OOM-killed pool process',
    watch: '5% of tasks use so much memory that the kernel kills their pool process. The worker replaces the process and marks the task FAILURE (WorkerLostError). The message is acknowledged even with acks_late, so the task never runs again. Click a pool process inside a worker to kill it by hand.',
    cfg: { poisonRate: 0.05, poisonKind: 'oom', acksLate: true },
    refs: ['CEL-WORKER-LOST', 'CEL-ACK-LATE'],
  },
  {
    id: 'oom-loop',
    name: 'OOM + reject_on_worker_lost loop',
    watch: 'Same memory hogs, now with task_reject_on_worker_lost=True. Each killed task is requeued instead of acked, lands on another process, kills it too, and is requeued again: the message loop the docs warn about. Classic queues have no delivery limit to stop it.',
    cfg: { poisonRate: 0.05, poisonKind: 'oom', acksLate: true, rejectOnWorkerLost: true },
    refs: ['CEL-WORKER-LOST', 'RMQ-REQUEUE-POSITION'],
  },
  {
    id: 'hol',
    name: 'Prefetch: tasks stuck behind a slow worker',
    watch: 'worker-1 is 10x slower (say, a noisy neighbour). It still reserves 8 messages, which wait behind its slow processes while worker-2 goes idle once the queue is empty. Fix from the optimizing guide: task_acks_late=True with worker_prefetch_multiplier=1 reserves only one task per process. Change both in a worker inspector, press "Apply to all workers", then "Restart all workers".',
    cfg: { publishRate: 2 },
    refs: ['CEL-PREFETCH', 'CEL-RESERVED', 'CEL-ACK-LATE'],
    setup: (sim) => { w(sim, 0).cfg.slowFactor = 10; },
  },
  {
    id: 'partition',
    name: 'Network partition (acks_late) -> duplicates',
    watch: 'worker-1 loses its network to the broker at t=8s for 20s, with acks_late on. Its tasks keep running but cannot ack: when the connection drops (10s heartbeat timeout here), the channel is gone and the broker redelivers them to worker-2, so they run twice, sometimes in parallel. Turn on worker_cancel_long_running_tasks_on_connection_loss (default in Celery 6.0) to kill them instead.',
    cfg: { heartbeat: 10, acksLate: true, taskTime: 3, publishRate: 1 },
    refs: ['CEL-CONN-LOSS', 'RMQ-HEARTBEAT', 'RMQ-AUTO-REQUEUE', 'A3'],
    setup: (sim) => {
      at(sim, 8, () => w(sim, 0)?.setPartitioned(true));
      at(sim, 28, () => w(sim, 0)?.setPartitioned(false));
    },
  },
  {
    id: 'host-lost',
    name: 'Worker host lost',
    watch: 'worker-1\'s machine loses power at t=8s. No FIN is sent, so its reserved messages stay unacked at the broker until 10s pass without any traffic (two missed heartbeats). With the server default of 60s the wait is six times longer.',
    cfg: { heartbeat: 10, restartDelay: 30 },
    refs: ['RMQ-HEARTBEAT', 'RMQ-HEARTBEAT-DISABLED', 'CEL-HEARTBEAT', 'A9'],
    setup: (sim) => at(sim, 8, () => w(sim, 0)?.crashHost()),
  },
  {
    id: 'time-limit',
    name: 'Hard time limit vs slow downstream',
    watch: 'At t=6s the downstream API slows to 6s per call, but task_time_limit is 5s. Each task hits the hard limit, its pool process is killed and replaced (respawn churn), and the task ends in FAILURE. Set task_soft_time_limit below 5s (say 4s) and the soft limit raises first: the task gets SoftTimeLimitExceeded and its process survives.',
    cfg: { hardTimeLimit: 5 },
    refs: ['CEL-TIME-LIMITS', 'CEL-ACK-ON-FAILURE', 'A8'],
    setup: (sim) => at(sim, 6, () => { sim.cfg.downstreamLatency = 6; sim.engine.log('warn', 'Downstream latency now 6s'); }),
  },
  {
    id: 'shutdown',
    name: 'Warm vs cold shutdown',
    watch: 'At t=8s worker-1 gets TERM (warm shutdown): it stops consuming and starting tasks, finishes the executing ones, then exits; its reserved messages are requeued when the connection closes. At t=10s worker-2 gets QUIT (cold shutdown): executing tasks are stopped at once. With default early ack, those tasks are lost. Replacement workers start at t=16s.',
    cfg: { taskTime: 3, publishRate: 1 },
    refs: ['CEL-WARM-SHUTDOWN', 'CEL-COLD-SHUTDOWN', 'RMQ-AUTO-REQUEUE', 'A7'],
    setup: (sim) => {
      at(sim, 8, () => w(sim, 0)?.warmShutdown());
      at(sim, 10, () => sim.workers.find((x) => !x.shutdown)?.coldShutdown());
      at(sim, 16, () => { sim.addWorker(); sim.addWorker(); });
    },
  },
  {
    id: 'broker-crash',
    name: 'Broker crash (default producer, no confirms)',
    watch: 'Celery publishes without publisher confirms by default. The node crashes at t=12s and restarts at t=22s. Persistent messages already on disk survive. Messages still on the wire or not yet flushed (~0.25s window) are lost, and apply_async had already returned for them, so the app never finds out (the "lost" counter). While the node is down, each apply_async is refused, retries 3 times within 0.6s and raises OperationalError, which the app does see.',
    cfg: { publishRate: 5 },
    refs: ['KOMBU-CONFIRM-PUBLISH', 'RMQ-DURABILITY', 'RMQ-PUBLISH-INTERRUPTION', 'CEL-PUBLISH-RETRY', 'CEL-PUBLISH-ERROR', 'CEL-RECONNECT', 'A2', 'A13'],
    setup: (sim) => {
      at(sim, 12, () => sim.broker.crash());
      at(sim, 22, () => sim.broker.start());
    },
  },
  {
    id: 'broker-crash-confirms',
    name: 'Broker crash (confirm_publish on)',
    watch: 'Same crash with broker_transport_options = {"confirm_publish": True}. Each apply_async now waits for the broker\'s confirm, which comes only after the disk write, so a call takes a network round trip plus the flush and holds its pool connection meanwhile. Messages lost in the crash were never confirmed: their calls see the connection drop, retry, and raise OperationalError. Nothing is lost silently, but the guarantee is at-least-once: a publish whose confirm is lost is sent again, so a task can be queued twice.',
    cfg: { publishRate: 5, confirms: true },
    refs: ['KOMBU-CONFIRM-PUBLISH', 'RMQ-CONFIRM-WHEN', 'RMQ-CONFIRM-GUARANTEE', 'CEL-POOL', 'KOMBU-ENSURE', 'CEL-PUBLISH-ERROR', 'A2', 'A13'],
    setup: (sim) => {
      at(sim, 12, () => sim.broker.crash());
      at(sim, 22, () => sim.broker.start());
    },
  },
  {
    id: 'broker-crash-transient',
    name: 'Broker crash (transient messages)',
    watch: 'Same crash with messages published as transient (delivery_mode 1). The queue is durable, yet every queued message is discarded on restart. Queue durability and message persistence are separate settings.',
    cfg: { publishRate: 5, persistent: false },
    refs: ['RMQ-DURABILITY', 'RMQ-DELIVERY-MODE'],
    setup: (sim) => {
      at(sim, 12, () => sim.broker.crash());
      at(sim, 22, () => sim.broker.start());
    },
  },
  {
    id: 'producer-partition',
    name: 'Producer partitioned (no confirms)',
    watch: 'app-1 loses its network to the broker from t=6s to t=36s. Celery clients use no heartbeats, so app-1 does not notice: apply_async keeps writing into the stalled socket and returning success. The messages arrive about 30s late when the network heals. Had the partition outlasted TCP\'s own detection (~11 minutes), they would have been lost without any error.',
    refs: ['CEL-CLIENT-NO-HEARTBEAT', 'A11', 'RMQ-HEARTBEAT-DISABLED', 'KOMBU-CONFIRM-PUBLISH', 'CEL-POOL'],
    setup: (sim) => {
      at(sim, 6, () => sim.producers[0]?.setPartitioned(true));
      at(sim, 36, () => sim.producers[0]?.setPartitioned(false));
    },
  },
  {
    id: 'producer-partition-confirms',
    name: 'Producer partitioned (confirm_publish on)',
    watch: 'app-1 is partitioned from t=6s to t=36s, now with confirm_publish on and broker_pool_limit=3. Calls already published wait for confirms that cannot arrive and keep their pool connections. The last free slot keeps trying to open a connection: each attempt waits the 5s connect timeout, and after 3 retries (~20s) the call raises OperationalError. Every other call blocks waiting for the pool, so web requests hang. When the network heals, the stalled confirms arrive and the blocked calls drain.',
    cfg: { confirms: true, poolLimit: 3 },
    refs: ['KOMBU-CONFIRM-PUBLISH', 'CEL-POOL', 'KOMBU-CONNECT-TIMEOUT', 'CEL-PUBLISH-RETRY', 'CEL-PUBLISH-ERROR', 'A11', 'A12', 'A13'],
    setup: (sim) => {
      at(sim, 6, () => sim.producers[0]?.setPartitioned(true));
      at(sim, 36, () => sim.producers[0]?.setPartitioned(false));
    },
  },
  {
    id: 'retry-storm',
    name: 'Retry storm (fixed countdown)',
    watch: 'The downstream API fails 90% of calls from t=8s to t=28s. Tasks call self.retry(exc=exc) with a 5s countdown (default_retry_delay is 180s; shortened here). Each retry is a new message with the same task id: it goes back to the queue, a worker fetches it at once and holds it in memory until the countdown passes, raising its prefetch to make room. Failed tasks retry in lockstep, hammering the API in waves, and after 3 retries (max_retries) the exception is re-raised: FAILURE.',
    cfg: { onTaskError: 'retry', defaultRetryDelay: 5, publishRate: 3 },
    refs: ['CEL-RETRY', 'CEL-MAX-RETRIES', 'CEL-ETA', 'CEL-ETA-PREFETCH', 'A15', 'A19'],
    setup: (sim) => {
      at(sim, 8, () => { sim.cfg.downstreamErrorRate = 0.9; sim.engine.log('error', 'Downstream outage'); });
      at(sim, 28, () => { sim.cfg.downstreamErrorRate = 0; sim.engine.log('info', 'Downstream healthy'); });
    },
  },
  {
    id: 'retry-backoff',
    name: 'Retry with backoff + jitter',
    watch: 'Same outage, now with autoretry_for, retry_backoff=2 (delays up to 2, 4, 8, 16, 32s) and retry_jitter (each delay a random value below that), max_retries=5. Retries spread out instead of arriving in waves, and later attempts wait longer, so most tasks outlast the outage. Every failed attempt still occupies a pool process, so the backlog grows meanwhile. Set max_retries to -1 (None) to retry until the API heals.',
    cfg: { onTaskError: 'autoretry', retryBackoff: 2, maxRetries: 5, publishRate: 3 },
    refs: ['CEL-AUTORETRY', 'CEL-RETRY-BACKOFF', 'CEL-MAX-RETRIES', 'CEL-RETRY'],
    setup: (sim) => {
      at(sim, 8, () => { sim.cfg.downstreamErrorRate = 0.9; sim.engine.log('error', 'Downstream outage'); });
      at(sim, 28, () => { sim.cfg.downstreamErrorRate = 0; sim.engine.log('info', 'Downstream healthy'); });
    },
  },
  {
    id: 'eta-hoarding',
    name: 'ETA tasks held in worker memory',
    watch: 'Every task is sent with countdown=30. Workers fetch them at once and hold them, unacked, raising their prefetch count by one per held task: the queue stays empty while the workers\' ETA lists grow (they would use RAM in a real worker). At t=20s worker-1 is killed: everything it held goes back to the queue and worker-2 takes it all. Set worker_eta_task_limit to cap how many a worker holds.',
    cfg: { countdown: 30, publishRate: 3, restartDelay: 30 },
    refs: ['CEL-ETA', 'CEL-ETA-PREFETCH', 'CEL-ETA-LIMIT', 'RMQ-AUTO-REQUEUE', 'A18'],
    setup: (sim) => at(sim, 20, () => w(sim, 0)?.kill()),
  },
  {
    id: 'expires',
    name: 'Expired tasks revoked under backlog',
    watch: 'Tasks are sent with expires=10. A x4 traffic spike from t=5s builds a backlog, so many tasks wait in the queue longer than 10s. A worker that receives an expired task marks it REVOKED without running it, and its message is acked. The backlog drains faster, but those tasks never run.',
    cfg: { expires: 10 },
    refs: ['CEL-EXPIRES', 'A14', 'A16'],
    setup: (sim) => at(sim, 5, () => sim.spike(4, 25)),
  },
  {
    id: 'retry-worker-lost',
    name: 'OOM + task_retry_on_worker_lost',
    watch: 'The memory hogs from the OOM scenarios, now with task_retry_on_worker_lost (Celery 5.7). A killed task is sent again like Task.retry after default_retry_delay (5s here), counting against max_retries (3). Unlike task_reject_on_worker_lost, the loop ends: after 3 retries the task fails.',
    cfg: { poisonRate: 0.05, poisonKind: 'oom', acksLate: true, retryOnWorkerLost: true, defaultRetryDelay: 5 },
    refs: ['CEL-RETRY-ON-WORKER-LOST', 'CEL-WORKER-LOST', 'CEL-MAX-RETRIES'],
  },
  {
    id: 'results',
    name: 'Results: get() via the Redis backend',
    watch: 'Every request now calls AsyncResult.get() after apply_async, and task_track_started is on. The pool process writes each state to Redis (key celery-task-meta-<id>, TTL result_expires = 1 day) and publishes it on a channel of the same name. get() subscribes to that channel, then reads the key once, so it catches a result written before it subscribed. PENDING is never written: it is what any unknown id looks like. Keys pile up in Redis until they expire. Click a message to see its stored state. In the Redis inspector, turn on task_ignore_result: workers then write nothing, and get() returns None at once because the app\'s task ignores results too. task_store_errors_even_if_ignored keeps failures only.',
    cfg: { resultGet: 'get', trackStarted: true },
    refs: ['CEL-RESULT-KEY', 'CEL-STATES', 'CEL-PENDING', 'CEL-TRACK-STARTED', 'CEL-GET', 'CEL-RESULT-EXPIRES', 'CEL-IGNORE-RESULT', 'REDIS-PUBSUB', 'A20', 'A23'],
  },
  {
    id: 'result-expired',
    name: 'Result expired before it was read',
    watch: 'result_expires is 20s, and the app checks each result 25s after sending the task. By then the key has expired, so the task looks PENDING, exactly like an unknown id. get() waits for a result that will never come and raises TimeoutError after 20s. Lower "call get() after" below 20s, or raise result_expires.',
    cfg: { resultGet: 'get', resultExpires: 20, getDelay: 25, getTimeout: 20 },
    refs: ['CEL-RESULT-EXPIRES', 'CEL-PENDING', 'CEL-GET', 'REDIS-SET-EX', 'REDIS-EXPIRE'],
  },
  {
    id: 'redis-crash',
    name: 'Redis restart loses results (default RDB)',
    watch: 'Callers check results 8s after sending. Redis crashes at t=15s and restarts at t=22s. Its default save points are 3600s with 1+ change, 300s with 100+ and 60s with 10000+, so no snapshot has been taken yet: every stored result is gone. Pool processes writing during the outage retry once a second (20 times) and succeed after the restart. Callers already in get() reconnect, resubscribe and read their key again: those whose result was lost see PENDING and wait forever (get() has no timeout by default), for tasks that already ran. Switch persistence to AOF to lose only the last second.',
    cfg: { resultGet: 'get', getDelay: 8 },
    refs: ['REDIS-RDB', 'REDIS-AOF', 'CEL-REDIS-RETRY-POLICY', 'CEL-GET', 'CEL-PENDING', 'REDIS-PUBSUB', 'A20', 'A21', 'A25'],
    setup: (sim) => {
      at(sim, 15, () => sim.redis.crash());
      at(sim, 22, () => sim.redis.start());
    },
  },
  {
    id: 'redis-down-long',
    name: 'Redis down longer than the retry policy',
    watch: 'Redis is down from t=10s to t=45s. A pool process that finishes a task must write its state before taking the next one: it retries the connection once a second, and after 20 retries (~19s) gives up with an internal error. The task ran, its message is acked, but its result is lost. Meanwhile every pool process is stuck retrying, so the queue backs up.',
    cfg: { acksLate: true },
    refs: ['CEL-REDIS-RETRY-POLICY', 'A21', 'A22', 'A23', 'CEL-ACK-LATE'],
    setup: (sim) => {
      at(sim, 10, () => sim.redis.crash());
      at(sim, 45, () => sim.redis.start());
    },
  },
  {
    id: 'redis-partition',
    name: 'Redis unreachable (partition)',
    watch: 'Redis is cut off from t=10s to t=40s. Unlike a crash there is no error: a write simply gets no reply, and redis_socket_timeout is 120s, so every pool process hangs on its result write and the queue backs up. When the network heals the stalled replies arrive and work resumes. Lower redis_socket_timeout to 5s to see TimeoutError and retries instead.',
    refs: ['CEL-REDIS-TIMEOUTS', 'CEL-REDIS-RETRY-POLICY', 'A21', 'A24'],
    setup: (sim) => {
      at(sim, 10, () => sim.redis.setPartitioned(true));
      at(sim, 40, () => sim.redis.setPartitioned(false));
    },
  },
  {
    id: 'shared-queue',
    name: 'Slow reports starve quick tasks (one queue)',
    watch: 'Every call is either a quick task (squares, ~1s) or a slow report (circles, ~8s, 15% of calls). Both go to the default queue "celery", so all workers take both. Whenever all four pool processes run reports, quick tasks wait, and each worker also prefetches 4 x 2 messages that sit behind its reports. Compare the latency of the two task types in the header. The next scenario routes reports to their own queue.',
    cfg: { reportShare: 0.15, publishRate: 1.5 },
    refs: ['CEL-DEFAULT-ROUTING', 'CEL-WORKER-QUEUES', 'CEL-PREFETCH', 'CEL-RESERVED'],
  },
  {
    id: 'split-queues',
    name: 'Reports routed to their own queue',
    watch: 'Same traffic. task_routes sends app.tasks.report to queue "reports" (created on first use with a direct exchange of the same name), worker-1 runs with -Q reports and worker-2 with the default queue. Quick tasks no longer wait behind reports; reports queue up only behind each other. If worker-1 dies, nobody consumes "reports" until it is back. A worker started with -Q celery,reports has one consumer per queue, and on RabbitMQ 4.x the prefetch limit applies to each consumer, so it can hold twice as many unacked messages as worker_prefetch_multiplier suggests.',
    cfg: { reportShare: 0.15, publishRate: 1.5, reportRoute: 'reports', workerQueues: 'dedicated' },
    refs: ['CEL-TASK-ROUTES', 'CEL-AUTO-QUEUE', 'CEL-WORKER-QUEUES', 'CEL-DECLARE', 'A26', 'A27'],
  },
  {
    id: 'unconsumed-queue',
    name: 'Routed to a queue no worker consumes',
    watch: 'task_routes sends reports to queue "reports", but the workers were started without -Q, so they consume only "celery". Reports pile up in "reports" with no consumer, and nothing errors: apply_async succeeded. In the worker inspector, set "Consumes" to -Q celery,reports, press "Apply to all workers", then "Restart all workers".',
    cfg: { reportShare: 0.15, publishRate: 1.5, reportRoute: 'reports' },
    refs: ['CEL-TASK-ROUTES', 'CEL-WORKER-QUEUES', 'CEL-AUTO-QUEUE'],
  },
  {
    id: 'priority',
    name: 'Priorities and prefetch',
    watch: 'The queue is declared with x-max-priority 10 (task_queue_max_priority) and quick tasks are sent with priority 9, reports with 0. At t=5s traffic doubles and a backlog forms; quick tasks jump ahead of reports in the queue. But each worker has already prefetched 8 messages in arrival order, so a new urgent task still waits behind them. The docs advise worker_prefetch_multiplier=1 for priorities; with task_acks_late too, each process holds only its current task. Change both, "Apply to all workers", then "Restart all workers".',
    cfg: { reportShare: 0.15, publishRate: 1.8, maxPriority: 10, processPriority: 9, reportPriority: 0 },
    refs: ['CEL-PRIORITY', 'RMQ-PRIORITY', 'CEL-PREFETCH'],
    setup: (sim) => at(sim, 5, () => sim.spike(2, 30)),
  },
  {
    id: 'max-length',
    name: 'Queue length limit (drop-head)',
    watch: 'A policy caps task queues at 30 ready messages and points them at a dead-letter exchange. At t=5s traffic triples. Once the queue is full, each new message pushes the oldest one out, into "dead-letters" (x-death reason maxlen). apply_async never notices. Switch overflow to reject-publish to refuse new messages instead; with confirm_publish on (it applies to new connections), apply_async then raises.',
    cfg: { queueMaxLength: 30, deadLetter: true },
    refs: ['RMQ-MAXLENGTH', 'RMQ-POLICY', 'RMQ-DLX', 'A28', 'A29'],
    setup: (sim) => at(sim, 5, () => sim.spike(3, 40)),
  },
  {
    id: 'ttl',
    name: 'Message TTL and a dead-letter queue',
    watch: 'A policy gives task queues a 15s message TTL and a dead-letter exchange. At t=5s traffic triples; messages that wait longer than 15s at the head of the queue expire into "dead-letters" (x-death reason expired) and never run. Turn off dead lettering to see them dropped silently instead.',
    cfg: { queueMessageTtl: 15, deadLetter: true },
    refs: ['RMQ-TTL', 'RMQ-DLX', 'RMQ-POLICY', 'A29'],
    setup: (sim) => at(sim, 5, () => sim.spike(3, 40)),
  },
  {
    id: 'reject',
    name: 'Reject(requeue=False) into a dead-letter queue',
    watch: '10% of tasks fail, and the task code raises Reject(exc, requeue=False). With task_acks_late the worker rejects the message instead of acking it, so RabbitMQ dead-letters it into "dead-letters" (x-death reason rejected), where someone can inspect or replay it. The result is still stored as FAILURE. Turn off acks_late ("Apply to all workers", then "Restart all workers"): the message was acked before the task ran, so nothing reaches the dead-letter queue.',
    cfg: { acksLate: true, onTaskError: 'reject', taskErrorRate: 0.1, deadLetter: true },
    refs: ['CEL-REJECT', 'RMQ-DLX', 'RMQ-NACK', 'CEL-ACK-LATE'],
  },
  {
    id: 'revoke-restart',
    name: 'Revoked tasks run after all workers restart',
    watch: 'Every task is sent with countdown=30, so the workers hold them in memory, unacked, until their ETA. At t=12s the app revokes every task not yet run: the workers store the ids in memory and will skip those tasks at their ETA. At t=16s both workers are killed (OOM, deploy, node loss): their held tasks go back to the queue, and the restarted processes have empty revoked lists and nobody to sync with, so the revoked tasks run after all. Had one worker stayed up, a restarted worker would have copied the revoked ids from it at startup (mingle). (A revoked task still waiting in the queue is discarded as soon as a worker receives it, so the risk is in tasks a worker already holds.) --statedb does not help after a kill: it is written only at a normal exit. Turn it on, use "Restart in place" on each worker instead, and the revoked ids survive.',
    cfg: { publishRate: 2, countdown: 30, restartDelay: 3 },
    refs: ['CEL-REVOKE', 'CEL-ETA', 'CEL-MINGLE', 'CEL-STATEDB', 'A31'],
    setup: (sim) => {
      at(sim, 12, () => sim.revoke(notStarted(sim)));
      at(sim, 16, () => sim.workers.forEach((x) => x.kill()));
    },
  },
  {
    id: 'beat-duplicate',
    name: 'celery beat running twice',
    watch: 'celery beat sends app.tasks.report (circles) every 20s. At t=30s a second beat starts: a Deployment with replicas: 2, or celery worker -B on two workers. Each beat keeps its own schedule, so from then on every report is sent and run twice. Celery requires a single beat per schedule; it has no lock of its own.',
    cfg: { beatCount: 1, publishRate: 1, reportTime: 3 },
    refs: ['CEL-BEAT', 'CEL-BEAT-INTERVAL'],
    setup: (sim) => at(sim, 30, () => sim.addBeat()),
  },
  {
    id: 'autoscale',
    name: 'Queue-length autoscaling (KEDA + HPA)',
    watch: 'One worker, scaled by KEDA on the length of queue "celery" (20 messages per replica). At t=20s traffic triples for 60s. The HPA checks every 15s, new pods need 15s to start, and each new worker grabs its full prefetch at once. KEDA reads the queue over AMQP, so prefetched (unacked) messages are invisible to it. After the spike, scale-down waits for the stabilization window (60s here; the HPA default is 300s), then removes pods: SIGTERM starts a warm shutdown, and a worker still running a long report (circles) after 30s is SIGKILLed, losing it with early ack. Click the autoscaler to change its settings.',
    cfg: { autoscale: true, workerCount: 1, reportShare: 0.1, reportTime: 20, scaleDownWindow: 60 },
    refs: ['KEDA-RABBITMQ', 'HPA-ALGORITHM', 'HPA-BEHAVIOR', 'K8S-TERMINATION', 'CEL-WARM-SHUTDOWN', 'CEL-PREFETCH', 'A32'],
    setup: (sim) => at(sim, 20, () => sim.spike(3, 60)),
  },
  {
    id: 'prefetch-unlimited',
    name: 'worker_prefetch_multiplier=0: one worker takes everything',
    watch: 'worker_prefetch_multiplier is 0, so the worker sets no prefetch limit and the broker delivers every ready message to it. One worker is running when traffic quadruples at t=5s: the backlog moves into its memory as reserved tasks and the queue looks empty. At t=20s two more workers start and get only new messages, because there is nothing left in the queue for them: scaling out does not touch the backlog. A queue-length autoscaler would see an empty queue too. Set the multiplier to 1, press "Apply to all workers", then "Restart all workers": the backlog goes back to the queue and is shared.',
    cfg: { prefetchMultiplier: 0, workerCount: 1, publishRate: 1.5 },
    refs: ['CEL-PREFETCH', 'RMQ-PREFETCH', 'CEL-RESERVED', 'RMQ-AUTO-REQUEUE'],
    setup: (sim) => {
      at(sim, 5, () => sim.spike(4, 15));
      at(sim, 20, () => { sim.addWorker(); sim.addWorker(); });
    },
  },
  {
    id: 'pod-deleted',
    name: 'Pod deleted while long tasks run (grace period)',
    watch: 'Workers run as Kubernetes pods with 4 processes each, and 10% of calls are reports that take about 2 minutes. Once worker-1 is running two reports (after t=30s), its pod is deleted, as a deploy or a node drain would do: it gets SIGTERM, which Celery treats as a warm shutdown, and the ReplicaSet starts a replacement. Reports still running when terminationGracePeriodSeconds (30s) ends get SIGKILL. With default early ack they were acked before they started, so they are lost. Raise the grace period above the longest task (Environment), or turn on task_acks_late ("Apply to all workers") so killed tasks run again, then press "Delete pod" in a worker inspector.',
    cfg: { reportShare: 0.1, reportTime: 120, publishRate: 0.5, concurrency: 4 },
    refs: ['K8S-TERMINATION', 'K8S-REPLICASET', 'CEL-WARM-SHUTDOWN', 'CEL-KILL', 'CEL-ACK-EARLY', 'CEL-ACK-LATE', 'A32'],
    setup: (sim) => {
      const reports = (x) => x.children.filter((ch) => ch.task?.req.msg.job.task === REPORT).length;
      const poll = sim.engine.every(1, () => {
        const target = w(sim, 0);
        if (sim.time < 30 || !target || reports(target) < 2) return;
        poll.cancel();
        sim.deletePod(target);
      });
    },
  },
  {
    id: 'get-no-worker',
    name: 'Waiting on results with no worker running',
    watch: 'Every request calls AsyncResult.get() after apply_async, with no timeout (the default). At t=10s both workers crash and stay down. apply_async still succeeds, the tasks wait in the queue, and their state stays PENDING, which get() cannot tell apart from a slow task. Requests in get() pile up ("in get()" under More), each holding a web thread. Set get(timeout) in an app inspector and press "Apply to all app replicas": new requests then fail with TimeoutError. Add workers to drain the queue and release the waiting requests.',
    cfg: { resultGet: 'get', restartDelay: 0 },
    refs: ['CEL-GET', 'CEL-PENDING', 'CEL-STATES'],
    setup: (sim) => at(sim, 10, () => sim.workers.forEach((x) => x.kill())),
  },
  {
    id: 'production',
    name: 'High-volume production cluster',
    watch: 'Six app replicas send about 20 tasks per second, rising and falling with user traffic, plus a beat schedule. Workers are Kubernetes pods (4 processes each) autoscaled on queue length between 8 and 16. The settings are a common hardened setup: task_acks_late with worker_cancel_long_running_tasks_on_connection_loss, autoretry with exponential backoff (max_retries 5), task_retry_on_worker_lost, a 30s hard time limit, confirm_publish, 15s heartbeats, Redis with AOF, get(timeout=30) in requests, and result_expires of 5 minutes, since nobody reads a result after 30s (the 1-day default would keep millions of keys at this rate). Every 5 minutes, starting at t=60s, the same incidents recur: three pods are deleted (a node drain), a worker host is lost, the downstream API degrades for 30s, a worker is partitioned for 20s, Redis restarts, and traffic spikes x1.5 for 40s. Watch the queue absorb each one and drain, and which counters move: retries, requeues, duplicates, get() timeouts. Nothing piles up for good.',
    cfg: {
      producerCount: 6, publishRate: 20, reportShare: 0.05, reportTime: 6, beatCount: 1, beatInterval: 30,
      confirms: true, resultGet: 'get', getTimeout: 30, resultExpires: 300, redisPersistence: 'aof',
      workerCount: 10, concurrency: 4, acksLate: true, cancelOnConnLoss: true, retryOnWorkerLost: true, hardTimeLimit: 30,
      onTaskError: 'autoretry', retryBackoff: 2, retryBackoffMax: 60, maxRetries: 5,
      taskTime: 0.6, taskErrorRate: 0.002, downstreamLatency: 0.15, downstreamErrorRate: 0.005, poisonRate: 0.001, poisonKind: 'oom',
      heartbeat: 15, terminationGrace: 60,
      autoscale: true, autoscaleMin: 8, autoscaleMax: 16, autoscaleTarget: 20,
    },
    refs: ['CEL-ACK-LATE', 'CEL-CONN-LOSS', 'CEL-AUTORETRY', 'CEL-RETRY-BACKOFF', 'CEL-RETRY-ON-WORKER-LOST', 'CEL-TIME-LIMITS', 'KOMBU-CONFIRM-PUBLISH', 'RMQ-HEARTBEAT', 'REDIS-AOF', 'CEL-GET', 'CEL-RESULT-EXPIRES', 'KEDA-RABBITMQ', 'HPA-BEHAVIOR', 'K8S-TERMINATION', 'K8S-REPLICASET'],
    setup: (sim) => {
      let spike = 1;
      // user traffic: a slow wave between 0.7x and 1.3x, times any spike
      sim.engine.every(1, () => { sim.rateMultiplier = (1 + 0.3 * Math.sin((2 * Math.PI * sim.time) / 600)) * spike; });
      const live = () => sim.workers.filter((x) => x.process === 'running' && !x.shutdown);
      const pick = (i) => live()[i % Math.max(1, live().length)];
      const cycle = () => {
        for (let i = 0; i < 3; i++) at(sim, i * 20, () => pick(i) && sim.deletePod(pick(i)));
        at(sim, 70, () => pick(1)?.crashHost());
        at(sim, 100, () => { sim.cfg.downstreamErrorRate = 0.25; sim.cfg.downstreamLatency = 0.8; sim.engine.log('error', 'Downstream API degraded'); });
        at(sim, 130, () => { sim.cfg.downstreamErrorRate = 0.005; sim.cfg.downstreamLatency = 0.15; sim.engine.log('info', 'Downstream API healthy'); });
        let cut = null;
        at(sim, 150, () => { cut = pick(2); cut?.setPartitioned(true); });
        at(sim, 170, () => cut?.partitioned && cut.setPartitioned(false));
        at(sim, 200, () => sim.redis.crash());
        at(sim, 205, () => sim.redis.start());
        at(sim, 240, () => { spike = 1.5; sim.engine.log('warn', 'Traffic x1.5 for 40s'); });
        at(sim, 280, () => { spike = 1; sim.engine.log('info', 'Traffic back to normal'); });
      };
      at(sim, 60, cycle);
      at(sim, 60, () => sim.engine.every(300, cycle));
    },
  },
];

// The scenario list, grouped by topic for the picker.
const GROUPS = [
  ['Basics', ['steady']],
  ['Production', ['production']],
  ['Worker failures', ['kill-early', 'kill-late', 'oom', 'oom-loop', 'retry-worker-lost', 'time-limit', 'shutdown', 'host-lost', 'partition']],
  ['Prefetch and routing', ['hol', 'prefetch-unlimited', 'shared-queue', 'split-queues', 'unconsumed-queue', 'priority']],
  ['Broker and publishing', ['broker-crash', 'broker-crash-confirms', 'broker-crash-transient', 'producer-partition', 'producer-partition-confirms']],
  ['Queue policies', ['max-length', 'ttl', 'reject']],
  ['Retries and scheduling', ['retry-storm', 'retry-backoff', 'eta-hoarding', 'expires', 'beat-duplicate']],
  ['Results', ['results', 'result-expired', 'get-no-worker', 'redis-crash', 'redis-down-long', 'redis-partition']],
  ['Operations', ['revoke-restart', 'pod-deleted', 'autoscale']],
];
const scenarios = GROUPS.flatMap(([group, ids]) => ids.map((id) => ({ ...allScenarios.find((sc) => sc.id === id), group })));
if (scenarios.length !== allScenarios.length) throw new Error('every scenario must be in exactly one group');

// Left panel: what exists, and the environment. Everything else is in the component's inspector.
const knobs = [
  { group: 'Components' },
  { label: 'App (producer) replicas', min: 0, max: 6, step: 1, get: (s) => s.producers.length, set: (s, v) => s.setProducerCount(v) },
  { label: 'celery beat processes', min: 0, max: 2, step: 1, ref: 'CEL-BEAT', get: (s) => s.beats.length, set: (s, v) => s.setBeatCount(v) },
  { label: 'Workers', min: 0, max: 16, step: 1, get: (s) => s.workers.filter((x) => !x.shutdown).length, set: (s, v) => s.setWorkerCount(v) },
  { label: 'KEDA autoscaling on queue length', bool: true, ref: 'KEDA-SCALEDOBJECT', get: (s) => !!s.autoscaler, set: (s, v) => s.setAutoscale(v) },
  { group: 'Environment' },
  { key: 'publishRate', label: 'Incoming apply_async calls per second (split across app replicas)', min: 0, max: 20, step: 0.5 },
  { key: 'latency', label: 'Network latency (s)', min: 0.1, max: 2, step: 0.05, ref: 'A5' },
  { key: 'redisLatency', label: 'Network latency to Redis (s)', min: 0.01, max: 2, step: 0.01, ref: 'A5' },
  { key: 'restartDelay', label: 'Supervisor restart delay (s, 0 = never)', min: 0, max: 60, step: 1 },
  { key: 'terminationGrace', label: 'Worker pods: terminationGracePeriodSeconds', min: 5, max: 120, step: 5, fmt: (v) => `${v}s`, ref: 'K8S-TERMINATION' },
];

// Celery app config used when calling tasks: each app replica has its own (PRODUCER_SETTINGS).
const producerSettings = [
  { group: 'Publishing' },
  { key: 'persistent', label: 'task_default_delivery_mode persistent', bool: true, ref: 'CEL-DELIVERY-MODE' },
  { key: 'confirms', label: 'confirm_publish (new connections)', bool: true, ref: 'KOMBU-CONFIRM-PUBLISH' },
  { key: 'publishRetry', label: 'task_publish_retry', bool: true, ref: 'CEL-PUBLISH-RETRY' },
  { key: 'poolLimit', label: 'broker_pool_limit (0 = no pool)', options: [[0, '0 (no pool)'], [1, '1'], [3, '3'], [10, '10 (default)']], num: true, ref: 'CEL-POOL' },
  { key: 'countdown', label: 'countdown on new tasks (s, 0 = none)', min: 0, max: 120, step: 1, ref: 'CEL-ETA' },
  { key: 'expires', label: 'expires on new tasks (s, 0 = none)', min: 0, max: 120, step: 1, ref: 'CEL-EXPIRES' },
  { group: 'Waiting for the result' },
  { key: 'resultGet', label: 'Then wait for the result', options: [['off', 'no (fire and forget)'], ['get', 'AsyncResult.get()']] },
  { key: 'getDelay', label: 'call get() after (s)', min: 0, max: 120, step: 1 },
  { key: 'getTimeout', label: 'get(timeout) (s, 0 = None)', min: 0, max: 120, step: 1, ref: 'CEL-GET' },
  { group: 'Tasks sent' },
  { key: 'reportShare', label: 'Share of calls that send a report (circles)', min: 0, max: 1, step: 0.05, pct: true },
  { key: 'processPriority', label: 'priority= on quick tasks (-1 = unset)', min: -1, max: 10, step: 1, ref: 'CEL-PRIORITY' },
  { key: 'reportPriority', label: 'priority= on reports (-1 = unset)', min: -1, max: 10, step: 1, ref: 'CEL-PRIORITY' },
  { key: 'poisonRate', label: 'Poison task rate', min: 0, max: 0.5, step: 0.01, pct: true },
  { key: 'poisonKind', label: 'Poison task', options: [['raise', 'raises an exception'], ['oom', 'gets OOM-killed']] },
  { key: 'reportRoute', label: 'task_routes for app.tasks.report', options: [['off', 'none (default queue)'], ['reports', "{'queue': 'reports'}"]], ref: 'CEL-TASK-ROUTES' },
];

// RabbitMQ policy on the task queues.
const queueSettings = [
  { group: 'Policy on task queues' },
  { key: 'queueMaxLength', label: 'Policy: max-length (0 = none)', min: 0, max: 200, step: 5, ref: 'RMQ-MAXLENGTH' },
  { key: 'queueOverflow', label: 'Policy: overflow', options: [['drop-head', 'drop-head (default)'], ['reject-publish', 'reject-publish'], ['reject-publish-dlx', 'reject-publish-dlx']], ref: 'RMQ-MAXLENGTH' },
  { key: 'queueMessageTtl', label: 'Policy: message-ttl (s, 0 = none)', min: 0, max: 120, step: 1, ref: 'RMQ-TTL' },
  { key: 'deadLetter', label: "Policy: dead-letter-exchange 'dlx'", bool: true, ref: 'RMQ-DLX' },
];

const brokerSettings = [
  { group: 'Connections' },
  { key: 'heartbeat', label: 'Heartbeat timeout (s, 0 = off)', min: 0, max: 120, step: 1, ref: 'RMQ-HEARTBEAT' },
];

// Celery worker config: each worker has its own (WORKER_SETTINGS).
const workerSettings = [
  { group: 'Worker settings' },
  { key: 'workerQueues', label: 'Consumes (-Q, on restart)', options: [['default', 'no -Q (celery)'], ['reports', '-Q reports'], ['both', '-Q celery,reports']], ref: 'CEL-WORKER-QUEUES' },
  { key: 'concurrency', label: 'concurrency (on restart)', min: 1, max: 8, step: 1, ref: 'CEL-CONCURRENCY' },
  { key: 'prefetchMultiplier', label: 'worker_prefetch_multiplier (on restart)', min: 0, max: 16, step: 1, ref: 'CEL-PREFETCH' },
  { key: 'acksLate', label: 'task_acks_late (on restart)', bool: true, ref: 'CEL-ACK-LATE' },
  { key: 'rejectOnWorkerLost', label: 'task_reject_on_worker_lost', bool: true, ref: 'CEL-WORKER-LOST' },
  { key: 'retryOnWorkerLost', label: 'task_retry_on_worker_lost', bool: true, ref: 'CEL-RETRY-ON-WORKER-LOST' },
  { key: 'cancelOnConnLoss', label: 'cancel long-running tasks on connection loss', bool: true, ref: 'CEL-CONN-LOSS' },
  { key: 'softTimeLimit', label: 'task_soft_time_limit (s, 0 = none)', min: 0, max: 20, step: 0.5, ref: 'CEL-TIME-LIMITS' },
  { key: 'hardTimeLimit', label: 'task_time_limit (s, 0 = none)', min: 0, max: 30, step: 0.5, ref: 'CEL-TIME-LIMITS' },
  { key: 'maxTasksPerChild', label: 'worker_max_tasks_per_child (0 = none)', min: 0, max: 50, step: 1, ref: 'CEL-MAX-TASKS-PER-CHILD' },
  { key: 'etaTaskLimit', label: 'worker_eta_task_limit (0 = none)', min: 0, max: 50, step: 1, ref: 'CEL-ETA-LIMIT' },
  { key: 'workerStateDb', label: '--statedb (on restart)', bool: true, ref: 'CEL-STATEDB' },
  { key: 'slowFactor', label: 'Host slowdown factor', min: 1, max: 20, step: 0.5, fmt: (v) => `x${v}` },
];

// The task code each worker runs.
const taskCodeSettings = [
  { group: 'Task code' },
  { key: 'taskTime', label: 'Mean task work time (s)', min: 0.1, max: 10, step: 0.1 },
  { key: 'reportTime', label: 'Mean report work time (s)', min: 0.5, max: 30, step: 0.5 },
  { key: 'taskErrorRate', label: 'Task error rate', min: 0, max: 1, step: 0.01, pct: true },
  { key: 'onTaskError', label: 'When the task raises', options: [['fail', 'let it fail'], ['retry', 'self.retry(exc=exc)'], ['autoretry', 'autoretry_for=(Exception,)'], ['reject', 'raise Reject(exc, requeue=False)']], ref: 'CEL-RETRY' },
  { key: 'maxRetries', label: 'max_retries (-1 = None, forever)', min: -1, max: 10, step: 1, ref: 'CEL-MAX-RETRIES' },
  { key: 'defaultRetryDelay', label: 'default_retry_delay (s)', min: 0, max: 180, step: 1, ref: 'CEL-RETRY' },
  { key: 'retryBackoff', label: 'retry_backoff (0 = off; autoretry only)', min: 0, max: 10, step: 1, ref: 'CEL-RETRY-BACKOFF' },
  { key: 'retryBackoffMax', label: 'retry_backoff_max (s)', min: 1, max: 600, step: 1, ref: 'CEL-RETRY-BACKOFF' },
  { key: 'retryJitter', label: 'retry_jitter', bool: true, ref: 'CEL-RETRY-BACKOFF' },
];

const beatSettings = [
  { group: 'Beat settings' },
  { key: 'beatInterval', label: 'Interval (s)', min: 5, max: 120, step: 1, fmt: (v) => `${v}s`, ref: 'CEL-BEAT-INTERVAL' },
];

// Celery result settings plus the Redis server's persistence.
const resultSettings = [
  { group: 'Celery result settings' },
  { key: 'trackStarted', label: 'task_track_started', bool: true, ref: 'CEL-TRACK-STARTED' },
  { key: 'ignoreResult', label: 'task_ignore_result', bool: true, ref: 'CEL-IGNORE-RESULT' },
  { key: 'storeErrorsEvenIfIgnored', label: 'task_store_errors_even_if_ignored', bool: true, ref: 'CEL-IGNORE-RESULT' },
  { key: 'resultExpires', label: 'result_expires', options: [[86400, '1 day (default)'], [3600, '1 hour'], [300, '5 min'], [60, '60 s'], [20, '20 s'], [0, '0 (never)']], num: true, ref: 'CEL-RESULT-EXPIRES' },
  { key: 'redisSocketTimeout', label: 'redis_socket_timeout (s)', min: 1, max: 120, step: 1, ref: 'CEL-REDIS-TIMEOUTS' },
];

const redisSettings = [
  { group: 'Redis server' },
  { key: 'redisPersistence', label: 'Redis persistence', options: [['rdb', 'RDB snapshots (default)'], ['aof', 'AOF, fsync every second'], ['none', 'none']], ref: 'REDIS-RDB' },
];

const PEERS = { worker: 'workers', beat: 'beats', producer: 'app replicas' };

// One instance's settings: each reads and writes its own copy, and each group has a button
// that copies the group to all peers.
function instanceSettings(sim, list, target) {
  const groupKeys = [];
  for (const k of list) (k.group ? groupKeys.push([]) : groupKeys.at(-1).push(k.key));
  let g = -1;
  return list.map((k) => {
    if (!k.group) return { ...k, get: () => target.cfg[k.key], set: (_, v) => { target.cfg[k.key] = v; } };
    const keys = groupKeys[++g];
    return { ...k, apply: [`Apply to all ${PEERS[target.kind]}`, () => sim.applyToAll(target, keys)] };
  });
}

// Each setting changes the running autoscaler and the config it is created from.
const scalerKnob = (label, field, key, more) => ({
  label, ...more,
  get: (s) => s.autoscaler?.[field] ?? s.cfg[key],
  set: (s, v) => {
    s.cfg[key] = v;
    if (s.autoscaler) s.autoscaler[field] = v;
  },
});
const autoscalerSettings = [
  { group: 'ScaledObject and HPA' },
  scalerKnob('value (messages per replica)', 'value', 'autoscaleTarget', { min: 1, max: 100, step: 1, ref: 'KEDA-RABBITMQ' }),
  scalerKnob('protocol', 'protocol', 'autoscaleProtocol', { options: [['amqp', 'amqp (ready only)'], ['http', 'http (ready + unacked)']] }),
  scalerKnob('minReplicaCount', 'minReplicas', 'autoscaleMin', { min: 1, max: 8, step: 1, ref: 'KEDA-SCALEDOBJECT' }),
  scalerKnob('maxReplicaCount', 'maxReplicas', 'autoscaleMax', { min: 1, max: 16, step: 1, ref: 'KEDA-SCALEDOBJECT' }),
  scalerKnob('Scale-down stabilization (s)', 'downWindow', 'scaleDownWindow', { min: 0, max: 300, step: 15, fmt: (v) => `${v}s`, ref: 'HPA-BEHAVIOR' }),
];

const downstreamSettings = [
  { group: 'Behaviour' },
  { key: 'downstreamLatency', label: 'Downstream latency (s)', min: 0, max: 10, step: 0.1 },
  { key: 'downstreamErrorRate', label: 'Downstream error rate', min: 0, max: 1, step: 0.01, pct: true },
];

const toggle = (on, a, b) => (on ? a : b);
const mean = (xs) => {
  const last = xs.slice(-30);
  return last.length ? last.reduce((a, b) => a + b, 0) / last.length : 0;
};
const connById = (sim, id) => sim.network.connections.find((c) => c.id === id);

// Unacked deliveries grouped by the consuming channel holding them, against its prefetch limit.
function brokerUnacked(b, queues) {
  const conns = [...b.conns].filter((c) => c.client.kind !== 'publisher' && c.client.kind !== 'producer');
  return {
    title: 'Unacked deliveries by channel',
    head: ['Channel', 'Held / prefetch limit'],
    rows: conns.map((conn) => {
      // the channel's limit is the sum over its consumers, one per queue (ref: A27)
      const mine = queues.flatMap((q) => q.consumers.filter((c) => c.conn === conn));
      const limit = mine.length ? (mine.some((c) => !c.prefetch) ? '∞' : mine.reduce((a, c) => a + c.prefetch, 0)) : '-';
      return [conn.client.name, `${conn.chan.unacked.size} / ${limit}`];
    }),
    conns: conns.map((c) => c.id),
  };
}

// Each connection as the broker sees it: time since its last frame against the heartbeat timeout.
function brokerConnections(sim, b) {
  const conns = [...b.conns];
  return {
    title: 'Connections (broker view)',
    head: ['Connection', 'Silent / heartbeat timeout'],
    rows: conns.map((conn) => {
      const silent = sim.time - conn.lastHeard.server;
      const hb = heartbeatOf(conn, sim.cfg);
      const frac = hb ? silent / hb : 0;
      const cls = frac > 0.75 ? 'bad' : frac > 0.5 ? 'warn' : '';
      const bar = hb ? `<span class="meter ${cls}"><i style="width:${Math.min(100, frac * 100).toFixed(0)}%"></i></span>` : '';
      return [conn.label ?? conn.client.name, `${bar}${silent.toFixed(1)}s${hb ? ` / ${hb}s` : ''}`];
    }),
    conns: conns.map((c) => c.id),
  };
}

// Inspectors receive (sim, ref) and resolve what they show, so sub-parts work the same way.
const inspect = {
  rabbitmq: (sim) => {
    const b = sim.broker;
    const qs = [...b.queues.values()];
    return {
      title: `RabbitMQ ${b.name}`,
      explain: 'The broker node. Click an exchange, a queue or a connection line for details. Queues and exchanges are declared by Celery on first use; the dead-letter exchange "dlx" and queue "dead-letters" were set up by an operator.',
      refs: ['RMQ-DURABILITY', 'RMQ-NODE-CRASH-CLOSES', 'RMQ-CONFIRM-WHEN', 'RMQ-CONSUMER-TIMEOUT', 'RMQ-POLICY', 'A4', 'A29'],
      rows: [
        ['Status', b.up ? 'running' : '<b class="bad">DOWN</b>'],
        ['Version', '4.4 (modelled)'],
        ['Exchanges', [...b.exchanges.values()].map((e) => `"${e.name}" (${e.type})`).join(', ') || 'only the default ""'],
        ['Queues', qs.map((q) => `"${q.name}" ${b.up ? q.ready.length : q.recovered.length}`).join(', ')],
        ['Unacked', b.totalUnacked],
        ['Policy on task queues', [sim.cfg.queueMaxLength ? `max-length ${sim.cfg.queueMaxLength} (${sim.cfg.queueOverflow})` : null, sim.cfg.queueMessageTtl ? `message-ttl ${sim.cfg.queueMessageTtl}s` : null, sim.cfg.deadLetter ? "dead-letter-exchange 'dlx'" : null].filter(Boolean).join(', ') || 'none'],
        ['Dead-lettered / expired / dropped (max length) / nacked', `${b.stats.deadLettered} / ${b.stats.expired} / ${b.stats.dropped} / ${b.stats.nacked}`],
        ['Connections', b.conns.size],
        ['Awaiting disk flush', b.pendingFlush.length],
      ],
      tables: [brokerUnacked(b, qs), brokerConnections(sim, b)],
      actions: [['Start node', () => b.start(), 'Lifecycle'], ['Crash node', () => b.crash(), 'Faults']],
      settings: [...brokerSettings, ...queueSettings],
    };
  },
  redis: (sim) => {
    const r = sim.redis;
    const keys = [...r.data.values()].filter((e) => e.value?.job);
    const persist = { rdb: `RDB: save 3600 1 300 100 60 10000 · ${r.stats.saves ? `last save ${(sim.time - r.lastSave).toFixed(0)}s ago` : 'no snapshot yet'} · ${r.dirty} change(s) since`, aof: 'AOF, appendfsync everysec', none: 'off' }[sim.cfg.redisPersistence];
    return {
      title: `Redis ${r.name}`,
      explain: 'The result backend. Each task state is a string key celery-task-meta-<task id> with a TTL of result_expires, also published on a channel of the same name for callers waiting in get(). Pub/sub is fire and forget: a caller not subscribed at that moment never sees the message. By default Redis keeps data in memory and snapshots it to disk (RDB) only every few minutes, so a crash loses what changed since.',
      refs: ['CEL-RESULT-KEY', 'CEL-RESULT-EXPIRES', 'REDIS-SET-EX', 'REDIS-EXPIRE', 'REDIS-PUBSUB', 'REDIS-RDB', 'REDIS-AOF', 'A20', 'A25'],
      rows: [
        ['Status', r.up ? (r.partitioned ? '<b class="bad">unreachable (partition)</b>' : 'running') : '<b class="bad">DOWN</b>'],
        ['Version', '8.x (modelled)'],
        ['Keys', r.keyCount],
        ['By state', ['STARTED', 'RETRY', 'SUCCESS', 'FAILURE', 'REVOKED'].map((st) => `${st} ${keys.filter((e) => e.value.status === st).length}`).join(' · ')],
        ['Persistence', persist],
        ['Keys in last snapshot', sim.cfg.redisPersistence === 'rdb' ? r.snapshot.size : '-'],
        ['Subscribed channels', r.channels.size],
        ['Connections', r.conns.size],
        ['Commands / published / expired', `${r.stats.commands} / ${r.stats.published} / ${r.stats.expired}`],
      ],
      jobs: keys.slice(-20).map((e) => e.value.job),
      actions: [['Start', () => r.start(), 'Lifecycle'], ['Crash', () => r.crash(), 'Faults'], [toggle(r.partitioned, 'Heal partition', 'Partition'), () => r.setPartitioned(!r.partitioned), 'Faults']],
      settings: [...resultSettings, ...redisSettings],
    };
  },
  exchange: (sim, ref) => {
    const ex = sim.broker.exchanges.get(ref.name);
    if (!ex) return null;
    const how = {
      direct: 'A direct exchange delivers a message to the queues bound with exactly its routing key. Celery creates one per queue, named after it, with the queue name as the key.',
      fanout: 'A fanout exchange copies every message to all bound queues and ignores the routing key.',
      topic: 'A topic exchange matches dot-separated routing keys against binding patterns: * is one word, # is zero or more.',
    }[ex.type];
    return {
      title: `Exchange "${ex.name}"`,
      explain: `${how} A message that matches no binding is dropped (published without mandatory).`,
      refs: ['RMQ-EXCHANGE-TYPES', 'RMQ-TOPIC', 'CEL-AUTO-QUEUE', 'AMQP-UNROUTABLE', 'RMQ-DLX', 'A29'],
      rows: [
        ['Type', ex.type],
        ['Bindings', ex.bindings.map((bd) => `${ex.type === 'fanout' ? '' : `${bd.key} `}→ queue "${bd.queue}"`).join('<br>') || 'none'],
        ['Unroutable (all exchanges)', sim.broker.stats.unroutable],
      ],
    };
  },
  queue: (sim, ref) => {
    const b = sim.broker;
    const q = b.queues.get(ref.name);
    if (!q) return null;
    const msgs = b.up ? q.ready : q.recovered;
    const pol = b.policy(q);
    const deaths = (reason) => msgs.filter((m) => m.headers?.['x-death']?.[0]?.reason === reason).length;
    return {
      title: `Queue "${q.name}"`,
      explain: q.dlq
        ? 'The dead-letter queue. Messages arrive here republished by the dead-letter exchange, with an x-death header naming the queue they came from and why: rejected (requeue=false), expired (TTL) or maxlen (length limit). Nothing consumes it; an operator inspects or replays them.'
        : `A durable classic queue. Messages wait as "ready" until the broker delivers them to a consumer with free prefetch capacity${q.args.maxPriority ? ', highest priority first (already-delivered messages are not reordered)' : ', in order'}. Requeued messages go back to their original position.${pol.maxLength ? ' A max-length policy limits ready messages.' : ''}${pol.ttl ? ' A message TTL policy expires messages, but only once they reach the head.' : ''}`,
      refs: ['RMQ-FIFO', 'RMQ-DURABILITY', 'RMQ-REQUEUE-POSITION', 'RMQ-ROUND-ROBIN', 'RMQ-QUEUE-EQUIVALENCE', 'RMQ-PRIORITY', 'CEL-PRIORITY', 'RMQ-MAXLENGTH', 'RMQ-TTL', 'RMQ-DLX', 'RMQ-POLICY', 'A29'],
      rows: [
        ['Type', `classic · durable${q.dlq ? ' · dead-letter queue' : ''}`],
        ['Arguments', q.args.maxPriority ? `x-max-priority ${q.args.maxPriority}` : 'none'],
        ['Policy', q.dlq ? 'none' : [pol.maxLength ? `max-length ${pol.maxLength} (${pol.overflow})` : null, pol.ttl ? `message-ttl ${pol.ttl}s` : null, pol.dlx ? `dead-letter-exchange '${pol.dlx}'` : null].filter(Boolean).join(', ') || 'none'],
        ['Ready', msgs.length],
        ['Persistent / transient', `${msgs.filter((m) => m.persistent).length} / ${msgs.filter((m) => !m.persistent).length}`],
        ...(q.args.maxPriority ? [['By priority', [...new Set(msgs.map((m) => b.priority(q, m)))].sort((x, y) => y - x).map((p) => `${p}: ${msgs.filter((m) => b.priority(q, m) === p).length}`).join(' · ') || '-']] : []),
        ...(q.dlq ? [['By x-death reason', `rejected ${deaths('rejected')} · expired ${deaths('expired')} · maxlen ${deaths('maxlen')}`]] : []),
        ['Redelivered (ready)', msgs.filter((m) => m.redelivered).length],
        ['Consumers', q.consumers.map((c) => `${c.client.name} (prefetch ${c.prefetch || '∞'}, ${c.unacked} unacked)`).join('<br>') || 'none'],
        ['Delivered / acked (all queues)', `${b.stats.delivered} / ${b.stats.acked}`],
        ['Requeued / discarded without a DLX (all queues)', `${b.stats.requeued} / ${b.stats.discarded}`],
      ],
      jobs: msgs.slice(0, 20).map((m) => m.job),
      actions: q.dlq ? [] : [['app.control.revoke(all not started)', () => sim.revoke(notStarted(sim, q.name))]],
      settings: q.dlq ? [] : queueSettings,
    };
  },
  connection: (sim, ref) => {
    const conn = connById(sim, ref.conn);
    if (!conn) return null;
    const hb = sim.cfg.heartbeat;
    const unacked = conn.chan ? [...conn.chan.unacked.entries()] : [];
    return {
      title: `Connection ${conn.label ?? conn.client.name} ⇄ ${conn.server.name}`,
      explain: 'One AMQP connection (TCP) with one channel. The broker tracks each side separately: after a partition or a lost host, each side only learns of the failure when heartbeats stop arriving. Unacked deliveries on this channel are requeued when the broker closes it.',
      refs: ['RMQ-HEARTBEAT', 'RMQ-DELIVERY-TAGS', 'RMQ-AUTO-REQUEUE', 'RMQ-PREFETCH', 'A5'],
      rows: [
        ['Client side', conn.open.client ? 'open' : 'closed'],
        ['Broker side', conn.open.server ? 'open' : 'closed'],
        ['Network', conn.partitioned ? '<b class="bad">partitioned</b>' : conn.hostGone ? '<b class="bad">host gone</b>' : 'ok'],
        ['Broker heard last', `${(sim.time - conn.lastHeard.server).toFixed(1)}s ago${hb ? ` (timeout ${hb}s)` : ''}`],
        ['Client heard last', `${(sim.time - conn.lastHeard.client).toFixed(1)}s ago`],
        ['Frames in flight', conn.frames.length],
        ['Publisher confirms', conn.chan?.confirms ? 'on' : 'off'],
        ['Heartbeat', heartbeatOf(conn, sim.cfg) ? `${heartbeatOf(conn, sim.cfg)}s` : 'none (Celery clients use no heartbeat)'],
        ['Unacked delivery tags', unacked.map(([tag]) => tag).join(', ') || 'none'],
      ],
      jobs: unacked.map(([, e]) => e.msg.job),
    };
  },
  producer: (sim, ref) => {
    const p = sim.find(ref.id);
    if (!p) return null;
    const rp = RETRY_POLICY;
    const pending = p.pool.filter((e) => e.call?.state === 'awaiting confirm');
    return {
      title: `Celery producer ${p.name}`,
      explain: 'Your application process calling apply_async. Each call borrows a connection from the pool (opened on first use), publishes a protocol-2 task message and returns: at once by default, or after the broker\'s confirm with confirm_publish. On a connection error the publish is retried, then OperationalError is raised to your code. Click a pool slot for its connection.',
      refs: ['CEL-PROTOCOL-V2', 'CEL-POOL', 'KOMBU-LAZY', 'KOMBU-CONFIRM-PUBLISH', 'CEL-PUBLISH-RETRY', 'CEL-PUBLISH-ERROR', 'CEL-CLIENT-NO-HEARTBEAT', 'A11', 'A12', 'A13'],
      rows: [
        ['Status', p.status()],
        ['Pool', `${p.inUse} in use / ${p.pool.length} open / limit ${p.poolLimit || 'none'}`],
        ['Calls blocked on the pool', p.waiting.length],
        ['Calls awaiting confirm', pending.length],
        ['Calls between retries', p.retrying.size],
        ['apply_async calls', p.stats.calls],
        ['Returned / confirmed', `${p.stats.returned} / ${p.stats.confirmed}`],
        ['Publish retries', p.stats.retries],
        ['OperationalError raised', p.stats.errors],
        ['Connections opened', p.stats.opened],
        ['Retry policy', `${rp.maxRetries} retries, ${rp.intervalStart}s +${rp.intervalStep}s, max ${rp.intervalMax}s`],
        ['Requests in get()', p.results.waiting.size],
        ['get(): result / raised / TimeoutError / backend error / None', `${p.results.stats.ok} / ${p.results.stats.raised} / ${p.results.stats.timeouts} / ${p.results.stats.errors} / ${p.results.stats.none}`],
      ],
      jobs: [...pending.map((e) => e.call.job), ...p.waiting.map((c) => c.job), ...[...p.results.waiting.values()].map((w) => w.job)],
      actions: [['Kill process', () => p.kill(), 'Faults'], ['Host lost', () => p.crashHost(), 'Faults'], [toggle(p.partitioned, 'Heal partition', 'Partition'), () => p.setPartitioned(!p.partitioned), 'Faults']],
      settings: instanceSettings(sim, producerSettings, p),
    };
  },
  worker: (sim, ref) => {
    const wk = sim.find(ref.id);
    if (!wk) return null;
    return {
      title: `Celery ${wk.name}`,
      explain: 'The main process holds the broker connection and the reserved (prefetched) tasks. A prefork pool of child processes executes them. Click a pool process or the reserved area for details. The add_consumer / cancel_consumer buttons send celery control commands: they change the queues this worker consumes until it restarts, when it goes back to its -Q. Tasks it already reserved from a cancelled queue still run. Revoked task ids live in this process\'s memory: a worker that starts syncs them from the others (mingle), and --statedb saves them at a normal exit. "Restart in place" restarts the same node, like systemctl restart.',
      refs: ['CEL-CONCURRENCY', 'CEL-PREFETCH', 'CEL-RESERVED', 'CEL-ACK-EARLY', 'CEL-ACK-LATE', 'CEL-KILL', 'CEL-RECONNECT', 'CEL-ETA-PREFETCH', 'CEL-RETRY', 'CEL-WORKER-QUEUES', 'CEL-CONTROL-CONSUMER', 'RMQ-CANCEL', 'CEL-REVOKE', 'CEL-MINGLE', 'CEL-STATEDB', 'A6', 'A19', 'A22', 'A23', 'A27', 'A30', 'A31'],
      rows: [
        ['Status', wk.status()],
        ['Queues consumed', wk.queues.join(', ') || '<b class="bad">none</b>'],
        ['Concurrency', `${wk.concurrency} (prefork)`],
        ['Prefetch count', `${wk.prefetchCount || 'unlimited'} = ${wk.cfg.prefetchMultiplier} × ${wk.concurrency}${wk.scheduled.length ? ` + ${wk.scheduled.length} ETA` : ''}${wk.cfg.etaTaskLimit ? ` (cap ${wk.cfg.etaTaskLimit})` : ''}${wk.queues.length > 1 ? `, per queue (${wk.queues.length} consumers)` : ''}`],
        ['ETA tasks held', wk.scheduled.length],
        ['Acks', wk.acksLate ? 'late (after execution)' : 'early (before execution)'],
        ['Reserved', wk.reserved.length],
        ['Executing', wk.children.filter((ch) => ch.task).length],
        ['Succeeded / failed', `${wk.stats.succeeded} / ${wk.stats.failed}`],
        ['WorkerLost / time limit', `${wk.stats.workerLost} / ${wk.stats.timeLimit}`],
        ['Acks impossible (channel gone)', wk.stats.ackFailed],
        ['Retried / revoked', `${wk.stats.retried} / ${wk.stats.revoked}`],
        ['Retry publish pool', `${wk.publisher.inUse} in use / ${wk.publisher.slots.length} open`],
        ['Processes writing a state', wk.children.filter((ch) => ch.task?.phase === 'storing').length],
        ['States lost (backend)', wk.stats.resultLost],
        ['Revoked ids in memory', `${wk.revoked.size}${wk.stateDb ? ' (saved to --statedb on exit)' : ''}`],
      ],
      settings: instanceSettings(sim, [...workerSettings, ...taskCodeSettings], wk),
      actions: [
        ...[DEFAULT_QUEUE, REPORTS_QUEUE].map((q) => wk.queues.includes(q)
          ? [`cancel_consumer ${q}`, () => wk.cancelConsumer(q), 'Consumers']
          : [`add_consumer ${q}`, () => wk.addConsumer(q), 'Consumers']),
        ['Restart all workers (apply settings)', () => sim.restartAllWorkers(), 'Lifecycle'],
        ['Restart in place', () => wk.warmShutdown({ restart: true }), 'Lifecycle'],
        ['Warm shutdown (TERM)', () => wk.warmShutdown(), 'Lifecycle'],
        ['Delete pod (TERM, KILL after grace)', () => sim.deletePod(wk), 'Lifecycle'],
        ['Cold shutdown (QUIT)', () => wk.coldShutdown(), 'Lifecycle'],
        ['kill -9', () => wk.kill(), 'Faults'],
        ['Host lost', () => wk.crashHost(), 'Faults'],
        [toggle(wk.partitioned, 'Heal partition', 'Partition'), () => wk.setPartitioned(!wk.partitioned), 'Faults'],
      ],
    };
  },
  child: (sim, ref) => {
    const wk = sim.find(ref.worker);
    const ch = wk?.children.find((x) => x.pid === ref.pid);
    if (!ch) return { title: `Process ${ref.pid}`, explain: 'This pool process has exited (it was killed or replaced).', rows: [] };
    const t = ch.task;
    return {
      title: `${wk.name} · pool process ${ch.pid}`,
      explain: 'A prefork child process. It runs one task at a time, then writes the task state to the result backend over its own Redis connection and waits for the reply before taking the next task. If it is killed (OOM killer, SIGKILL) the worker replaces it, and the task gets WorkerLostError: its message is acked unless task_reject_on_worker_lost or task_retry_on_worker_lost is set. A hard time limit also kills it; that task fails with TimeLimitExceeded.',
      refs: ['CEL-WORKER-LOST', 'CEL-TIME-LIMITS', 'CEL-MAX-TASKS-PER-CHILD', 'A6', 'A8', 'A21', 'A22', 'A23'],
      rows: [
        ['State', t?.phase === 'storing' ? `writing ${t.storing} to Redis` : ch.state],
        ['Redis connection', ch.backend?.redis.open ? 'open' : 'not open'],
        ['Task', t ? `#${t.req.msg.job.id}` : '-'],
        ['Running for', t?.start != null ? `${(sim.time - t.start).toFixed(1)}s` : '-'],
        ['Tasks done', `${ch.done}${wk.cfg.maxTasksPerChild ? ` / ${wk.cfg.maxTasksPerChild}` : ''}`],
      ],
      jobs: t ? [t.req.msg.job] : [],
      actions: [['SIGKILL (like OOM)', () => wk.killChild(ch.pid), 'Faults']],
    };
  },
  reserved: (sim, ref) => {
    const wk = sim.find(ref.worker);
    if (!wk) return null;
    return {
      title: `${wk.name} · reserved and ETA tasks`,
      explain: 'Messages the broker has delivered (prefetched) that wait in the worker\'s main process. Reserved tasks wait for a free pool process. ETA tasks (countdown or a retry) wait for their time; each one raises the prefetch count by one so the worker keeps receiving other work. All are unacked at the broker, so if this worker dies they are redelivered elsewhere. The raised prefetch is applied to the worker\'s existing consumers; RabbitMQ documents a per-consumer basic.qos only for consumers created after it (A27).',
      refs: ['CEL-RESERVED', 'CEL-PREFETCH', 'CEL-ETA', 'CEL-ETA-PREFETCH', 'CEL-ETA-LIMIT', 'RMQ-AUTO-REQUEUE', 'A3', 'A18', 'A27'],
      rows: [
        ['Reserved', wk.reserved.length],
        ['ETA held', wk.scheduled.length],
        ['Next ETA', wk.scheduled.length ? `in ${(Math.min(...wk.scheduled.map((r) => r.eta)) - sim.time).toFixed(1)}s` : '-'],
        ['Prefetch count', wk.prefetchCount || 'unlimited'],
      ],
      jobs: [...wk.reserved, ...wk.scheduled].map((r) => r.msg.job),
    };
  },
  beat: (sim, ref) => {
    const b = sim.find(ref.id);
    if (!b) return null;
    const running = sim.beats.filter((x) => x.process === 'running');
    const recent = sim.beatRuns.filter((t) => sim.time - t < b.interval).length;
    return {
      title: `celery beat ${b.name}`,
      explain: 'The scheduler. It sends app.tasks.report every interval seconds through the same producer pool as apply_async; workers then run it like any other task. Celery requires a single beat per schedule: each beat process keeps its own schedule and last-run times, so a second one (two replicas, or celery worker -B on two workers) sends every run twice.',
      refs: ['CEL-BEAT', 'CEL-BEAT-INTERVAL', 'CEL-POOL', 'CEL-PUBLISH-RETRY'],
      rows: [
        ['Status', b.status()],
        ['Schedule', `'report': app.tasks.report every ${b.interval}s`],
        ['Runs sent by this beat', b.runs],
        ['Beat processes running', running.length > 1 ? `<b class="bad">${running.length}</b>` : running.length],
        [`Reports sent in the last ${b.interval}s (all beats)`, recent > 1 ? `<b class="bad">${recent}</b> (should be 1)` : recent],
        ['Pool', `${b.inUse} in use / ${b.pool.length} open`],
        ['OperationalError raised', b.stats.errors],
      ],
      settings: instanceSettings(sim, beatSettings, b),
      actions: [
        ['Start another beat', () => sim.addBeat(), 'Faults'],
        ['Kill process', () => b.kill(), 'Faults'],
        [toggle(b.partitioned, 'Heal partition', 'Partition'), () => b.setPartitioned(!b.partitioned), 'Faults'],
      ],
    };
  },
  autoscaler: (sim) => {
    const a = sim.autoscaler;
    if (!a) return null;
    return {
      title: 'Autoscaler: KEDA RabbitMQ scaler + HPA',
      explain: `Kubernetes scales the worker Deployment on the length of queue "${a.queue}". Every ${a.syncPeriod}s the HPA asks KEDA for the metric and wants ceil(messages / ${a.value}) replicas, ignoring changes within 10%. Scale-up is immediate (at most double, or +4, per step); scale-down uses the highest recommendation of the last ${a.downWindow}s. New pods take ${a.podStartDelay}s to start. A removed pod gets SIGTERM, which Celery treats as a warm shutdown, and SIGKILL ${a.grace}s later if it is still running a task. Over AMQP, KEDA sees only ready messages, not the ones workers have prefetched. Changing Workers by hand works like kubectl scale: the HPA sets its own count at its next check. Turning autoscaling off deletes the ScaledObject and leaves the workers at their current count.`,
      refs: ['KEDA-RABBITMQ', 'KEDA-SCALEDOBJECT', 'KEDA-RESTORE-REPLICAS', 'HPA-SYNC', 'HPA-ALGORITHM', 'HPA-BEHAVIOR', 'K8S-TERMINATION', 'CEL-WARM-SHUTDOWN', 'A32'],
      rows: [
        ['Metric', `${a.metric} message(s) (${a.countUnacked ? 'ready + unacked: http' : 'ready only: amqp'})`],
        ['Recommended / current replicas', `${a.desired} / ${a.replicas}${a.starting ? ` (${a.starting} starting)` : ''}`],
        ['Min / max replicas', `${a.minReplicas} / ${a.maxReplicas}`],
        ['Last decision', a.last],
        ['Pods added / removed / SIGKILLed', `${a.stats.up} / ${a.stats.down} / ${a.stats.killed}`],
      ],
      settings: autoscalerSettings,
    };
  },
  downstream: (sim) => ({
    title: 'Downstream API',
    explain: 'Your own dependency (database, HTTP API) that tasks call. Not part of the stack; it is here to create slow or failing work.',
    refs: [],
    rows: [['Active calls', sim.downstream.active], ['Latency', `${sim.cfg.downstreamLatency.toFixed(1)}s`], ['Error rate', `${Math.round(sim.cfg.downstreamErrorRate * 100)}%`]],
    settings: downstreamSettings,
    actions: [
      ['Heal', () => { sim.cfg.downstreamErrorRate = 0; sim.cfg.downstreamLatency = defaults.downstreamLatency; sim.engine.log('info', 'Downstream healthy'); }, 'Lifecycle'],
      ['Outage (90% errors)', () => { sim.cfg.downstreamErrorRate = 0.9; sim.engine.log('error', 'Downstream outage'); }, 'Faults'],
      ['Slow (+3s)', () => { sim.cfg.downstreamLatency += 3; sim.engine.log('warn', 'Downstream slowed'); }, 'Faults'],
    ],
  }),
};

export const stack = {
  id: 'celery-rabbitmq-redis',
  name: 'Celery + RabbitMQ + Redis',
  defaults,
  build,
  scenarios,
  knobs,
  inspect,
  // Extra rows for the message inspector: what the result backend holds for this task.
  jobRows(sim, job) {
    const id = taskId(job);
    if (!id) return [];
    const r = sim.redis;
    const m = r.peek(metaKey(id));
    const ttl = r.up ? r.ttl(metaKey(id)) : null;
    const dead = sim.broker.queues.get('dead-letters')?.ready.find((m) => m.job === job);
    const xd = dead?.headers['x-death'][0];
    return [
      ...(xd ? [['x-death', `${xd.reason} in queue "${xd.queue}" at t=${xd.time.toFixed(1)}s (count ${xd.count})`]] : []),
      ['Task', `${job.task ?? PROCESS}${job.message?.properties.priority != null ? ` (priority ${job.message.properties.priority})` : ''}`],
      ['Result backend', !r.up ? 'Redis down' : m ? `${m.status}${ttl > 0 ? ` (expires in ${ttl.toFixed(0)}s)` : ''}` : 'no key: PENDING'],
    ];
  },
  // Actions on a message: revoke it by task id.
  jobActions(sim, job) {
    return taskId(job) ? [['AsyncResult.revoke()', () => sim.revoke([job])]] : [];
  },
  layout: (sim) => [
    { w: 0.18, items: [...sim.producers, ...sim.beats] },
    { w: 0.36, items: [sim.broker, sim.redis], split: [0.6, 0.4] },
    { w: 0.29, items: sim.workers },
    { w: 0.17, items: [sim.autoscaler, sim.downstream].filter(Boolean) },
  ],
  sample(sim, now, last) {
    return {
      ready: sim.broker.up ? sim.broker.totalReady : 0,
      unacked: sim.broker.totalUnacked,
      reserved: sim.workers.reduce((a, x) => a + x.reserved.length, 0),
      scheduled: sim.workers.reduce((a, x) => a + x.scheduled.length, 0),
      retried: rate(now, last, 'retried'),
      revoked: rate(now, last, 'revoked'),
      published: rate(now, last, 'published'),
      completed: rate(now, last, 'completed'),
      failed: rate(now, last, 'failed') + rate(now, last, 'workerLost'),
      requeued: rate(now, last, 'requeued'),
      lost: rate(now, last, 'lost') + rate(now, last, 'publishFailed'),
      resultLost: rate(now, last, 'resultLost'),
      getTimeout: rate(now, last, 'getTimeout') + rate(now, last, 'getError'),
      getWaiting: sim.producers.reduce((a, x) => a + x.results.waiting.size, 0),
      deadLettered: rate(now, last, 'deadLettered'),
      dlq: sim.broker.queues.get('dead-letters')?.ready.length ?? 0,
      expired: rate(now, last, 'expired'),
      dropped: rate(now, last, 'dropped'),
      refused: rate(now, last, 'refused'),
      discarded: rate(now, last, 'discarded'),
    };
  },
  charts: [
    // [key, colour, label, dashed]; series that stay at zero are not drawn or listed
    { title: 'Messages', lines: [['ready', '#cbd5e1', 'ready'], ['unacked', '#60a5fa', 'unacked'], ['reserved', '#a78bfa', 'reserved in workers'], ['scheduled', '#2dd4bf', 'ETA held in workers'], ['getWaiting', '#94a3b8', 'requests in get()', true], ['dlq', '#fb7185', 'in dead-letters']] },
    { title: 'Per second', lines: [['published', '#cbd5e1', 'published'], ['completed', '#4ade80', 'success'], ['failed', '#fb7185', 'failure'], ['requeued', '#f5b942', 'requeued'], ['retried', '#2dd4bf', 'retried'], ['revoked', '#94a3b8', 'revoked', true], ['lost', '#ef4444', 'lost + failed publish'], ['resultLost', '#f5b942', 'result lost', true], ['getTimeout', '#f472b6', 'get() errors'], ['deadLettered', '#a78bfa', 'dead-lettered'], ['expired', '#60a5fa', 'expired (TTL)', true], ['dropped', '#a78bfa', 'dropped (max length)', true], ['refused', '#f472b6', 'refused (reject-publish)', true], ['discarded', '#ef4444', 'discarded (no DLX)', true]] },
  ],
  // Tier 'core' is always in the top bar: the numbers an operator of a real Celery + RabbitMQ
  // cluster watches (queue depth, unacked, success and failure, latency). Tier 'alert' joins
  // it when non-zero: ground truth the sim knows but a real cluster cannot see directly.
  // Everything else is under "More".
  headline(sim) {
    const c = sim.engine.counts;
    const lat = sim.latencies.slice(-30);
    const avg = lat.length ? lat.reduce((a, b) => a + b, 0) / lat.length : 0;
    const failures = (c.failed || 0) + (c.workerLost || 0);
    return [
      ['ready', sim.broker.up ? sim.broker.totalReady : '-', '', 'core'],
      ['unacked', sim.broker.totalUnacked, '', 'core'],
      ['success', c.completed || 0, 'good', 'core'],
      ['failure', failures, failures ? 'warn' : '', 'core'],
      ['latency', `${avg.toFixed(1)}s`, '', 'core'],
      ['lost', c.lost || 0, 'bad', 'alert'],
      ['duplicates', c.duplicates || 0, 'dup', 'alert'],
      ['apply_async errors', c.publishFailed || 0, 'bad', 'alert'],
      ['results lost', c.resultLost || 0, 'bad', 'alert'],
      ['dead-lettered', c.deadLettered || 0, 'bad', 'alert'],
      ['produced', c.produced || 0],
      ['requeued', c.requeued || 0, c.requeued ? 'warn' : ''],
      ['retried', c.retried || 0, c.retried ? 'warn' : ''],
      ['revoked', c.revoked || 0, c.revoked ? 'warn' : ''],
      ['result keys', sim.redis.up ? sim.redis.keyCount : '-'],
      ['in get()', sim.producers.reduce((a, x) => a + x.results.waiting.size, 0)],
      ...(sim.latencyByTask[REPORT].length ? [['quick / report latency', `${mean(sim.latencyByTask[PROCESS]).toFixed(1)}s / ${mean(sim.latencyByTask[REPORT]).toFixed(1)}s`]] : []),
    ];
  },
};
