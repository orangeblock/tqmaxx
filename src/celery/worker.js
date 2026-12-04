// A Celery 5.7 worker node: the main process holds the AMQP connection and the reserved
// (prefetched) requests; a prefork pool of child processes executes tasks.

import { AmqpClient } from '../amqp/client.js';
import { ProducerPool, uuid } from './pool.js';
import { taskMessage } from './producer.js';
import { ResultBackend, records, BACKEND_RETRY, metaKey, taskId } from './backend.js';
import { REPORT, declareFrame, workerQueues } from './routing.js';
import { ownSettings } from '../core/settings.js';

const SPAWN_TIME = 0.5; // ref: A8

// Worker options and task code each worker has its own copy of.
export const WORKER_SETTINGS = [
  'workerQueues', 'concurrency', 'prefetchMultiplier', 'acksLate', 'rejectOnWorkerLost', 'retryOnWorkerLost',
  'cancelOnConnLoss', 'softTimeLimit', 'hardTimeLimit', 'maxTasksPerChild', 'etaTaskLimit', 'workerStateDb',
  'taskTime', 'reportTime', 'taskErrorRate', 'onTaskError', 'maxRetries', 'defaultRetryDelay', 'retryBackoff',
  'retryBackoffMax', 'retryJitter', 'slowFactor',
];

export class CeleryWorker extends AmqpClient {
  constructor(sim, name, index = 1, from = undefined) {
    super(sim, 'worker', name);
    this.cfg = ownSettings(sim, WORKER_SETTINGS, from);
    // 'dedicated' is a scenario shorthand: the worker in slot 1 consumes reports, the others celery.
    if (this.cfg.workerQueues === 'dedicated') this.cfg.workerQueues = index === 1 ? 'reports' : 'default';
    this.reserved = [];
    this.scheduled = []; // ETA tasks held in memory: { tag, msg, conn, eta, timer }
    this.children = [];
    this.publisher = new ProducerPool(this); // ref: A19 (Task.retry publishes through it)
    this.sentPrefetch = null;
    this.nextPid = 100;
    this.shutdown = null; // null | 'warm'
    this.retries = 0;
    this.stats = { succeeded: 0, failed: 0, workerLost: 0, timeLimit: 0, ackFailed: 0, retried: 0, revoked: 0, resultLost: 0 };
    this.backend = new ResultBackend(this, 'main'); // ref: A23
    this.lastBackendError = -Infinity;
    this.startPool();
    this.engine.onTick(() => this.publisher.tick());
  }

  // App behaviour: a slow host (noisy neighbour) multiplies task work time.
  get slowFactor() {
    return this.cfg.slowFactor;
  }

  // ref: CEL-CONCURRENCY (the concurrency in effect when the process started)
  startPool() {
    this.concurrency = this.cfg.concurrency;
    this.queues = workerQueues(this.cfg); // ref: CEL-WORKER-QUEUES (-Q is read at start)
    this.stateDb = this.cfg.workerStateDb;
    this.revoked = this.loadRevoked();
    this.mingled = false;
    this.children = [];
    for (let i = 0; i < this.concurrency; i++) this.children.push(this.newChild(0));
  }

  newChild(spawnTime) {
    return { pid: this.nextPid++, state: spawnTime ? 'spawning' : 'idle', readyAt: this.engine.time + spawnTime, task: null, done: 0 };
  }

  // ref: CEL-PREFETCH
  get basePrefetch() {
    return this.cfg.prefetchMultiplier * this.concurrency;
  }

  // Raised by one for each held ETA task, capped by worker_eta_task_limit.
  // ref: CEL-ETA-PREFETCH, CEL-ETA-LIMIT
  get prefetchCount() {
    const base = this.basePrefetch;
    const limit = this.cfg.etaTaskLimit;
    const n = base === 0 ? 0 : base + this.scheduled.length;
    return limit > 0 ? (n === 0 ? limit : Math.min(n, limit)) : n;
  }

  updateQos() {
    const p = this.prefetchCount;
    if (!this.connected || p === this.sentPrefetch) return;
    this.sentPrefetch = p;
    this.conn.send('client', { type: 'qos', prefetch: p });
  }

  onConnected(conn) {
    this.retries = 0;
    this.acksLate = this.cfg.acksLate;
    this.sentPrefetch = this.prefetchCount;
    // the worker declares the queues it consumes (ref: CEL-DECLARE, A26), one consumer each (ref: A27)
    for (const q of this.queues) conn.send('client', declareFrame(this.cfg, q));
    conn.send('client', { type: 'consume', queues: this.queues, prefetch: this.sentPrefetch, autoAck: false });
    if (!this.mingled) this.mingle();
  }

  // ---------- revoked task ids ----------

  // --statedb: the revoked ids saved by this node name at its last normal exit. ref: CEL-STATEDB, A31
  loadRevoked() {
    const saved = this.stateDb ? this.sim.stateDb.get(this.name) : null;
    if (saved?.size) this.engine.log('info', `${this.name}: loaded ${saved.size} revoked id(s) from --statedb`);
    return new Set(saved ?? []);
  }

  saveRevoked() {
    if (!this.stateDb) return;
    this.sim.stateDb.set(this.name, new Set(this.revoked));
    this.engine.log('info', `${this.name}: saved ${this.revoked.size} revoked id(s) to --statedb`);
  }

  // At startup the worker swaps revoked ids with the other workers. ref: CEL-MINGLE, A31
  mingle() {
    this.mingled = true;
    const peers = this.sim.workers.filter((w) => w !== this && w.answersControl);
    if (!peers.length) return;
    const mine = [...this.revoked];
    for (const p of peers) {
      for (const id of p.revoked) this.revoked.add(id);
      for (const id of mine) p.revoked.add(id);
    }
    this.engine.log('info', `${this.name}: mingle synced with ${peers.length} worker(s), ${this.revoked.size} revoked id(s)`);
  }

  // A revoke broadcast. The id is remembered; a task this worker is not running is marked
  // REVOKED in the backend unless it already finished or another worker started it.
  // ref: CEL-REVOKE
  receiveRevoke(jobs) {
    for (const job of jobs) {
      const id = taskId(job);
      if (!id) continue;
      this.revoked.add(id);
      if (this.children.some((c) => c.task?.req.msg.job === job)) continue;
      this.backend.ensure([['GET', metaKey(id)]], null, ([m]) => {
        const st = m?.status ?? 'PENDING';
        if (st === 'PENDING' || st === 'RETRY') this.mainWrite(job, 'REVOKED', { msg: 'revoked' });
      }, () => {});
    }
  }

  // Control commands travel over the broker, so a partitioned worker does not get them. ref: A30
  get answersControl() {
    return this.process === 'running' && this.connected && !this.partitioned && !this.shutdown;
  }

  // celery control add_consumer / cancel_consumer: change the consumed queues at runtime.
  // The command arrives only while the worker is connected; a restarted worker goes back to its -Q.
  // ref: CEL-CONTROL-CONSUMER, A30
  addConsumer(queue) {
    if (!this.controllable(`add_consumer ${queue}`)) return;
    if (this.queues.includes(queue)) {
      this.engine.log('info', `${this.name}: already consuming from '${queue}'`);
      return;
    }
    this.queues = [...this.queues, queue];
    this.conn.send('client', declareFrame(this.cfg, queue));
    this.conn.send('client', { type: 'consume', queues: [queue], prefetch: this.sentPrefetch, autoAck: false });
    this.engine.log('info', `${this.name}: started consuming from '${queue}' (add_consumer)`);
  }

  cancelConsumer(queue) {
    if (!this.controllable(`cancel_consumer ${queue}`)) return;
    if (!this.queues.includes(queue)) {
      this.engine.log('info', `${this.name}: not consuming from '${queue}'`);
      return;
    }
    this.queues = this.queues.filter((q) => q !== queue);
    // tasks already reserved from this queue still run (ref: RMQ-CANCEL)
    this.conn.send('client', { type: 'cancel', queue });
    this.engine.log('info', `${this.name}: no longer consuming from '${queue}' (cancel_consumer)`);
  }

  controllable(cmd) {
    if (this.answersControl) return true;
    this.engine.log('warn', `${cmd}: no reply from ${this.name} (not connected to the broker)`);
    return false;
  }

  // ref: CEL-RECONNECT, A10 (growing wait, give up after broker_connection_max_retries)
  scheduleReconnect() {
    if (this.reconnectAt || this.process !== 'running' || this.shutdown) return;
    this.retries++;
    if (this.retries > this.cfg.maxConnRetries) {
      this.engine.log('error', `${this.name}: gave up after ${this.cfg.maxConnRetries} connection retries, exiting`);
      this.die();
      return;
    }
    const wait = Math.min(this.retries, 10);
    this.reconnectAt = this.engine.time + wait;
    this.engine.after(wait, () => {
      this.reconnectAt = null;
      this.connect();
    });
  }

  onFrame(conn, f) {
    if (f.type !== 'deliver') return;
    const req = { tag: f.tag, msg: f.msg, conn, queue: f.queue };
    const h = f.msg.headers || {};
    if (h.id && this.revoked.has(h.id)) return this.revoke(req, 'revoked'); // ref: CEL-REVOKE
    if (this.expired(req)) return this.revoke(req, 'expired on receipt');
    if (h.eta != null && h.eta > this.engine.time) return this.hold(req, h.eta);
    // ref: CEL-RESERVED
    this.reserved.push(req);
    this.engine.jobLog(f.msg.job, `Reserved by ${this.name}`);
    this.schedule();
  }

  // ref: CEL-EXPIRES
  expired(req) {
    const exp = req.msg.headers?.expires;
    return exp != null && this.engine.time >= exp;
  }

  // ref: CEL-EXPIRES, CEL-REVOKE, A14
  revoke(req, why) {
    const job = req.msg.job;
    this.settle(req, 'ack');
    this.stats.revoked++;
    this.engine.count('revoked');
    if (job.fate !== 'SUCCESS') job.fate = 'REVOKED';
    this.engine.jobLog(job, `REVOKED by ${this.name}: ${why} (TaskRevokedError)`);
    this.mainWrite(job, 'REVOKED', { msg: why });
  }

  // ref: CEL-ETA, CEL-ETA-PREFETCH
  hold(req, eta) {
    req.eta = eta;
    req.timer = this.engine.after(eta - this.engine.time, () => this.due(req));
    this.scheduled.push(req);
    this.engine.jobLog(req.msg.job, `Held in ${this.name} memory until t=${eta.toFixed(1)}s (ETA), unacked`);
    this.updateQos();
  }

  // ref: A18
  due(req) {
    if (!this.scheduled.includes(req)) return;
    this.scheduled = this.scheduled.filter((r) => r !== req);
    this.reserved.unshift(req);
    this.engine.jobLog(req.msg.job, `ETA reached in ${this.name}`);
    this.updateQos();
    this.schedule();
  }

  schedule() {
    if (this.process !== 'running' || this.shutdown) return;
    for (const child of this.children) {
      if (child.state === 'spawning' && this.engine.time >= child.readyAt) child.state = 'idle';
      // ref: A6 (hand work only to idle processes)
      while (child.state === 'idle' && this.reserved.length) {
        const req = this.reserved.shift();
        // ref: A16
        if (this.revoked.has(req.msg.headers?.id)) this.revoke(req, 'revoked before it started'); // ref: CEL-REVOKE
        else if (this.expired(req)) this.revoke(req, 'expired before it started');
        else this.execute(child, req);
      }
    }
  }

  execute(child, req) {
    const c = this.cfg;
    const job = req.msg.job;
    const engine = this.engine;
    // ref: CEL-ACK-EARLY (acknowledged just before the task executes)
    if (!this.acksLate) this.settle(req, 'ack');

    const ds = this.sim.downstream.cfg();
    let dur = engine.exp(job.task === REPORT ? c.reportTime : c.taskTime) * this.slowFactor + ds.latency;
    let outcome = 'success';
    if (job.poison === 'oom') {
      outcome = 'killed';
      dur *= 0.5;
    } else if (job.poison === 'raise' || engine.chance(ds.errorRate) || engine.chance(c.taskErrorRate)) {
      outcome = 'raise';
    }
    // ref: CEL-TIME-LIMITS (hard limit kills the process; soft limit raises inside the task)
    if (c.hardTimeLimit > 0 && dur > c.hardTimeLimit && (c.softTimeLimit <= 0 || c.hardTimeLimit <= c.softTimeLimit)) {
      dur = c.hardTimeLimit;
      outcome = 'hardLimit';
    } else if (c.softTimeLimit > 0 && dur > c.softTimeLimit) {
      dur = c.softTimeLimit;
      outcome = 'softLimit';
    }

    child.state = 'busy';
    child.task = { req, outcome };
    const begin = () => {
      job.executions = (job.executions || 0) + 1;
      engine.jobLog(job, `Executing in ${this.name} pid ${child.pid} (execution #${job.executions})`);
      this.sim.downstream.active++;
      Object.assign(child.task, { phase: 'running', start: engine.time, end: engine.time + dur });
      child.task.timer = engine.after(dur, () => this.complete(child));
    };
    // ref: CEL-TRACK-STARTED
    if (records(c, 'STARTED')) this.write(child, 'STARTED', { pid: child.pid, hostname: this.name }, begin);
    else begin();
  }

  // A pool process writes a task state to the result backend and waits for it.
  // ref: A22, A23
  write(child, state, detail, then) {
    const req = child.task.req;
    child.task.phase = 'storing';
    child.task.storing = state;
    child.backend ??= new ResultBackend(this, `pid ${child.pid}`);
    child.backend.store(req.msg.job, state, detail, () => {
      if (child.task?.req !== req) return;
      child.task.storing = null;
      then();
    }, (err) => {
      if (child.task?.req === req) this.resultLost(child, req, state, err);
    });
  }

  // The write still failed after the retry policy: the task ends with an internal error.
  // ref: A22
  resultLost(child, req, state, err) {
    const job = req.msg.job;
    this.stats.resultLost++;
    this.engine.count('resultLost');
    if (state === 'STARTED') job.fate = 'FAILURE';
    this.engine.jobLog(job, `Storing ${state} failed after ${BACKEND_RETRY.maxRetries} retries (${err}): internal error, ${state === 'STARTED' ? 'the task did not run' : 'the task ran but its state is lost'}`);
    this.backendError(`retry limit exceeded writing to the Redis result backend (${err})`);
    child.task = null;
    if (this.acksLate) this.settle(req, 'ack');
    this.afterTask(child);
  }

  // The main process records states it decides itself, without waiting for Redis.
  // ref: A23
  mainWrite(job, state, detail) {
    if (!records(this.cfg, state) || !job.message) return;
    this.backend.store(job, state, detail, undefined, (err) => {
      this.stats.resultLost++;
      this.engine.count('resultLost');
      this.engine.jobLog(job, `${this.name}: storing ${state} failed (${err})`);
      this.backendError(`could not store ${state} (${err})`);
    });
  }

  backendError(msg) {
    if (this.engine.time - this.lastBackendError < 2) return;
    this.lastBackendError = this.engine.time;
    this.engine.log('error', `${this.name}: ${msg}`);
  }

  complete(child) {
    const { req, outcome } = child.task;
    const job = req.msg.job;
    const engine = this.engine;
    this.sim.downstream.active--;
    child.task.phase = 'ended';

    if (outcome === 'killed' || outcome === 'hardLimit') {
      child.task = null;
      this.processDied(child, req, outcome === 'killed' ? 'OOM killer (SIGKILL)' : 'hard time limit');
      return;
    }
    let state, detail, retried;
    let settleHow = 'ack';
    if (outcome === 'success') {
      state = 'SUCCESS';
      this.stats.succeeded++;
      job.completions++;
      job.fate = 'SUCCESS';
      engine.count('completed');
      this.sim.latencies.push(engine.time - job.createdAt);
      this.sim.latencyByTask?.[job.task]?.push(engine.time - job.createdAt);
      if (job.completions > 1) {
        engine.count('duplicates');
        engine.jobLog(job, `DUPLICATE: succeeded ${job.completions} times`);
        engine.log('warn', `Task #${job.id} executed more than once`);
      }
      engine.jobLog(job, `SUCCESS in ${this.name}`);
    } else if (outcome === 'raise' && (retried = this.retryOnError(req))) {
      state = 'RETRY';
      detail = retried;
    } else if (outcome === 'raise' && this.cfg.onTaskError === 'reject') {
      // raise Reject(exc, requeue=False): with late ack the message is rejected, so a DLX gets it
      // ref: CEL-REJECT, RMQ-DLX
      state = 'FAILURE';
      detail = { exc: 'Reject' };
      settleHow = 'discard';
      this.stats.failed++;
      engine.count('failed');
      if (job.fate !== 'SUCCESS') job.fate = 'FAILURE';
      engine.jobLog(job, `FAILURE: task raised Reject(requeue=False)${this.acksLate ? '' : ' (message was already acked: early ack)'}`);
    } else {
      // ref: CEL-ACK-ON-FAILURE
      state = 'FAILURE';
      detail = { exc: outcome === 'softLimit' ? 'SoftTimeLimitExceeded' : 'RuntimeError' };
      this.stats.failed++;
      engine.count('failed');
      if (job.fate !== 'SUCCESS') job.fate = 'FAILURE';
      engine.jobLog(job, outcome === 'softLimit' ? 'FAILURE: SoftTimeLimitExceeded (task did not catch it)' : 'FAILURE: task raised');
    }
    // The state is written before the late ack (the worker acks once the process reports back).
    const finish = () => {
      child.task = null;
      if (this.acksLate && state !== 'RETRY') this.settle(req, settleHow);
      this.afterTask(child);
    };
    if (records(this.cfg, state)) this.write(child, state, detail, finish);
    else finish();
  }

  // A pool process died while running a task (OOM, hard limit, manual SIGKILL).
  // ref: CEL-WORKER-LOST, CEL-TIME-LIMITS
  processDied(child, req, reason) {
    const job = req.msg.job;
    const engine = this.engine;
    if (reason === 'hard time limit') {
      this.stats.timeLimit++;
      engine.count('failed');
      job.fate = job.fate === 'SUCCESS' ? job.fate : 'FAILURE';
      engine.jobLog(job, 'FAILURE: TimeLimitExceeded, process killed');
      this.mainWrite(job, 'FAILURE', { exc: 'TimeLimitExceeded' });
      if (this.acksLate) this.settle(req, 'ack');
    } else {
      this.stats.workerLost++;
      engine.count('workerLost');
      // ref: CEL-RETRY-ON-WORKER-LOST (takes precedence over reject_on_worker_lost)
      let retried;
      if (this.cfg.retryOnWorkerLost && (retried = this.retry(req, this.cfg.defaultRetryDelay, 'WorkerLostError'))) {
        this.mainWrite(job, 'RETRY', retried);
      } else if (this.acksLate && this.cfg.rejectOnWorkerLost) {
        engine.jobLog(job, 'WorkerLostError: task_reject_on_worker_lost, requeued');
        this.settle(req, 'requeue');
      } else {
        if (job.fate !== 'SUCCESS') job.fate = 'FAILURE';
        engine.jobLog(job, 'FAILURE: WorkerLostError (message acknowledged, will not run again)');
        this.mainWrite(job, 'FAILURE', { exc: 'WorkerLostError' });
        if (this.acksLate) this.settle(req, 'ack');
      }
    }
    engine.log('warn', `${this.name}: pool process ${child.pid} died (${reason}), replacing`);
    this.replace(child);
  }

  // What the task code does on an exception: app behaviour (see semantics.md).
  // ref: CEL-RETRY, CEL-AUTORETRY, CEL-RETRY-BACKOFF, A17
  retryOnError(req) {
    const c = this.cfg;
    if (c.onTaskError !== 'retry' && c.onTaskError !== 'autoretry') return false;
    let delay = c.defaultRetryDelay;
    if (c.onTaskError === 'autoretry' && c.retryBackoff > 0) {
      const n = req.msg.headers?.retries ?? 0;
      delay = Math.min(c.retryBackoff * 2 ** n, c.retryBackoffMax);
      if (c.retryJitter) delay = this.engine.random() * delay;
    }
    return this.retry(req, delay, c.onTaskError === 'autoretry' ? 'autoretry_for' : 'self.retry()');
  }

  // Publishes the task again (same id, retries + 1, countdown) and acks the original.
  // Returns the RETRY state detail, or false when max_retries is exhausted: the caller then fails the task.
  // ref: CEL-RETRY, CEL-MAX-RETRIES, A15
  retry(req, delay, why) {
    const c = this.cfg;
    const job = req.msg.job;
    const h = req.msg.headers || {};
    const retries = h.retries ?? 0;
    if (c.maxRetries >= 0 && retries >= c.maxRetries) {
      this.engine.jobLog(job, `${why}: max_retries (${c.maxRetries}) exceeded, exception re-raised`);
      return false;
    }
    const message = taskMessage(job, {
      id: h.id ?? job.message?.headers.id ?? uuid(this.engine),
      origin: this.name, persistent: req.msg.persistent,
      retries: retries + 1, eta: this.engine.time + delay, expires: h.expires ?? null, priority: req.msg.priority ?? null,
    });
    // ref: CEL-RETRY (sent to the same queue)
    const queue = req.queue ?? 'celery';
    this.stats.retried++;
    this.engine.count('retried');
    job.fate = 'RETRY';
    this.engine.jobLog(job, `${why}: retry ${retries + 1}/${c.maxRetries < 0 ? '∞' : c.maxRetries} in ${delay.toFixed(1)}s (state RETRY)`);
    this.publisher.send(job, message, { queue, exchange: queue, routingKey: queue }, {
      // the publish error is raised from the task, so FAILURE replaces the RETRY state (ref: A15)
      onFail: (call, reason) => {
        job.fate = 'FAILURE';
        this.engine.count('failed');
        this.engine.jobLog(job, 'FAILURE: the retry message could not be sent');
        this.mainWrite(job, 'FAILURE', { exc: 'OperationalError', msg: reason });
      },
    });
    if (this.acksLate) this.settle(req, 'ack');
    return { msg: `Retry in ${delay.toFixed(1)}s` };
  }

  // The old process exits, closing its Redis connection (ref: OS-EXIT-CLOSES-FDS).
  replace(child) {
    child.backend?.close('pool process exited');
    const i = this.children.indexOf(child);
    this.children[i] = this.newChild(SPAWN_TIME);
    this.engine.after(SPAWN_TIME + 0.001, () => this.schedule());
  }

  afterTask(child) {
    child.done++;
    child.state = 'idle';
    const max = this.cfg.maxTasksPerChild;
    // ref: CEL-MAX-TASKS-PER-CHILD
    if (max > 0 && child.done >= max) {
      this.engine.log('info', `${this.name}: process ${child.pid} reached max tasks per child (${max}), replacing`);
      this.replace(child);
    }
    if (this.shutdown === 'warm' && this.children.every((ch) => !ch.task)) return this.exit('warm shutdown complete');
    this.schedule();
  }

  settle(req, how) {
    const open = req.conn === this.conn && this.connected;
    if (!open) {
      // ref: CEL-CONN-LOSS (channel is gone; the broker redelivers the message)
      this.stats.ackFailed++;
      this.engine.count('ackFailed');
      this.engine.jobLog(req.msg.job, `Could not ${how}: channel closed, broker will redeliver`);
      return;
    }
    const frame = how === 'ack' ? { type: 'ack', tag: req.tag } : { type: 'reject', tag: req.tag, requeue: how === 'requeue' };
    this.conn.send('client', frame);
  }

  // Manual SIGKILL of one pool process (simulates the OOM killer picking it).
  killChild(pid) {
    const child = this.children.find((ch) => ch.pid === pid);
    if (!child || this.process !== 'running') return;
    if (!child.task) {
      this.engine.log('warn', `${this.name}: idle pool process ${pid} killed, replacing`);
      this.replace(child);
      return;
    }
    const req = child.task.req;
    this.abort(child);
    this.processDied(child, req, 'SIGKILL');
  }

  onDisconnected(conn) {
    // ref: A3 (reserved deliveries from the closed channel can no longer be acked)
    const dropped = [...this.reserved, ...this.scheduled].filter((r) => r.conn === conn);
    this.reserved = this.reserved.filter((r) => r.conn !== conn);
    for (const r of this.scheduled) if (r.conn === conn) r.timer.cancel();
    this.scheduled = this.scheduled.filter((r) => r.conn !== conn);
    for (const r of dropped) this.engine.jobLog(r.msg.job, `${this.name} dropped reserved task (channel closed)`);
    // ref: CEL-CONN-LOSS
    if (this.cfg.cancelOnConnLoss && this.acksLate && this.process === 'running') {
      for (const child of this.children) {
        if (child.task?.phase !== 'running' || child.task.req.conn !== conn) continue;
        this.engine.jobLog(child.task.req.msg.job, 'Cancelled: connection lost (worker_cancel_long_running_tasks_on_connection_loss)');
        this.abort(child);
        this.replace(child);
      }
    }
  }

  // Whole node dies (kill -9 of the main process; children get KILL too).
  // ref: CEL-KILL
  onDeath() {
    for (const child of this.children) {
      if (!child.task) continue;
      const job = child.task.req.msg.job;
      this.abort(child);
      if (this.acksLate) this.engine.jobLog(job, `${this.name} died mid-task; unacked, broker will redeliver`);
      else if (job.fate !== 'SUCCESS') this.engine.lose(job, `${this.name} died mid-task; it was acked before execution`);
    }
    this.closeBackends(this.hostLost ? 'host lost' : 'process exited', this.hostLost);
    for (const r of [...this.reserved, ...this.scheduled]) this.engine.jobLog(r.msg.job, `${this.name} died; reserved task is unacked, broker will redeliver`);
    for (const r of this.scheduled) r.timer.cancel();
    this.reserved = [];
    this.scheduled = [];
    this.publisher.dropCalls();
  }

  // A task stops wherever it is: running (the downstream call is abandoned) or writing its state.
  abort(child) {
    const t = child.task;
    if (t.phase === 'running') {
      t.timer.cancel();
      this.sim.downstream.active--;
    }
    child.task = null;
  }

  closeBackends(reason, vanish = false) {
    for (const b of [this.backend, ...this.children.map((ch) => ch.backend)]) b?.close(reason, { vanish });
  }

  kill() {
    if (this.process === 'dead') return;
    super.kill();
    this.publisher.closeAll('client process exited');
  }

  crashHost() {
    if (this.process === 'dead') return;
    this.hostLost = true;
    super.crashHost();
    this.hostLost = false;
    this.publisher.vanishAll('host lost');
  }

  restart() {
    if (this.process !== 'dead' || this.removed) return;
    this.startPool();
    this.backend = new ResultBackend(this, 'main');
    super.restart();
  }

  // ref: CEL-WARM-SHUTDOWN. With restart, a process manager starts the same node again
  // once it has exited (like systemctl restart). ref: A31
  warmShutdown({ restart = false } = {}) {
    if (this.shutdown || this.process !== 'running') return;
    this.shutdown = 'warm';
    this.restartInPlace = restart;
    this.engine.log('info', `${this.name}: warm shutdown, finishing executing tasks`);
    // stop consuming first, so no new deliveries arrive while tasks finish (ref: A33, RMQ-CANCEL)
    if (this.connected) for (const q of this.queues) this.conn.send('client', { type: 'cancel', queue: q });
    if (this.children.every((ch) => !ch.task)) this.exit('warm shutdown complete');
  }

  // ref: CEL-COLD-SHUTDOWN, A7
  coldShutdown() {
    if (this.process !== 'running') return;
    this.engine.log('warn', `${this.name}: cold shutdown, terminating executing tasks`);
    this.onDeath();
    this.exit('cold shutdown');
  }

  // A normal exit runs Python's atexit handlers, which write --statedb. ref: CEL-STATEDB
  exit(reason) {
    this.saveRevoked();
    this.process = 'dead';
    this.conn?.close('client', { reason });
    this.publisher.closeAll(reason);
    this.closeBackends(reason);
    if (this.restartInPlace) {
      this.restartInPlace = false;
      this.shutdown = null;
      this.engine.after(1, () => this.restart());
      return;
    }
    this.removed = true;
    this.sim.removeWorker(this);
  }

  status() {
    if (this.shutdown === 'warm' && this.process === 'running') return 'warm shutdown';
    return super.status();
  }
}
