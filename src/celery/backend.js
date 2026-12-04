// Celery's Redis result backend, as used by a worker process (writing task states) and by
// your app (AsyncResult.get). Each state is a key "celery-task-meta-<task id>" holding
// the task's meta, written with a TTL of result_expires and published on a channel of
// the same name for callers waiting in get().

import { RedisConn } from '../redis/client.js';

// ref: CEL-REDIS-RETRY-POLICY, A21
export const BACKEND_RETRY = { maxRetries: 20, intervalStart: 0, intervalStep: 1, intervalMax: 1 };
export const READY_STATES = ['SUCCESS', 'FAILURE', 'REVOKED']; // ref: CEL-GET
const PREFIX = 'celery-task-meta-'; // ref: CEL-RESULT-KEY
export const metaKey = (id) => PREFIX + id;

export const taskId = (job) => job.message?.headers.id;

// What the worker writes for a state, given the result settings.
// ref: CEL-IGNORE-RESULT, CEL-TRACK-STARTED, CEL-STATES (PENDING is never written)
export function records(cfg, state) {
  if (state === 'STARTED' && !cfg.trackStarted) return false;
  if (!cfg.ignoreResult) return true;
  return cfg.storeErrorsEvenIfIgnored && (state === 'FAILURE' || state === 'REVOKED');
}

// The result fields of a stored meta (result_extended off).
function meta(job, state, detail, now) {
  const done = READY_STATES.includes(state);
  const exc = (type, msg) => ({ exc_type: type, exc_message: [msg], exc_module: 'builtins' });
  const result = {
    SUCCESS: { processed: job.id },
    FAILURE: exc(detail?.exc ?? 'RuntimeError', detail?.msg ?? 'task raised'),
    RETRY: exc('Retry', detail?.msg ?? 'Retry in ...'),
    REVOKED: exc('TaskRevokedError', detail?.msg ?? 'expired'),
    STARTED: { pid: detail?.pid ?? null, hostname: detail?.hostname ?? null },
  }[state] ?? null;
  return {
    status: state, result,
    traceback: state === 'FAILURE' ? 'Traceback (most recent call last): ...' : null,
    children: [], date_done: done ? now : null, task_id: taskId(job),
    job, // not part of the stored value: lets the view link the key to its message
  };
}

// One process's backend: one Redis connection, connection errors retried by the retry policy.
export class ResultBackend {
  constructor(owner, label) {
    this.owner = owner;
    this.sim = owner.sim;
    this.engine = owner.engine;
    this.redis = new RedisConn(owner, label);
    this.busy = 0;
  }

  // ref: CEL-REDIS-RETRY-POLICY, A21
  ensure(ops, job, onOk, onFail, retries = 0) {
    if (this.dead) return;
    this.busy++;
    this.redis.call(ops, (err, res) => {
      this.busy--;
      if (this.dead) return;
      if (!err) return onOk(res);
      const p = BACKEND_RETRY;
      if (retries >= p.maxRetries) return onFail(err);
      const wait = Math.min(p.intervalStart + p.intervalStep * retries, p.intervalMax);
      if (job) this.engine.jobLog(job, `${this.owner.name}: ${err}. Connection to Redis lost: retry ${retries + 1}/${p.maxRetries} in ${wait}s`);
      this.busy++;
      this.engine.after(wait, () => {
        this.busy--;
        this.ensure(ops, job, onOk, onFail, retries + 1);
      });
    }, job);
  }

  // SET with EX result_expires, then PUBLISH on the key's channel, as one pipeline.
  // ref: A20, CEL-RESULT-EXPIRES, REDIS-SET-EX
  store(job, state, detail, onOk = () => {}, onFail = () => {}) {
    const key = metaKey(taskId(job));
    const m = meta(job, state, detail, this.engine.time);
    const ttl = this.sim.cfg.resultExpires;
    this.ensure([['SET', key, m, ttl], ['PUBLISH', key, m]], job, () => {
      this.engine.count('resultsStored');
      this.engine.jobLog(job, `Result backend: ${state} stored in Redis by ${this.redis.label}${ttl > 0 ? ` (expires in ${ttl}s)` : ''}`);
      onOk();
    }, onFail);
  }

  close(reason, opts) {
    this.dead = true;
    this.redis.close(reason, opts);
  }
}

// AsyncResult.get() for the calls an app process makes. Uses its own pub/sub connection
// plus a command connection, as the Redis backend does not poll.
// ref: CEL-GET, A20, A21
export class ResultConsumer {
  constructor(owner) {
    this.owner = owner;
    this.sim = owner.sim;
    this.engine = owner.engine;
    this.cmd = new ResultBackend(owner, 'results');
    this.sub = new RedisConn(owner, 'pubsub');
    this.sub.onMessage = (channel, value) => this.onMessage(channel, value);
    this.sub.onClosed = () => this.resubscribe();
    this.waiting = new Map(); // task id -> { job, id, start, state, timer }
    this.stats = { calls: 0, ok: 0, raised: 0, timeouts: 0, errors: 0, none: 0 };
  }

  // Blocks the calling request until the task is ready, the timeout passes, or the backend fails.
  get(job) {
    const id = taskId(job);
    const engine = this.engine;
    this.stats.calls++;
    // ref: CEL-GET (with Task.ignore_result, get() returns None without waiting)
    if (this.sim.cfg.ignoreResult) {
      this.stats.none++;
      engine.jobLog(job, `${this.owner.name}: AsyncResult.get() returned None at once (ignore_result)`);
      return;
    }
    const timeout = this.owner.cfg.getTimeout;
    const w = { job, id, start: engine.time, state: 'PENDING' };
    if (timeout > 0) w.timer = engine.after(timeout, () => this.timedOut(w));
    this.waiting.set(id, w);
    engine.jobLog(job, `${this.owner.name}: AsyncResult.get(${timeout > 0 ? `timeout=${timeout}` : ''}) waiting`);
    this.subscribe([w]);
  }

  // SUBSCRIBE first, then read the keys, so a state written in between is not missed.
  // ref: A20, REDIS-PUBSUB
  subscribe(ws, retries = 0) {
    if (this.dead) return;
    ws = ws.filter((w) => this.waiting.get(w.id) === w);
    if (!ws.length) return;
    this.sub.call([['SUBSCRIBE', ...ws.map((w) => metaKey(w.id))]], (err) => {
      if (this.dead) return;
      if (err) {
        const p = BACKEND_RETRY;
        if (retries >= p.maxRetries) return ws.forEach((w) => this.fail(w, err));
        const wait = Math.min(p.intervalStart + p.intervalStep * retries, p.intervalMax);
        this.engine.after(wait, () => this.subscribe(ws, retries + 1));
        return;
      }
      this.cmd.ensure(ws.map((w) => ['GET', metaKey(w.id)]), null, (values) => {
        ws.forEach((w, i) => { if (values[i]) this.update(w, values[i]); });
      }, (e) => ws.forEach((w) => this.fail(w, e)));
    });
  }

  // ref: A20 (after a reconnect every pending get() subscribes and reads its key again)
  resubscribe() {
    if (this.dead || !this.waiting.size) return;
    this.engine.log('warn', `${this.owner.name}: result pub/sub connection lost; resubscribing ${this.waiting.size} get() call(s)`);
    this.subscribe([...this.waiting.values()]);
  }

  onMessage(channel, value) {
    const w = this.waiting.get(channel.slice(metaKey('').length));
    if (w) this.update(w, value);
  }

  update(w, m) {
    if (this.waiting.get(w.id) !== w) return;
    w.state = m.status;
    if (!READY_STATES.includes(m.status)) return;
    const took = (this.engine.time - w.start).toFixed(1);
    if (m.status === 'SUCCESS') {
      this.stats.ok++;
      this.engine.count('getOk');
      this.engine.jobLog(w.job, `${this.owner.name}: get() returned the result after ${took}s`);
    } else {
      // ref: CEL-GET (propagate=True re-raises FAILURE and REVOKED)
      this.stats.raised++;
      this.engine.jobLog(w.job, `${this.owner.name}: get() raised ${m.result?.exc_type ?? m.status} after ${took}s`);
    }
    this.done(w);
  }

  timedOut(w) {
    if (this.waiting.get(w.id) !== w) return;
    this.stats.timeouts++;
    this.engine.count('getTimeout');
    this.engine.jobLog(w.job, `${this.owner.name}: get() raised TimeoutError after ${this.owner.cfg.getTimeout}s (state still ${w.state})`);
    this.done(w);
  }

  fail(w, err) {
    if (this.waiting.get(w.id) !== w) return;
    this.stats.errors++;
    this.engine.count('getError');
    this.engine.jobLog(w.job, `${this.owner.name}: get() raised ${err} (retry limit exceeded)`);
    this.done(w);
  }

  done(w) {
    w.timer?.cancel();
    this.waiting.delete(w.id);
    if (this.sub.open) this.sub.call([['UNSUBSCRIBE', metaKey(w.id)]], () => {});
  }

  // The calling threads die with the process.
  dropAll() {
    for (const w of this.waiting.values()) w.timer?.cancel();
    this.waiting.clear();
  }

  close(reason, opts) {
    this.dead = true;
    this.dropAll();
    this.cmd.close(reason, opts);
    this.sub.close(reason, opts);
  }
}
