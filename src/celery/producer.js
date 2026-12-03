// A Celery client process (your web app) calling apply_async. Each call borrows a
// connection from kombu's pool, publishes a protocol-2 task message, and returns: at once
// without publisher confirms, or when the broker's confirm arrives with confirm_publish.

import { AmqpClient, tickHeartbeat } from '../amqp/client.js';

// ref: CEL-PUBLISH-RETRY (default task_publish_retry_policy)
export const RETRY_POLICY = { maxRetries: 3, intervalStart: 0, intervalStep: 0.2, intervalMax: 1 };

const TASK_NAME = 'app.tasks.process';
const CONNECT_TIMEOUT = 5; // ref: KOMBU-CONNECT-TIMEOUT

function uuid(engine) {
  const hex = (n) => Array.from({ length: n }, () => Math.floor(engine.random() * 16).toString(16)).join('');
  const variant = '89ab'[Math.floor(engine.random() * 4)];
  return `${hex(8)}-${hex(4)}-4${hex(3)}-${variant}${hex(3)}-${hex(12)}`;
}

export class CeleryProducer extends AmqpClient {
  constructor(sim, name) {
    super(sim, 'producer', name);
    this.pool = []; // { conn, call, seq, confirms }
    this.waiting = []; // calls blocked acquiring a pool connection
    this.retrying = new Set(); // calls sleeping before a publish retry
    this.acc = sim.engine.random();
    this.nextSlot = 1;
    this.lastErrorLog = -Infinity;
    this.stats = { calls: 0, returned: 0, confirmed: 0, retries: 0, errors: 0, opened: 0 };
    this.engine.onTick((dt) => this.tick(dt));
  }

  get poolLimit() {
    return this.sim.cfg.poolLimit;
  }

  get inUse() {
    return this.pool.filter((e) => e.call).length;
  }

  // ref: KOMBU-LAZY (nothing is opened until the first publish)
  connect() {}

  tick(dt) {
    for (const e of this.pool) if (e.conn) tickHeartbeat(this.engine, e.conn, 'client', 0); // ref: A11
    if (this.process !== 'running') return;
    const n = this.sim.producers.length;
    if (!n) return;
    this.acc += ((this.sim.cfg.publishRate * this.sim.rateMultiplier) / n) * dt * (0.4 + this.engine.random() * 1.2);
    while (this.acc >= 1) {
      this.acc -= 1;
      this.applyAsync();
    }
  }

  applyAsync() {
    const engine = this.engine;
    const c = this.sim.cfg;
    const job = engine.newJob(this.name);
    engine.count('produced');
    this.stats.calls++;
    job.poison = engine.chance(c.poisonRate) ? c.poisonKind : null;
    const id = uuid(engine);
    // ref: CEL-PROTOCOL-V2, CEL-SERIALIZER, CEL-DELIVERY-MODE, RMQ-DELIVERY-MODE
    job.message = {
      properties: { correlation_id: id, content_type: 'application/json', content_encoding: 'utf-8', delivery_mode: c.persistent ? 2 : 1 },
      headers: {
        lang: 'py', task: TASK_NAME, id, root_id: null, parent_id: null, group: null,
        eta: null, expires: null, retries: 0, timelimit: [null, null],
        argsrepr: `(${job.id},)`, kwargsrepr: '{}', origin: this.name,
      },
      body: `[[${job.id}], {}, {"callbacks": null, "errbacks": null, "chain": null, "chord": null}]`,
    };
    job.inSender = c.confirms;
    const call = { job, retries: 0, entry: null, state: 'acquiring', start: engine.time };
    engine.jobLog(job, `apply_async('${TASK_NAME}') id ${id.slice(0, 8)}…`);
    this.acquire(call);
    return job;
  }

  // ref: CEL-POOL
  acquire(call) {
    let entry = this.pool.find((e) => !e.call && e.conn?.open.client);
    if (!entry && (this.poolLimit === 0 || this.pool.length < this.poolLimit)) {
      entry = { conn: null, call: null, seq: 0, confirms: false };
      this.pool.push(entry);
    }
    if (!entry) {
      call.state = 'blocked';
      this.waiting.push(call);
      this.engine.jobLog(call.job, `Blocked: all ${this.poolLimit} pool connections in use`);
      return;
    }
    entry.call = call;
    this.send(entry);
  }

  // The call keeps its pool slot until it returns or raises, reconnecting it for retries.
  // ref: KOMBU-ENSURE
  send(entry) {
    if (entry.conn?.open.client || this.connectSlot(entry)) this.publish(entry);
  }

  // ref: KOMBU-LAZY, KOMBU-CONNECT-TIMEOUT, A13
  connectSlot(entry) {
    const call = entry.call;
    const conn = this.sim.network.connect(this, this.sim.broker);
    if (!conn && this.partitioned) {
      // no reply at all: the attempt waits for the connect timeout
      call.state = 'connecting';
      this.engine.after(CONNECT_TIMEOUT, () => {
        if (!call.dead && entry.call === call) this.connectionError(entry, `connect timed out after ${CONNECT_TIMEOUT}s`);
      });
      return false;
    }
    if (!conn) {
      this.connectionError(entry, 'connection refused');
      return false;
    }
    conn.heartbeat = 0; // ref: CEL-CLIENT-NO-HEARTBEAT, A11
    conn.label = `${this.name} pool#${this.nextSlot++}`;
    entry.conn = conn;
    entry.seq = 0;
    entry.confirms = this.sim.cfg.confirms;
    // ref: KOMBU-CONFIRM-PUBLISH
    if (entry.confirms) conn.send('client', { type: 'confirm.select' });
    this.stats.opened++;
    return true;
  }

  publish(entry) {
    const engine = this.engine;
    const call = entry.call;
    const job = call.job;
    const persistent = job.message.properties.delivery_mode === 2;
    entry.seq++;
    call.state = entry.confirms ? 'awaiting confirm' : 'publishing';
    entry.conn.send('client', {
      type: 'publish', exchange: '', routingKey: 'tasks', // ref: AMQP-DEFAULT-EXCHANGE, CEL-DEFAULT-ROUTING
      msg: { id: job.id, job, persistent },
      // ref: RMQ-PUBLISH-INTERRUPTION
      onDrop: () => engine.lose(job, 'publish was on the wire when the connection died'),
    });
    engine.jobLog(job, `Published on ${entry.conn.label} (${persistent ? 'persistent' : 'transient'}${entry.confirms ? ', waiting for confirm' : ''})`);
    // Without confirms the publish is a socket write: the call returns and frees the connection.
    if (!entry.confirms) {
      this.finish(call, 'apply_async returned (no confirm requested)');
      this.release(entry);
    }
  }

  onFrame(conn, f) {
    if (f.type !== 'confirm') return;
    const entry = this.pool.find((e) => e.conn === conn);
    if (!entry?.call || f.seq !== entry.seq) return;
    const call = entry.call;
    this.stats.confirmed++;
    this.finish(call, `Confirmed: apply_async returned after ${(this.engine.time - call.start).toFixed(2)}s`);
    this.release(entry);
  }

  finish(call, msg) {
    call.state = 'done';
    call.job.inSender = false;
    this.stats.returned++;
    this.engine.jobLog(call.job, msg);
  }

  release(entry) {
    entry.call = null;
    // ref: CEL-POOL (limit 0: no pool, a connection per use)
    if (this.poolLimit === 0 || !entry.conn?.open.client) {
      this.pool = this.pool.filter((e) => e !== entry);
      entry.conn?.close('client', { reason: 'pool disabled, connection closed after use' });
    }
    const next = this.waiting.shift();
    if (next) this.acquire(next);
  }

  // ref: CEL-PUBLISH-RETRY, KOMBU-ENSURE
  connectionError(entry, reason) {
    const p = RETRY_POLICY;
    const call = entry.call;
    if (!this.sim.cfg.publishRetry || call.retries >= p.maxRetries) {
      this.fail(call, reason);
      this.release(entry);
      return;
    }
    const wait = Math.min(p.intervalStart + p.intervalStep * call.retries, p.intervalMax);
    call.retries++;
    this.stats.retries++;
    call.state = 'retry wait';
    this.retrying.add(call);
    this.engine.jobLog(call.job, `${reason}: publish retry ${call.retries}/${p.maxRetries} in ${wait.toFixed(1)}s`);
    this.engine.after(wait, () => {
      this.retrying.delete(call);
      if (!call.dead && entry.call === call) this.send(entry);
    });
  }

  // ref: CEL-PUBLISH-ERROR
  fail(call, reason) {
    const job = call.job;
    call.state = 'failed';
    job.inSender = false;
    job.fate = 'publish failed';
    this.stats.errors++;
    this.engine.count('publishFailed');
    this.engine.jobLog(job, `apply_async raised OperationalError (${reason}) after ${call.retries} retries: the app sees an error`);
    if (this.engine.time - this.lastErrorLog > 2) {
      this.lastErrorLog = this.engine.time;
      this.engine.log('error', `${this.name}: apply_async raised OperationalError (${reason})`);
    }
  }

  onConnectionClosed(conn, reason) {
    const entry = this.pool.find((e) => e.conn === conn);
    if (!entry) return;
    entry.conn = null;
    if (this.process !== 'running') return;
    this.engine.log('warn', `${conn.label}: connection closed (${reason})`);
    if (entry.call) this.connectionError(entry, `connection lost while waiting for confirm (${reason})`);
    else this.release(entry);
  }

  // The request threads die with the process.
  onDeath() {
    const calls = [...this.pool.map((e) => e.call).filter(Boolean), ...this.waiting];
    for (const call of calls) {
      call.dead = true;
      call.job.inSender = false;
      if (call.state === 'awaiting confirm') this.engine.jobLog(call.job, `${this.name} died waiting for the confirm: the task may or may not be queued`);
      else this.engine.lose(call.job, `${this.name} died before apply_async sent the task`);
    }
    this.pool = this.pool.filter((e) => e.conn);
    for (const e of this.pool) e.call = null;
    this.waiting = [];
    this.retrying.clear();
  }

  kill() {
    if (this.process === 'dead') return;
    this.engine.log('error', `${this.name}: process killed`);
    this.die();
    for (const e of [...this.pool]) e.conn.close('client', { reason: 'client process exited' });
  }

  crashHost() {
    if (this.process === 'dead') return;
    this.engine.log('error', `${this.name}: host lost`);
    this.die();
    for (const e of [...this.pool]) e.conn.vanish('client', 'host lost');
  }

  // Scaling down: the replica is shut down and never restarted.
  stop() {
    this.removed = true;
    this.process = 'dead';
    this.onDeath();
    for (const e of [...this.pool]) e.conn.close('client', { reason: 'replica stopped' });
  }

  status() {
    if (this.process === 'dead') return super.status();
    if (this.waiting.length) return `${this.waiting.length} blocked on pool`;
    if (this.retrying.size) return `retrying ${this.retrying.size}`;
    return 'running';
  }
}
