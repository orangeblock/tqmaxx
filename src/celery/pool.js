// kombu's producer connection pool as used by apply_async (and Task.retry, which is
// apply_async from inside a task). Owned by an app process or by a worker.

import { tickHeartbeat } from '../amqp/client.js';
import { declareFrame } from './routing.js';

// ref: CEL-PUBLISH-RETRY (default task_publish_retry_policy)
export const RETRY_POLICY = { maxRetries: 3, intervalStart: 0, intervalStep: 0.2, intervalMax: 1 };
const CONNECT_TIMEOUT = 5; // ref: KOMBU-CONNECT-TIMEOUT

export function uuid(engine) {
  const hex = (n) => Array.from({ length: n }, () => Math.floor(engine.random() * 16).toString(16)).join('');
  const variant = '89ab'[Math.floor(engine.random() * 4)];
  return `${hex(8)}-${hex(4)}-4${hex(3)}-${variant}${hex(3)}-${hex(12)}`;
}

export class ProducerPool {
  // owner: { sim, engine, id, name } and a `partitioned` getter
  constructor(owner) {
    this.owner = owner;
    this.sim = owner.sim;
    this.engine = owner.engine;
    this.slots = []; // { conn, call, seq, confirms }
    this.waiting = []; // calls blocked acquiring a slot
    this.retrying = new Set(); // calls sleeping before a publish retry
    this.nextSlot = 1;
    this.lastErrorLog = -Infinity;
    this.stats = { returned: 0, confirmed: 0, retries: 0, errors: 0, opened: 0 };
    // Pool connections are drawn and isolated as the owner, but their frames come here.
    this.client = {
      id: owner.id, kind: 'producer', name: owner.name,
      onFrame: (conn, f) => this.onFrame(conn, f),
      onConnectionClosed: (conn, reason) => this.onConnectionClosed(conn, reason),
    };
  }

  get limit() {
    return this.owner.cfg.poolLimit;
  }

  get inUse() {
    return this.slots.filter((e) => e.call).length;
  }

  tick() {
    for (const e of this.slots) if (e.conn) tickHeartbeat(this.engine, e.conn, 'client', 0); // ref: A11
  }

  // Publish `message` for `job` along `route` ({ queue, exchange, routingKey }).
  // hooks.onReturn(call) / hooks.onFail(call, reason) are optional.
  send(job, message, route, hooks = {}) {
    job.message = message;
    job.inSender = this.owner.cfg.confirms;
    const call = { job, message, route, hooks, retries: 0, state: 'acquiring', start: this.engine.time };
    this.acquire(call);
    return call;
  }

  // ref: CEL-POOL
  acquire(call) {
    let entry = this.slots.find((e) => !e.call && e.conn?.open.client);
    if (!entry && (this.limit === 0 || this.slots.length < this.limit)) {
      entry = { conn: null, call: null, seq: 0, confirms: false };
      this.slots.push(entry);
    }
    if (!entry) {
      call.state = 'blocked';
      this.waiting.push(call);
      this.engine.jobLog(call.job, `Blocked: all ${this.limit} pool connections of ${this.owner.name} in use`);
      return;
    }
    entry.call = call;
    this.sendOn(entry);
  }

  // The call keeps its slot until it returns or raises, reconnecting it for retries.
  // ref: KOMBU-ENSURE
  sendOn(entry) {
    if (entry.conn?.open.client || this.connectSlot(entry)) this.publish(entry);
  }

  // ref: KOMBU-LAZY, KOMBU-CONNECT-TIMEOUT, A13
  connectSlot(entry) {
    const call = entry.call;
    const conn = this.sim.network.connect(this.client, this.sim.broker);
    if (!conn && this.owner.partitioned) {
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
    conn.label = `${this.owner.name} pool#${this.nextSlot++}`;
    entry.conn = conn;
    entry.seq = 0;
    entry.confirms = this.owner.cfg.confirms;
    // ref: KOMBU-CONFIRM-PUBLISH
    if (entry.confirms) conn.send('client', { type: 'confirm.select' });
    this.stats.opened++;
    return true;
  }

  publish(entry) {
    const engine = this.engine;
    const call = entry.call;
    const { job, message, route } = call;
    const persistent = message.properties.delivery_mode === 2;
    // the target queue is declared once per connection before the first publish to it (ref: A26)
    entry.conn.declared ??= new Set();
    if (!entry.conn.declared.has(route.queue)) {
      entry.conn.declared.add(route.queue);
      entry.conn.send('client', declareFrame(this.owner.cfg, route.queue));
    }
    entry.seq++;
    call.state = entry.confirms ? 'awaiting confirm' : 'publishing';
    entry.conn.send('client', {
      type: 'publish', exchange: route.exchange, routingKey: route.routingKey, // ref: CEL-DEFAULT-ROUTING, CEL-TASK-ROUTES
      msg: { id: job.id, job, persistent, headers: message.headers, priority: message.properties.priority },
      // ref: RMQ-PUBLISH-INTERRUPTION
      onDrop: () => engine.lose(job, 'publish was on the wire when the connection died'),
    });
    engine.jobLog(job, `Published to exchange '${route.exchange}' key '${route.routingKey}' on ${entry.conn.label} (${persistent ? 'persistent' : 'transient'}${entry.confirms ? ', waiting for confirm' : ''})`);
    // Without confirms the publish is a socket write: the call returns and frees the connection.
    if (!entry.confirms) {
      this.finish(call, 'apply_async returned (no confirm requested)');
      this.release(entry);
    }
  }

  onFrame(conn, f) {
    if (f.type !== 'confirm' && f.type !== 'nack') return;
    const entry = this.slots.find((e) => e.conn === conn);
    if (!entry?.call || f.seq !== entry.seq) return;
    const call = entry.call;
    // ref: RMQ-MAXLENGTH, A28 (a nack is raised to the caller, not retried)
    if (f.type === 'nack') {
      this.fail(call, 'the queue refused it', 'MessageNacked');
      this.release(entry);
      return;
    }
    this.stats.confirmed++;
    this.finish(call, `Confirmed: apply_async returned after ${(this.engine.time - call.start).toFixed(2)}s`);
    this.release(entry);
  }

  finish(call, msg) {
    call.state = 'done';
    call.job.inSender = false;
    this.stats.returned++;
    this.engine.jobLog(call.job, msg);
    call.hooks.onReturn?.(call);
  }

  release(entry) {
    entry.call = null;
    // ref: CEL-POOL (limit 0: no pool, a connection per use)
    if (this.limit === 0 || !entry.conn?.open.client) {
      this.slots = this.slots.filter((e) => e !== entry);
      entry.conn?.close('client', { reason: 'pool disabled, connection closed after use' });
    }
    const next = this.waiting.shift();
    if (next) this.acquire(next);
  }

  // ref: CEL-PUBLISH-RETRY, KOMBU-ENSURE
  connectionError(entry, reason) {
    const p = RETRY_POLICY;
    const call = entry.call;
    if (!this.owner.cfg.publishRetry || call.retries >= p.maxRetries) {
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
      if (!call.dead && entry.call === call) this.sendOn(entry);
    });
  }

  // ref: CEL-PUBLISH-ERROR
  fail(call, reason, exc = 'OperationalError') {
    const job = call.job;
    call.state = 'failed';
    job.inSender = false;
    this.stats.errors++;
    this.engine.count('publishFailed');
    this.engine.jobLog(job, `apply_async raised ${exc} (${reason}) after ${call.retries} retries`);
    if (this.engine.time - this.lastErrorLog > 2) {
      this.lastErrorLog = this.engine.time;
      this.engine.log('error', `${this.owner.name}: apply_async raised ${exc} (${reason})`);
    }
    if (call.hooks.onFail) call.hooks.onFail(call, reason);
    else job.fate = 'publish failed';
  }

  onConnectionClosed(conn, reason) {
    const entry = this.slots.find((e) => e.conn === conn);
    if (!entry) return;
    entry.conn = null;
    if (this.owner.process !== 'running') return;
    this.engine.log('warn', `${conn.label}: connection closed (${reason})`);
    if (entry.call) this.connectionError(entry, `connection lost while waiting for confirm (${reason})`);
    else this.release(entry);
  }

  // The calling threads die with the process.
  dropCalls() {
    const calls = [...this.slots.map((e) => e.call).filter(Boolean), ...this.waiting];
    for (const call of calls) {
      call.dead = true;
      call.job.inSender = false;
      if (call.state === 'awaiting confirm') this.engine.jobLog(call.job, `${this.owner.name} died waiting for the confirm: the task may or may not be queued`);
      else this.engine.lose(call.job, `${this.owner.name} died before the task message was sent`);
    }
    this.slots = this.slots.filter((e) => e.conn);
    for (const e of this.slots) e.call = null;
    this.waiting = [];
    this.retrying.clear();
  }

  closeAll(reason) {
    for (const e of [...this.slots]) e.conn?.close('client', { reason });
  }

  vanishAll(reason) {
    for (const e of [...this.slots]) e.conn?.vanish('client', reason);
  }
}
