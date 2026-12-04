// A single RabbitMQ 4.4 node: durable exchanges (direct, topic, fanout) and durable classic
// queues with optional priorities, length limits, message TTL and dead-lettering.
// Speaks a subset of AMQP 0-9-1 as frames over core/network.

import { tickHeartbeat, heartbeatOf } from '../amqp/client.js';

const FLUSH_INTERVAL = 0.25; // ref: A4

// ref: RMQ-TOPIC (words split on dots; * is exactly one word, # is zero or more)
export function topicMatch(pattern, key) {
  const p = pattern.split('.'), k = key.split('.');
  const m = (i, j) => {
    if (i === p.length) return j === k.length;
    if (p[i] === '#') return m(i + 1, j) || (j < k.length && m(i, j + 1));
    return j < k.length && (p[i] === '*' || p[i] === k[j]) && m(i + 1, j + 1);
  };
  return m(0, 0);
}

const sameArgs = (a, b) => JSON.stringify(a ?? {}) === JSON.stringify(b ?? {});

export class RabbitNode {
  constructor(sim, name = 'rabbit@node1') {
    this.sim = sim;
    this.engine = sim.engine;
    this.kind = 'rabbitmq';
    this.name = name;
    this.id = `rabbitmq:${name}`;
    this.up = true;
    this.conns = new Set();
    this.pendingFlush = [];
    this.exchanges = new Map(); // name -> { name, type, bindings: [{ queue, key }] }
    this.queues = new Map();
    this.stats = { published: 0, delivered: 0, acked: 0, requeued: 0, discarded: 0, unroutable: 0, deadLettered: 0, expired: 0, dropped: 0, nacked: 0 };

    this.engine.onTick(() => {
      if (!this.up) return;
      for (const conn of this.conns) tickHeartbeat(this.engine, conn, 'server', heartbeatOf(conn, this.sim.cfg));
      for (const q of this.queues.values()) {
        this.expire(q);
        this.dispatch(q);
      }
    });
    this.engine.every(FLUSH_INTERVAL, () => this.flush());
  }

  // ---------- topology ----------

  // ref: RMQ-NO-TRANSIENT-QUEUES (only durable queues are offered)
  // args: { maxPriority }; queues marked dlq are left out of the task-queue policy.
  declareQueue(name, args = {}, { dlq = false } = {}) {
    const q = this.queues.get(name);
    if (q) {
      // ref: RMQ-QUEUE-EQUIVALENCE
      if (args !== null && !sameArgs(q.args, args)) return `PRECONDITION_FAILED - inequivalent arg for queue '${name}'`;
      return null;
    }
    this.queues.set(name, { name, args: args ?? {}, dlq, durable: true, type: 'classic', ready: [], consumers: [], rr: 0, nextPos: 0, recovered: [] });
    this.engine.log('info', `queue '${name}' declared${args?.maxPriority ? ` (x-max-priority ${args.maxPriority})` : ''}`);
    return null;
  }

  declareExchange(name, type = 'direct') {
    if (name === '' || this.exchanges.has(name)) return;
    this.exchanges.set(name, { name, type, bindings: [] });
  }

  bind(exchange, queue, key) {
    const ex = this.exchanges.get(exchange);
    if (!ex || ex.bindings.some((b) => b.queue === queue && b.key === key)) return;
    ex.bindings.push({ queue, key });
  }

  // ref: AMQP-DEFAULT-EXCHANGE, RMQ-EXCHANGE-TYPES, RMQ-TOPIC
  route(exchange, key) {
    if (exchange === '') return this.queues.has(key) ? [this.queues.get(key)] : [];
    const ex = this.exchanges.get(exchange);
    if (!ex) return null;
    const match = { direct: (b) => b.key === key, fanout: () => true, topic: (b) => topicMatch(b.key, key) }[ex.type];
    const names = new Set(ex.bindings.filter(match).map((b) => b.queue));
    return [...names].map((n) => this.queues.get(n)).filter(Boolean);
  }

  // Set up by an operator, not by Celery: a fanout exchange 'dlx' and its queue 'dead-letters'.
  // Task queues use it only while the dead-letter policy is on. ref: RMQ-DLX, A29
  declareDeadLettering() {
    this.declareExchange('dlx', 'fanout');
    this.declareQueue('dead-letters', {}, { dlq: true });
    this.bind('dlx', 'dead-letters', '');
  }

  // Policy on the task queues (not on dead-letter queues). ref: RMQ-POLICY
  policy(q) {
    const c = this.sim.cfg;
    if (q.dlq) return {};
    return {
      maxLength: c.queueMaxLength || 0,
      overflow: c.queueOverflow || 'drop-head',
      ttl: c.queueMessageTtl || 0,
      dlx: c.deadLetter ? 'dlx' : null,
    };
  }

  accepting() {
    return this.up;
  }

  onAccept(conn) {
    // one channel per connection; delivery tags are per channel (ref: RMQ-DELIVERY-TAGS)
    conn.chan = { nextTag: 1, unacked: new Map(), confirms: false, publishSeq: 0 };
    this.conns.add(conn);
  }

  onFrame(conn, f) {
    switch (f.type) {
      case 'heartbeat':
        return;
      case 'confirm.select':
        conn.chan.confirms = true;
        return;
      case 'declare':
        return this.declare(conn, f);
      case 'publish':
        return this.publish(conn, f);
      case 'consume':
        return this.consume(conn, f);
      case 'cancel':
        return this.cancel(conn, f.queue);
      // basic.qos updates the limit of the channel's existing consumers (ref: RMQ-PREFETCH, CEL-ETA-PREFETCH, A27)
      case 'qos':
        for (const q of this.queues.values()) {
          for (const c of q.consumers) if (c.conn === conn) c.prefetch = f.prefetch;
          this.dispatch(q);
        }
        return;
      case 'ack':
        return this.settle(conn, f.tag, 'ack');
      case 'reject':
        return this.settle(conn, f.tag, f.requeue ? 'requeue' : 'discard');
    }
  }

  // queue.declare / exchange.declare / queue.bind, in that order. A failed declare is a channel error.
  declare(conn, f) {
    for (const e of f.exchanges ?? []) this.declareExchange(e.name, e.type);
    for (const q of f.queues ?? []) {
      const err = this.declareQueue(q.name, q.args);
      if (err) {
        this.engine.log('error', `${conn.label ?? conn.client.name}: ${err}; channel closed`);
        conn.close('server', { reason: err });
        return;
      }
    }
    for (const b of f.bindings ?? []) this.bind(b.exchange, b.queue, b.key);
  }

  // One consumer per queue on the channel, each with the full prefetch count.
  // ref: RMQ-PREFETCH, A27
  consume(conn, f) {
    for (const name of f.queues ?? [f.queue]) {
      const q = this.queues.get(name);
      if (!q || q.consumers.some((c) => c.conn === conn)) continue;
      q.consumers.push({ conn, client: conn.client, queue: q, prefetch: f.prefetch, autoAck: f.autoAck, unacked: 0 });
      this.engine.log('info', `${conn.client.name} consuming from '${q.name}' (prefetch ${f.prefetch || 'unlimited'}, ${f.autoAck ? 'auto' : 'manual'} ack)`);
    }
  }

  // basic.cancel: no more deliveries from this queue to the channel. Deliveries already sent
  // stay unacked on the channel; they are neither requeued nor discarded. ref: RMQ-CANCEL
  cancel(conn, name) {
    const q = this.queues.get(name);
    if (!q) return;
    q.consumers = q.consumers.filter((c) => c.conn !== conn);
    q.rr = 0;
    this.engine.log('info', `${conn.client.name} stopped consuming from '${q.name}'`);
  }

  // ---------- publishing and queue limits ----------

  publish(conn, f) {
    const seq = ++conn.chan.publishSeq;
    const targets = this.route(f.exchange, f.routingKey);
    const msg = { ...f.msg, exchange: f.exchange, routingKey: f.routingKey };
    if (!targets?.length) {
      // ref: AMQP-UNROUTABLE (mandatory=false: discarded)
      this.stats.unroutable++;
      this.engine.lose(msg.job, `unroutable (exchange '${f.exchange}', routing key '${f.routingKey}'), discarded`);
      this.confirm(conn, seq);
      return;
    }
    this.stats.published++;
    this.engine.count('published');
    const stored = [];
    let nack = false;
    targets.forEach((q, i) => {
      const copy = i === 0 ? msg : { ...msg };
      const r = this.enqueue(q, copy);
      if (r === 'rejected') nack = true;
      else stored.push(copy);
    });
    // ref: RMQ-MAXLENGTH (reject-publish: the publisher is nacked)
    if (nack) return this.nack(conn, seq);
    // ref: RMQ-CONFIRM-WHEN: persistent messages in a durable queue are confirmed after the disk write
    if (msg.persistent) this.pendingFlush.push({ msgs: stored, conn, seq });
    else this.confirm(conn, seq);
  }

  // Puts a message into a queue, applying the length limit. Returns 'rejected' when refused.
  // ref: RMQ-MAXLENGTH
  enqueue(q, msg, why = 'Enqueued') {
    const pol = this.policy(q);
    if (pol.maxLength > 0 && q.ready.length >= pol.maxLength) {
      if (pol.overflow === 'drop-head') {
        while (q.ready.length >= pol.maxLength) {
          const head = q.ready.shift();
          this.stats.dropped++;
          this.engine.count('dropped');
          this.deadLetter(q, head, 'maxlen');
        }
      } else {
        this.stats.nacked++;
        this.engine.count('refused');
        this.engine.jobLog(msg.job, `Refused by '${q.name}': x-max-length ${pol.maxLength} reached (${pol.overflow})`);
        if (pol.overflow === 'reject-publish-dlx') this.deadLetter(q, msg, 'maxlen');
        else this.engine.lose(msg.job, `refused by queue '${q.name}' (x-max-length, reject-publish)`);
        return 'rejected';
      }
    }
    msg.pos = q.nextPos++;
    msg.redelivered = false;
    msg.onDisk = false;
    msg.enqueuedAt = this.engine.time;
    this.insert(q, msg);
    this.engine.jobLog(msg.job, `${why} in '${q.name}' (${msg.persistent ? 'persistent' : 'transient'}${q.args.maxPriority ? `, priority ${this.priority(q, msg)}` : ''})`);
    return 'ok';
  }

  // ref: RMQ-PRIORITY (no priority = 0; above the maximum counts as the maximum)
  priority(q, msg) {
    const max = q.args.maxPriority || 0;
    return max ? Math.min(Math.max(msg.priority ?? 0, 0), max) : 0;
  }

  // Higher priority first; within a priority, original publish order (ref: RMQ-FIFO, RMQ-REQUEUE-POSITION).
  insert(q, msg) {
    const p = this.priority(q, msg);
    let i = q.ready.length;
    while (i > 0) {
      const o = q.ready[i - 1];
      const po = this.priority(q, o);
      if (po > p || (po === p && o.pos < msg.pos)) break;
      i--;
    }
    q.ready.splice(i, 0, msg);
  }

  // ref: RMQ-TTL (classic queues expire messages only when they reach the head; requeued ones keep their expiry)
  expire(q) {
    const ttl = this.policy(q).ttl;
    if (!ttl) return;
    while (q.ready.length && this.engine.time - q.ready[0].enqueuedAt >= ttl) {
      const msg = q.ready.shift();
      this.stats.expired++;
      this.engine.count('expired');
      this.deadLetter(q, msg, 'expired');
    }
  }

  // ref: RMQ-DLX
  deadLetter(q, msg, reason) {
    const dlx = this.policy(q).dlx;
    const targets = dlx ? this.route(dlx, msg.routingKey) : null;
    if (!targets?.length) {
      this.stats.discarded++;
      this.engine.count('discarded');
      const why = { expired: 'message TTL expired', maxlen: `dropped by x-max-length (${this.policy(q).overflow})`, rejected: 'rejected with requeue=false' }[reason];
      this.engine.lose(msg.job, `${why} in '${q.name}': discarded (${dlx ? `dead-letter exchange '${dlx}' missing` : 'no dead-letter exchange'})`);
      return;
    }
    const prev = msg.headers?.['x-death'] ?? [];
    const same = prev.find((d) => d.queue === q.name && d.reason === reason);
    const death = { queue: q.name, reason, count: (same?.count ?? 0) + 1, time: this.engine.time, exchange: msg.exchange, 'routing-keys': [msg.routingKey] };
    const headers = { ...msg.headers, 'x-death': [death, ...prev.filter((d) => d !== same)] };
    this.stats.deadLettered++;
    this.engine.count('deadLettered');
    const job = msg.job;
    if (job.fate !== 'SUCCESS') job.fate = 'dead-lettered';
    // republished without confirms: at-most-once (ref: RMQ-DLX)
    for (const t of targets) {
      const copy = { ...msg, headers, exchange: dlx };
      if (this.enqueue(t, copy, `Dead-lettered (${reason}) from '${q.name}' via '${dlx}', now`) === 'ok' && copy.persistent) this.pendingFlush.push({ msgs: [copy], conn: null });
    }
  }

  confirm(conn, seq) {
    if (conn?.chan.confirms) conn.send('server', { type: 'confirm', seq });
  }

  nack(conn, seq) {
    if (conn.chan.confirms) conn.send('server', { type: 'nack', seq });
  }

  flush() {
    if (!this.up) return;
    for (const { msgs, conn, seq } of this.pendingFlush) {
      for (const m of msgs) m.onDisk = true;
      this.confirm(conn, seq);
    }
    this.pendingFlush = [];
  }

  // ---------- delivery ----------

  // ref: RMQ-ROUND-ROBIN, RMQ-PREFETCH, RMQ-AUTOACK-NO-PREFETCH
  dispatch(q) {
    const hasCredit = (c) => c.conn.open.server && (c.autoAck || c.prefetch === 0 || c.unacked < c.prefetch);
    while (q.ready.length && q.consumers.length) {
      let picked = null;
      for (let i = 0; i < q.consumers.length; i++) {
        const c = q.consumers[(q.rr + i) % q.consumers.length];
        if (hasCredit(c)) {
          picked = c;
          q.rr = (q.rr + i + 1) % q.consumers.length;
          break;
        }
      }
      if (!picked) return;
      this.deliver(q, picked, q.ready.shift());
    }
  }

  deliver(q, consumer, msg) {
    const conn = consumer.conn;
    const tag = conn.chan.nextTag++;
    this.stats.delivered++;
    this.engine.count('delivered');
    const frame = { type: 'deliver', tag, msg, redelivered: msg.redelivered, queue: q.name };
    if (consumer.autoAck) {
      // ref: RMQ-ACK-MODES: delivered as soon as it is sent; lost if the connection dies first
      frame.onDrop = () => this.engine.lose(msg.job, 'auto-ack delivery never reached the consumer');
    } else {
      conn.chan.unacked.set(tag, { msg, q, consumer });
      consumer.unacked++;
    }
    this.engine.jobLog(msg.job, `Delivered from '${q.name}' to ${conn.client.name} (tag ${tag}${msg.redelivered ? ', redelivered' : ''})`);
    conn.send('server', frame);
  }

  settle(conn, tag, how) {
    const entry = conn.chan.unacked.get(tag);
    if (!entry) return;
    conn.chan.unacked.delete(tag);
    entry.consumer.unacked--;
    const { msg, q } = entry;
    if (how === 'ack') {
      this.stats.acked++;
      this.engine.jobLog(msg.job, 'Acked, removed from queue');
    } else if (how === 'requeue') {
      this.requeue(q, msg, 'rejected with requeue=true');
    } else {
      // ref: RMQ-NACK, RMQ-DLX (requeue=false: dead-lettered, or discarded without a DLX)
      this.deadLetter(q, msg, 'rejected');
    }
  }

  // ref: RMQ-REQUEUE-POSITION, RMQ-FIFO
  requeue(q, msg, reason) {
    msg.redelivered = true;
    this.insert(q, msg);
    this.stats.requeued++;
    this.engine.count('requeued');
    this.engine.jobLog(msg.job, `Requeued in '${q.name}' (${reason})`);
  }

  // ref: RMQ-AUTO-REQUEUE, A1
  onConnectionClosed(conn, reason) {
    this.conns.delete(conn);
    for (const q of this.queues.values()) q.consumers = q.consumers.filter((c) => c.conn !== conn);
    if (this.crashing) return;
    const n = conn.chan.unacked.size;
    for (const { msg, q } of conn.chan.unacked.values()) this.requeue(q, msg, `connection to ${conn.client.name} closed`);
    conn.chan.unacked.clear();
    // pooled producer connections come and go constantly; only log them when something was requeued
    if (n || conn.client.kind !== 'producer') this.engine.log(n ? 'warn' : 'info', `broker closed connection from ${conn.label ?? conn.client.name} (${reason})${n ? `: ${n} unacked requeued` : ''}`);
  }

  // Broker process dies. Its sockets close (ref: RMQ-NODE-CRASH-CLOSES); only persistent
  // messages already on disk survive (ref: RMQ-DURABILITY, RMQ-CONFIRM-GUARANTEE).
  crash() {
    if (!this.up) return;
    this.up = false;
    this.crashing = true;
    let lost = 0;
    for (const q of this.queues.values()) {
      const unacked = [...this.conns].flatMap((c) => [...c.chan.unacked.values()].filter((e) => e.q === q).map((e) => e.msg));
      const all = [...q.ready, ...unacked];
      const kept = [];
      for (const m of all) {
        if (m.persistent && m.onDisk) kept.push(m);
        else {
          lost++;
          this.engine.lose(m.job, m.persistent ? 'broker crashed before the message reached disk' : 'transient message, broker crashed');
        }
      }
      // ref: A2 (unacked survivors come back flagged as redelivered)
      for (const m of unacked) if (kept.includes(m)) m.redelivered = true;
      q.recovered = [];
      for (const m of kept) this.insert({ ...q, ready: q.recovered }, m);
      q.ready = [];
      q.consumers = [];
    }
    this.pendingFlush = [];
    for (const conn of [...this.conns]) {
      conn.chan.unacked.clear();
      conn.close('server', { reason: 'broker process exited' });
    }
    this.crashing = false;
    this.engine.log('error', `${this.name} crashed. ${lost} message(s) not on disk were lost`);
  }

  // Durable exchanges, queues and bindings survive; so do persistent messages on disk.
  start() {
    if (this.up) return;
    this.up = true;
    let n = 0;
    for (const q of this.queues.values()) {
      q.ready = q.recovered;
      q.recovered = [];
      n += q.ready.length;
    }
    this.engine.log('info', `${this.name} started; durable queues recovered ${n} persistent message(s)`);
  }

  get totalReady() {
    return [...this.queues.values()].reduce((a, q) => a + q.ready.length, 0);
  }

  get totalUnacked() {
    return [...this.conns].reduce((a, c) => a + c.chan.unacked.size, 0);
  }
}
