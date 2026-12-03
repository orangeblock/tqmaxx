// A single RabbitMQ 4.4 node with one durable classic queue, reached through the
// default exchange. Speaks a subset of AMQP 0-9-1 as frames over core/network.

import { tickHeartbeat, heartbeatOf } from '../amqp/client.js';

const FLUSH_INTERVAL = 0.25; // ref: A4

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
    // ref: RMQ-NO-TRANSIENT-QUEUES (only durable queues are offered)
    this.queues = new Map([['tasks', this.makeQueue('tasks')]]);
    this.stats = { published: 0, delivered: 0, acked: 0, requeued: 0, discarded: 0, unroutable: 0 };

    this.engine.onTick(() => {
      if (!this.up) return;
      for (const conn of this.conns) tickHeartbeat(this.engine, conn, 'server', heartbeatOf(conn, this.sim.cfg));
      for (const q of this.queues.values()) this.dispatch(q);
    });
    this.engine.every(FLUSH_INTERVAL, () => this.flush());
  }

  makeQueue(name) {
    return { name, durable: true, type: 'classic', ready: [], consumers: [], rr: 0, nextPos: 0, recovered: [] };
  }

  accepting() {
    return this.up;
  }

  onAccept(conn) {
    // one channel per connection in phase 1; delivery tags are per channel (ref: RMQ-DELIVERY-TAGS)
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
      case 'publish':
        return this.publish(conn, f);
      case 'consume': {
        const q = this.queues.get(f.queue);
        q.consumers.push({ conn, client: conn.client, prefetch: f.prefetch, autoAck: f.autoAck, unacked: 0 });
        this.engine.log('info', `${conn.client.name} consuming from '${q.name}' (prefetch ${f.prefetch || 'unlimited'}, ${f.autoAck ? 'auto' : 'manual'} ack)`);
        return;
      }
      // basic.qos on an open channel changes the limit for its consumers (ref: RMQ-PREFETCH, CEL-ETA-PREFETCH)
      case 'qos':
        for (const q of this.queues.values()) {
          const c = q.consumers.find((x) => x.conn === conn);
          if (!c) continue;
          c.prefetch = f.prefetch;
          this.dispatch(q);
        }
        return;
      case 'ack':
        return this.settle(conn, f.tag, 'ack');
      case 'reject':
        return this.settle(conn, f.tag, f.requeue ? 'requeue' : 'discard');
    }
  }

  publish(conn, f) {
    const seq = ++conn.chan.publishSeq;
    // ref: AMQP-DEFAULT-EXCHANGE: '' is a direct exchange bound to every queue by its name
    const q = f.exchange === '' ? this.queues.get(f.routingKey) : null;
    if (!q) {
      // ref: AMQP-UNROUTABLE (mandatory=false: discarded)
      this.stats.unroutable++;
      this.engine.lose(f.msg.job, `unroutable (routing key '${f.routingKey}'), discarded`);
      this.confirm(conn, seq);
      return;
    }
    const msg = f.msg;
    msg.pos = q.nextPos++;
    msg.redelivered = false;
    msg.onDisk = false;
    q.ready.push(msg);
    this.stats.published++;
    this.engine.count('published');
    this.engine.jobLog(msg.job, `Enqueued in '${q.name}' (${msg.persistent ? 'persistent' : 'transient'})`);
    // ref: RMQ-CONFIRM-WHEN: persistent messages in a durable queue are confirmed after the disk write
    if (msg.persistent) this.pendingFlush.push({ msg, conn, seq });
    else this.confirm(conn, seq);
  }

  confirm(conn, seq) {
    if (conn.chan.confirms) conn.send('server', { type: 'confirm', seq });
  }

  flush() {
    if (!this.up) return;
    for (const { msg, conn, seq } of this.pendingFlush) {
      msg.onDisk = true;
      this.confirm(conn, seq);
    }
    this.pendingFlush = [];
  }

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
    this.engine.jobLog(msg.job, `Delivered to ${conn.client.name} (tag ${tag}${msg.redelivered ? ', redelivered' : ''})`);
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
      // ref: RMQ-NACK (requeue=false and no dead-letter exchange: discarded)
      this.stats.discarded++;
      this.engine.lose(msg.job, 'rejected with requeue=false and no DLX: discarded');
    }
  }

  // ref: RMQ-REQUEUE-POSITION, RMQ-FIFO
  requeue(q, msg, reason) {
    msg.redelivered = true;
    let i = q.ready.length;
    while (i > 0 && q.ready[i - 1].pos > msg.pos) i--;
    q.ready.splice(i, 0, msg);
    this.stats.requeued++;
    this.engine.count('requeued');
    this.engine.jobLog(msg.job, `Requeued (${reason})`);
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
      q.recovered = kept.sort((a, b) => a.pos - b.pos);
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

  start() {
    if (this.up) return;
    this.up = true;
    let n = 0;
    for (const q of this.queues.values()) {
      q.ready = q.recovered;
      q.recovered = [];
      n += q.ready.length;
    }
    this.engine.log('info', `${this.name} started; durable queue recovered ${n} persistent message(s)`);
  }

  get totalReady() {
    return [...this.queues.values()].reduce((a, q) => a + q.ready.length, 0);
  }

  get totalUnacked() {
    return [...this.conns].reduce((a, c) => a + c.chan.unacked.size, 0);
  }
}
