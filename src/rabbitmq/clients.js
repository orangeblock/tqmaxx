// Plain AMQP 0-9-1 publisher and consumer apps. The publisher stands in for the Celery
// producer until phase 3. The consumer is no longer in the stack (phase 2 replaced it with
// the Celery worker); tests use it to exercise raw AMQP semantics such as auto-ack.

import { AmqpClient } from '../amqp/client.js';

export class Publisher extends AmqpClient {
  constructor(sim, name) {
    super(sim, 'publisher', name);
    this.acc = sim.engine.random();
    this.seq = 0;
    this.unconfirmed = new Map();
    this.stats = { sent: 0, failed: 0, confirmed: 0, unconfirmedAtDisconnect: 0 };
    this.engine.onTick((dt) => this.produce(dt));
  }

  onConnected(conn) {
    conn.send('client', { type: 'declare', queues: [{ name: 'celery', args: null }] });
    this.seq = 0;
    this.unconfirmed.clear();
    if (this.sim.cfg.confirms) conn.send('client', { type: 'confirm.select' });
  }

  produce(dt) {
    if (this.process !== 'running') return;
    const pubs = this.sim.publishers.length;
    if (!pubs) return;
    this.acc += ((this.sim.cfg.publishRate * this.sim.rateMultiplier) / pubs) * dt * (0.4 + this.engine.random() * 1.2);
    while (this.acc >= 1) {
      this.acc -= 1;
      this.publish();
    }
  }

  publish() {
    const engine = this.engine;
    const job = engine.newJob(this.name);
    engine.count('produced');
    if (!this.connected) {
      // ref: RMQ-PUBLISH-WHEN-DOWN
      this.stats.failed++;
      engine.count('publishFailed');
      job.fate = 'publish failed';
      engine.jobLog(job, 'Publish FAILED: no connection (app sees an error)');
      return;
    }
    job.poison = engine.chance(this.sim.cfg.poisonRate) ? this.sim.cfg.poisonKind : null;
    const msg = { id: job.id, job, persistent: this.sim.cfg.persistent };
    const seq = ++this.seq;
    this.stats.sent++;
    if (this.sim.cfg.confirms) this.unconfirmed.set(seq, job);
    this.conn.send('client', {
      type: 'publish', exchange: '', routingKey: 'celery', msg, // ref: AMQP-DEFAULT-EXCHANGE
      // ref: RMQ-PUBLISH-INTERRUPTION: written to the socket but never reached the broker
      onDrop: () => engine.lose(job, 'publish was on the wire when the connection died'),
    });
    engine.jobLog(job, `Published (${msg.persistent ? 'persistent' : 'transient'}${this.sim.cfg.confirms ? `, confirm seq ${seq}` : ''})`);
  }

  onFrame(conn, f) {
    if (f.type !== 'confirm') return;
    const job = this.unconfirmed.get(f.seq);
    if (!job) return;
    this.unconfirmed.delete(f.seq);
    this.stats.confirmed++;
    this.engine.jobLog(job, 'Confirmed by broker');
  }

  // ref: RMQ-PUBLISH-INTERRUPTION: unconfirmed messages must be treated as undelivered
  onDisconnected() {
    const n = this.unconfirmed.size;
    if (!n) return;
    this.stats.unconfirmedAtDisconnect += n;
    for (const job of this.unconfirmed.values()) this.engine.jobLog(job, 'Connection lost before confirm: app cannot know if the broker has it');
    this.engine.log('warn', `${this.name}: ${n} publish(es) unconfirmed when the connection dropped`);
    this.unconfirmed.clear();
  }
}

export class Consumer extends AmqpClient {
  constructor(sim, name) {
    super(sim, 'consumer', name);
    this.buffer = [];
    this.current = null;
    this.draining = false;
    this.slowFactor = 1;
    this.stats = { ok: 0, errors: 0, ackFailed: 0 };
  }

  onConnected(conn) {
    const c = this.sim.cfg;
    this.autoAck = c.ackMode === 'auto';
    conn.send('client', { type: 'declare', queues: [{ name: 'celery', args: null }] });
    conn.send('client', { type: 'consume', queue: 'celery', prefetch: c.prefetch, autoAck: this.autoAck });
  }

  onFrame(conn, f) {
    if (f.type !== 'deliver') return;
    this.buffer.push({ tag: f.tag, msg: f.msg, conn, autoAck: this.autoAck, redelivered: f.redelivered });
    this.next();
  }

  next() {
    if (this.current || this.process !== 'running' || !this.buffer.length) return;
    const d = this.buffer.shift();
    const c = this.sim.cfg;
    const ds = this.sim.downstream;
    const job = d.msg.job;
    const work = this.engine.exp(c.taskTime) * this.slowFactor;
    const dur = work + ds.cfg().latency;
    const ok = !job.poison && !this.engine.chance(ds.cfg().errorRate) && !this.engine.chance(c.taskErrorRate);
    job.executions = (job.executions || 0) + 1;
    this.engine.jobLog(job, `Processing on ${this.name} (execution #${job.executions})`);
    ds.active++;
    this.current = { d, start: this.engine.time, end: this.engine.time + dur };
    this.current.timer = this.engine.after(dur, () => this.finish(ok));
  }

  finish(ok) {
    const { d } = this.current;
    const job = d.msg.job;
    const engine = this.engine;
    this.current = null;
    this.sim.downstream.active--;
    const channelOpen = d.conn === this.conn && this.connected;
    if (ok) {
      this.stats.ok++;
      job.completions++;
      job.fate = 'done';
      engine.count('completed');
      this.sim.latencies.push(engine.time - job.createdAt);
      if (job.completions > 1) {
        engine.count('duplicates');
        engine.jobLog(job, `DUPLICATE: processed ${job.completions} times`);
        engine.log('warn', `Job #${job.id} processed more than once`);
      }
      engine.jobLog(job, `Succeeded on ${this.name}`);
      if (!d.autoAck) this.sendSettle(d, channelOpen, { type: 'ack', tag: d.tag });
    } else {
      this.stats.errors++;
      engine.count('handlerErrors');
      engine.jobLog(job, `Handler raised on ${this.name}`);
      if (d.autoAck) {
        // ref: RMQ-ACK-MODES: the broker already forgot it
        engine.lose(job, 'handler failed but the message was auto-acked');
      } else {
        const policy = this.sim.cfg.onError;
        const frame = policy === 'ack' ? { type: 'ack', tag: d.tag } : { type: 'reject', tag: d.tag, requeue: policy === 'requeue' };
        if (policy === 'ack') engine.lose(job, 'handler failed and app acked anyway');
        this.sendSettle(d, channelOpen, frame);
      }
    }
    if (this.draining && !this.current) return this.exit();
    this.next();
  }

  sendSettle(d, channelOpen, frame) {
    if (channelOpen) {
      this.conn.send('client', frame);
      return;
    }
    // The delivery belonged to a channel that has closed; the broker has requeued it already.
    this.stats.ackFailed++;
    this.engine.count('ackFailed');
    this.engine.jobLog(d.msg.job, `Could not ${frame.type}: its channel is closed (broker requeued it)`);
  }

  // ref: A3
  onDisconnected(conn) {
    if (this.autoAck) return;
    const dropped = this.buffer.filter((d) => d.conn === conn);
    this.buffer = this.buffer.filter((d) => d.conn !== conn);
    for (const d of dropped) this.engine.jobLog(d.msg.job, `${this.name} dropped buffered delivery (channel closed)`);
  }

  onDeath() {
    const held = [...this.buffer, ...(this.current ? [this.current.d] : [])];
    if (this.current) {
      this.current.timer.cancel();
      this.sim.downstream.active--;
      this.current = null;
    }
    this.buffer = [];
    for (const d of held) {
      // ref: RMQ-ACK-MODES vs RMQ-AUTO-REQUEUE
      if (d.autoAck) this.engine.lose(d.msg.job, `${this.name} died holding an auto-acked message`);
      else this.engine.jobLog(d.msg.job, `${this.name} died before acking`);
    }
  }

  // Graceful stop: finish the current message, then close; the broker requeues
  // anything still prefetched (ref: RMQ-AUTO-REQUEUE).
  drain() {
    if (this.draining) return;
    this.draining = true;
    this.engine.log('info', `${this.name}: stopping after current message`);
    if (!this.current) this.exit();
  }

  exit() {
    this.removed = true;
    this.process = 'dead';
    this.conn?.close('client', { reason: 'graceful shutdown' });
    if (this.autoAck) for (const d of this.buffer) this.engine.lose(d.msg.job, `${this.name} exited holding an auto-acked message`);
    this.buffer = [];
    this.sim.removeConsumer?.(this);
  }
}

// The user's own dependency (database, HTTP API). Not part of the stack.
export class Downstream {
  constructor(sim) {
    this.sim = sim;
    this.kind = 'downstream';
    this.id = 'downstream';
    this.name = 'Downstream API';
    this.active = 0;
  }

  cfg() {
    return { latency: this.sim.cfg.downstreamLatency, errorRate: this.sim.cfg.downstreamErrorRate };
  }
}
