// A Celery client process (your web app) calling apply_async. Each call borrows a
// connection from kombu's pool, publishes a protocol-2 task message, and returns: at once
// without publisher confirms, or when the broker's confirm arrives with confirm_publish.

import { AmqpClient } from '../amqp/client.js';
import { ProducerPool, uuid } from './pool.js';
import { ResultConsumer } from './backend.js';
import { PROCESS, REPORT, routeFor, priorityFor } from './routing.js';
import { ownSettings } from '../core/settings.js';

export { RETRY_POLICY } from './pool.js';

// ref: CEL-PROTOCOL-V2, CEL-SERIALIZER, CEL-DELIVERY-MODE, RMQ-DELIVERY-MODE, CEL-PRIORITY
// eta and expires are absolute sim times here (ISO 8601 UTC on the wire).
export function taskMessage(job, { id, origin, persistent, retries = 0, eta = null, expires = null, priority = null }) {
  return {
    properties: {
      correlation_id: id, content_type: 'application/json', content_encoding: 'utf-8', delivery_mode: persistent ? 2 : 1,
      ...(priority != null ? { priority } : {}),
    },
    headers: {
      lang: 'py', task: job.task ?? PROCESS, id, root_id: null, parent_id: null, group: null,
      eta, expires, retries, timelimit: [null, null],
      argsrepr: `(${job.id},)`, kwargsrepr: '{}', origin,
    },
    body: `[[${job.id}], {}, {"callbacks": null, "errbacks": null, "chain": null, "chord": null}]`,
  };
}

// Celery app settings each app replica has its own copy of.
export const PRODUCER_SETTINGS = [
  'persistent', 'confirms', 'publishRetry', 'poolLimit', 'countdown', 'expires', 'resultGet', 'getDelay', 'getTimeout',
  'reportShare', 'processPriority', 'reportPriority', 'poisonRate', 'poisonKind', 'reportRoute',
];

export class CeleryProducer extends AmqpClient {
  constructor(sim, name, kind = 'producer', from = undefined) {
    super(sim, kind, name);
    this.cfg = ownSettings(sim, PRODUCER_SETTINGS, from);
    this.publisher = new ProducerPool(this);
    this.stats = this.publisher.stats;
    this.stats.calls = 0;
    this.results = new ResultConsumer(this);
    this.acc = sim.engine.random();
    this.engine.onTick((dt) => this.tick(dt), this);
  }

  get pool() {
    return this.publisher.slots;
  }

  get waiting() {
    return this.publisher.waiting;
  }

  get retrying() {
    return this.publisher.retrying;
  }

  get poolLimit() {
    return this.publisher.limit;
  }

  get inUse() {
    return this.publisher.inUse;
  }

  // ref: KOMBU-LAZY (nothing is opened until the first publish)
  connect() {}

  tick(dt) {
    this.publisher.tick();
    if (this.process !== 'running') return;
    const n = this.sim.producers.length;
    if (!n) return;
    this.acc += ((this.sim.cfg.publishRate * this.sim.rateMultiplier) / n) * dt * (0.4 + this.engine.random() * 1.2);
    while (this.acc >= 1) {
      this.acc -= 1;
      this.applyAsync();
    }
  }

  // ref: CEL-ETA, CEL-EXPIRES (countdown and expires are seconds from now)
  // Without a task name the app picks one: a report with probability reportShare.
  applyAsync(task = null, { countdown = this.cfg.countdown, expires = this.cfg.expires } = {}) {
    const engine = this.engine;
    const c = this.cfg;
    const job = engine.newJob(this.name);
    job.task = task ?? (c.reportShare > 0 && engine.chance(c.reportShare) ? REPORT : PROCESS);
    if (job.task === REPORT) job.shape = 'round';
    engine.count('produced');
    this.stats.calls++;
    job.poison = engine.chance(c.poisonRate) ? c.poisonKind : null;
    const id = uuid(engine);
    const now = engine.time;
    const message = taskMessage(job, {
      id, origin: this.name, persistent: c.persistent,
      eta: countdown > 0 ? now + countdown : null,
      expires: expires > 0 ? now + expires : null,
      priority: priorityFor(c, job.task),
    });
    const route = routeFor(c, job.task);
    engine.jobLog(job, `apply_async('${job.task}') id ${id.slice(0, 8)}… → queue '${route.queue}'${countdown > 0 ? ` countdown=${countdown}` : ''}${expires > 0 ? ` expires=${expires}` : ''}${message.properties.priority != null ? ` priority=${message.properties.priority}` : ''}`);
    this.publisher.send(job, message, route, { onReturn: () => this.afterReturn(job) });
    return job;
  }

  // App behaviour: the request then waits for the result, at once or after a delay.
  // ref: CEL-GET
  afterReturn(job) {
    const c = this.cfg;
    if (c.resultGet !== 'get') return;
    const results = this.results;
    this.engine.after(c.getDelay, () => {
      if (this.process === 'running' && results === this.results) results.get(job);
    });
  }

  onDeath() {
    this.publisher.dropCalls();
    this.results.dropAll();
  }

  kill() {
    if (this.process === 'dead') return;
    this.engine.log('error', `${this.name}: process killed`);
    this.die();
    this.publisher.closeAll('client process exited');
    this.results.close('client process exited');
  }

  crashHost() {
    if (this.process === 'dead') return;
    this.engine.log('error', `${this.name}: host lost`);
    this.die();
    this.publisher.vanishAll('host lost');
    this.results.close('host lost', { vanish: true });
  }

  restart() {
    if (this.process !== 'dead' || this.removed) return;
    this.results = new ResultConsumer(this);
    super.restart();
  }

  // Scaling down: the replica is shut down and never restarted.
  stop() {
    this.removed = true;
    this.process = 'dead';
    this.onDeath();
    this.publisher.closeAll('replica stopped');
    this.results.close('replica stopped');
  }

  status() {
    if (this.process === 'dead') return super.status();
    if (this.waiting.length) return `${this.waiting.length} blocked on pool`;
    if (this.retrying.size) return `retrying ${this.retrying.size}`;
    if (this.results.waiting.size) return `${this.results.waiting.size} in get()`;
    return 'running';
  }
}
