// Stack preset: Celery 5.7 + RabbitMQ 4.4 + Redis 8 (see docs/PLAN.md).
// Phase 1 implements the RabbitMQ node with plain AMQP clients standing in for the
// Celery producer and worker. The Redis result backend arrives in phase 5.

import { RabbitNode } from '../rabbitmq/node.js';
import { Publisher, Consumer, Downstream } from '../rabbitmq/clients.js';
import { rate } from '../core/sim.js';

const defaults = {
  publisherCount: 2,
  publishRate: 2, // tasks/s across all publishers
  persistent: true,
  confirms: true,
  poisonRate: 0,
  consumerCount: 3,
  prefetch: 5,
  ackMode: 'manual',
  onError: 'requeue',
  taskTime: 0.8,
  taskErrorRate: 0.02,
  heartbeat: 60, // ref: RMQ-HEARTBEAT (server default)
  reconnectInterval: 5,
  restartDelay: 10,
  latency: 0.35,
  downstreamLatency: 0.2,
  downstreamErrorRate: 0,
};

function build(sim) {
  const c = sim.cfg;
  sim.broker = new RabbitNode(sim);
  sim.downstream = new Downstream(sim);
  sim.publishers = [];
  sim.consumers = [];
  let pubN = 0, conN = 0;

  sim.addPublisher = () => {
    const p = new Publisher(sim, `publisher-${++pubN}`);
    sim.publishers.push(p);
    p.connect();
  };
  sim.addConsumer = () => {
    const w = new Consumer(sim, `consumer-${++conN}`);
    sim.consumers.push(w);
    w.connect();
  };
  sim.removeConsumer = (w) => {
    sim.consumers = sim.consumers.filter((x) => x !== w);
    sim.engine.log('info', `${w.name} exited`);
  };
  sim.setConsumerCount = (n) => {
    const active = sim.consumers.filter((w) => !w.draining);
    for (let i = active.length; i < n; i++) sim.addConsumer();
    active.slice(n).forEach((w) => w.drain());
  };
  sim.setPublisherCount = (n) => {
    for (let i = sim.publishers.length; i < n; i++) sim.addPublisher();
    for (const p of sim.publishers.slice(n)) {
      p.removed = true;
      p.process = 'dead';
      p.conn?.close('client', { reason: 'publisher stopped' });
    }
    sim.publishers = sim.publishers.slice(0, n);
  };
  sim.spike = (mult, seconds) => {
    sim.rateMultiplier = mult;
    sim.engine.log('warn', `Traffic x${mult} for ${seconds}s`);
    sim.engine.after(seconds, () => {
      sim.rateMultiplier = 1;
      sim.engine.log('info', 'Traffic back to normal');
    });
  };

  for (let i = 0; i < c.publisherCount; i++) sim.addPublisher();
  for (let i = 0; i < c.consumerCount; i++) sim.addConsumer();
}

const at = (sim, t, fn) => sim.engine.after(t, fn);

const scenarios = [
  {
    id: 'steady',
    name: 'Steady state',
    watch: 'Two publishers send persistent messages through the default exchange into the durable queue "tasks". The broker pushes them round-robin to three consumers, each holding up to 5 unacked messages (prefetch). A consumer acks after processing, and the broker deletes the message. Watch the heartbeat dots on each connection.',
    refs: ['AMQP-DEFAULT-EXCHANGE', 'RMQ-ROUND-ROBIN', 'RMQ-PREFETCH', 'RMQ-ACK-MODES', 'RMQ-HEARTBEAT'],
  },
  {
    id: 'kill-manual',
    name: 'Consumer killed (manual ack)',
    watch: 'consumer-1 is killed at t=8s. The kernel closes its socket, so the broker learns at once and requeues every unacked delivery, both the one being processed and the prefetched ones. They return to their original queue position with redelivered=true and go to the other consumers. Nothing is lost; the interrupted message is processed again.',
    cfg: { restartDelay: 15 },
    refs: ['OS-EXIT-CLOSES-FDS', 'RMQ-AUTO-REQUEUE', 'RMQ-REQUEUE-POSITION'],
    setup: (sim) => at(sim, 8, () => sim.consumers[0]?.kill()),
  },
  {
    id: 'kill-auto',
    name: 'Consumer killed (auto ack)',
    watch: 'Consumers use automatic acknowledgement. Prefetch does not limit auto-ack deliveries, so during the spike (t=3s) the broker pushes the backlog straight into consumer memory. When consumer-1 is killed at t=10s, everything it held is gone. The broker forgot those messages the moment it sent them.',
    cfg: { ackMode: 'auto', restartDelay: 15 },
    refs: ['RMQ-ACK-MODES', 'RMQ-AUTOACK-NO-PREFETCH'],
    setup: (sim) => {
      at(sim, 3, () => sim.spike(3, 10));
      at(sim, 10, () => sim.consumers[0]?.kill());
    },
  },
  {
    id: 'host-lost',
    name: 'Consumer host lost',
    watch: 'consumer-1\'s machine loses power at t=8s. No FIN is sent, so the broker cannot tell yet: its deliveries stay unacked and stuck. After 10s without any traffic (two missed heartbeats at the 10s timeout used here) the broker closes the connection and requeues them. With the 60s server default the wait is 6x longer; with heartbeats disabled the OS would take about 11 minutes.',
    cfg: { heartbeat: 10, restartDelay: 30 },
    refs: ['RMQ-HEARTBEAT', 'RMQ-HEARTBEAT-DISABLED', 'RMQ-AUTO-REQUEUE'],
    setup: (sim) => at(sim, 8, () => sim.consumers[0]?.crashHost()),
  },
  {
    id: 'partition',
    name: 'Network partition -> duplicates',
    watch: 'consumer-1 is cut off from the broker at t=8s for 20s, but the process keeps running. It finishes the messages it already has, and its acks sit in the stalled TCP stream. After the 10s heartbeat timeout both sides close the connection. The broker requeues the "unacked" messages, other consumers process them again, and the stalled acks are discarded when the partition heals. The result is duplicate processing (magenta). AMQP gives at-least-once delivery, so handlers must be idempotent.',
    cfg: { heartbeat: 10, taskTime: 1.5 },
    refs: ['RMQ-HEARTBEAT', 'RMQ-AUTO-REQUEUE', 'A5'],
    setup: (sim) => {
      at(sim, 8, () => sim.consumers[0]?.setPartitioned(true));
      at(sim, 28, () => sim.consumers[0]?.setPartitioned(false));
    },
  },
  {
    id: 'broker-crash',
    name: 'Broker crash (persistent + confirms)',
    watch: 'A backlog builds, then the node crashes at t=12s and restarts at t=22s. Persistent messages already flushed to disk survive in the durable queue. Messages accepted in the last flush window (~0.25s) are lost, but they were never confirmed, so a careful publisher knows to resend them. While the node is down, publishes fail immediately.',
    cfg: { publishRate: 4 },
    refs: ['RMQ-DURABILITY', 'RMQ-CONFIRM-WHEN', 'RMQ-CONFIRM-GUARANTEE', 'RMQ-PUBLISH-WHEN-DOWN', 'A2'],
    setup: (sim) => {
      at(sim, 12, () => sim.broker.crash());
      at(sim, 22, () => sim.broker.start());
    },
  },
  {
    id: 'broker-crash-transient',
    name: 'Broker crash (transient messages)',
    watch: 'Same crash, but messages are published as transient (delivery_mode 1). The queue is durable, yet every queued message is discarded on restart. Queue durability and message persistence are separate settings.',
    cfg: { publishRate: 4, persistent: false },
    refs: ['RMQ-DURABILITY', 'RMQ-DELIVERY-MODE'],
    setup: (sim) => {
      at(sim, 12, () => sim.broker.crash());
      at(sim, 22, () => sim.broker.start());
    },
  },
  {
    id: 'prefetch',
    name: 'Prefetch hoarding',
    watch: 'consumer-1 is 8x slower, but with prefetch 20 it is still handed a full share of messages, which wait in its buffer while the other consumers sit idle. Set prefetch to 1 (it applies when a consumer reconnects: use "Restart consumers") and the slow consumer only holds the message it is working on.',
    cfg: { prefetch: 20, publishRate: 1.5 },
    refs: ['RMQ-PREFETCH', 'RMQ-ROUND-ROBIN'],
    setup: (sim) => { sim.consumers[0].slowFactor = 8; },
  },
  {
    id: 'poison',
    name: 'Poison messages requeue loop',
    watch: '5% of messages always make the handler fail. The app rejects with requeue=true, so the broker puts each one back at its original position (near the head) and redelivers it immediately, forever, burning consumer time. Switch "on handler error" to reject without requeue and they are discarded instead (no dead-letter exchange yet). Quorum queues add a delivery limit (phase 7).',
    cfg: { poisonRate: 0.05, taskErrorRate: 0 },
    refs: ['RMQ-NACK', 'RMQ-REQUEUE-POSITION'],
  },
  {
    id: 'spike',
    name: 'Traffic spike',
    watch: 'At t=5s traffic jumps x4 for 25s, beyond what three single-threaded consumers can handle. The backlog grows in the queue and drains after the spike. Try adding consumers during the spike.',
    refs: ['RMQ-FIFO'],
    setup: (sim) => at(sim, 5, () => sim.spike(4, 25)),
  },
];

const knobs = [
  { group: 'Publishers' },
  { label: 'Publishers', min: 0, max: 6, step: 1, get: (s) => s.publishers.length, set: (s, v) => s.setPublisherCount(v) },
  { key: 'publishRate', label: 'Publish rate (msg/s)', min: 0, max: 20, step: 0.5 },
  { key: 'persistent', label: 'Persistent messages (delivery_mode 2)', bool: true, ref: 'RMQ-DELIVERY-MODE' },
  { key: 'confirms', label: 'Publisher confirms (on reconnect)', bool: true, ref: 'RMQ-CONFIRM-WHEN' },
  { key: 'poisonRate', label: 'Poison message rate', min: 0, max: 0.5, step: 0.01, pct: true },
  { group: 'Broker' },
  { key: 'heartbeat', label: 'Heartbeat timeout (s, 0 = off)', min: 0, max: 120, step: 1, ref: 'RMQ-HEARTBEAT' },
  { group: 'Consumers' },
  { label: 'Consumers', min: 0, max: 10, step: 1, get: (s) => s.consumers.filter((w) => !w.draining).length, set: (s, v) => s.setConsumerCount(v) },
  { key: 'prefetch', label: 'Prefetch (0 = unlimited; on reconnect)', min: 0, max: 50, step: 1, ref: 'RMQ-PREFETCH' },
  { key: 'ackMode', label: 'Ack mode (on reconnect)', options: [['manual', 'manual ack'], ['auto', 'automatic ack']], ref: 'RMQ-ACK-MODES' },
  { key: 'onError', label: 'On handler error (app)', options: [['requeue', 'reject, requeue=true'], ['discard', 'reject, requeue=false'], ['ack', 'ack anyway']], ref: 'RMQ-NACK' },
  { key: 'taskTime', label: 'Mean work time (s)', min: 0.1, max: 10, step: 0.1 },
  { key: 'taskErrorRate', label: 'Handler error rate', min: 0, max: 1, step: 0.01, pct: true },
  { key: 'restartDelay', label: 'Supervisor restart delay (s, 0 = never)', min: 0, max: 60, step: 1 },
  { key: 'reconnectInterval', label: 'Reconnect interval (s, app)', min: 1, max: 30, step: 1, ref: 'RMQ-CLIENT-RECOVERY' },
  { group: 'Environment' },
  { key: 'latency', label: 'Network latency (s, visual)', min: 0.1, max: 2, step: 0.05, ref: 'A5' },
  { key: 'downstreamLatency', label: 'Downstream latency (s)', min: 0, max: 10, step: 0.1 },
  { key: 'downstreamErrorRate', label: 'Downstream error rate', min: 0, max: 1, step: 0.01, pct: true },
];

const toggle = (on, a, b) => (on ? a : b);

const inspect = {
  rabbitmq: (b, sim) => {
    const q = b.queues.get('tasks');
    return {
      title: `RabbitMQ ${b.name}`,
      explain: 'The broker node. Publishes arrive at the default exchange (a direct exchange named ""), which routes them to the queue whose name equals the routing key. The queue is durable and classic. Messages wait in "ready" until a consumer with free prefetch capacity gets one. They stay "unacked" until the consumer acks, and the broker requeues them if that consumer\'s connection closes first.',
      refs: ['AMQP-DEFAULT-EXCHANGE', 'RMQ-DURABILITY', 'RMQ-PREFETCH', 'RMQ-AUTO-REQUEUE', 'RMQ-CONFIRM-WHEN', 'RMQ-CONSUMER-TIMEOUT', 'A4'],
      rows: [
        ['Status', b.up ? 'running' : '<b class="bad">DOWN</b>'],
        ['Version', '4.4 (modelled)'],
        ['Queue', "tasks · durable · classic"],
        ['Ready', b.up ? q.ready.length : `${q.recovered.length} on disk`],
        ['Unacked', b.totalUnacked],
        ['Consumers', q.consumers.length],
        ['Connections', b.conns.size],
        ['Awaiting disk flush', b.pendingFlush.length],
        ['Published / delivered', `${b.stats.published} / ${b.stats.delivered}`],
        ['Acked / requeued / discarded', `${b.stats.acked} / ${b.stats.requeued} / ${b.stats.discarded}`],
      ],
      actions: [['Crash node', () => b.crash()], ['Start node', () => b.start()]],
    };
  },
  publisher: (p) => ({
    title: p.name,
    explain: 'An application process publishing with a plain AMQP client (phase 3 replaces this with Celery\'s apply_async). With confirms on, the broker acks each publish once it is safely queued; anything unconfirmed when the connection drops has an unknown fate.',
    refs: ['RMQ-PUBLISH-WHEN-DOWN', 'RMQ-PUBLISH-INTERRUPTION', 'RMQ-CONFIRM-WHEN', 'RMQ-CLIENT-RECOVERY'],
    rows: [
      ['Status', p.status()],
      ['Sent', p.stats.sent],
      ['Failed (no connection)', p.stats.failed],
      ['Confirmed', p.stats.confirmed],
      ['Awaiting confirm', p.unconfirmed.size],
      ['Unconfirmed at disconnect', p.stats.unconfirmedAtDisconnect],
    ],
    actions: [['Kill process', () => p.kill()], ['Host lost', () => p.crashHost()], [toggle(p.partitioned, 'Heal partition', 'Partition'), () => p.setPartitioned(!p.partitioned)]],
  }),
  consumer: (w, sim) => ({
    title: w.name,
    explain: 'A single-threaded consumer app (phase 2 replaces this with a Celery worker and its prefork pool). The broker pushes up to "prefetch" unacked messages into its buffer. It processes one at a time, calling the downstream API, then acks or rejects.',
    refs: ['RMQ-PREFETCH', 'RMQ-ACK-MODES', 'RMQ-NACK', 'OS-EXIT-CLOSES-FDS', 'RMQ-HEARTBEAT', 'A3'],
    rows: [
      ['Status', w.status()],
      ['Ack mode', w.autoAck ? 'automatic' : 'manual'],
      ['Prefetch', sim.cfg.prefetch || 'unlimited'],
      ['Buffered', w.buffer.length],
      ['Processing', w.current ? `#${w.current.d.msg.job.id}` : 'idle'],
      ['Succeeded / errors', `${w.stats.ok} / ${w.stats.errors}`],
      ['Acks impossible (channel gone)', w.stats.ackFailed],
    ],
    jobs: [...(w.current ? [w.current.d] : []), ...w.buffer].map((d) => d.msg.job),
    knobs: [['Slowdown factor', 'slowFactor', 1, 10, 0.5, (v) => `x${v}`]],
    actions: [
      ['Kill process', () => w.kill()],
      ['Host lost', () => w.crashHost()],
      [toggle(w.partitioned, 'Heal partition', 'Partition'), () => w.setPartitioned(!w.partitioned)],
      ['Stop gracefully', () => w.drain()],
    ],
  }),
  downstream: (d, sim) => ({
    title: 'Downstream API',
    explain: 'Your own dependency (database, HTTP API) that the handler calls. It is not part of the stack; it is here to create slow or failing work.',
    refs: [],
    rows: [['Active calls', d.active], ['Latency', `${sim.cfg.downstreamLatency.toFixed(1)}s`], ['Error rate', `${Math.round(sim.cfg.downstreamErrorRate * 100)}%`]],
    actions: [
      ['Outage (90% errors)', () => { sim.cfg.downstreamErrorRate = 0.9; sim.engine.log('error', 'Downstream outage'); }],
      ['Slow (+3s)', () => { sim.cfg.downstreamLatency += 3; sim.engine.log('warn', 'Downstream slowed'); }],
      ['Heal', () => { sim.cfg.downstreamErrorRate = 0; sim.cfg.downstreamLatency = defaults.downstreamLatency; sim.engine.log('info', 'Downstream healthy'); }],
    ],
  }),
};

export const stack = {
  id: 'celery-rabbitmq-redis',
  name: 'Celery + RabbitMQ + Redis',
  phase: 'Phase 1: RabbitMQ core with plain AMQP clients. Celery worker/producer and Redis backend come in later phases.',
  defaults,
  build,
  scenarios,
  knobs,
  inspect,
  globalActions: [['Restart consumers', (sim) => sim.consumers.forEach((w) => { w.conn?.close('client', { reason: 'app restart' }); })]],
  layout: (sim) => [
    { w: 0.15, items: sim.publishers },
    { w: 0.43, items: [sim.broker] },
    { w: 0.26, items: sim.consumers },
    { w: 0.16, items: [sim.downstream] },
  ],
  sample(sim, now, last) {
    return {
      ready: sim.broker.up ? sim.broker.totalReady : 0,
      unacked: sim.broker.totalUnacked,
      buffered: sim.consumers.reduce((a, w) => a + w.buffer.length, 0),
      published: rate(now, last, 'published'),
      completed: rate(now, last, 'completed'),
      requeued: rate(now, last, 'requeued'),
      lost: rate(now, last, 'lost') + rate(now, last, 'publishFailed'),
    };
  },
  charts: [
    { title: 'Messages', lines: [['ready', '#cbd5e1', 'ready'], ['unacked', '#f5b942', 'unacked'], ['buffered', '#a78bfa', 'in consumer buffers']] },
    { title: 'Per second', lines: [['published', '#4ea1ff', 'published'], ['completed', '#2dd4bf', 'completed'], ['requeued', '#ff8a3d', 'requeued'], ['lost', '#ef4444', 'lost + failed publish']] },
  ],
  headline(sim) {
    const c = sim.engine.counts;
    const lat = sim.latencies.slice(-30);
    const avg = lat.length ? lat.reduce((a, b) => a + b, 0) / lat.length : 0;
    return [
      ['sim time', `${sim.time.toFixed(0)}s`],
      ['produced', c.produced || 0],
      ['completed', c.completed || 0, 'good'],
      ['ready', sim.broker.up ? sim.broker.totalReady : '-'],
      ['unacked', sim.broker.totalUnacked],
      ['requeued', c.requeued || 0, c.requeued ? 'warn' : ''],
      ['publish failed', c.publishFailed || 0, c.publishFailed ? 'bad' : ''],
      ['lost', c.lost || 0, c.lost ? 'bad' : ''],
      ['duplicates', c.duplicates || 0, c.duplicates ? 'dup' : ''],
      ['latency', `${avg.toFixed(1)}s`],
    ];
  },
};
