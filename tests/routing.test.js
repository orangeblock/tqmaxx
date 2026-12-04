// Phase 6: exchanges, task routing, worker -Q, priorities, max length, TTL, dead lettering.

import test from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, queue } from './helpers.js';
import { topicMatch } from '../src/rabbitmq/node.js';
import { metaKey } from '../src/celery/backend.js';

function setup(cfg = {}, workers = 1) {
  const sim = quietSim({ concurrency: 2, prefetchMultiplier: 1, taskTime: 0, downstreamLatency: 0.5, ...cfg });
  for (let i = 0; i < workers; i++) sim.addWorker();
  const p = sim.addProducer();
  run(sim, 0.5);
  return { sim, p, w: sim.workers[0] };
}

const q = (sim, name) => sim.broker.queues.get(name);

// Put a message straight into a queue, as a publish that routed there would.
function put(sim, name, priority) {
  const job = sim.engine.newJob('test');
  const msg = { id: job.id, job, persistent: false, priority, routingKey: name, exchange: name };
  sim.broker.enqueue(q(sim, name), msg, 'Enqueued in');
  return job;
}

test('RMQ-TOPIC: * matches one word, # zero or more', () => {
  assert.ok(topicMatch('a.*.c', 'a.b.c'));
  assert.ok(!topicMatch('a.*.c', 'a.c'));
  assert.ok(!topicMatch('a.*', 'a.b.c'));
  assert.ok(topicMatch('a.#', 'a'));
  assert.ok(topicMatch('a.#', 'a.b.c'));
  assert.ok(topicMatch('#.c', 'a.b.c'));
  assert.ok(topicMatch('#', ''));
  assert.ok(!topicMatch('a.b', 'a.b.c'));
});

test('RMQ-EXCHANGE-TYPES: direct by exact key, fanout to every bound queue, topic by pattern', () => {
  const sim = quietSim();
  const b = sim.broker;
  for (const n of ['q1', 'q2']) b.declareQueue(n);
  b.declareExchange('d', 'direct');
  b.declareExchange('f', 'fanout');
  b.declareExchange('t', 'topic');
  b.bind('d', 'q1', 'k1');
  b.bind('d', 'q2', 'k2');
  b.bind('f', 'q1', '');
  b.bind('f', 'q2', '');
  b.bind('t', 'q1', 'logs.*');
  b.bind('t', 'q2', 'logs.#');
  const names = (ex, key) => b.route(ex, key).map((x) => x.name).sort();
  assert.deepEqual(names('d', 'k2'), ['q2']);
  assert.deepEqual(names('d', 'other'), []);
  assert.deepEqual(names('f', 'anything'), ['q1', 'q2']);
  assert.deepEqual(names('t', 'logs.error'), ['q1', 'q2']);
  assert.deepEqual(names('t', 'logs.error.db'), ['q2']);
  assert.equal(b.route('missing', 'k'), null);
});

test('CEL-DEFAULT-ROUTING + CEL-DECLARE: tasks go to queue "celery" via a direct exchange "celery"', () => {
  const { sim, p } = setup();
  const job = p.applyAsync();
  run(sim, 2);
  assert.equal(job.fate, 'SUCCESS');
  const ex = sim.broker.exchanges.get('celery');
  assert.equal(ex.type, 'direct');
  assert.deepEqual(ex.bindings, [{ queue: 'celery', key: 'celery' }]);
  assert.ok(job.history.some((h) => h.msg.includes("exchange 'celery' key 'celery'")));
});

test('CEL-TASK-ROUTES + CEL-AUTO-QUEUE + CEL-WORKER-QUEUES: a routed queue nobody consumes keeps growing', () => {
  const { sim, p } = setup({ reportShare: 1, reportRoute: 'reports' });
  for (let i = 0; i < 3; i++) p.applyAsync();
  run(sim, 3);
  assert.equal(q(sim, 'reports').ready.length, 3);
  assert.equal(q(sim, 'reports').consumers.length, 0);
  assert.equal(sim.broker.exchanges.get('reports').type, 'direct');
});

test('CEL-WORKER-QUEUES: -Q both consumes both queues; dedicated gives worker slot 1 only reports', () => {
  const both = setup({ reportShare: 1, reportRoute: 'reports', reportTime: 0, workerQueues: 'both' });
  const job = both.p.applyAsync();
  run(both.sim, 2);
  assert.equal(job.fate, 'SUCCESS');

  const { sim } = setup({ reportRoute: 'reports', workerQueues: 'dedicated' }, 2);
  assert.deepEqual(q(sim, 'reports').consumers.map((c) => c.client.name), ['worker-1']);
  assert.deepEqual(q(sim, 'celery').consumers.map((c) => c.client.name), ['worker-2']);
});

test('A27: a worker on two queues gets the full prefetch on each, so it can hold twice as many', () => {
  const { sim, p, w } = setup({ reportRoute: 'reports', workerQueues: 'both', reportShare: 0.5, downstreamLatency: 100 });
  for (let i = 0; i < 40; i++) p.applyAsync();
  run(sim, 3);
  // concurrency 2 × multiplier 1 = prefetch 2 per consumer
  assert.equal(q(sim, 'celery').consumers[0].unacked, 2);
  assert.equal(q(sim, 'reports').consumers[0].unacked, 2);
  assert.equal(w.prefetchCount, 2);
});

test('RMQ-PRIORITY: higher priority first; unset counts as 0; above the maximum counts as the maximum', () => {
  const sim = quietSim();
  sim.broker.declareQueue('pq', { maxPriority: 5 });
  const none = put(sim, 'pq', null);
  const low = put(sim, 'pq', 1);
  const max = put(sim, 'pq', 5);
  const over = put(sim, 'pq', 200);
  const zero = put(sim, 'pq', 0);
  // 200 counts as 5, so it stays behind the earlier 5; unset and 0 keep publish order
  assert.deepEqual(q(sim, 'pq').ready.map((m) => m.job), [max, over, low, none, zero]);
});

test('RMQ-PRIORITY: without x-max-priority the queue ignores priorities', () => {
  const sim = quietSim();
  sim.broker.declareQueue('plain');
  const a = put(sim, 'plain', 0);
  const b = put(sim, 'plain', 9);
  assert.deepEqual(q(sim, 'plain').ready.map((m) => m.job), [a, b]);
});

test('CEL-PRIORITY: apply_async(priority=) is carried to the broker and orders the queue', () => {
  const { sim, p } = setup({ maxPriority: 10, reportShare: 1, reportPriority: 9 }, 0);
  const job = p.applyAsync();
  run(sim, 1);
  assert.equal(job.message.properties.priority, 9);
  assert.deepEqual(q(sim, 'celery').args, { maxPriority: 10 });
  assert.equal(q(sim, 'celery').ready[0].priority, 9);
});

test('RMQ-QUEUE-EQUIVALENCE: declaring an existing queue with other arguments fails with PRECONDITION_FAILED', () => {
  const sim = quietSim();
  sim.broker.declareQueue('celery', {});
  assert.match(sim.broker.declareQueue('celery', { maxPriority: 10 }), /PRECONDITION_FAILED/);
  assert.equal(sim.broker.declareQueue('celery', {}), null);
  sim.cfg.maxPriority = 10;
  sim.addWorker();
  run(sim, 1);
  assert.equal(q(sim, 'celery').consumers.length, 0); // the worker's declare closed its connection
});

test('RMQ-MAXLENGTH: drop-head dead-letters the oldest message with x-death reason maxlen', () => {
  const sim = quietSim({ queueMaxLength: 2, deadLetter: true });
  sim.broker.declareQueue('celery');
  const [a, b, c] = [put(sim, 'celery'), put(sim, 'celery'), put(sim, 'celery')];
  assert.deepEqual(queue(sim).ready.map((m) => m.job), [b, c]);
  const dl = q(sim, 'dead-letters').ready;
  assert.equal(dl.length, 1);
  assert.equal(dl[0].job, a);
  assert.deepEqual(
    { queue: dl[0].headers['x-death'][0].queue, reason: dl[0].headers['x-death'][0].reason, count: dl[0].headers['x-death'][0].count },
    { queue: 'celery', reason: 'maxlen', count: 1 },
  );
});

test('RMQ-MAXLENGTH: drop-head drops the highest-priority message of a priority queue', () => {
  const sim = quietSim({ queueMaxLength: 2 });
  sim.broker.declareQueue('pq', { maxPriority: 5 });
  const high = put(sim, 'pq', 5);
  put(sim, 'pq', 1);
  put(sim, 'pq', 1);
  assert.equal(high.fate, 'lost'); // no DLX: dropped silently
  assert.equal(q(sim, 'pq').ready.length, 2);
});

test('RMQ-MAXLENGTH + A28: reject-publish nacks the new message; apply_async raises at once', () => {
  const { sim, p } = setup({ queueMaxLength: 2, queueOverflow: 'reject-publish', confirms: true }, 0);
  const jobs = [p.applyAsync(), p.applyAsync()];
  run(sim, 1);
  const refused = p.applyAsync();
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 2);
  assert.ok(jobs.every((j) => queue(sim).ready.some((m) => m.job === j)));
  assert.ok(refused.history.some((h) => h.msg.includes('apply_async raised MessageNacked')));
  assert.equal(sim.broker.stats.nacked, 1);
});

test('RMQ-MAXLENGTH: reject-publish-dlx also dead-letters the refused message', () => {
  const sim = quietSim({ queueMaxLength: 1, queueOverflow: 'reject-publish-dlx', deadLetter: true });
  sim.broker.declareQueue('celery');
  const first = put(sim, 'celery');
  const second = put(sim, 'celery');
  assert.deepEqual(queue(sim).ready.map((m) => m.job), [first]);
  assert.equal(q(sim, 'dead-letters').ready[0].job, second);
});

test('RMQ-TTL: message TTL applies to messages already queued and dead-letters them as expired', () => {
  const sim = quietSim({ deadLetter: true });
  sim.broker.declareQueue('celery');
  const job = put(sim, 'celery');
  run(sim, 4);
  sim.cfg.queueMessageTtl = 3; // a policy applied later still covers older messages
  run(sim, 0.2);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(q(sim, 'dead-letters').ready[0].job, job);
  assert.equal(q(sim, 'dead-letters').ready[0].headers['x-death'][0].reason, 'expired');
});

test('RMQ-TTL: a classic queue expires only at the head, so an old message waits behind a newer one', () => {
  const sim = quietSim({ queueMessageTtl: 5 });
  sim.broker.declareQueue('pq', { maxPriority: 5 });
  const old = put(sim, 'pq', 0);
  run(sim, 4);
  const head = put(sim, 'pq', 5);
  run(sim, 2); // old is 6 s old, but the head is 2 s old
  assert.deepEqual(q(sim, 'pq').ready.map((m) => m.job), [head, old]);
  run(sim, 3.2);
  assert.equal(q(sim, 'pq').ready.length, 0);
  assert.equal(old.fate, 'lost');
});

test('CEL-REJECT + RMQ-DLX: with acks_late, Reject(requeue=False) dead-letters the message; FAILURE is stored', () => {
  const { sim, p } = setup({ acksLate: true, onTaskError: 'reject', downstreamErrorRate: 1, deadLetter: true });
  const job = p.applyAsync();
  run(sim, 2);
  const dl = q(sim, 'dead-letters').ready;
  assert.equal(dl.length, 1);
  assert.equal(dl[0].job, job);
  assert.equal(dl[0].headers['x-death'][0].reason, 'rejected');
  assert.equal(sim.redis.peek(metaKey(job.message.headers.id)).status, 'FAILURE');
});

test('CEL-REJECT: with early ack the message is already gone, so nothing is dead-lettered', () => {
  const { sim, p } = setup({ onTaskError: 'reject', downstreamErrorRate: 1, deadLetter: true });
  const job = p.applyAsync();
  run(sim, 2);
  assert.equal(q(sim, 'dead-letters').ready.length, 0);
  assert.equal(sim.redis.peek(metaKey(job.message.headers.id)).status, 'FAILURE');
});

test('RMQ-DLX: without a dead-letter exchange a rejected message is dropped silently', () => {
  const { sim, p } = setup({ acksLate: true, onTaskError: 'reject', downstreamErrorRate: 1 });
  p.applyAsync();
  run(sim, 2);
  assert.equal(sim.broker.stats.discarded, 1);
  assert.equal(q(sim, 'dead-letters').ready.length, 0);
});

test('CEL-RETRY: a retry is sent to the queue the task came from', () => {
  const { sim, p } = setup({
    reportShare: 1, reportRoute: 'reports', reportTime: 0, workerQueues: 'both',
    onTaskError: 'retry', defaultRetryDelay: 30, downstreamErrorRate: 1,
  });
  const job = p.applyAsync();
  run(sim, 2);
  assert.equal(job.fate, 'RETRY');
  assert.equal(job.history.filter((h) => h.msg.includes("exchange 'reports' key 'reports'")).length, 2);
});

test('CEL-CONTROL-CONSUMER: add_consumer makes a running worker consume a queue it was not started with', () => {
  const { sim, p, w } = setup({ reportShare: 1, reportRoute: 'reports', reportTime: 0 });
  const jobs = [p.applyAsync(), p.applyAsync()];
  run(sim, 2);
  assert.equal(q(sim, 'reports').ready.length, 2);
  w.addConsumer('reports');
  w.addConsumer('reports'); // idempotent
  run(sim, 3);
  assert.deepEqual(w.queues, ['celery', 'reports']);
  assert.equal(q(sim, 'reports').consumers.length, 1);
  assert.ok(jobs.every((j) => j.fate === 'SUCCESS'));
});

test('CEL-CONTROL-CONSUMER + RMQ-CANCEL: cancel_consumer stops new deliveries; reserved tasks still run, nothing is requeued', () => {
  const { sim, p, w } = setup({ reportShare: 1, reportRoute: 'reports', reportTime: 0, workerQueues: 'both', downstreamLatency: 3 });
  for (let i = 0; i < 6; i++) p.applyAsync();
  run(sim, 1);
  const held = q(sim, 'reports').consumers[0].unacked;
  assert.equal(held, 2);
  w.cancelConsumer('reports');
  run(sim, 0.5); // deliveries already in flight still arrive
  assert.equal(q(sim, 'reports').consumers.length, 0);
  const left = q(sim, 'reports').ready.length;
  assert.ok(left > 0);
  run(sim, 15);
  assert.equal(q(sim, 'reports').ready.length, left);
  assert.equal(w.stats.succeeded, 6 - left); // everything delivered before the cancel ran
  assert.equal(sim.broker.stats.requeued, 0);
  assert.equal(sim.broker.totalUnacked, 0);
});

test('A30: a runtime queue change survives a reconnect but not a restart; it needs a connected worker', () => {
  const { sim, w } = setup({ reconnectInterval: 1 });
  w.addConsumer('reports');
  run(sim, 1);
  sim.broker.crash();
  sim.broker.start();
  run(sim, 15);
  assert.ok(w.connected);
  assert.equal(q(sim, 'reports').consumers.length, 1);

  sim.restartAllWorkers();
  run(sim, 2);
  const fresh = sim.workers.find((x) => !x.shutdown);
  assert.deepEqual(fresh.queues, ['celery']);
  assert.equal(q(sim, 'reports').consumers.length, 0);

  fresh.setPartitioned(true);
  run(sim, 200); // heartbeat timeout: the worker notices it is cut off
  fresh.addConsumer('reports');
  assert.deepEqual(fresh.queues, ['celery']);
});
