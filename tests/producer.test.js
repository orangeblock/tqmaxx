// Phase 3: Celery producer (apply_async), connection pool, publish retry, confirms.

import test from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, queue } from './helpers.js';

// latency 0.1 s each way; flush every 0.25 s
function setup(cfg = {}) {
  const sim = quietSim(cfg);
  const p = sim.addProducer();
  return { sim, p };
}

test('CEL-PROTOCOL-V2: apply_async sends a protocol 2 message with the task id as correlation_id', () => {
  const { sim, p } = setup();
  const job = p.applyAsync();
  const { properties, headers } = job.message;
  assert.equal(properties.correlation_id, headers.id);
  assert.equal(headers.lang, 'py');
  assert.equal(properties.content_type, 'application/json');
  assert.equal(properties.delivery_mode, 2); // ref: CEL-DELIVERY-MODE (persistent by default)
  run(sim, 1);
  assert.equal(queue(sim).ready[0].job, job);
});

test('KOMBU-LAZY: the pool opens no connection until the first publish', () => {
  const { sim, p } = setup();
  run(sim, 2);
  assert.equal(p.pool.length, 0);
  assert.equal(sim.network.connections.length, 0);
  p.applyAsync();
  assert.equal(p.pool.length, 1);
});

test('KOMBU-CONFIRM-PUBLISH off (default): apply_async returns at once and reuses one connection', () => {
  const { sim, p } = setup();
  for (let i = 0; i < 5; i++) p.applyAsync();
  assert.equal(p.stats.returned, 5);
  assert.equal(p.pool.length, 1);
  assert.equal(p.inUse, 0);
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 5);
});

test('KOMBU-CONFIRM-PUBLISH on: each call holds its connection until the confirm (after the disk flush)', () => {
  const { sim, p } = setup({ confirms: true });
  p.applyAsync();
  p.applyAsync();
  assert.equal(p.inUse, 2);
  assert.equal(p.pool.length, 2);
  run(sim, 0.15);
  assert.equal(p.stats.returned, 0); // the broker has it but has not flushed yet
  run(sim, 0.6);
  assert.equal(p.stats.confirmed, 2);
  assert.equal(p.inUse, 0);
});

test('CEL-POOL: when every pooled connection is busy, further calls block until one is released', () => {
  const { sim, p } = setup({ confirms: true, poolLimit: 1 });
  p.applyAsync();
  p.applyAsync();
  assert.equal(p.pool.length, 1);
  assert.equal(p.waiting.length, 1);
  run(sim, 2);
  assert.equal(p.waiting.length, 0);
  assert.equal(p.stats.confirmed, 2);
});

test('CEL-POOL: broker_pool_limit 0 opens and closes a connection for every publish', () => {
  const { sim, p } = setup({ poolLimit: 0 });
  p.applyAsync();
  p.applyAsync();
  assert.equal(p.stats.opened, 2);
  assert.equal(p.pool.length, 0);
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 2);
});

test('CEL-PUBLISH-RETRY + CEL-PUBLISH-ERROR: broker down -> 3 retries in 0.6 s, then OperationalError', () => {
  const { sim, p } = setup();
  sim.broker.crash();
  const job = p.applyAsync();
  run(sim, 0.55);
  assert.equal(p.stats.errors, 0);
  run(sim, 0.2);
  assert.equal(p.stats.retries, 3);
  assert.equal(p.stats.errors, 1);
  assert.equal(job.fate, 'publish failed');
  assert.equal(sim.engine.counts.publishFailed, 1);
});

test('task_publish_retry off: the error is raised at once', () => {
  const { p } = setup({ publishRetry: false });
  p.sim.broker.crash();
  p.applyAsync();
  assert.equal(p.stats.retries, 0);
  assert.equal(p.stats.errors, 1);
});

test('KOMBU-CONFIRM-PUBLISH: without confirms a crash before the flush loses the task silently', () => {
  const { sim, p } = setup();
  run(sim, 0.26); // just after a flush
  const job = p.applyAsync();
  run(sim, 0.12); // enqueued, not yet on disk
  sim.broker.crash();
  run(sim, 1);
  assert.equal(job.fate, 'lost');
  assert.equal(p.stats.errors, 0); // apply_async returned normally
});

test('KOMBU-CONFIRM-PUBLISH: with confirms the same crash reaches the app as an error, not a silent loss', () => {
  const { sim, p } = setup({ confirms: true });
  run(sim, 0.26);
  const job = p.applyAsync();
  run(sim, 0.12);
  sim.broker.crash();
  run(sim, 2);
  assert.equal(job.fate, 'publish failed');
  assert.equal(sim.engine.counts.lost || 0, 0);
});

test('KOMBU-ENSURE: connection lost while waiting for a confirm -> reconnect and republish', () => {
  const { sim, p } = setup({ confirms: true });
  run(sim, 0.26);
  const job = p.applyAsync();
  run(sim, 0.12);
  sim.broker.crash();
  run(sim, 0.15); // FIN arrives, retry 1 is refused
  sim.broker.start();
  run(sim, 2);
  assert.ok(p.stats.retries >= 1);
  assert.equal(p.stats.confirmed, 1);
  assert.notEqual(job.fate, 'publish failed');
  assert.equal(queue(sim).ready.filter((m) => m.job === job).length, 1);
});

test('A11: a partitioned producer connection has no heartbeat, so it stays open well past 60 s', () => {
  const { sim, p } = setup({ heartbeat: 60 });
  p.applyAsync();
  run(sim, 1);
  p.setPartitioned(true);
  p.applyAsync(); // written into the stalled socket; returns normally
  run(sim, 120);
  assert.equal(p.pool.length, 1);
  assert.equal(p.stats.errors, 0);
  p.setPartitioned(false);
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 2); // delivered late, not lost
});

test('A13 + KOMBU-CONNECT-TIMEOUT: an unreachable broker costs 5 s per connect attempt, holding a pool slot', () => {
  const { sim, p } = setup({ poolLimit: 1 });
  p.setPartitioned(true);
  const a = p.applyAsync();
  assert.equal(p.pool.length, 1);
  const b = p.applyAsync();
  assert.equal(p.waiting.length, 1);
  run(sim, 4.9);
  assert.equal(p.stats.retries, 0);
  run(sim, 0.2);
  assert.equal(p.stats.retries, 1);
  // a keeps the slot through its retries: 4 attempts of 5 s plus 0.6 s of waits; then b gets it
  run(sim, 15.3);
  assert.equal(a.fate, 'in flight');
  assert.equal(b.fate, 'in flight');
  run(sim, 0.2);
  assert.equal(a.fate, 'publish failed');
  assert.equal(p.waiting.length, 0);
  run(sim, 21);
  assert.equal(a.fate, 'publish failed');
  assert.equal(b.fate, 'publish failed');
});

test('process death: calls not yet sent are lost, calls awaiting a confirm have an unknown outcome', () => {
  const { sim, p } = setup({ confirms: true, poolLimit: 1 });
  const sent = p.applyAsync();
  const blocked = p.applyAsync();
  p.kill();
  run(sim, 1);
  assert.equal(blocked.fate, 'lost');
  assert.notEqual(sent.fate, 'lost'); // the broker has it
  assert.equal(queue(sim).ready.length, 1);
});
