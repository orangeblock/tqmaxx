// Phase 5: Redis result backend, task states, AsyncResult.get(), Redis persistence.

import test from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, queue } from './helpers.js';
import { metaKey } from '../src/celery/backend.js';

// One worker with 2 processes, one producer; tasks take exactly `downstreamLatency` seconds.
function setup(cfg = {}) {
  const sim = quietSim({ concurrency: 2, prefetchMultiplier: 1, taskTime: 0, downstreamLatency: 0.5, ...cfg });
  sim.addWorker();
  const p = sim.addProducer();
  run(sim, 0.5);
  return { sim, p, w: sim.workers[0] };
}

const key = (job) => metaKey(job.message.headers.id);
const stored = (sim, job) => sim.redis.peek(key(job));

test('CEL-RESULT-KEY + CEL-PENDING: nothing is stored on send; SUCCESS lands under celery-task-meta-<id>', () => {
  const { sim, p } = setup();
  const job = p.applyAsync();
  assert.equal(stored(sim, job), null); // PENDING is never written
  run(sim, 2);
  const m = stored(sim, job);
  assert.equal(m.status, 'SUCCESS');
  assert.equal(m.task_id, job.message.headers.id);
  assert.ok(Math.abs(sim.redis.ttl(key(job)) - 86400) < 5); // result_expires default: 1 day
});

test('CEL-TRACK-STARTED: STARTED is written only with task_track_started', () => {
  for (const trackStarted of [false, true]) {
    const { sim, p } = setup({ trackStarted, downstreamLatency: 5 });
    const job = p.applyAsync();
    run(sim, 2);
    assert.equal(stored(sim, job)?.status ?? null, trackStarted ? 'STARTED' : null);
    run(sim, 5);
    assert.equal(stored(sim, job).status, 'SUCCESS');
  }
});

test('CEL-STATES: a retry is recorded as RETRY, a failure as FAILURE', () => {
  const { sim, p } = setup({ onTaskError: 'retry', defaultRetryDelay: 30, downstreamErrorRate: 1 });
  const job = p.applyAsync();
  run(sim, 2);
  assert.equal(stored(sim, job).status, 'RETRY');
  sim.workers[0].cfg.onTaskError = 'fail'; // task code is per worker
  const failing = p.applyAsync();
  run(sim, 2);
  assert.equal(stored(sim, failing).status, 'FAILURE');
});

test('CEL-IGNORE-RESULT: no state is written; errors only with store_errors_even_if_ignored', () => {
  const { sim, p } = setup({ ignoreResult: true });
  const ok = p.applyAsync();
  run(sim, 2);
  assert.equal(stored(sim, ok), null);
  assert.equal(sim.redis.keyCount, 0);
  Object.assign(sim.cfg, { storeErrorsEvenIfIgnored: true, downstreamErrorRate: 1 });
  const bad = p.applyAsync();
  run(sim, 2);
  assert.equal(stored(sim, bad).status, 'FAILURE');
});

test('CEL-RESULT-EXPIRES + REDIS-SET-EX: the key expires after result_expires; 0 keeps it', () => {
  const { sim, p } = setup({ resultExpires: 5 });
  const job = p.applyAsync();
  run(sim, 2);
  assert.ok(stored(sim, job));
  run(sim, 5);
  assert.equal(stored(sim, job), null);
  sim.cfg.resultExpires = 0;
  const kept = p.applyAsync();
  run(sim, 2);
  assert.equal(sim.redis.ttl(key(kept)), -1);
});

test('CEL-GET + A20: a waiting get() receives the result over pub/sub', () => {
  const { sim, p } = setup({ resultGet: 'get', downstreamLatency: 3 });
  p.applyAsync();
  run(sim, 1);
  assert.equal(p.results.waiting.size, 1);
  assert.equal(sim.redis.channels.size, 1);
  run(sim, 4);
  assert.equal(p.results.stats.ok, 1);
  assert.ok(sim.redis.stats.delivered >= 1);
  assert.equal(sim.redis.channels.size, 0); // unsubscribed
});

test('A20: a get() that starts after the result was stored finds it by reading the key', () => {
  const { sim, p } = setup({ resultGet: 'get', getDelay: 3 });
  p.applyAsync();
  run(sim, 2);
  assert.equal(sim.redis.stats.delivered, 0); // published with nobody subscribed (REDIS-PUBSUB)
  run(sim, 2);
  assert.equal(p.results.stats.ok, 1);
});

test('CEL-PENDING: an expired result looks PENDING, so get() waits until its timeout', () => {
  const { sim, p } = setup({ resultGet: 'get', resultExpires: 2, getDelay: 5, getTimeout: 3 });
  const job = p.applyAsync();
  run(sim, 7);
  assert.equal(p.results.waiting.size, 1);
  assert.equal(job.fate, 'SUCCESS');
  run(sim, 2);
  assert.equal(p.results.stats.timeouts, 1);
});

test('CEL-GET: with ignore_result get() returns None at once', () => {
  const { sim, p } = setup({ resultGet: 'get', ignoreResult: true });
  p.applyAsync();
  run(sim, 2);
  assert.equal(p.results.stats.none, 1);
  assert.equal(p.results.waiting.size, 0);
});

test('REDIS-RDB: a restart before the first save point loses every result; after it, they survive', () => {
  for (const [until, expectKeys] of [[290, 0], [310, 110]]) {
    const { sim, p } = setup({ concurrency: 8, downstreamLatency: 0.1, prefetchMultiplier: 4 });
    for (let i = 0; i < 110; i++) p.applyAsync();
    run(sim, until); // 300 s with 100+ changes triggers the save
    assert.equal(sim.redis.keyCount, 110);
    sim.redis.crash();
    sim.redis.start();
    assert.equal(sim.redis.keyCount, expectKeys);
  }
});

test('REDIS-AOF: with the AOF on, results written more than a second before a crash survive it', () => {
  const { sim, p } = setup({ redisPersistence: 'aof' });
  const old = p.applyAsync();
  run(sim, 3);
  sim.redis.crash();
  sim.redis.start();
  assert.equal(stored(sim, old).status, 'SUCCESS');
});

test('A21 + A22: a pool process retries its write once a second and waits; a short outage costs only time', () => {
  const { sim, p, w } = setup({ downstreamLatency: 1 });
  const job = p.applyAsync();
  run(sim, 0.5);
  sim.redis.crash();
  run(sim, 3);
  assert.equal(w.children.filter((c) => c.task?.phase === 'storing').length, 1); // blocked on the write
  sim.redis.start();
  run(sim, 2);
  assert.equal(stored(sim, job).status, 'SUCCESS');
  assert.equal(w.stats.resultLost, 0);
});

test('A21 + A22: after 20 retries the state is lost; the task ran and its message is acked', () => {
  const { sim, p } = setup({ acksLate: true, downstreamLatency: 1 });
  sim.restartAllWorkers(); // acks_late applies to a freshly started worker
  run(sim, 1);
  const job = p.applyAsync();
  run(sim, 0.5);
  sim.redis.crash();
  run(sim, 25);
  assert.equal(sim.workers[0].stats.resultLost, 1);
  assert.equal(job.fate, 'SUCCESS');
  assert.equal(sim.broker.totalUnacked, 0);
  assert.equal(queue(sim).ready.length, 0);
  sim.redis.start();
  run(sim, 2);
  assert.equal(stored(sim, job), null);
});

test('A24: behind a partition a write waits for the reply (redis_socket_timeout 120 s), then completes on heal', () => {
  const { sim, p, w } = setup({ downstreamLatency: 1 });
  p.applyAsync(); // opens the process's connection
  run(sim, 2);
  const job = p.applyAsync();
  run(sim, 0.3);
  sim.redis.setPartitioned(true);
  run(sim, 30);
  assert.equal(w.children.filter((c) => c.task?.phase === 'storing').length, 1);
  sim.redis.setPartitioned(false);
  run(sim, 1);
  assert.equal(stored(sim, job).status, 'SUCCESS');
  assert.ok(!job.history.some((h) => h.msg.includes('TimeoutError')));
});

test('CEL-REDIS-TIMEOUTS + A24: with a short socket timeout the write raises TimeoutError and is retried', () => {
  const { sim, p } = setup({ downstreamLatency: 1, redisSocketTimeout: 2 });
  p.applyAsync();
  run(sim, 2);
  const job = p.applyAsync();
  run(sim, 0.3);
  sim.redis.setPartitioned(true);
  run(sim, 15);
  sim.redis.setPartitioned(false);
  run(sim, 5);
  assert.ok(job.history.some((h) => h.msg.includes('TimeoutError')));
  assert.equal(stored(sim, job).status, 'SUCCESS');
});

test('A20: get() resubscribes after Redis restarts and still receives a later result', () => {
  const { sim, p } = setup({ resultGet: 'get', downstreamLatency: 6 });
  const job = p.applyAsync();
  run(sim, 1);
  sim.redis.crash();
  run(sim, 2);
  sim.redis.start();
  run(sim, 6);
  assert.equal(job.fate, 'SUCCESS');
  assert.equal(p.results.stats.ok, 1);
});

test('REDIS-RDB + CEL-PENDING: a result lost in a Redis restart leaves get() waiting for a task that already ran', () => {
  const { sim, p } = setup({ resultGet: 'get', getDelay: 5, getTimeout: 10 });
  const job = p.applyAsync();
  run(sim, 2);
  sim.redis.crash();
  sim.redis.start();
  run(sim, 6);
  assert.equal(job.fate, 'SUCCESS');
  assert.equal(p.results.waiting.size, 1);
  run(sim, 10);
  assert.equal(p.results.stats.timeouts, 1);
});
