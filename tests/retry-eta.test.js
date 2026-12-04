// Phase 4: Task.retry, autoretry with backoff, ETA/countdown, expires, retry on worker lost.

import test from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, queue } from './helpers.js';

// One worker with 2 processes, one Celery producer; latency 0.1 s.
function setup(cfg = {}) {
  const sim = quietSim({ concurrency: 2, prefetchMultiplier: 1, taskTime: 0.5, ...cfg });
  sim.addWorker();
  const p = sim.addProducer();
  run(sim, 0.5);
  return { sim, p, w: sim.workers[0] };
}

test('CEL-ETA: a countdown task is fetched at once and held in worker memory, unacked', () => {
  const { sim, p, w } = setup({ countdown: 10 });
  const job = p.applyAsync();
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(w.scheduled.length, 1);
  assert.equal(sim.broker.totalUnacked, 1);
  assert.equal(job.executions || 0, 0);
  run(sim, 10);
  assert.equal(job.fate, 'SUCCESS');
  assert.ok(job.history.find((h) => h.msg.startsWith('Executing')).t >= 10); // no earlier than the ETA
});

test('CEL-ETA-PREFETCH: each held ETA task raises the prefetch count, so other work still flows', () => {
  const { sim, p, w } = setup({ countdown: 30 });
  for (let i = 0; i < 5; i++) p.applyAsync();
  run(sim, 1);
  assert.equal(w.scheduled.length, 5); // base prefetch is only 2
  assert.equal(w.prefetchCount, 7);
  p.cfg.countdown = 0; // settings are per app replica
  const now = p.applyAsync();
  run(sim, 2);
  assert.equal(now.fate, 'SUCCESS');
});

test('CEL-ETA-LIMIT: worker_eta_task_limit caps what the worker holds', () => {
  const { sim, p, w } = setup({ countdown: 30, etaTaskLimit: 3 });
  for (let i = 0; i < 6; i++) p.applyAsync();
  run(sim, 1);
  assert.equal(w.scheduled.length, 3);
  assert.equal(queue(sim).ready.length, 3);
});

test('CEL-ETA + RMQ-AUTO-REQUEUE: held ETA tasks go back to the queue when the worker dies', () => {
  const { sim, p, w } = setup({ countdown: 30 });
  for (let i = 0; i < 4; i++) p.applyAsync();
  run(sim, 1);
  w.kill();
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 4);
  assert.ok(queue(sim).ready.every((m) => m.redelivered));
});

test('CEL-EXPIRES: an expired task is revoked on receipt and never runs (A14: acked)', () => {
  const { sim, p, w } = setup({ expires: 2 });
  sim.workers[0].setPartitioned(true); // nothing reaches the worker for a while
  run(sim, 0.1);
  const job = p.applyAsync();
  run(sim, 3);
  w.setPartitioned(false);
  run(sim, 2);
  assert.equal(job.fate, 'REVOKED');
  assert.equal(job.executions || 0, 0);
  assert.equal(sim.broker.totalUnacked, 0);
  assert.equal(queue(sim).ready.length, 0);
});

test('A16: expiry is checked again just before a reserved task starts', () => {
  const { sim, p, w } = setup({ expires: 3, taskTime: 1000, concurrency: 1, prefetchMultiplier: 4 });
  const busy = p.applyAsync();
  const waiting = p.applyAsync();
  run(sim, 1);
  assert.equal(w.reserved.length, 1); // waits behind the long task, not yet expired
  run(sim, 3); // now past its expiry while still reserved
  const ch = w.children[0];
  ch.task.timer.cancel();
  w.complete(ch);
  run(sim, 1); // the process writes SUCCESS to the result backend before taking the next task
  assert.equal(busy.fate, 'SUCCESS');
  assert.equal(waiting.fate, 'REVOKED');
  assert.equal(waiting.executions || 0, 0);
});

test('CEL-RETRY: self.retry sends a new message with the same id and retries + 1, then succeeds', () => {
  const { sim, p, w } = setup({ onTaskError: 'retry', defaultRetryDelay: 3, downstreamErrorRate: 1 });
  const job = p.applyAsync();
  const id = job.message.headers.id;
  run(sim, 1.5);
  assert.equal(job.fate, 'RETRY');
  assert.equal(job.message.headers.id, id);
  assert.equal(job.message.headers.retries, 1);
  assert.equal(w.scheduled.length, 1); // the retry came straight back as an ETA task
  sim.cfg.downstreamErrorRate = 0;
  run(sim, 4);
  assert.equal(job.fate, 'SUCCESS');
  assert.equal(job.executions, 2);
});

test('CEL-MAX-RETRIES: after max_retries the exception is re-raised and the task fails', () => {
  const { sim, p } = setup({ onTaskError: 'retry', defaultRetryDelay: 1, maxRetries: 2, downstreamErrorRate: 1 });
  const job = p.applyAsync();
  run(sim, 10);
  assert.equal(job.executions, 3);
  assert.equal(job.message.headers.retries, 2);
  assert.equal(job.fate, 'FAILURE');
  assert.equal(sim.engine.counts.retried, 2);
});

test('CEL-RETRY-BACKOFF: delays double from retry_backoff, capped by retry_backoff_max (no jitter)', () => {
  const { sim, p } = setup({ onTaskError: 'autoretry', retryBackoff: 2, retryBackoffMax: 5, retryJitter: false, maxRetries: 3, downstreamErrorRate: 1 });
  const job = p.applyAsync();
  run(sim, 30);
  const delays = job.history.filter((h) => h.msg.includes('autoretry_for: retry')).map((h) => Number(/in ([\d.]+)s/.exec(h.msg)[1]));
  assert.deepEqual(delays, [2, 4, 5]);
});

test('CEL-RETRY-BACKOFF: jitter makes each delay a random value below the backoff', () => {
  const { sim, p } = setup({ onTaskError: 'autoretry', retryBackoff: 4, maxRetries: 3, downstreamErrorRate: 1 });
  const job = p.applyAsync();
  run(sim, 60);
  const delays = job.history.filter((h) => h.msg.includes('autoretry_for: retry')).map((h) => Number(/in ([\d.]+)s/.exec(h.msg)[1]));
  assert.equal(delays.length, 3);
  delays.forEach((d, i) => assert.ok(d <= 4 * 2 ** i));
});

test('A15: with acks_late the original message is acked when the task retries', () => {
  const { sim, p, w } = setup({ onTaskError: 'retry', defaultRetryDelay: 30, acksLate: true, downstreamErrorRate: 1 });
  sim.restartAllWorkers();
  run(sim, 1);
  p.applyAsync();
  run(sim, 2);
  // only the retry message is outstanding (held as ETA), not the original
  assert.equal(sim.broker.totalUnacked, 1);
  assert.equal(sim.workers[0].scheduled.length, 1);
});

test('CEL-RETRY-ON-WORKER-LOST: a killed process retries the task instead of failing, up to max_retries', () => {
  const { sim, p } = setup({ poisonRate: 1, poisonKind: 'oom', retryOnWorkerLost: true, defaultRetryDelay: 1, maxRetries: 2 });
  const job = p.applyAsync();
  run(sim, 15);
  assert.equal(job.executions, 3);
  assert.equal(job.fate, 'FAILURE');
  assert.equal(sim.engine.counts.retried, 2);
  assert.equal(sim.engine.counts.requeued || 0, 0);
});

test('A15: when the retry message cannot be sent, FAILURE replaces the RETRY state', async () => {
  const { metaKey, taskId } = await import('../src/celery/backend.js');
  const { sim, p } = setup({ onTaskError: 'retry', taskErrorRate: 1, taskTime: 0, downstreamLatency: 2, defaultRetryDelay: 5 });
  const job = p.applyAsync();
  run(sim, 1);
  sim.broker.crash(); // the task is running; its retry publish will be refused
  run(sim, 5);
  assert.equal(job.fate, 'FAILURE');
  assert.equal(sim.redis.peek(metaKey(taskId(job)))?.status, 'FAILURE');
});
