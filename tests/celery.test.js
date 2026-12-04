// Celery worker rules from docs/semantics.md (phase 2). Test names start with the rule ID.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, publish, queue } from './helpers.js';

const worker = (sim) => sim.workers[0];
const executing = (w) => w.children.filter((c) => c.task).length;

function setup(cfg = {}, n = 0) {
  const sim = quietSim({ concurrency: 2, prefetchMultiplier: 1, taskTime: 1000, ...cfg });
  sim.addWorker();
  run(sim, 0.5);
  if (n) publish(sim, n);
  run(sim, 1);
  return sim;
}

test('CEL-PREFETCH + CEL-ACK-EARLY: -c 2, multiplier 1, early ack holds 2 executing + 2 reserved', () => {
  // optimizing guide: with early acks and multiplier 1, -c 10 may reserve at most 20 tasks
  const sim = setup({}, 10);
  const w = worker(sim);
  assert.equal(executing(w), 2);
  assert.equal(w.reserved.length, 2);
  assert.equal(sim.broker.totalUnacked, 2, 'executing tasks were acked before running');
  assert.equal(queue(sim).ready.length, 6);
});

test('CEL-PREFETCH + CEL-ACK-LATE: acks_late with multiplier 1 reserves no more than concurrency', () => {
  const sim = setup({ acksLate: true }, 10);
  const w = worker(sim);
  assert.equal(executing(w), 2);
  assert.equal(w.reserved.length, 0);
  assert.equal(sim.broker.totalUnacked, 2);
});

test('CEL-PREFETCH: multiplier 4 x concurrency 2 = 8 unacked reserved', () => {
  const sim = setup({ prefetchMultiplier: 4 }, 20);
  assert.equal(worker(sim).prefetchCount, 8);
  assert.equal(worker(sim).reserved.length, 8);
});

test('CEL-PREFETCH: multiplier 0 consumes as many as it wants', () => {
  const sim = setup({ prefetchMultiplier: 0 }, 20);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(worker(sim).reserved.length, 18);
});

test('CEL-ACK-ON-FAILURE: a raising task ends in FAILURE and is acked, even with acks_late', () => {
  for (const acksLate of [false, true]) {
    const sim = quietSim({ concurrency: 1, prefetchMultiplier: 1, taskTime: 0.1, acksLate, poisonRate: 1, poisonKind: 'raise' });
    sim.addWorker();
    run(sim, 0.5);
    publish(sim, 1);
    sim.cfg.poisonRate = 0;
    run(sim, 3);
    assert.equal(sim.engine.counts.failed, 1);
    assert.equal(queue(sim).ready.length, 0);
    assert.equal(sim.broker.totalUnacked, 0);
    assert.equal(sim.engine.counts.requeued || 0, 0);
  }
});

test('CEL-WORKER-LOST: killed process -> acked (late ack too); reject_on_worker_lost requeues', () => {
  for (const [reject, requeued] of [[false, 0], [true, 1]]) {
    const sim = setup({ acksLate: true, rejectOnWorkerLost: reject, concurrency: 1 }, 1);
    const w = worker(sim);
    const pid = w.children[0].pid;
    w.killChild(pid);
    run(sim, 0.3);
    assert.equal(sim.engine.counts.requeued || 0, requeued);
    assert.equal(sim.engine.counts.workerLost, 1);
    assert.notEqual(w.children[0].pid, pid, 'process replaced');
  }
});

test('CEL-TIME-LIMITS: hard limit kills and replaces the process; soft limit raises in place', () => {
  const hard = setup({ concurrency: 1, hardTimeLimit: 2 }, 1);
  const pid = worker(hard).children[0].pid;
  run(hard, 3);
  assert.equal(hard.engine.counts.failed, 1);
  assert.notEqual(worker(hard).children[0].pid, pid);

  const soft = setup({ concurrency: 1, softTimeLimit: 2 }, 1);
  const pid2 = worker(soft).children[0].pid;
  run(soft, 3);
  assert.equal(soft.engine.counts.failed, 1);
  assert.equal(worker(soft).children[0].pid, pid2);
});

test('CEL-MAX-TASKS-PER-CHILD: process replaced after N tasks', () => {
  const sim = setup({ concurrency: 1, taskTime: 0.01, maxTasksPerChild: 3 });
  const pid = worker(sim).children[0].pid;
  publish(sim, 3);
  run(sim, 3);
  assert.notEqual(worker(sim).children[0].pid, pid);
  assert.equal(sim.engine.counts.completed, 3);
});

test('CEL-KILL: kill -9 loses executing early-acked tasks; reserved ones are requeued', () => {
  const sim = setup({}, 4); // 2 executing, 2 reserved
  worker(sim).kill();
  run(sim, 0.5);
  assert.equal(sim.engine.counts.lost, 2);
  assert.equal(queue(sim).ready.length, 2);
});

test('CEL-KILL + CEL-ACK-LATE: kill -9 with acks_late requeues executing tasks too', () => {
  const sim = setup({ acksLate: true, prefetchMultiplier: 2 }, 4); // 2 executing, 2 reserved
  worker(sim).kill();
  run(sim, 0.5);
  assert.equal(sim.engine.counts.lost || 0, 0);
  assert.equal(queue(sim).ready.length, 4);
});

test('CEL-WARM-SHUTDOWN: executing tasks finish, reserved ones are requeued, worker exits', () => {
  const sim = setup({ taskTime: 10 }, 4);
  const w = worker(sim);
  const executing = w.children.filter((c) => c.task).length;
  const reserved = w.reserved.length;
  const done = sim.engine.counts.completed || 0;
  const ready = queue(sim).ready.length;
  assert.ok(executing > 0 && reserved > 0);
  w.warmShutdown();
  run(sim, 200);
  assert.equal(sim.workers.length, 0);
  assert.equal(sim.engine.counts.completed, done + executing);
  assert.equal(queue(sim).ready.length, ready + reserved);
  assert.equal(sim.engine.counts.lost || 0, 0);
});

test('CEL-COLD-SHUTDOWN (A7): executing early-acked tasks are lost', () => {
  const sim = setup({}, 4);
  worker(sim).coldShutdown();
  run(sim, 0.5);
  assert.equal(sim.engine.counts.lost, 2);
  assert.equal(queue(sim).ready.length, 2);
});

test('CEL-CONN-LOSS: late-ack task survives connection loss, cannot ack, runs twice', () => {
  const sim = quietSim({ concurrency: 1, prefetchMultiplier: 1, acksLate: true, taskTime: 0, downstreamLatency: 15, heartbeat: 6 });
  sim.addWorker();
  run(sim, 0.5);
  publish(sim, 1);
  run(sim, 0.5);
  worker(sim).setPartitioned(true);
  sim.addWorker();
  run(sim, 40);
  worker(sim).setPartitioned(false);
  run(sim, 20);
  assert.equal(sim.engine.counts.ackFailed, 1);
  assert.equal(sim.engine.counts.duplicates, 1);
});

test('CEL-CONN-LOSS: worker_cancel_long_running_tasks_on_connection_loss cancels instead', () => {
  const sim = quietSim({ concurrency: 1, prefetchMultiplier: 1, acksLate: true, taskTime: 0, downstreamLatency: 15, heartbeat: 6, cancelOnConnLoss: true });
  sim.addWorker();
  run(sim, 0.5);
  publish(sim, 1);
  run(sim, 0.5);
  worker(sim).setPartitioned(true);
  sim.addWorker();
  run(sim, 40);
  worker(sim).setPartitioned(false);
  run(sim, 20);
  assert.equal(sim.engine.counts.duplicates || 0, 0);
  assert.equal(sim.engine.counts.completed, 1);
});

test('CEL-RECONNECT: worker gives up after broker_connection_max_retries', () => {
  const sim = setup({ maxConnRetries: 3 });
  sim.broker.crash();
  run(sim, 30);
  assert.equal(worker(sim).process, 'dead');
});

test('A33: a warm shutdown cancels the consumers, so no new deliveries arrive while tasks finish', () => {
  const sim = setup({ prefetchMultiplier: 4 }, 4); // 2 executing, 2 reserved, room for 6 more
  const w = worker(sim);
  w.warmShutdown();
  run(sim, 0.5);
  publish(sim, 3);
  run(sim, 1);
  assert.equal(w.reserved.length, 2);
  assert.equal(queue(sim).ready.length, 3);
});
