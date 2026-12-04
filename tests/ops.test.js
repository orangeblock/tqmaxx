// Phase 7: revoke (mingle, --statedb), celery beat, queue-length autoscaling (KEDA + HPA).

import test from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, queue } from './helpers.js';
import { metaKey, taskId } from '../src/celery/backend.js';

function setup(cfg = {}, workers = 1) {
  const sim = quietSim({ concurrency: 1, prefetchMultiplier: 1, taskTime: 0, downstreamLatency: 2, ...cfg });
  for (let i = 0; i < workers; i++) sim.addWorker();
  const p = sim.addProducer();
  run(sim, 0.5);
  return { sim, p, w: sim.workers[0] };
}

const state = (sim, job) => sim.redis.peek(metaKey(taskId(job)))?.status ?? null;

test('CEL-REVOKE: a revoked queued task is skipped and stored as REVOKED; a running one finishes', () => {
  const { sim, p } = setup();
  const running = p.applyAsync();
  const queued = [p.applyAsync(), p.applyAsync(), p.applyAsync()];
  run(sim, 1);
  sim.revoke([running, ...queued]);
  run(sim, 0.5);
  assert.equal(state(sim, queued[2]), 'REVOKED'); // marked at once by the worker that received the revoke
  run(sim, 8);
  assert.equal(running.fate, 'SUCCESS'); // revoke does not stop a running task
  assert.ok(queued.every((j) => j.fate === 'REVOKED' && !j.executions));
  assert.equal(queue(sim).ready.length, 0);
});

test('CEL-REVOKE: the revoked list is in memory, so a killed and restarted worker runs the task', () => {
  const { sim, p, w } = setup({ restartDelay: 1 });
  p.applyAsync();
  const victim = p.applyAsync();
  const later = p.applyAsync();
  run(sim, 1);
  sim.revoke([later]);
  run(sim, 0.5);
  w.kill();
  run(sim, 15);
  assert.equal(later.fate, 'SUCCESS');
  assert.ok(later.executions >= 1);
  assert.ok(victim.executions >= 1);
});

test('CEL-MINGLE: a worker that starts later learns the revoked ids from a running worker', () => {
  const { sim, p } = setup();
  p.applyAsync();
  const jobs = [p.applyAsync(), p.applyAsync()];
  run(sim, 1);
  sim.revoke(jobs);
  run(sim, 0.5);
  sim.addWorker();
  run(sim, 1);
  assert.ok(jobs.every((j) => sim.workers[1].revoked.has(taskId(j))));
  run(sim, 10);
  assert.ok(jobs.every((j) => !j.executions));
});

test('CEL-STATEDB + A31: --statedb survives a restart in place, but not kill -9', () => {
  for (const [how, kept] of [['restart', true], ['kill', false]]) {
    const { sim, p, w } = setup({ workerStateDb: true, restartDelay: 1 });
    p.applyAsync();
    const later = p.applyAsync();
    run(sim, 1);
    sim.revoke([later]);
    run(sim, 0.5);
    if (how === 'restart') w.warmShutdown({ restart: true });
    else w.kill();
    run(sim, 10);
    assert.equal(w.name, sim.workers[0].name);
    assert.equal(w.revoked.has(taskId(later)), kept, how);
    assert.equal(!later.executions, kept, how);
  }
});

test('CEL-BEAT-INTERVAL: beat sends its first run one interval after start, then every interval', () => {
  const sim = quietSim({ beatCount: 1, beatInterval: 10 });
  run(sim, 9.9);
  assert.equal(sim.beats[0].runs, 0);
  run(sim, 0.2);
  assert.equal(sim.beats[0].runs, 1);
  run(sim, 20.5); // the third run's message needs a moment to reach the broker
  assert.equal(sim.beats[0].runs, 3);
  assert.equal(queue(sim).ready.length, 3);
  assert.ok(queue(sim).ready.every((m) => m.job.task === 'app.tasks.report'));
});

test('CEL-BEAT: a second beat process sends every scheduled run again', () => {
  const sim = quietSim({ beatCount: 1, beatInterval: 10 });
  run(sim, 5);
  sim.addBeat();
  run(sim, 30.5);
  assert.equal(sim.beats[0].runs + sim.beats[1].runs, 6);
  assert.equal(queue(sim).ready.length, 6);
});

// One worker (2 processes), KEDA on queue "celery" with value 10 per replica.
function scaled(cfg = {}) {
  const sim = quietSim({
    autoscale: true, autoscaleTarget: 10, autoscaleMin: 1, autoscaleMax: 6, podStartDelay: 15, scaleDownWindow: 300,
    concurrency: 2, prefetchMultiplier: 1, taskTime: 0, downstreamLatency: 100, ...cfg,
  });
  sim.addWorker();
  run(sim, 0.5);
  return sim;
}

function fill(sim, n) {
  const p = sim.producers[0] ?? sim.addProducer();
  for (let i = 0; i < n; i++) p.applyAsync();
  run(sim, 1);
}

test('HPA-ALGORITHM + HPA-SYNC + A32: replicas = ceil(messages / value), decided every 15 s, pods start 15 s later', () => {
  const sim = scaled();
  fill(sim, 32);
  run(sim, 14);
  const ready = queue(sim).ready.length; // early ack frees prefetch, so 4 have left the queue
  assert.equal(sim.autoscaler.metric, ready); // amqp: ready only
  assert.equal(sim.autoscaler.desired, Math.ceil(ready / 10));
  assert.equal(sim.autoscaler.desired, 3);
  assert.equal(sim.workers.length, 1);
  run(sim, 15);
  assert.equal(sim.workers.length, 3);
});

test('KEDA-RABBITMQ: over amqp prefetched messages are invisible; http counts them', () => {
  for (const protocol of ['amqp', 'http']) {
    const sim = scaled({ autoscaleProtocol: protocol });
    fill(sim, 10);
    run(sim, 14);
    const q = queue(sim);
    const unacked = q.consumers[0].unacked; // reserved in the worker (2 more are executing, already acked)
    assert.equal(unacked, 2);
    assert.equal(sim.autoscaler.metric, q.ready.length + (protocol === 'http' ? unacked : 0), protocol);
  }
});

test('HPA-ALGORITHM: no change within the 10% tolerance', () => {
  const sim = scaled({ autoscaleTarget: 20 });
  fill(sim, 25); // 21 ready: ceil(21 / 20) = 2, but 21/20 is within 10% of the target
  run(sim, 14);
  assert.equal(sim.autoscaler.metric, 21);
  assert.equal(sim.autoscaler.desired, 1);
});

test('HPA-BEHAVIOR: scale-up adds at most double or +4 per step', () => {
  const sim = scaled({ autoscaleMax: 20 });
  fill(sim, 200);
  run(sim, 14);
  assert.equal(sim.autoscaler.desired, 20);
  assert.equal(sim.autoscaler.replicas, 5); // 1 + 4
});

test('HPA-BEHAVIOR + K8S-TERMINATION: scale-down waits for the window, then SIGTERM and SIGKILL after the grace period', () => {
  const sim = scaled({ scaleDownWindow: 60, downstreamLatency: 300 });
  fill(sim, 40);
  run(sim, 30); // t≈31.5: scaled 1 → 4 at t=15, the new pods running since t=30
  assert.equal(sim.autoscaler.replicas, 4);
  for (const q of sim.broker.queues.values()) q.ready = []; // the backlog disappears (e.g. purged)
  run(sim, 70);
  assert.equal(sim.autoscaler.replicas, 4); // t=90: the window still holds the recommendation of t=30
  run(sim, 16);
  assert.equal(sim.autoscaler.stats.down, 3); // t=105: SIGTERM to the 3 newest pods
  assert.equal(sim.workers.length, 4); // still running their 300 s tasks (warm shutdown)
  run(sim, 30);
  assert.equal(sim.autoscaler.stats.killed, 3); // SIGKILL 30 s later
  assert.equal(sim.workers.length, 1);
});

test('CEL-BEAT: the beat knob starts and stops beat processes while running', () => {
  const sim = quietSim({ beatInterval: 10 });
  sim.setBeatCount(2);
  run(sim, 10.5);
  assert.equal(queue(sim).ready.length, 2); // both beats sent the same run
  sim.setBeatCount(0);
  run(sim, 20);
  assert.equal(sim.beats.length, 0);
  assert.equal(queue(sim).ready.length, 2);
});

test('KEDA-RESTORE-REPLICAS + HPA-SYNC: the HPA overrides a manual worker count; deleting it keeps the current count', () => {
  const sim = scaled();
  sim.setWorkerCount(4); // kubectl scale: the queue is empty, so the HPA wants 1
  run(sim, 15);
  assert.equal(sim.autoscaler.replicas, 1);
  sim.setAutoscale(false);
  sim.setWorkerCount(3);
  run(sim, 60);
  assert.equal(sim.autoscaler, null);
  assert.equal(sim.workers.filter((w) => !w.shutdown).length, 3);
  sim.setAutoscale(true);
  run(sim, 16); // its first check is 15 s after it is created
  assert.equal(sim.autoscaler.replicas, 1);
});

test('A30: a revoke does not reach a worker partitioned from the broker', () => {
  const { sim, p } = setup({}, 2);
  const job = p.applyAsync();
  run(sim, 0.2);
  sim.workers[0].setPartitioned(true);
  sim.revoke([job]);
  assert.ok(!sim.workers[0].revoked.has(taskId(job)));
  assert.ok(sim.workers[1].revoked.has(taskId(job)));
});
