// Each app replica and worker has its own copy of its Celery settings; "apply to all" copies
// them to its peers and to the template that new instances start from.

import test from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run } from './helpers.js';

function twoWorkers(cfg = {}) {
  const sim = quietSim({ concurrency: 2, restartDelay: 1, ...cfg });
  sim.addWorker();
  sim.addWorker();
  run(sim, 0.5);
  return { sim, w1: sim.workers[0], w2: sim.workers[1] };
}

test('CEL-CONCURRENCY: a setting changed on one worker applies to that worker only, at its restart', () => {
  const { sim, w1, w2 } = twoWorkers();
  w1.cfg.concurrency = 3;
  assert.equal(w2.cfg.concurrency, 2);
  w1.warmShutdown({ restart: true });
  run(sim, 3);
  assert.equal(w1.process, 'running');
  assert.equal(w1.concurrency, 3);
  assert.equal(w2.concurrency, 2);
});

test('a rolling restart starts each replacement with the settings of the worker it replaces', () => {
  const { sim, w1 } = twoWorkers();
  w1.cfg.concurrency = 3;
  sim.restartAllWorkers();
  run(sim, 3);
  assert.deepEqual(sim.workers.filter((w) => !w.shutdown).map((w) => w.concurrency), [3, 2]);
});

test('apply to all copies settings to every peer and to the template for new instances', () => {
  const { sim, w1, w2 } = twoWorkers();
  w1.cfg.concurrency = 4;
  w1.cfg.acksLate = true;
  sim.applyToAll(w1, ['concurrency']);
  assert.equal(w2.cfg.concurrency, 4);
  assert.equal(w2.cfg.acksLate, false); // only the keys of the group
  sim.addWorker();
  run(sim, 0.5);
  assert.equal(sim.workers[2].concurrency, 4);
});

test('CEL-TASK-ROUTES: each app replica routes with its own task_routes', () => {
  const sim = quietSim({ reportShare: 1 });
  const [a, b] = [sim.addProducer(), sim.addProducer()];
  a.cfg.reportRoute = 'reports';
  a.applyAsync();
  b.applyAsync();
  run(sim, 1);
  assert.equal(sim.broker.queues.get('reports').ready.length, 1);
  assert.equal(sim.broker.queues.get('celery').ready.length, 1);
});

test('shared settings (environment) still apply to every instance', () => {
  const { sim, w1, w2 } = twoWorkers({ restartDelay: 7 });
  assert.equal(w1.cfg.restartDelay, 7);
  sim.cfg.restartDelay = 2;
  assert.equal(w2.cfg.restartDelay, 2);
});

test('apply to all reaches beats too: each beat keeps its own interval until then', () => {
  const sim = quietSim({ beatCount: 2, beatInterval: 10 });
  const [b1, b2] = sim.beats;
  b1.cfg.beatInterval = 30;
  assert.equal(b2.interval, 10);
  sim.applyToAll(b1, ['beatInterval']);
  assert.equal(b2.interval, 30);
  assert.equal(sim.addBeat().interval, 30);
});
