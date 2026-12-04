// Every scenario runs for a while without throwing.

import test from 'node:test';
import assert from 'node:assert/strict';
import { createSim } from '../src/core/sim.js';
import { stack } from '../src/stacks/celery-rabbitmq-redis.js';
import { run } from './helpers.js';

for (const sc of stack.scenarios) {
  test(`scenario ${sc.id} runs for 120s`, () => {
    const sim = createSim(stack, sc, 1);
    run(sim, 120);
    assert.ok(sim.time >= 119);
  });
}

test('production: after two incident cycles nothing has piled up', () => {
  const sim = createSim(stack, stack.scenarios.find((sc) => sc.id === 'production'), 1);
  let maxReady = 0;
  for (let t = 0; t < 655; t++) { // just before the third cycle starts at t=660
    run(sim, 1);
    maxReady = Math.max(maxReady, sim.broker.totalReady);
  }
  assert.ok(maxReady < 1000, `max ready ${maxReady}`);
  assert.ok(sim.broker.totalReady < 300, `ready ${sim.broker.totalReady}`);
  assert.ok(sim.producers.reduce((a, p) => a + p.results.waiting.size, 0) < 1000); // get(timeout=30) caps it near rate x 30
  assert.ok(sim.redis.keyCount < 10000);
  assert.ok(sim.engine.tickers.length < 60);
});
