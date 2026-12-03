import { Engine } from './engine.js';
import { Network } from './network.js';

// One running simulation: engine + network + whatever components the stack builds.
export function createSim(stack, scenario, seed = 1) {
  const engine = new Engine(seed);
  const cfg = { ...stack.defaults, ...scenario.cfg };
  const sim = {
    stack,
    scenario,
    engine,
    cfg,
    network: new Network(engine, cfg),
    rateMultiplier: 1,
    latencies: [],
    series: [],
    step: (dt) => engine.step(dt),
    get time() {
      return engine.time;
    },
  };
  stack.build(sim);
  scenario.setup?.(sim);

  let last = { ...engine.counts };
  engine.every(1, () => {
    sim.series.push({ t: engine.time, ...stack.sample(sim, engine.counts, last) });
    if (sim.series.length > 180) sim.series.shift();
    last = { ...engine.counts };
    if (sim.latencies.length > 300) sim.latencies.splice(0, sim.latencies.length - 300);
  });
  return sim;
}

// Rate of a counter over the last sample interval.
export const rate = (now, last, key) => (now[key] || 0) - (last[key] || 0);
