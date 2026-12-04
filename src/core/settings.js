// A component's own copy of the settings named in `keys`, taken from `from`: another instance,
// or the shared config, which is the template for new instances. Any other key reads through
// to the shared sim.cfg, so environment settings stay global.
export function ownSettings(sim, keys, from = sim.cfg) {
  const cfg = Object.create(sim.cfg);
  for (const k of keys) cfg[k] = from[k];
  return cfg;
}
