// celery beat: one schedule entry that sends app.tasks.report every `interval` seconds.
// It publishes through the same producer pool as apply_async. Each beat process keeps its
// own schedule, so two of them send every run twice.

import { CeleryProducer } from './producer.js';
import { REPORT } from './routing.js';

export class CeleryBeat extends CeleryProducer {
  constructor(sim, name) {
    super(sim, name, 'beat');
    this.cfg.beatInterval = sim.cfg.beatInterval; // its own copy, like the other settings
    this.cfg.poisonRate = 0; // poison tasks are the web app's traffic, not the schedule's
    // ref: CEL-BEAT-INTERVAL (first run one interval after start, then one interval after the last)
    this.nextRun = sim.engine.time + this.interval;
    this.runs = 0;
  }

  get interval() {
    return this.cfg.beatInterval;
  }

  tick() {
    this.publisher.tick();
    if (this.process !== 'running' || this.engine.time < this.nextRun) return;
    this.nextRun = this.engine.time + this.interval;
    this.runs++;
    this.sim.beatRuns.push(this.engine.time);
    const job = this.applyAsync(REPORT, { countdown: 0, expires: 0 });
    job.beat = this.name;
    this.engine.jobLog(job, `Sent by ${this.name}: schedule entry 'report' (every ${this.interval}s)`);
  }

  afterReturn() {}

  status() {
    if (this.process !== 'running') return super.status();
    return `next run in ${Math.max(0, this.nextRun - this.engine.time).toFixed(0)}s`;
  }
}
