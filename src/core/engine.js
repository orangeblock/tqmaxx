// Simulation clock, timers, seeded randomness, event log and job bookkeeping.
// Knows nothing about any particular queueing system.

// mulberry32: small seeded PRNG so a scenario replays identically.
function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class Engine {
  constructor(seed = 1) {
    this.random = mulberry32(seed);
    this.time = 0;
    this.timers = [];
    this.events = [];
    this.onEvent = null;
    this.jobs = 0;
    this.counts = {};
    this.tickers = [];
  }

  exp(mean) {
    return -Math.log(1 - this.random()) * mean;
  }

  chance(p) {
    return this.random() < p;
  }

  // Returns a handle; cancel() stops it from firing.
  after(delay, fn) {
    const timer = { at: this.time + delay, fn, cancelled: false, cancel() { this.cancelled = true; } };
    let i = this.timers.length;
    while (i > 0 && this.timers[i - 1].at > timer.at) i--;
    this.timers.splice(i, 0, timer);
    return timer;
  }

  every(interval, fn) {
    const handle = { cancelled: false, cancel() { this.cancelled = true; } };
    const run = () => {
      if (handle.cancelled) return;
      fn();
      this.after(interval, run);
    };
    this.after(interval, run);
    return handle;
  }

  // Called every step with dt, for things that are continuous rather than event-driven.
  // A ticker whose owner has been removed from the sim is dropped.
  onTick(fn, owner = null) {
    this.tickers.push({ fn, owner });
  }

  count(key, n = 1) {
    this.counts[key] = (this.counts[key] || 0) + n;
  }

  log(level, msg) {
    const e = { t: this.time, level, msg };
    this.events.push(e);
    if (this.events.length > 300) this.events.shift();
    this.onEvent?.(e);
  }

  newJob(origin) {
    const job = { id: ++this.jobs, createdAt: this.time, completions: 0, fate: 'in flight', history: [] };
    this.jobLog(job, `Created by ${origin}`);
    return job;
  }

  jobLog(job, msg) {
    job.history.push({ t: this.time, msg });
    if (job.history.length > 40) job.history.shift();
  }

  // Ground truth: the message is gone and nobody will process it.
  lose(job, reason) {
    if (job.fate === 'lost' || job.fate === 'publish failed') return;
    // The sender is still waiting for a publisher confirm, so it will resend or raise: not a silent loss.
    if (job.inSender) {
      this.jobLog(job, `Broker copy gone (${reason}); apply_async still waiting for its confirm`);
      return;
    }
    job.fate = 'lost';
    this.count('lost');
    this.jobLog(job, `LOST: ${reason}`);
  }

  step(dt) {
    const end = this.time + dt;
    while (this.timers.length && this.timers[0].at <= end) {
      const t = this.timers.shift();
      this.time = Math.max(this.time, t.at);
      if (!t.cancelled) t.fn();
    }
    this.time = end;
    if (this.tickers.some((t) => t.owner?.removed)) this.tickers = this.tickers.filter((t) => !t.owner?.removed);
    for (const t of this.tickers) t.fn(dt);
  }
}
