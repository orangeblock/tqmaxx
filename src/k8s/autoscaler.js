// A KEDA RabbitMQ scaler feeding a Kubernetes HorizontalPodAutoscaler that scales the
// worker Deployment. Scaling between min and max replicas is the HPA's job; KEDA only
// supplies the queue-length metric. Scale to zero is not modelled (min replicas >= 1).

export class Autoscaler {
  constructor(sim) {
    const c = sim.cfg;
    this.sim = sim;
    this.engine = sim.engine;
    this.kind = 'autoscaler';
    this.id = 'autoscaler';
    this.name = 'KEDA + HPA';
    this.queue = 'celery';
    this.value = c.autoscaleTarget; // ref: KEDA-RABBITMQ (mode QueueLength, value per replica)
    this.minReplicas = c.autoscaleMin;
    this.maxReplicas = c.autoscaleMax;
    this.protocol = c.autoscaleProtocol; // ref: KEDA-RABBITMQ (amqp counts ready only)
    this.syncPeriod = 15; // ref: HPA-SYNC
    this.downWindow = c.scaleDownWindow; // ref: HPA-BEHAVIOR (default 300 s)
    this.podStartDelay = c.podStartDelay; // ref: A32
    this.grace = c.terminationGrace; // ref: K8S-TERMINATION (default 30 s)
    this.starting = 0;
    this.recs = [];
    this.metric = 0;
    this.desired = this.replicas;
    this.last = 'no change yet';
    this.stats = { up: 0, down: 0, killed: 0 };
    this.timer = this.engine.every(this.syncPeriod, () => this.sync());
  }

  // ScaledObject deleted: the HPA goes away. Pods already starting or terminating carry on.
  stop() {
    this.timer.cancel();
  }

  get countUnacked() {
    return this.protocol === 'http';
  }

  // Pods running (not terminating) plus pods still starting.
  get replicas() {
    return this.sim.workers.filter((w) => !w.shutdown && !w.removed).length + this.starting;
  }

  measure() {
    const q = this.sim.broker.queues.get(this.queue);
    if (!this.sim.broker.up || !q) return null;
    // unacked counts every delivery from the queue not yet acked, including ones held by a cancelled consumer
    const unacked = [...this.sim.broker.conns].reduce((a, c) => a + [...c.chan.unacked.values()].filter((e) => e.q === q).length, 0);
    return q.ready.length + (this.countUnacked ? unacked : 0);
  }

  // ref: HPA-ALGORITHM, HPA-BEHAVIOR, KEDA-SCALEDOBJECT
  sync() {
    const now = this.engine.time;
    const metric = this.measure();
    if (metric == null) {
      this.last = `t=${now.toFixed(0)}s: metric unavailable, no change`;
      return;
    }
    this.metric = metric;
    const current = this.replicas;
    // AverageValue: desired = ceil(metric / value), skipped within the 10% tolerance
    let rec = Math.ceil(metric / this.value);
    if (current > 0 && Math.abs(metric / (this.value * current) - 1) <= 0.1) rec = current;
    rec = Math.min(this.maxReplicas, Math.max(this.minReplicas, rec));
    this.recs.push({ t: now, rec });
    this.recs = this.recs.filter((r) => now - r.t <= this.downWindow);
    let next = current;
    if (rec > current) {
      // scale-up policies: +100% or +4 pods per 15 s, whichever is more
      next = Math.min(rec, Math.max(current * 2, current + 4));
    } else {
      // scale-down stabilization: the highest recommendation within the window
      next = Math.min(current, Math.max(...this.recs.map((r) => r.rec)));
    }
    this.desired = rec;
    if (next === current) {
      this.last = `t=${now.toFixed(0)}s: ${metric} msgs → ${rec} wanted, keeping ${current}${rec < current ? ' (scale-down window)' : ''}`;
      return;
    }
    this.last = `t=${now.toFixed(0)}s: ${metric} msgs → ${rec} wanted, scaled ${current} → ${next}`;
    this.engine.log('warn', `autoscaler: ${this.last.split(': ')[1]}`);
    if (next > current) this.scaleUp(next - current);
    else this.scaleDown(current - next);
  }

  // New pods need time to be scheduled and start before the worker connects. ref: A32
  scaleUp(n) {
    this.stats.up += n;
    this.starting += n;
    for (let i = 0; i < n; i++) {
      this.engine.after(this.podStartDelay, () => {
        this.starting--;
        this.sim.addWorker();
      });
    }
  }

  // Pod deletion: SIGTERM (Celery's warm shutdown), then SIGKILL when the grace period ends.
  // The newest pods go first. ref: K8S-TERMINATION, CEL-WARM-SHUTDOWN, A32
  scaleDown(n) {
    this.stats.down += n;
    const pods = this.sim.workers.filter((w) => !w.shutdown && !w.removed).slice(-n);
    for (const w of pods) {
      w.warmShutdown();
      this.engine.after(this.grace, () => {
        if (w.removed || w.process !== 'running') return;
        this.stats.killed++;
        this.engine.log('error', `autoscaler: ${w.name} still busy after the ${this.grace}s grace period, SIGKILL`);
        w.removed = true;
        w.kill();
        this.sim.removeWorker(w);
      });
    }
  }
}
