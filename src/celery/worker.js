// A Celery 5.7 worker node: the main process holds the AMQP connection and the reserved
// (prefetched) requests; a prefork pool of child processes executes tasks.

import { AmqpClient } from '../amqp/client.js';

const SPAWN_TIME = 0.5; // ref: A8

export class CeleryWorker extends AmqpClient {
  constructor(sim, name) {
    super(sim, 'worker', name);
    this.reserved = [];
    this.children = [];
    this.nextPid = 100;
    this.shutdown = null; // null | 'warm'
    this.slowFactor = 1;
    this.retries = 0;
    this.stats = { succeeded: 0, failed: 0, workerLost: 0, timeLimit: 0, ackFailed: 0 };
    this.startPool();
  }

  // ref: CEL-CONCURRENCY (the concurrency in effect when the process started)
  startPool() {
    this.concurrency = this.sim.cfg.concurrency;
    this.children = [];
    for (let i = 0; i < this.concurrency; i++) this.children.push(this.newChild(0));
  }

  newChild(spawnTime) {
    return { pid: this.nextPid++, state: spawnTime ? 'spawning' : 'idle', readyAt: this.engine.time + spawnTime, task: null, done: 0 };
  }

  // ref: CEL-PREFETCH
  get prefetchCount() {
    return this.sim.cfg.prefetchMultiplier * this.concurrency;
  }

  onConnected(conn) {
    this.retries = 0;
    this.acksLate = this.sim.cfg.acksLate;
    conn.send('client', { type: 'consume', queue: 'tasks', prefetch: this.prefetchCount, autoAck: false });
  }

  // ref: CEL-RECONNECT, A10 (growing wait, give up after broker_connection_max_retries)
  scheduleReconnect() {
    if (this.reconnectAt || this.process !== 'running' || this.shutdown) return;
    this.retries++;
    if (this.retries > this.sim.cfg.maxConnRetries) {
      this.engine.log('error', `${this.name}: gave up after ${this.sim.cfg.maxConnRetries} connection retries, exiting`);
      this.die();
      return;
    }
    const wait = Math.min(this.retries, 10);
    this.reconnectAt = this.engine.time + wait;
    this.engine.after(wait, () => {
      this.reconnectAt = null;
      this.connect();
    });
  }

  onFrame(conn, f) {
    if (f.type !== 'deliver') return;
    // ref: CEL-RESERVED
    this.reserved.push({ tag: f.tag, msg: f.msg, conn });
    this.engine.jobLog(f.msg.job, `Reserved by ${this.name}`);
    this.schedule();
  }

  schedule() {
    if (this.process !== 'running' || this.shutdown) return;
    for (const child of this.children) {
      if (child.state === 'spawning' && this.engine.time >= child.readyAt) child.state = 'idle';
      // ref: A6 (hand work only to idle processes)
      if (child.state === 'idle' && this.reserved.length) this.execute(child, this.reserved.shift());
    }
  }

  execute(child, req) {
    const c = this.sim.cfg;
    const job = req.msg.job;
    const engine = this.engine;
    // ref: CEL-ACK-EARLY (acknowledged just before the task executes)
    if (!this.acksLate) this.settle(req, 'ack');

    const ds = this.sim.downstream.cfg();
    let dur = engine.exp(c.taskTime) * this.slowFactor + ds.latency;
    let outcome = 'success';
    if (job.poison === 'oom') {
      outcome = 'killed';
      dur *= 0.5;
    } else if (job.poison === 'raise' || engine.chance(ds.errorRate) || engine.chance(c.taskErrorRate)) {
      outcome = 'raise';
    }
    // ref: CEL-TIME-LIMITS (hard limit kills the process; soft limit raises inside the task)
    if (c.hardTimeLimit > 0 && dur > c.hardTimeLimit && (c.softTimeLimit <= 0 || c.hardTimeLimit <= c.softTimeLimit)) {
      dur = c.hardTimeLimit;
      outcome = 'hardLimit';
    } else if (c.softTimeLimit > 0 && dur > c.softTimeLimit) {
      dur = c.softTimeLimit;
      outcome = 'softLimit';
    }

    job.executions = (job.executions || 0) + 1;
    engine.jobLog(job, `Executing in ${this.name} pid ${child.pid} (execution #${job.executions})`);
    this.sim.downstream.active++;
    child.state = 'busy';
    child.task = { req, start: engine.time, end: engine.time + dur, outcome };
    child.task.timer = engine.after(dur, () => this.complete(child));
  }

  complete(child) {
    const { req, outcome } = child.task;
    const job = req.msg.job;
    const engine = this.engine;
    this.sim.downstream.active--;
    child.task = null;

    if (outcome === 'killed' || outcome === 'hardLimit') {
      this.processDied(child, req, outcome === 'killed' ? 'OOM killer (SIGKILL)' : 'hard time limit');
      return;
    }
    if (outcome === 'success') {
      this.stats.succeeded++;
      job.completions++;
      job.fate = 'SUCCESS';
      engine.count('completed');
      this.sim.latencies.push(engine.time - job.createdAt);
      if (job.completions > 1) {
        engine.count('duplicates');
        engine.jobLog(job, `DUPLICATE: succeeded ${job.completions} times`);
        engine.log('warn', `Task #${job.id} executed more than once`);
      }
      engine.jobLog(job, `SUCCESS in ${this.name}`);
    } else {
      // ref: CEL-ACK-ON-FAILURE
      this.stats.failed++;
      engine.count('failed');
      if (job.fate !== 'SUCCESS') job.fate = 'FAILURE';
      engine.jobLog(job, outcome === 'softLimit' ? 'FAILURE: SoftTimeLimitExceeded (task did not catch it)' : 'FAILURE: task raised');
    }
    if (this.acksLate) this.settle(req, 'ack');
    this.afterTask(child);
  }

  // A pool process died while running a task (OOM, hard limit, manual SIGKILL).
  // ref: CEL-WORKER-LOST, CEL-TIME-LIMITS
  processDied(child, req, reason) {
    const job = req.msg.job;
    const engine = this.engine;
    if (reason === 'hard time limit') {
      this.stats.timeLimit++;
      engine.count('failed');
      job.fate = job.fate === 'SUCCESS' ? job.fate : 'FAILURE';
      engine.jobLog(job, 'FAILURE: TimeLimitExceeded, process killed');
      if (this.acksLate) this.settle(req, 'ack');
    } else {
      this.stats.workerLost++;
      engine.count('workerLost');
      if (this.acksLate && this.sim.cfg.rejectOnWorkerLost) {
        engine.jobLog(job, 'WorkerLostError: task_reject_on_worker_lost, requeued');
        this.settle(req, 'requeue');
      } else {
        if (job.fate !== 'SUCCESS') job.fate = 'FAILURE';
        engine.jobLog(job, 'FAILURE: WorkerLostError (message acknowledged, will not run again)');
        if (this.acksLate) this.settle(req, 'ack');
      }
    }
    engine.log('warn', `${this.name}: pool process ${child.pid} died (${reason}), replacing`);
    this.replace(child);
  }

  replace(child) {
    const i = this.children.indexOf(child);
    this.children[i] = this.newChild(SPAWN_TIME);
    this.engine.after(SPAWN_TIME + 0.001, () => this.schedule());
  }

  afterTask(child) {
    child.done++;
    child.state = 'idle';
    const max = this.sim.cfg.maxTasksPerChild;
    // ref: CEL-MAX-TASKS-PER-CHILD
    if (max > 0 && child.done >= max) {
      this.engine.log('info', `${this.name}: process ${child.pid} reached max tasks per child (${max}), replacing`);
      this.replace(child);
    }
    if (this.shutdown === 'warm' && this.children.every((ch) => !ch.task)) return this.exit('warm shutdown complete');
    this.schedule();
  }

  settle(req, how) {
    const open = req.conn === this.conn && this.connected;
    if (!open) {
      // ref: CEL-CONN-LOSS (channel is gone; the broker redelivers the message)
      this.stats.ackFailed++;
      this.engine.count('ackFailed');
      this.engine.jobLog(req.msg.job, `Could not ${how}: channel closed, broker will redeliver`);
      return;
    }
    const frame = how === 'ack' ? { type: 'ack', tag: req.tag } : { type: 'reject', tag: req.tag, requeue: how === 'requeue' };
    this.conn.send('client', frame);
  }

  // Manual SIGKILL of one pool process (simulates the OOM killer picking it).
  killChild(pid) {
    const child = this.children.find((ch) => ch.pid === pid);
    if (!child || this.process !== 'running') return;
    if (!child.task) {
      this.engine.log('warn', `${this.name}: idle pool process ${pid} killed, replacing`);
      this.replace(child);
      return;
    }
    child.task.timer.cancel();
    const req = child.task.req;
    this.sim.downstream.active--;
    child.task = null;
    this.processDied(child, req, 'SIGKILL');
  }

  onDisconnected(conn) {
    // ref: A3 (reserved deliveries from the closed channel can no longer be acked)
    const dropped = this.reserved.filter((r) => r.conn === conn);
    this.reserved = this.reserved.filter((r) => r.conn !== conn);
    for (const r of dropped) this.engine.jobLog(r.msg.job, `${this.name} dropped reserved task (channel closed)`);
    // ref: CEL-CONN-LOSS
    if (this.sim.cfg.cancelOnConnLoss && this.acksLate && this.process === 'running') {
      for (const child of this.children) {
        if (!child.task || child.task.req.conn !== conn) continue;
        child.task.timer.cancel();
        this.sim.downstream.active--;
        this.engine.jobLog(child.task.req.msg.job, 'Cancelled: connection lost (worker_cancel_long_running_tasks_on_connection_loss)');
        child.task = null;
        this.replace(child);
      }
    }
  }

  // Whole node dies (kill -9 of the main process; children get KILL too).
  // ref: CEL-KILL
  onDeath() {
    for (const child of this.children) {
      if (!child.task) continue;
      child.task.timer.cancel();
      this.sim.downstream.active--;
      const job = child.task.req.msg.job;
      if (this.acksLate) this.engine.jobLog(job, `${this.name} died mid-task; unacked, broker will redeliver`);
      else this.engine.lose(job, `${this.name} died mid-task; it was acked before execution`);
      child.task = null;
    }
    for (const r of this.reserved) this.engine.jobLog(r.msg.job, `${this.name} died; reserved task is unacked, broker will redeliver`);
    this.reserved = [];
  }

  restart() {
    if (this.process !== 'dead' || this.removed) return;
    this.startPool();
    super.restart();
  }

  // ref: CEL-WARM-SHUTDOWN
  warmShutdown() {
    if (this.shutdown || this.process !== 'running') return;
    this.shutdown = 'warm';
    this.engine.log('info', `${this.name}: warm shutdown, finishing executing tasks`);
    if (this.children.every((ch) => !ch.task)) this.exit('warm shutdown complete');
  }

  // ref: CEL-COLD-SHUTDOWN, A7
  coldShutdown() {
    if (this.process !== 'running') return;
    this.engine.log('warn', `${this.name}: cold shutdown, terminating executing tasks`);
    this.onDeath();
    this.exit('cold shutdown');
  }

  exit(reason) {
    this.removed = true;
    this.process = 'dead';
    this.conn?.close('client', { reason });
    this.sim.removeWorker(this);
  }

  status() {
    if (this.shutdown === 'warm' && this.process === 'running') return 'warm shutdown';
    return super.status();
  }
}
