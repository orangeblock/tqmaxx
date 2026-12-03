// One redis-py style connection from a client process to the Redis server.
// Opened on first use; a command with no reply within redis_socket_timeout raises
// TimeoutError and drops the connection; a lost connection fails its pending commands.
// ref: CEL-REDIS-TIMEOUTS, A24

let nextCmd = 1;

export class RedisConn {
  // owner: { sim, engine, id, kind, name }
  constructor(owner, label) {
    this.owner = owner;
    this.sim = owner.sim;
    this.engine = owner.engine;
    this.label = `${owner.name} ${label}`;
    this.conn = null;
    this.pending = new Map(); // id -> { cb, deadline }
    this.connecting = null; // calls waiting for a connect attempt to an unreachable host
    this.onMessage = null;
    this.onClosed = null;
    // Drawn and isolated as the owner; frames come here.
    this.client = {
      id: owner.id, kind: owner.kind, name: owner.name,
      onFrame: (conn, f) => this.onFrame(conn, f),
      onConnectionClosed: (conn, reason) => this.onConnectionClosed(conn, reason),
    };
  }

  get open() {
    return !!this.conn?.open.client;
  }

  get timeout() {
    return this.sim.cfg.redisSocketTimeout; // ref: CEL-REDIS-TIMEOUTS
  }

  // cb(err, results): results has one entry per op (sent as one pipeline).
  call(ops, cb, job = null) {
    if (this.closed) return;
    if (this.open) return this.send(ops, cb, job);
    if (this.connecting) return this.connecting.push([ops, cb, job]);
    if (this.unreachable) {
      // ref: A24 (no answer to the connect: it completes when the network heals, or times out)
      this.connecting = [[ops, cb, job]];
      const deadline = this.engine.time + this.timeout;
      const attempt = () => {
        if (!this.connecting) return;
        if (!this.unreachable || this.engine.time >= deadline) {
          const calls = this.connecting;
          this.connecting = null;
          if (this.unreachable) for (const [, c] of calls) c(`TimeoutError: connect timed out after ${this.timeout}s`);
          else for (const call of calls) this.call(...call);
          return;
        }
        this.engine.after(Math.min(0.5, deadline - this.engine.time), attempt);
      };
      this.engine.after(0.5, attempt);
      return;
    }
    const conn = this.sim.network.connect(this.client, this.sim.redis);
    if (!conn) return void this.engine.after(0, () => cb('ConnectionError: connection refused'));
    conn.label = this.label;
    this.conn = conn;
    this.send(ops, cb, job);
  }

  get unreachable() {
    const net = this.sim.network;
    return net.isolated.has(this.owner.id) || net.isolated.has(this.sim.redis.id);
  }

  send(ops, cb, job) {
    const id = nextCmd++;
    const conn = this.conn;
    this.pending.set(id, { cb });
    conn.send('client', { type: 'cmd', id, ops, msg: job ? { job } : undefined });
    this.engine.after(this.timeout, () => {
      if (this.pending.has(id) && this.conn === conn) conn.close('client', { reason: `socket timeout (${this.timeout}s)` });
    });
  }

  onFrame(conn, f) {
    if (conn !== this.conn) return;
    if (f.type === 'reply') {
      const p = this.pending.get(f.id);
      if (!p) return;
      this.pending.delete(f.id);
      p.cb(null, f.results);
    } else if (f.type === 'message') {
      this.onMessage?.(f.channel, f.value);
    }
  }

  onConnectionClosed(conn, reason) {
    if (conn !== this.conn) return;
    this.conn = null;
    if (this.closed) return;
    const err = reason.startsWith('socket timeout') ? `TimeoutError: ${reason}` : `ConnectionError: ${reason}`;
    const calls = [...this.pending.values()];
    this.pending.clear();
    for (const p of calls) p.cb(err);
    this.onClosed?.(reason);
  }

  // The owning process exits (FIN) or its host disappears (no FIN). Callbacks stop.
  close(reason, { vanish = false } = {}) {
    this.closed = true;
    this.pending.clear();
    this.connecting = null;
    if (!this.conn) return;
    if (vanish) this.conn.vanish('client', reason);
    else this.conn.close('client', { reason });
  }
}
