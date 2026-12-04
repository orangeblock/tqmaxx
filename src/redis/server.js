// A single Redis 8 server used as Celery's result backend: string keys with TTLs,
// pub/sub channels, and RDB / AOF persistence. Commands arrive as frames over core/network.

// ref: REDIS-RDB (redis.conf default save points: seconds, minimum changes)
const SAVE_POINTS = [[3600, 1], [300, 100], [60, 10000]];

export class RedisServer {
  constructor(sim, name = 'redis-1') {
    this.sim = sim;
    this.engine = sim.engine;
    this.kind = 'redis';
    this.name = name;
    this.id = `redis:${name}`;
    this.up = true;
    this.conns = new Set();
    this.data = new Map(); // key -> { value, expireAt }
    this.channels = new Map(); // channel -> Set(conn)
    this.snapshot = new Map(); // last RDB save
    this.aof = new Map(); // state as of the last AOF fsync
    this.lastSave = 0;
    this.dirty = 0; // changes since the last save
    this.stats = { commands: 0, published: 0, delivered: 0, expired: 0, saves: 0 };
    this.engine.every(0.1, () => this.expireKeys()); // ref: REDIS-EXPIRE (active expiry runs 10 times a second)
    this.engine.every(1, () => this.persist()); // ref: REDIS-AOF (appendfsync everysec)
  }

  // Round-trip half for links to this host (an environment setting).
  get latency() {
    return this.sim.cfg.redisLatency;
  }

  get persistence() {
    return this.sim.cfg.redisPersistence;
  }

  accepting() {
    return this.up;
  }

  onAccept(conn) {
    conn.subs = new Set();
    this.conns.add(conn);
  }

  // f: { type: 'cmd', id, ops: [[name, ...args], ...] } -> one reply with one result per op (a pipeline)
  onFrame(conn, f) {
    if (f.type !== 'cmd') return;
    const results = f.ops.map((op) => this.exec(conn, op));
    conn.send('server', { type: 'reply', id: f.id, results, msg: f.msg });
  }

  exec(conn, [name, ...args]) {
    this.stats.commands++;
    switch (name) {
      // ref: REDIS-SET-EX (EX sets a TTL; a SET without it discards any previous TTL)
      case 'SET': {
        const [key, value, ex] = args;
        this.data.set(key, { value, expireAt: ex > 0 ? this.engine.time + ex : null });
        this.dirty++;
        return 'OK';
      }
      // ref: REDIS-GET, REDIS-EXPIRE (an expired key is never returned)
      case 'GET':
        return this.live(args[0])?.value ?? null;
      case 'DEL':
        this.dirty++;
        return this.data.delete(args[0]) ? 1 : 0;
      // ref: REDIS-PUBSUB (sent to current subscribers only; returns how many got it)
      case 'PUBLISH': {
        const [channel, value] = args;
        const subs = this.channels.get(channel);
        this.stats.published++;
        if (!subs) return 0;
        for (const c of subs) c.send('server', { type: 'message', channel, value, msg: value?.job ? { job: value.job } : undefined });
        this.stats.delivered += subs.size;
        return subs.size;
      }
      case 'SUBSCRIBE':
        for (const ch of args) {
          if (!this.channels.has(ch)) this.channels.set(ch, new Set());
          this.channels.get(ch).add(conn);
          conn.subs.add(ch);
        }
        return conn.subs.size;
      case 'UNSUBSCRIBE':
        for (const ch of args) this.unsubscribe(conn, ch);
        return conn.subs.size;
      case 'PING':
        return 'PONG';
      default:
        return null;
    }
  }

  unsubscribe(conn, ch) {
    conn.subs.delete(ch);
    const subs = this.channels.get(ch);
    subs?.delete(conn);
    if (subs && !subs.size) this.channels.delete(ch);
  }

  live(key) {
    const e = this.data.get(key);
    if (e && e.expireAt != null && e.expireAt <= this.engine.time) {
      this.data.delete(key);
      this.stats.expired++;
      return null;
    }
    return e;
  }

  ttl(key) {
    const e = this.live(key);
    if (!e) return -2;
    return e.expireAt == null ? -1 : e.expireAt - this.engine.time;
  }

  // ref: REDIS-EXPIRE (the sim removes keys at their expiry time; Redis samples, but GET never sees them)
  expireKeys() {
    if (!this.up) return;
    for (const key of this.data.keys()) this.live(key);
  }

  // ref: REDIS-RDB, REDIS-AOF, A25
  persist() {
    if (!this.up) return;
    const now = this.engine.time;
    if (this.persistence === 'aof') {
      this.aof = copy(this.data);
      return;
    }
    if (this.persistence !== 'rdb') return;
    const since = now - this.lastSave;
    if (SAVE_POINTS.some(([s, n]) => since >= s && this.dirty >= n)) {
      this.snapshot = copy(this.data);
      this.lastSave = now;
      this.dirty = 0;
      this.stats.saves++;
      this.engine.log('info', `${this.name}: RDB snapshot saved (${this.snapshot.size} keys)`);
    }
  }

  // The process dies: its sockets close (ref: OS-EXIT-CLOSES-FDS) and memory is gone.
  crash() {
    if (!this.up) return;
    this.up = false;
    const before = this.data.size;
    for (const conn of [...this.conns]) conn.close('server', { reason: 'redis-server exited' });
    this.channels.clear();
    this.data = new Map();
    this.engine.log('error', `${this.name} crashed: ${before} key(s) in memory gone`);
  }

  // ref: REDIS-RDB, REDIS-AOF, A25 (the dataset is reloaded from disk at once)
  start() {
    if (this.up) return;
    this.up = true;
    const src = this.persistence === 'aof' ? this.aof : this.persistence === 'rdb' ? this.snapshot : new Map();
    this.data = copy(src);
    this.expireKeys();
    this.lastSave = this.engine.time;
    this.dirty = 0;
    const from = this.persistence === 'aof' ? 'the AOF (fsync every second)' : this.persistence === 'rdb' ? `the last RDB snapshot${this.stats.saves ? '' : ' (none taken yet)'}` : 'nothing (persistence off)';
    this.engine.log('info', `${this.name} started: ${this.data.size} key(s) loaded from ${from}`);
  }

  setPartitioned(on) {
    this.sim.network.setIsolated(this, on);
    this.engine.log(on ? 'error' : 'info', `${this.name}: network ${on ? 'partitioned (unreachable)' : 'partition healed'}`);
  }

  get partitioned() {
    return this.sim.network.isolated.has(this.id);
  }

  onConnectionClosed(conn) {
    for (const ch of [...conn.subs]) this.unsubscribe(conn, ch);
    this.conns.delete(conn);
  }

  get keyCount() {
    return this.data.size;
  }

  // For the inspector: read a key without counting it as a command.
  peek(key) {
    return this.up ? this.live(key)?.value ?? null : null;
  }
}

const copy = (m) => new Map([...m].map(([k, e]) => [k, { ...e }]));
