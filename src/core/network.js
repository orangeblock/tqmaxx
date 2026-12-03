// TCP-like connections between components. Reliable and ordered with constant latency
// per link: the server's own `latency` if it has one, else the network setting (ref: A5). Frames are lost only when the receiving side has already closed.
// Each side keeps its own view of whether the connection is open, because after a
// partition or a host crash the two sides find out at different times.

let nextId = 1;

export class Connection {
  constructor(net, client, server) {
    this.id = nextId++;
    this.net = net;
    this.client = client;
    this.server = server;
    this.open = { client: true, server: true };
    this.lastHeard = { client: net.engine.time, server: net.engine.time };
    this.frames = [];
    this.hostGone = false;
    this.brokenSince = null;
  }

  get partitioned() {
    return this.net.isolated.has(this.client.id) || this.net.isolated.has(this.server.id);
  }

  // True when frames cannot get through, whatever the endpoints believe.
  get broken() {
    return this.hostGone || this.partitioned;
  }

  peer(side) {
    return side === 'client' ? 'server' : 'client';
  }

  endpoint(side) {
    return side === 'client' ? this.client : this.server;
  }

  send(side, frame) {
    if (!this.open[side]) return false;
    this.frames.push({ from: side, frame, t: 0 });
    return true;
  }

  // fin: the socket was closed by the OS or the app, so the peer is told (ref: OS-EXIT-CLOSES-FDS).
  // Without fin the host vanished and the peer must detect it on its own (ref: RMQ-HEARTBEAT).
  close(side, { fin = true, reason = '' } = {}) {
    if (!this.open[side]) return;
    this.open[side] = false;
    if (fin) this.frames.push({ from: side, frame: { type: 'close', reason }, t: 0 });
    this.endpoint(side).onConnectionClosed?.(this, reason);
  }

  // The host on this side disappeared (power loss): no FIN, and nothing more gets through.
  vanish(side, reason) {
    this.hostGone = true;
    this.close(side, { fin: false, reason });
  }

  get dead() {
    return !this.open.client && !this.open.server;
  }
}

export class Network {
  constructor(engine, cfg) {
    this.engine = engine;
    this.cfg = cfg;
    this.connections = [];
    this.isolated = new Set();
    engine.onTick((dt) => this.step(dt));
  }

  // Returns null when the server is not accepting or unreachable ("connection refused").
  connect(client, server) {
    if (!server.accepting?.() || this.isolated.has(client.id) || this.isolated.has(server.id)) return null;
    const conn = new Connection(this, client, server);
    this.connections.push(conn);
    server.onAccept(conn);
    return conn;
  }

  setIsolated(component, on) {
    if (on) this.isolated.add(component.id);
    else this.isolated.delete(component.id);
  }

  step(dt) {
    const now = this.engine.time;
    for (const conn of this.connections) {
      const progress = dt / (conn.server.latency ?? this.cfg.latency);
      if (conn.broken) conn.brokenSince ??= now;
      else conn.brokenSince = null;
      // frames stall while partitioned and resume when it heals, as TCP retransmits
      if (conn.partitioned || conn.hostGone) continue;
      const arrived = [];
      for (const f of conn.frames) {
        f.t += progress;
        if (f.t >= 1) arrived.push(f);
      }
      if (!arrived.length) continue;
      conn.frames = conn.frames.filter((f) => !arrived.includes(f));
      for (const f of arrived) this.deliver(conn, f);
    }
    this.connections = this.connections.filter((c) => {
      if (!c.dead) return true;
      if (c.hostGone) c.frames.forEach((f) => f.frame.onDrop?.());
      return c.frames.length > 0 && !c.hostGone;
    });
  }

  deliver(conn, f) {
    const to = conn.peer(f.from);
    if (!conn.open[to]) {
      f.frame.onDrop?.();
      return;
    }
    conn.lastHeard[to] = this.engine.time;
    if (f.frame.type === 'close') {
      conn.close(to, { fin: false, reason: `peer closed: ${f.frame.reason}` });
      return;
    }
    conn.endpoint(to).onFrame(conn, f.frame);
  }
}
