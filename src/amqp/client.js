// Behaviour shared by every AMQP 0-9-1 client process: connecting, heartbeats,
// reconnecting, and the three ways a client can fail.

export const OS_TCP_DETECT_SECONDS = 660; // ref: RMQ-HEARTBEAT-DISABLED

// Called every tick by both ends of a connection.
// ref: RMQ-HEARTBEAT (frames every timeout/2; any traffic counts; two missed = unreachable)
export function tickHeartbeat(engine, conn, side, timeout) {
  if (!conn.open[side]) return;
  const now = engine.time;
  if (timeout > 0) {
    conn.hbSent ??= { client: now, server: now };
    if (now - conn.hbSent[side] >= timeout / 2) {
      conn.send(side, { type: 'heartbeat' });
      conn.hbSent[side] = now;
    }
    if (now - conn.lastHeard[side] > timeout) {
      conn.close(side, { reason: `missed heartbeats for ${timeout}s` });
    }
  } else if (conn.brokenSince != null && now - conn.brokenSince > OS_TCP_DETECT_SECONDS) {
    conn.close(side, { reason: 'TCP stack detected dead peer (heartbeats disabled)' });
  }
}

// A connection may carry its own negotiated timeout (producers use none); otherwise the setting applies.
export const heartbeatOf = (conn, cfg) => conn.heartbeat ?? cfg.heartbeat;

export class AmqpClient {
  constructor(sim, kind, name) {
    this.sim = sim;
    this.engine = sim.engine;
    this.kind = kind;
    this.name = name;
    this.id = `${kind}:${name}`;
    this.process = 'running'; // running | dead
    this.conn = null;
    this.reconnectAt = null;
    this.restartAt = null;
    this.engine.onTick(() => {
      if (this.conn) tickHeartbeat(this.engine, this.conn, 'client', heartbeatOf(this.conn, this.sim.cfg));
    }, this);
  }

  get connected() {
    return !!this.conn && this.conn.open.client;
  }

  get partitioned() {
    return this.sim.network.isolated.has(this.id);
  }

  status() {
    if (this.process === 'dead') return this.restartAt ? `DEAD, restart in ${Math.max(0, this.restartAt - this.engine.time).toFixed(0)}s` : 'DEAD';
    if (this.connected) return this.conn.broken ? 'connected (peer unreachable)' : 'connected';
    if (this.reconnectAt) return `reconnecting in ${Math.max(0, this.reconnectAt - this.engine.time).toFixed(0)}s`;
    return 'disconnected';
  }

  connect() {
    if (this.process !== 'running' || this.connected) return;
    const conn = this.sim.network.connect(this, this.sim.broker);
    if (!conn) {
      this.engine.log('warn', `${this.name}: connection refused`);
      this.scheduleReconnect();
      return;
    }
    this.conn = conn;
    this.onConnected(conn);
  }

  // ref: RMQ-CLIENT-RECOVERY (reconnect loop is app behaviour)
  scheduleReconnect() {
    if (this.reconnectAt || this.process !== 'running') return;
    this.reconnectAt = this.engine.time + this.sim.cfg.reconnectInterval;
    this.engine.after(this.sim.cfg.reconnectInterval, () => {
      this.reconnectAt = null;
      this.connect();
    });
  }

  onConnectionClosed(conn, reason) {
    if (conn !== this.conn) return;
    this.conn = null;
    if (this.process === 'running') this.engine.log('warn', `${this.name}: connection closed (${reason})`);
    this.onDisconnected(conn, reason);
    this.scheduleReconnect();
  }

  // kill -9: the kernel closes the socket, so the broker sees it immediately (ref: OS-EXIT-CLOSES-FDS)
  kill() {
    if (this.process === 'dead') return;
    this.engine.log('error', `${this.name}: process killed`);
    this.die();
    this.conn?.close('client', { reason: 'client process exited' });
  }

  // Host lost (power, kernel panic): no FIN is sent; the broker must notice via heartbeats.
  crashHost() {
    if (this.process === 'dead') return;
    this.engine.log('error', `${this.name}: host lost`);
    this.die();
    this.conn?.vanish('client', 'host lost');
  }

  die() {
    this.process = 'dead';
    this.onDeath();
    const delay = this.sim.cfg.restartDelay;
    if (delay > 0) {
      this.restartAt = this.engine.time + delay;
      this.engine.after(delay, () => this.restart());
    }
  }

  restart() {
    if (this.process !== 'dead' || this.removed) return;
    this.process = 'running';
    this.restartAt = null;
    this.engine.log('info', `${this.name}: process started`);
    this.connect();
  }

  setPartitioned(on) {
    this.sim.network.setIsolated(this, on);
    this.engine.log(on ? 'error' : 'info', `${this.name}: network ${on ? 'partitioned from broker' : 'partition healed'}`);
  }

  // hooks for subclasses
  onConnected() {}
  onDisconnected() {}
  onDeath() {}
  onFrame() {}
}
