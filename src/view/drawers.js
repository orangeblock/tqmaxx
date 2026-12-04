// One drawer per component kind. Each paints inside the rect the layout gave it.
// Boxes show state at a glance; counters and settings live in the inspector.

import { C } from './flat.js';
import { heartbeatOf } from '../amqp/client.js';

// Message states. Red and amber are kept for health and alerts, so none of these use them.
export const MSG = {
  ready: '#cbd5e1', unacked: '#60a5fa', reserved: '#a78bfa', eta: '#2dd4bf', processing: '#a3e635', dup: '#f472b6',
};
// Result states in Redis: STARTED and RETRY match executing and ETA-held, SUCCESS stays quiet.
export const STATE_COLOR = { STARTED: '#a3e635', RETRY: '#2dd4bf', SUCCESS: '#94a3b8', FAILURE: '#fb7185', REVOKED: '#5b6779' };

// Persistent = filled, transient = hollow, redelivered = amber ring, not yet on disk = faded.
function msgToken(v, x, y, size, msg, color) {
  v.token(x, y, size, color, msg.job, {
    hollow: !msg.persistent,
    ring: msg.redelivered ? C.warn : null,
    alpha: msg.persistent && !msg.onDisk ? 0.55 : 1,
  });
}

function statusColor(client) {
  if (client.process === 'dead') return C.bad;
  if (!client.connected) return C.warn;
  return client.conn.broken ? C.warn : C.muted;
}

// An app process (or beat). Pool line: open connections out of broker_pool_limit, with a
// call holding one drawn inside it; calls waiting for a free one show in the status. The
// get() line is there only when the app calls AsyncResult.get(). Counts sit next to their
// tokens, so tokens that do not fit are not drawn.
const usesGet = (p) => p.kind === 'producer' && p.cfg.resultGet === 'get';
const appHeight = (p) => (usesGet(p) ? 78 : 60);

function producer(v, p, r) {
  const dead = p.process === 'dead';
  const left = r.x + 10, inner = r.w - 20;
  v.box(r, dead ? C.deadFill : C.panel, dead ? C.bad : p.partitioned ? C.warn : p.waiting.length ? C.bad : C.line);
  // errors on the name line, status under it
  const errors = p.stats.errors + (p.results?.stats.timeouts ?? 0) + (p.results?.stats.errors ?? 0);
  const errText = errors ? `${errors} error${errors === 1 ? '' : 's'}` : '';
  const errW = errText ? v.measure(errText, 10, { mono: true }) + 8 : 0;
  v.text(p.name, left, r.y + 18, C.text, 13, 600, 'left', inner - errW);
  if (errText) v.mono(errText, r.x + r.w - 10, r.y + 18, C.bad, 10, 'right', inner);
  const status = dead || p.kind === 'beat' ? p.status()
    : p.waiting.length ? `${p.waiting.length} blocked` : p.retrying.size ? `retrying ${p.retrying.size}` : 'running';
  v.mono(status, left, r.y + 32, dead || p.waiting.length ? C.bad : p.retrying.size ? C.warn : C.muted, 10, 'left', inner);

  // pool line
  const y = r.y + 40;
  const head = `pool ${p.pool.length}/${p.poolLimit || '∞'}`;
  v.mono(head, left, y + 9, C.faint, 10);
  const cx = left + v.measure(head, 10, { mono: true }) + 6;
  const fit = Math.max(0, Math.floor((r.x + r.w - 10 - cx + 2) / 13));
  p.pool.slice(0, fit).forEach((e, i) => {
    const cell = { x: cx + i * 13, y, w: 11, h: 11 };
    v.g.strokeStyle = !e.conn ? C.warn : e.conn.broken ? C.bad : C.muted;
    v.g.lineWidth = 1;
    v.g.setLineDash([]);
    v.g.strokeRect(cell.x, cell.y, cell.w, cell.h);
    if (e.call) {
      const waitingConfirm = e.call.state === 'awaiting confirm';
      const inFlight = waitingConfirm || e.call.state === 'publishing';
      v.token(cell.x + 5.5, cell.y + 5.5, 7, inFlight ? C.frame : C.warn, e.call.job, { hollow: waitingConfirm });
    }
    if (e.conn) v.hit(cell, { kind: 'connection', id: `conn:${e.conn.id}`, conn: e.conn.id });
  });

  // requests blocked in AsyncResult.get(), coloured by the state they last saw; hollow = still PENDING
  if (!usesGet(p)) return;
  const gy = y + 18;
  const gw = [...p.results.waiting.values()];
  const label = `get() ${gw.length}`;
  v.mono(label, left, gy + 9, gw.length ? C.muted : C.faint, 10);
  const tx = left + v.measure(label, 10, { mono: true }) + 6;
  const room = Math.max(0, Math.floor((r.x + r.w - 10 - tx + 2) / 10));
  gw.slice(0, room).forEach((w, i) => v.token(tx + 3.5 + i * 10, gy + 5.5, 7, STATE_COLOR[w.state] ?? MSG.ready, w.job, { hollow: w.state === 'PENDING' }));
}

function worker(v, w, r, sim) {
  const dead = w.process === 'dead';
  const stroke = dead ? C.bad : w.partitioned || w.shutdown || w.slowFactor > 1 || !w.connected ? C.warn : C.line;
  v.box(r, dead ? C.deadFill : C.panel, stroke);
  v.text(w.name, r.x + 10, r.y + 18, C.text, 13, 600, 'left', r.w - 20);
  const nameW = v.measure(w.name, 13, { weight: 600 });
  v.mono(`-Q ${w.queues.join(',') || '-'}`, r.x + r.w - 10, r.y + 18, w.queues.length ? C.faint : C.warn, 10, 'right', r.w - 28 - nameW);
  v.mono(`${w.status()}${w.slowFactor > 1 ? ` · slow x${w.slowFactor}` : ''}`, r.x + 10, r.y + 34, statusColor(w), 11, 'left', r.w - 20);

  // prefork pool: one cell per child process
  const top = r.y + 44;
  const ah = Math.max(20, r.y + r.h - 8 - top);
  const n = w.children.length;
  const cw = Math.min(44, (r.w * 0.58 - 10) / Math.max(n, 1) - 4);
  const ch = Math.min(44, ah);
  w.children.forEach((child, i) => {
    const cell = { x: r.x + 10 + i * (cw + 4), y: top, w: cw, h: ch };
    const g = v.g;
    g.fillStyle = C.inset;
    g.fillRect(cell.x, cell.y, cell.w, cell.h);
    g.strokeStyle = child.task ? C.muted : C.line;
    g.setLineDash(child.state === 'spawning' ? [3, 3] : []);
    g.strokeRect(cell.x, cell.y, cell.w, cell.h);
    g.setLineDash([]);
    const t = child.task;
    if (t?.phase === 'storing') {
      // waiting for Redis to confirm the state write
      v.token(cell.x + cell.w / 2, cell.y + cell.h / 2, 9, MSG.processing, t.req.msg.job, { hollow: true });
    } else if (t) {
      const job = t.req.msg.job;
      const color = job.executions > 1 || job.completions > 0 ? MSG.dup : MSG.processing;
      v.token(cell.x + cell.w / 2, cell.y + cell.h / 2 - 2, 10, color, job);
      v.bar(cell.x, cell.y + cell.h - 3, cell.w, (sim.time - t.start) / (t.end - t.start), color);
    } else if (child.state === 'spawning') {
      v.mono('spawn', cell.x + cell.w / 2, cell.y + cell.h / 2 + 3, C.muted, 9, 'center', cell.w - 2);
    }
    v.hit(cell, { kind: 'child', id: `${w.id}#${child.pid}`, worker: w.id, pid: child.pid });
  });

  // reserved and ETA-held: delivered by the broker, waiting in the main process
  const rx = r.x + 10 + n * (cw + 4) + 6;
  const res = { x: rx, y: top, w: r.x + r.w - 10 - rx, h: ah };
  v.g.strokeStyle = C.line;
  v.g.strokeRect(res.x, res.y, res.w, res.h);
  const label = `reserved ${w.reserved.length}`;
  const eta = w.scheduled.length ? `eta ${w.scheduled.length}` : '';
  const oneLine = !eta || v.measure(`${label} · ${eta}`, 10, { mono: true }) <= res.w - 30;
  const maxLabel = res.w - 8;
  v.mono(oneLine && eta ? `${label} · ${eta}` : label, res.x + 4, res.y + 11, C.faint, 10, 'left', maxLabel);
  if (!oneLine) v.mono(eta, res.x + 4, res.y + 23, C.faint, 10, 'left', maxLabel);
  const tokensTop = res.y + (oneLine ? 22 : 34);
  const per = Math.max(1, Math.floor((res.w - 8) / 11));
  const held = [...w.reserved.map((d) => [d, MSG.reserved]), ...w.scheduled.map((d) => [d, MSG.eta])];
  // when the grid overflows, its last row is left empty for the "+N more" count
  const fullRows = Math.max(0, Math.floor((res.y + res.h - tokensTop + 4) / 11));
  const rows = held.length > per * fullRows ? Math.max(0, fullRows - 1) : fullRows;
  held.slice(0, per * rows).forEach(([d, color], i) => {
    msgToken(v, res.x + 8 + (i % per) * 11, tokensTop + Math.floor(i / per) * 11, 8, d.msg, color);
  });
  if (held.length > per * rows) v.mono(`+${held.length - per * rows} more`, res.x + res.w - 4, tokensTop + rows * 11 + 4, C.muted, 10, 'right', res.w - 8);
  v.hit(res, { kind: 'reserved', id: `${w.id}#reserved`, worker: w.id });
}

function downstream(v, d, r, sim) {
  const err = sim.cfg.downstreamErrorRate;
  const box = { x: r.x, y: r.y + r.h / 2 - 50, w: r.w, h: 100 };
  v.box(box, err > 0.3 ? C.deadFill : C.panel, err > 0.3 ? C.bad : sim.cfg.downstreamLatency > 3 ? C.warn : C.line);
  v.text('Downstream', box.x + 10, box.y + 20, C.text, 13, 600, 'left', box.w - 20);
  v.mono(`active   ${d.active}`, box.x + 10, box.y + 46, C.muted, 11, 'left', box.w - 20);
  v.mono(`latency  ${sim.cfg.downstreamLatency.toFixed(1)}s`, box.x + 10, box.y + 64, sim.cfg.downstreamLatency > 3 ? C.warn : C.muted, 11, 'left', box.w - 20);
  v.mono(`errors   ${Math.round(err * 100)}%`, box.x + 10, box.y + 82, err > 0.3 ? C.bad : C.muted, 11, 'left', box.w - 20);
  for (const w of sim.workers) {
    const wr = v.rects.get(w);
    if (!wr) continue;
    const busy = w.children.some((ch) => ch.task);
    v.curve([wr.x + wr.w, wr.y + wr.h / 2], [box.x, box.y + box.h / 2], busy ? (err > 0.3 ? C.bad : C.wire) : C.wireIdle, busy ? 1.5 : 1, [5, 4]);
  }
}

// Queue arguments and policy worth seeing without opening the inspector.
function queueFlags(b, q) {
  const pol = b.policy(q);
  const f = [];
  if (q.args.maxPriority) f.push(`priority ≤${q.args.maxPriority}`);
  if (pol.maxLength) f.push(`max ${pol.maxLength}`);
  if (pol.ttl) f.push(`ttl ${pol.ttl}s`);
  return f;
}

// Exchanges are nodes on the broker's left edge, where publishers' lines enter. Each queue box
// holds its ready messages and, along its bottom, one line per consumer with the deliveries it
// has not acked yet; that consumer's worker line ends at its row. Shared with the view.
const ROW_H = 18;
const ROW_GAP = 3;
const ROWS_HEAD = 14;
const QUEUE_HEAD = 57; // title, consumers line and a wrapped flags line
const DLQ_H = 58;

const liveConsumers = (b, q) => q.consumers.filter((c) => b.conns.has(c.conn));
const rowsHeight = (b, q) => {
  const n = liveConsumers(b, q).length;
  return n ? ROWS_HEAD + n * (ROW_H + ROW_GAP) : 0;
};
// at least two rows of ready tokens above the consumer rows
const queueMin = (b, q) => (q.dlq ? DLQ_H : QUEUE_HEAD + 26) + rowsHeight(b, q);
const sortedQueues = (b) => [...b.queues.values()].sort((a, c) => a.dlq - c.dlq);

function rabbitMin(b) {
  const qs = sortedQueues(b);
  return 64 + Math.max(60, qs.reduce((a, q) => a + queueMin(b, q), 0) + 8 * Math.max(0, qs.length - 1));
}

function rabbitLayout(b, r, v) {
  const queues = sortedQueues(b);
  const area = { x: r.x + 12, y: r.y + 52, w: r.w - 24, h: r.h - 64 };
  const gap = 8;
  // every queue gets its minimum; task queues share what is left
  const mins = queues.map((q) => queueMin(b, q));
  const nTask = queues.filter((q) => !q.dlq).length;
  const spare = Math.max(0, area.h - mins.reduce((a, m) => a + m, 0) - gap * (queues.length - 1));
  const queueRects = new Map();
  const consumerRows = new Map(); // conn -> Map(queue name -> row rect)
  let qy = area.y;
  queues.forEach((q, i) => {
    const h = mins[i] + (q.dlq || !nTask ? 0 : spare / nTask);
    const rowsH = rowsHeight(b, q);
    const rowsTop = qy + h - 6 - rowsH;
    const qb = { x: area.x, y: qy, w: area.w, h, rowsTop, readyBottom: rowsH ? rowsTop - 2 : qy + h };
    qy += h + gap;
    queueRects.set(q.name, qb);
    // ordered by their worker's height so the lines to the workers do not cross
    const ordered = liveConsumers(b, q).sort((a, c) => (v.ports.get(a.client.id)?.[1] ?? 0) - (v.ports.get(c.client.id)?.[1] ?? 0));
    ordered.forEach((c, k) => {
      if (!consumerRows.has(c.conn)) consumerRows.set(c.conn, new Map());
      consumerRows.get(c.conn).set(q.name, { x: qb.x + 6, y: rowsTop + ROWS_HEAD + k * (ROW_H + ROW_GAP), w: qb.w - 12, h: ROW_H });
    });
  });
  // an exchange node sits level with the title of the first queue it is bound to
  const exchangeRects = new Map();
  const used = new Set();
  for (const ex of b.exchanges.values()) {
    const first = ex.bindings.map((bd) => queueRects.get(bd.queue)).find(Boolean);
    if (!first) continue;
    let ey = first.y + 12;
    while (used.has(Math.round(ey))) ey += 24;
    used.add(Math.round(ey));
    exchangeRects.set(ex.name, { x: r.x - 6, y: ey - 6, w: 12, h: 12 });
  }
  return { area, queues: queueRects, exchanges: exchangeRects, consumers: consumerRows };
}

// One consumer on one line: worker name, its deliveries not yet acked as tokens, and the count
// against its prefetch limit (per consumer on RabbitMQ 4.x, ref: A27). The underline is the
// connection's silence against the heartbeat timeout. The count says how many there are, so
// tokens that do not fit are not drawn.
function consumerRow(v, c, rb, sim) {
  const conn = c.conn;
  const hb = heartbeatOf(conn, sim.cfg);
  const frac = hb ? (sim.time - conn.lastHeard.server) / hb : 0;
  const health = frac > 0.75 ? C.bad : frac > 0.5 ? C.warn : null;
  v.box(rb, C.inset, health ?? C.line, 3);
  const held = [...conn.chan.unacked.values()].filter((e) => e.consumer === c);
  const count = `${held.length}/${c.prefetch || '∞'}`;
  const countW = v.measure(count, 10, { mono: true });
  const nameW = Math.min(v.measure(c.client.name, 10, { mono: true }), rb.w * 0.4);
  const mid = rb.y + rb.h / 2;
  v.mono(c.client.name, rb.x + 5, mid + 3.5, C.muted, 10, 'left', nameW);
  v.mono(count, rb.x + rb.w - 5, mid + 3.5, held.length ? C.muted : C.faint, 10, 'right');
  const tx = rb.x + 5 + nameW + 8;
  const fit = Math.max(0, Math.floor((rb.x + rb.w - 5 - countW - 6 - tx) / 9));
  held.slice(0, fit).forEach(({ msg }, i) => msgToken(v, tx + 3.5 + i * 9, mid, 7, msg, MSG.unacked));
  if (hb) v.bar(rb.x + 3, rb.y + rb.h - 3, rb.w - 6, frac, health ?? C.good, 2);
  v.hit(rb, { kind: 'connection', id: `conn:${conn.id}`, conn: conn.id });
}

function rabbitmq(v, b, r, sim) {
  v.box(r, C.panel, b.up ? C.line : C.bad, 10);
  v.text('RabbitMQ', r.x + 14, r.y + 24, b.up ? C.text : C.bad, 15, 700);
  if (b.pendingFlush.length) {
    const titleW = v.measure('RabbitMQ', 15, { weight: 700 });
    v.mono(`${b.pendingFlush.length} not yet on disk`, r.x + r.w - 14, r.y + 24, C.faint, 10, 'right', r.w - 36 - titleW);
  }
  v.mono(`${b.name} · heartbeat ${sim.cfg.heartbeat ? `${sim.cfg.heartbeat}s` : 'off'}`, r.x + 14, r.y + 40, C.faint, 10, 'left', r.w - 28);

  const L = v.inner.get(b.id);
  if (!b.queues.size) v.mono('no queues declared yet', L.area.x + L.area.w / 2, L.area.y + 20, C.faint, 11, 'center');
  for (const q of b.queues.values()) {
    const qb = L.queues.get(q.name);
    const list = b.up ? q.ready : q.recovered;
    const full = b.policy(q).maxLength && list.length >= b.policy(q).maxLength;
    const idle = !q.dlq && !q.consumers.length;
    v.box(qb, C.panel2, full || idle ? C.warn : q.dlq && list.length ? C.bad : C.line, 6);
    v.hit(qb, { kind: 'queue', id: `queue:${q.name}`, name: q.name });
    const count = b.up ? String(list.length) : '-';
    const roomy = v.measure(q.name, 12, { weight: 600 }) + v.measure(`${count} ready`, 11, { mono: true }) + 24 < qb.w;
    const countText = roomy ? `${count} ready` : count;
    v.mono(countText, qb.x + qb.w - 8, qb.y + 16, C.muted, 11, 'right');
    v.text(q.name, qb.x + 8, qb.y + 16, C.text, 12, 600, 'left', qb.w - 24 - v.measure(countText, 11, { mono: true }));
    // consumers and policy flags on one line when they fit, otherwise the flags get their own
    const who = q.dlq ? 'dead-letter queue' : `${q.consumers.length} consumer${q.consumers.length === 1 ? '' : 's'}`;
    const flags = q.dlq ? [] : queueFlags(b, q);
    const line = [who, ...flags].join(' · ');
    const split = flags.length && v.measure(line, 10, { mono: true }) > qb.w - 16;
    v.mono(split ? who : line, qb.x + 8, qb.y + 31, idle ? C.warn : C.faint, 10, 'left', qb.w - 16);
    if (split) v.mono(flags.join(' · '), qb.x + 8, qb.y + 44, C.faint, 10, 'left', qb.w - 16);
    const tokensTop = qb.y + (split ? 57 : 44);
    const cols = Math.max(1, Math.floor((qb.w - 16) / 12));
    // when the grid overflows, its last row is left empty for the "+N more" count
    const fullRows = Math.max(0, Math.floor((qb.readyBottom - tokensTop + 2) / 12));
    const rows = list.length > cols * fullRows ? Math.max(0, fullRows - 1) : fullRows;
    const visible = Math.min(list.length, cols * rows);
    for (let k = 0; k < visible; k++) {
      msgToken(v, qb.x + qb.w - 12 - (k % cols) * 12, tokensTop + Math.floor(k / cols) * 12, 9, list[k], MSG.ready);
    }
    if (list.length > visible) v.mono(`+${list.length - visible} more`, qb.x + qb.w - 8, tokensTop + rows * 12 + 4, C.muted, 10, 'right', qb.w - 16);
    if (qb.readyBottom < qb.y + qb.h) {
      v.mono('consumer', qb.x + 8, qb.rowsTop + 10, C.faint, 9);
      v.mono('unacked / prefetch', qb.x + qb.w - 8, qb.rowsTop + 10, C.faint, 9, 'right');
    }
    for (const c of q.consumers) {
      const rb = L.consumers.get(c.conn)?.get(q.name);
      if (rb) consumerRow(v, c, rb, sim);
    }
  }

  for (const ex of b.exchanges.values()) {
    const eb = L.exchanges.get(ex.name);
    if (!eb) continue;
    const cx = eb.x + eb.w / 2, cy = eb.y + eb.h / 2;
    // bindings run down the padding strip between the node and the queues
    const g = v.g;
    g.strokeStyle = C.wire;
    g.lineWidth = 1.2;
    g.setLineDash([]);
    for (const bd of ex.bindings) {
      const t = L.queues.get(bd.queue);
      if (!t) continue;
      g.beginPath();
      g.moveTo(cx, cy); g.lineTo(cx + 6, cy); g.lineTo(cx + 6, t.y + 12); g.lineTo(t.x, t.y + 12);
      g.stroke();
    }
    v.token(cx, cy, 11, C.panel2, null, { shape: 'diamond' });
    v.token(cx, cy, 11, C.muted, null, { shape: 'diamond', hollow: true });
    // name, type and bindings are in the inspector
    v.hit({ x: eb.x - 4, y: eb.y - 4, w: eb.w + 8, h: eb.h + 8 }, { kind: 'exchange', id: `exchange:${ex.name}`, name: ex.name });
  }

  if (!b.up) {
    const g = v.g;
    g.fillStyle = 'rgba(40,10,10,0.6)';
    g.fillRect(r.x + 1, r.y + 36, r.w - 2, r.h - 37);
    v.text('NODE DOWN', r.x + r.w / 2, r.y + r.h / 2 - 10, C.bad, 28, 800, 'center');
    const onDisk = [...b.queues.values()].reduce((a, q) => a + q.recovered.length, 0);
    v.mono(`${onDisk} persistent message(s) on disk`, r.x + r.w / 2, r.y + r.h / 2 + 16, C.text, 11, 'center', r.w - 20);
    v.mono('will be recovered on restart', r.x + r.w / 2, r.y + r.h / 2 + 32, C.text, 11, 'center');
  }
}

// Result keys as tokens coloured by state, oldest first; a key fades in the last 20% of its TTL.
function redis(v, rd, r, sim) {
  const down = !rd.up;
  v.box(r, C.panel, down || rd.partitioned ? C.bad : C.line, 10);
  v.text('Redis', r.x + 14, r.y + 24, down ? C.bad : C.text, 15, 700);
  if (rd.partitioned) v.mono('UNREACHABLE', r.x + r.w - 14, r.y + 24, C.bad, 11, 'right');
  const c = sim.cfg;
  const ttl = !c.resultExpires ? 'none' : c.resultExpires % 86400 === 0 ? `${c.resultExpires / 86400}d` : c.resultExpires % 3600 === 0 ? `${c.resultExpires / 3600}h` : `${c.resultExpires}s`;
  const persist = { rdb: rd.stats.saves ? `RDB ${(sim.time - rd.lastSave).toFixed(0)}s ago, ${rd.dirty} unsaved` : `no RDB yet, ${rd.dirty} unsaved`, aof: 'AOF everysec', none: 'no persistence' }[c.redisPersistence];
  v.mono(`${rd.name} · ${rd.keyCount} keys · ttl ${ttl}`, r.x + 14, r.y + 40, C.faint, 10, 'left', r.w - 28);
  v.mono(persist, r.x + 14, r.y + 54, c.redisPersistence === 'rdb' && rd.dirty ? C.warn : C.faint, 10, 'left', r.w - 28);

  // the grid is centred in the box; when keys overflow, its last row holds the "+N older" count
  const box = { x: r.x + 14, y: r.y + 64, w: r.w - 28, h: r.h - 76 };
  const pitch = 11, size = 8;
  const cols = Math.max(1, Math.floor((box.w + pitch - size) / pitch));
  const gridW = cols * pitch - (pitch - size);
  const gx = box.x + (box.w - gridW) / 2;
  const entries = [...rd.data.values()].filter((e) => e.value?.job);
  const fullRows = Math.max(1, Math.floor((box.h + pitch - size) / pitch));
  const rows = entries.length > cols * fullRows ? fullRows - 1 : fullRows;
  const shown = rows ? entries.slice(-cols * rows) : [];
  shown.forEach((e, i) => {
    const left = e.expireAt == null ? Infinity : e.expireAt - sim.time;
    const alpha = c.resultExpires > 0 ? Math.max(0.25, Math.min(1, left / (c.resultExpires * 0.2))) : 1;
    v.token(gx + size / 2 + (i % cols) * pitch, box.y + size / 2 + Math.floor(i / cols) * pitch, size, STATE_COLOR[e.value.status] ?? C.muted, e.value.job, { alpha });
  });
  if (entries.length > shown.length) v.mono(`+${entries.length - shown.length} older`, gx + gridW, box.y + rows * pitch + 8, C.muted, 10, 'right', box.w);
  if (!entries.length && !down) {
    const mid = box.y + box.h / 2;
    if (c.ignoreResult) {
      v.mono('task_ignore_result', box.x + box.w / 2, mid, C.faint, 11, 'center', box.w - 8);
      v.mono('no states written', box.x + box.w / 2, mid + 16, C.faint, 11, 'center', box.w - 8);
    } else v.mono('no result keys', box.x + box.w / 2, mid, C.faint, 11, 'center', box.w - 8);
  }

  if (down) {
    const g = v.g;
    g.fillStyle = 'rgba(40,10,10,0.6)';
    g.fillRect(r.x + 1, r.y + 30, r.w - 2, r.h - 31);
    v.text('REDIS DOWN', r.x + r.w / 2, r.y + r.h / 2, C.bad, 22, 800, 'center');
    const disk = c.redisPersistence === 'aof' ? rd.aof.size : c.redisPersistence === 'rdb' ? rd.snapshot.size : 0;
    v.mono(`${disk} key(s) on disk`, r.x + r.w / 2, r.y + r.h / 2 + 18, C.text, 11, 'center');
    v.mono('will be loaded on restart', r.x + r.w / 2, r.y + r.h / 2 + 34, C.text, 11, 'center');
  }
}

// KEDA + HPA: the queue metric, the replica recommendation and the last decision.
function autoscaler(v, a, r) {
  const box = { x: r.x, y: r.y + 8, w: r.w, h: Math.min(r.h - 16, 128) };
  v.box(box, C.panel, a.stats.killed ? C.warn : C.line);
  v.text('Autoscaler', box.x + 10, box.y + 20, C.text, 13, 600, 'left', box.w - 20);
  v.mono(`"${a.queue}" ${a.metric}`, box.x + 10, box.y + 42, C.muted, 11, 'left', box.w - 20);
  v.mono(a.countUnacked ? 'ready + unacked' : 'ready only', box.x + 10, box.y + 58, C.faint, 10, 'left', box.w - 20);
  const off = a.desired !== a.replicas ? C.warn : C.muted;
  v.mono(`wants ${a.desired}`, box.x + 10, box.y + 78, off, 11, 'left', box.w - 20);
  v.mono(`has ${a.replicas}${a.starting ? ` +${a.starting} starting` : ''}`, box.x + 10, box.y + 94, off, a.starting ? 10 : 11, 'left', box.w - 20);
  if (a.stats.killed) v.mono(`SIGKILLed ${a.stats.killed}`, box.x + 10, box.y + 114, C.bad, 10, 'left', box.w - 20);
}

export const DRAWERS = { producer, beat: producer, worker, downstream, rabbitmq, redis, autoscaler };
// Inner layouts the view needs before drawing, to route connections to sub-parts.
export const INNER = { rabbitmq: rabbitLayout };
// Least height each kind needs to stay readable; the view grows the canvas rather than go below.
export const SIZE = {
  producer: appHeight, beat: appHeight, worker: () => 96, rabbitmq: rabbitMin,
  redis: () => 120, autoscaler: () => 144, downstream: () => 110,
};
// Kinds drawn at exactly their SIZE: their content does not grow with the box.
export const FIXED = new Set(['producer', 'beat']);
