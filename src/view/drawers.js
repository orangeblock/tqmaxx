// One drawer per component kind. Each paints inside the rect the layout gave it.

import { C } from './flat.js';

const MSG = { ready: '#cbd5e1', unacked: '#f5b942', processing: '#4ade80', reserved: '#a78bfa', eta: '#38bdf8', storing: '#f97316', waiting: '#c084fc' };
export const STATE_COLOR = { STARTED: '#facc15', RETRY: '#38bdf8', SUCCESS: '#2dd4bf', FAILURE: '#fb7185', REVOKED: '#94a3b8' };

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

// Pool slots: dashed = not opened yet, outlined = open and idle, filled = held by a call.
function producer(v, p, r) {
  const dead = p.process === 'dead';
  v.box(r, '#17263a', dead ? C.bad : p.partitioned ? C.warn : p.waiting.length ? C.bad : C.line);
  v.text(p.name, r.x + 10, r.y + 17, C.text, 12, 600);
  v.mono(p.status(), r.x + 10, r.y + 31, dead || p.waiting.length ? C.bad : p.retrying.size ? C.warn : C.muted, 9);

  const limit = p.poolLimit || p.pool.length;
  const y = r.y + 40;
  v.mono('pool', r.x + 10, y + 9, C.faint, 9);
  const per = Math.max(1, Math.floor((r.w - 46) / 12));
  const g = v.g;
  for (let i = 0; i < Math.max(limit, 1); i++) {
    const cell = { x: r.x + 38 + (i % per) * 12, y: y + Math.floor(i / per) * 12, w: 10, h: 10 };
    const e = p.pool[i];
    if (!e) {
      g.strokeStyle = '#334155';
      g.setLineDash([2, 2]);
      g.strokeRect(cell.x, cell.y, cell.w, cell.h);
      g.setLineDash([]);
      continue;
    }
    const color = !e.call ? null : e.call.state === 'awaiting confirm' ? '#2dd4bf' : e.call.state === 'publishing' ? '#4ea1ff' : C.warn;
    g.strokeStyle = !e.conn ? C.warn : e.conn.broken ? C.bad : '#64748b';
    g.strokeRect(cell.x, cell.y, cell.w, cell.h);
    if (color) v.token(cell.x + 5, cell.y + 5, 7, color, e.call.job);
    if (e.conn) v.hit(cell, { kind: 'connection', id: `conn:${e.conn.id}`, conn: e.conn.id });
  }
  let yy = y + 12 * Math.ceil(Math.max(limit, 1) / per) + 10;
  if (p.waiting.length && yy < r.y + r.h - 20) {
    v.mono(`blocked ${p.waiting.length}`, r.x + 10, yy + 4, C.bad, 9);
    p.waiting.slice(0, per - 2).forEach((c, i) => v.token(r.x + 62 + i * 10, yy, 7, C.bad, c.job, { hollow: true }));
    yy += 14;
  }
  // requests blocked in AsyncResult.get(); hollow = still PENDING
  const gw = [...p.results.waiting.values()];
  if (gw.length && yy < r.y + r.h - 20) {
    v.mono(`get() ${gw.length}`, r.x + 10, yy + 4, MSG.waiting, 9);
    gw.slice(0, per - 2).forEach((w, i) => v.token(r.x + 62 + i * 10, yy, 7, MSG.waiting, w.job, { hollow: w.state === 'PENDING' }));
    yy += 14;
  }
  const s = p.stats;
  const g2 = p.results.stats;
  const lines = [
    [`calls ${s.calls} · retries ${s.retries}`, C.muted],
    [`OperationalError ${s.errors}`, s.errors ? C.bad : C.faint],
    ...(g2.calls ? [[`get() ok ${g2.ok} · errors ${g2.timeouts + g2.errors}`, g2.timeouts + g2.errors ? C.bad : C.faint]] : []),
    [`confirm_publish ${p.sim.cfg.confirms ? 'on' : 'off'}`, C.faint],
  ];
  lines.forEach(([t, color], i) => {
    if (yy + 14 * i < r.y + r.h - 6) v.mono(t, r.x + 10, yy + 4 + 14 * i, color, 9);
  });
}

function worker(v, w, r, sim) {
  const dead = w.process === 'dead';
  const stroke = dead ? C.bad : w.partitioned || w.shutdown || w.slowFactor > 1 || !w.connected ? C.warn : C.line;
  v.box(r, dead ? '#2a1416' : C.panel, stroke);
  v.text(w.name, r.x + 10, r.y + 17, C.text, 12, 600);
  v.mono(w.status(), r.x + 70, r.y + 17, statusColor(w), 10);
  // one consumer per queue, each with the full prefetch (ref: A27)
  v.mono(`prefetch ${w.prefetchCount || '∞'} = ${sim.cfg.prefetchMultiplier}×${w.concurrency}${w.scheduled.length ? `+${w.scheduled.length}` : ''}${w.queues.length > 1 ? ' per queue' : ''}`, r.x + r.w - 10, r.y + 17, w.scheduled.length ? MSG.eta : C.muted, 9, 'right');
  const s = w.stats;
  v.mono(`-Q ${w.queues.join(',')} · ${w.acksLate ? 'late' : 'early'} ack${w.slowFactor > 1 ? ` · slow x${w.slowFactor}` : ''} · ok ${s.succeeded} · fail ${s.failed}${s.retried ? ` · retry ${s.retried}` : ''}${s.revoked ? ` · revoked ${s.revoked}` : ''}${s.workerLost ? ` · lost proc ${s.workerLost}` : ''}${s.resultLost ? ` · state lost ${s.resultLost}` : ''}`, r.x + 10, r.y + 31, C.faint, 9);

  // prefork pool: one cell per child process
  const top = r.y + 38;
  const ah = Math.max(20, r.y + r.h - 8 - top);
  const n = w.children.length;
  const cw = Math.min(44, (r.w * 0.58 - 10) / Math.max(n, 1) - 4);
  const ch = Math.min(44, ah);
  w.children.forEach((child, i) => {
    const cell = { x: r.x + 10 + i * (cw + 4), y: top, w: cw, h: ch };
    const g = v.g;
    g.fillStyle = child.state === 'spawning' ? '#1f1a10' : '#111620';
    g.fillRect(cell.x, cell.y, cell.w, cell.h);
    g.strokeStyle = child.task ? '#3f6b4f' : '#334155';
    g.setLineDash(child.state === 'spawning' ? [3, 3] : []);
    g.strokeRect(cell.x, cell.y, cell.w, cell.h);
    g.setLineDash([]);
    const t = child.task;
    if (t?.phase === 'storing') {
      // waiting for Redis to confirm the state write
      v.token(cell.x + cell.w / 2, cell.y + cell.h / 2 - 5, 9, MSG.storing, t.req.msg.job, { hollow: true });
      if (ch > 30) v.mono('write', cell.x + cell.w / 2, cell.y + 9, MSG.storing, 7, 'center');
    } else if (t) {
      const job = t.req.msg.job;
      const color = job.executions > 1 || job.completions > 0 ? C.dup : MSG.processing;
      v.token(cell.x + cell.w / 2, cell.y + cell.h / 2 - 5, 9, color, job);
      v.bar(cell.x, cell.y + cell.h - 3, cell.w, (sim.time - t.start) / (t.end - t.start), color);
    } else if (child.state === 'spawning') {
      v.mono('spawn', cell.x + cell.w / 2, cell.y + cell.h / 2 - 2, C.warn, 8, 'center');
    }
    if (ch > 30) v.mono(String(child.pid), cell.x + cell.w / 2, cell.y + cell.h - 6, C.faint, 8, 'center');
    v.hit(cell, { kind: 'child', id: `${w.id}#${child.pid}`, worker: w.id, pid: child.pid });
  });

  // reserved (purple) and ETA-held (blue): delivered by the broker, waiting in the main process
  const rx = r.x + 10 + n * (cw + 4) + 6;
  const res = { x: rx, y: top, w: r.x + r.w - 10 - rx, h: ch };
  v.g.strokeStyle = '#3b3358';
  v.g.strokeRect(res.x, res.y, res.w, res.h);
  v.mono(`reserved ${w.reserved.length}${w.scheduled.length ? ` · eta ${w.scheduled.length}` : ''}`, res.x + 4, res.y + 9, C.faint, 8);
  const per = Math.max(1, Math.floor((res.w - 8) / 11));
  const rows = Math.max(1, Math.floor((res.h - 14) / 11));
  const held = [...w.reserved.map((d) => [d, MSG.reserved]), ...w.scheduled.map((d) => [d, MSG.eta])];
  held.slice(0, per * rows).forEach(([d, color], i) => {
    msgToken(v, res.x + 8 + (i % per) * 11, res.y + 18 + Math.floor(i / per) * 11, 8, d.msg, color);
  });
  if (held.length > per * rows) v.mono(`+${held.length - per * rows}`, res.x + res.w - 3, res.y + 9, C.warn, 8, 'right');
  v.hit(res, { kind: 'reserved', id: `${w.id}#reserved`, worker: w.id });
}

function downstream(v, d, r, sim) {
  const err = sim.cfg.downstreamErrorRate;
  const box = { x: r.x, y: r.y + r.h / 2 - 60, w: r.w, h: 120 };
  v.box(box, err > 0.3 ? '#2a1416' : '#14241c', err > 0.3 ? C.bad : C.line);
  v.text('Downstream API', box.x + 10, box.y + 20, C.text, 12, 600);
  v.mono('(your dependency)', box.x + 10, box.y + 36, C.faint, 9);
  v.mono(`active   ${d.active}`, box.x + 10, box.y + 58);
  v.mono(`latency  ${sim.cfg.downstreamLatency.toFixed(1)}s`, box.x + 10, box.y + 76, sim.cfg.downstreamLatency > 3 ? C.warn : C.muted);
  v.mono(`errors   ${Math.round(err * 100)}%`, box.x + 10, box.y + 94, err > 0.3 ? C.bad : C.muted);
  for (const w of sim.workers) {
    const wr = v.rects.get(w);
    if (!wr) continue;
    const busy = w.children.some((ch) => ch.task);
    v.curve([wr.x + wr.w, wr.y + wr.h / 2], [box.x, box.y + box.h / 2], busy ? (err > 0.3 ? C.bad : '#64748b') : 'rgba(100,116,139,0.18)', busy ? 1.5 : 1, [5, 4]);
  }
}

// Short summary of a queue's arguments and the policy that applies to it.
function queueFlags(b, q) {
  const pol = b.policy(q);
  const f = [q.dlq ? 'dead-letter queue' : 'durable'];
  if (q.args.maxPriority) f.push(`x-max-priority ${q.args.maxPriority}`);
  if (pol.maxLength) f.push(`max-length ${pol.maxLength} ${pol.overflow}`);
  if (pol.ttl) f.push(`ttl ${pol.ttl}s`);
  if (pol.dlx) f.push(`dlx '${pol.dlx}'`);
  return f.join(' · ');
}

function rabbitmq(v, b, r, sim) {
  v.box(r, C.panel, b.up ? C.line : C.bad, 10);
  v.text(`RabbitMQ  ${b.name}`, r.x + 14, r.y + 24, b.up ? C.text : C.bad, 15, 700);
  v.mono(`4.4 · heartbeat ${sim.cfg.heartbeat || 'off'}${sim.cfg.heartbeat ? 's' : ''}`, r.x + r.w - 14, r.y + 24, C.muted, 10, 'right');

  // exchanges on the left, queues on the right, a line per binding
  const queues = [...b.queues.values()].sort((a, c) => a.dlq - c.dlq);
  const area = { x: r.x + 14, y: r.y + 42, w: r.w - 28, h: 200 };
  const ew = 104;
  const qx = area.x + ew + 34;
  const qw = area.x + area.w - qx;
  if (!queues.length) v.mono('no queues declared yet', qx, area.y + 20, C.faint, 10);
  // dead-letter queues get a short row; task queues share the rest
  const gap = 6;
  const dlqH = 56;
  const nDlq = queues.filter((q) => q.dlq).length;
  const nTask = queues.length - nDlq;
  const taskH = nTask ? Math.min(area.h, (area.h - gap * (queues.length - 1) - nDlq * dlqH) / nTask) : 0;
  const rowOf = new Map();
  let qy = area.y;
  queues.forEach((q) => {
    const qb = { x: qx, y: qy, w: qw, h: q.dlq ? dlqH : taskH };
    qy += qb.h + gap;
    rowOf.set(q.name, qb);
    const list = b.up ? q.ready : q.recovered;
    const full = b.policy(q).maxLength && list.length >= b.policy(q).maxLength;
    v.box(qb, C.panel2, full ? C.warn : q.dlq && list.length ? C.bad : C.line, 6);
    v.hit(qb, { kind: 'queue', id: `queue:${q.name}`, name: q.name });
    v.text(`queue "${q.name}"`, qb.x + 8, qb.y + 15, C.text, 11, 600);
    v.mono(`ready ${b.up ? list.length : '-'}`, qb.x + qb.w - 8, qb.y + 15, C.muted, 10, 'right');
    const idle = !q.dlq && !q.consumers.length;
    v.mono(`${q.consumers.length} consumer${q.consumers.length === 1 ? '' : 's'} · ${queueFlags(b, q)}`, qb.x + 8, qb.y + 28, idle ? C.warn : C.faint, 9);
    const cols = Math.max(1, Math.floor((qb.w - 16) / 12));
    const rows = Math.max(0, Math.floor((qb.h - 40) / 12));
    const visible = Math.min(list.length, cols * rows);
    for (let k = 0; k < visible; k++) {
      msgToken(v, qb.x + qb.w - 12 - (k % cols) * 12, qb.y + 41 + Math.floor(k / cols) * 12, 9, list[k], MSG.ready);
    }
    if (list.length > visible) v.mono(`+${list.length - visible}`, qb.x + 8, qb.y + qb.h - 6, C.warn, 9);
  });

  const exchanges = [...b.exchanges.values()];
  const used = new Set();
  for (const ex of exchanges) {
    const targets = ex.bindings.map((bd) => rowOf.get(bd.queue)).filter(Boolean);
    if (!targets.length) continue;
    const first = targets[0];
    let ey = first ? first.y + first.h / 2 - 18 : area.y;
    while (used.has(Math.round(ey))) ey += 40;
    used.add(Math.round(ey));
    const eb = { x: area.x, y: ey, w: ew, h: 36 };
    v.box(eb, C.panel2, C.line, 6);
    v.text(`"${ex.name}"`, eb.x + 8, eb.y + 15, C.text, 11, 600);
    v.mono(ex.type, eb.x + 8, eb.y + 29, C.muted, 9);
    v.hit(eb, { kind: 'exchange', id: `exchange:${ex.name}`, name: ex.name });
    ex.bindings.forEach((bd) => {
      const t = rowOf.get(bd.queue);
      if (!t) return;
      v.curve([eb.x + eb.w, eb.y + eb.h / 2], [t.x, t.y + Math.min(t.h / 2, 16)], C.muted, 1.2);
      // Celery's direct bindings use the queue name as key; only other keys are labelled
      if (ex.type !== 'fanout' && bd.key !== bd.queue) v.mono(bd.key, eb.x + eb.w + 4, eb.y + eb.h / 2 - 4, C.faint, 8);
    });
  }

  // unacked deliveries, grouped by the consuming connection holding them
  const ua = { x: r.x + 14, y: area.y + area.h + 16, w: r.w - 28 };
  v.text('unacked deliveries', ua.x, ua.y + 4, C.text, 12, 600);
  v.mono('per channel: held / prefetch limit', ua.x + ua.w, ua.y + 4, C.faint, 9, 'right');
  let y = ua.y + 22;
  const conns = [...b.conns].filter((c) => c.client.kind !== 'publisher' && c.client.kind !== 'producer');
  const fit = Math.max(1, Math.floor((r.y + r.h - 120 - y) / 18));
  for (const conn of conns.slice(0, fit)) {
    const n = conn.chan.unacked.size;
    // the channel's limit is the sum over its consumers, one per queue (ref: A27)
    const mine = queues.flatMap((q) => q.consumers.filter((c) => c.conn === conn));
    const limit = mine.length ? (mine.some((c) => !c.prefetch) ? '∞' : mine.reduce((a, c) => a + c.prefetch, 0)) : '-';
    v.mono(`${conn.client.name}`, ua.x, y + 4, C.muted, 10);
    v.mono(`${n}/${limit}`, ua.x + 96, y + 4, C.faint, 9);
    const per = Math.floor((ua.w - 140) / 11);
    let i = 0;
    for (const { msg } of conn.chan.unacked.values()) {
      if (i >= per) break;
      msgToken(v, ua.x + 136 + i * 11, y, 8, msg, MSG.unacked);
      i++;
    }
    v.hit({ x: ua.x - 4, y: y - 8, w: ua.w + 8, h: 16 }, { kind: 'connection', id: `conn:${conn.id}`, conn: conn.id });
    y += 18;
  }
  if (conns.length > fit) {
    v.mono(`+${conns.length - fit} more connections (zoom or click a worker)`, ua.x, y + 4, C.faint, 9);
    y += 18;
  }

  // connections and heartbeat health, as seen by the broker
  const cy = Math.max(y + 12, r.y + r.h - 18 - 16 * b.conns.size - 20);
  v.text('connections (broker view)', ua.x, cy, C.text, 12, 600);
  v.mono('bar = time since last frame / heartbeat timeout', ua.x + ua.w, cy, C.faint, 9, 'right');
  let k = 0;
  for (const conn of b.conns) {
    const yy = cy + 16 + k * 16;
    if (yy > r.y + r.h - 8) break;
    const silent = sim.time - conn.lastHeard.server;
    const hb = sim.cfg.heartbeat;
    const frac = hb ? silent / hb : 0;
    v.mono(conn.label ?? conn.client.name, ua.x, yy, C.muted, 10);
    v.bar(ua.x + 100, yy - 5, 120, frac, frac > 0.75 ? C.bad : frac > 0.5 ? C.warn : C.good, 4);
    v.mono(`${silent.toFixed(1)}s silent${conn.chan.confirms ? ' · confirms' : ''}`, ua.x + 230, yy, frac > 0.5 ? C.warn : C.faint, 9);
    v.hit({ x: ua.x - 4, y: yy - 11, w: ua.w + 8, h: 15 }, { kind: 'connection', id: `conn:${conn.id}`, conn: conn.id });
    k++;
  }
  if (b.pendingFlush.length) v.mono(`awaiting disk flush: ${b.pendingFlush.length}`, r.x + r.w - 14, r.y + r.h - 8, C.faint, 9, 'right');

  if (!b.up) {
    const g = v.g;
    g.fillStyle = 'rgba(40,10,10,0.6)';
    g.fillRect(r.x + 1, r.y + 34, r.w - 2, r.h - 35);
    v.text('NODE DOWN', r.x + r.w / 2, r.y + r.h / 2 - 10, C.bad, 28, 800, 'center');
    v.mono(`on disk: ${queues.reduce((a, q) => a + q.recovered.length, 0)} persistent message(s) will be recovered`, r.x + r.w / 2, r.y + r.h / 2 + 16, C.text, 11, 'center');
  }
}

// Result keys as tokens coloured by state, oldest first; a key fades in the last 20% of its TTL.
function redis(v, rd, r, sim) {
  const down = !rd.up;
  v.box(r, C.panel, down || rd.partitioned ? C.bad : C.line, 10);
  v.text(`Redis  ${rd.name}`, r.x + 14, r.y + 22, down ? C.bad : C.text, 14, 700);
  v.mono(`8.x · result backend${rd.partitioned ? ' · UNREACHABLE' : ''}`, r.x + r.w - 14, r.y + 22, rd.partitioned ? C.bad : C.muted, 10, 'right');
  const c = sim.cfg;
  const persist = { rdb: `${rd.stats.saves ? `RDB saved ${(sim.time - rd.lastSave).toFixed(0)}s ago` : 'no RDB snapshot yet'}, ${rd.dirty} unsaved`, aof: 'AOF everysec', none: 'no persistence' }[c.redisPersistence];
  v.mono(`keys ${rd.keyCount} · ttl ${c.resultExpires ? `${c.resultExpires}s` : 'none'} · channels ${rd.channels.size}`, r.x + 14, r.y + 38, C.faint, 9);
  v.mono(persist, r.x + r.w - 14, r.y + 38, c.redisPersistence === 'rdb' && rd.dirty ? C.warn : C.faint, 9, 'right');

  const box = { x: r.x + 14, y: r.y + 46, w: r.w - 28, h: r.h - 56 };
  const cols = Math.max(1, Math.floor((box.w - 8) / 11));
  const rows = Math.max(1, Math.floor((box.h - 8) / 11));
  const entries = [...rd.data.values()].filter((e) => e.value?.job);
  const shown = entries.slice(-cols * rows);
  shown.forEach((e, i) => {
    const left = e.expireAt == null ? Infinity : e.expireAt - sim.time;
    const alpha = c.resultExpires > 0 ? Math.max(0.25, Math.min(1, left / (c.resultExpires * 0.2))) : 1;
    v.token(box.x + 6 + (i % cols) * 11, box.y + 6 + Math.floor(i / cols) * 11, 8, STATE_COLOR[e.value.status] ?? C.muted, e.value.job, { alpha });
  });
  if (entries.length > shown.length) v.mono(`+${entries.length - shown.length} older`, box.x + box.w, r.y + r.h - 6, C.faint, 9, 'right');
  if (!entries.length && !down) v.mono(c.ignoreResult ? 'task_ignore_result: no states written' : 'no result keys', box.x + box.w / 2, box.y + box.h / 2, C.faint, 10, 'center');

  if (down) {
    const g = v.g;
    g.fillStyle = 'rgba(40,10,10,0.6)';
    g.fillRect(r.x + 1, r.y + 28, r.w - 2, r.h - 29);
    v.text('REDIS DOWN', r.x + r.w / 2, r.y + r.h / 2, C.bad, 22, 800, 'center');
    const disk = c.redisPersistence === 'aof' ? rd.aof.size : c.redisPersistence === 'rdb' ? rd.snapshot.size : 0;
    v.mono(`on disk: ${disk} key(s) will be loaded on restart`, r.x + r.w / 2, r.y + r.h / 2 + 18, C.text, 10, 'center');
  }
}

// KEDA + HPA: the queue metric, the replica recommendation and the last decision.
function autoscaler(v, a, r) {
  const box = { x: r.x, y: r.y + 8, w: r.w, h: Math.min(r.h - 16, 118) };
  v.box(box, C.panel, a.stats.killed ? C.warn : C.line);
  v.text('Autoscaler', box.x + 10, box.y + 18, C.text, 12, 600);
  v.mono('KEDA + HPA', box.x + box.w - 10, box.y + 18, C.faint, 9, 'right');
  v.mono(`queue "${a.queue}" ${a.metric}`, box.x + 10, box.y + 38, C.muted, 10);
  v.mono(a.countUnacked ? 'ready + unacked' : 'ready only (amqp)', box.x + 10, box.y + 52, C.faint, 9);
  v.mono(`wants ${a.desired} · has ${a.replicas}${a.starting ? ` (+${a.starting} starting)` : ''}`, box.x + 10, box.y + 70, a.desired !== a.replicas ? C.warn : C.muted, 10);
  v.mono(`max(last ${a.downWindow}s) holds scale-down`, box.x + 10, box.y + 86, C.faint, 9);
  if (a.stats.killed) v.mono(`SIGKILLed after grace: ${a.stats.killed}`, box.x + 10, box.y + 104, C.bad, 9);
}

export const DRAWERS = { producer, beat: producer, worker, downstream, rabbitmq, redis, autoscaler };
