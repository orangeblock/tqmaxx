// One drawer per component kind. Each paints inside the rect the layout gave it.

import { C } from './flat.js';

const MSG = { ready: '#cbd5e1', unacked: '#f5b942', processing: '#4ade80', buffered: '#a78bfa' };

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

function publisher(v, p, r) {
  v.box(r, '#17263a', p.process === 'dead' ? C.bad : p.partitioned ? C.warn : C.line);
  v.text(p.name, r.x + 10, r.y + 18, C.text, 12, 600);
  v.mono(p.status(), r.x + 10, r.y + 34, statusColor(p), 10);
  v.mono(`sent ${p.stats.sent}${p.stats.failed ? ` · failed ${p.stats.failed}` : ''}`, r.x + 10, r.y + 50, p.stats.failed ? C.bad : C.muted, 10);
  if (r.h > 64) v.mono(`unconfirmed ${p.unconfirmed.size}`, r.x + 10, r.y + 64, C.muted, 10);
}

function consumer(v, w, r, sim) {
  const stroke = w.process === 'dead' ? C.bad : w.partitioned || w.draining || w.slowFactor > 1 ? C.warn : C.line;
  v.box(r, w.process === 'dead' ? '#2a1416' : C.panel, stroke);
  v.text(w.name, r.x + 10, r.y + 18, C.text, 12, 600);
  v.mono(`${w.autoAck ? 'auto' : 'manual'} ack · prefetch ${sim.cfg.prefetch || '∞'}${w.slowFactor > 1 ? ` · slow x${w.slowFactor}` : ''}`, r.x + r.w - 10, r.y + 18, C.muted, 9, 'right');
  v.mono(w.draining ? 'stopping' : w.status(), r.x + 10, r.y + 32, statusColor(w), 10);

  // processing slot
  const slot = { x: r.x + 10, y: r.y + 40, w: 54, h: Math.min(34, r.h - 56) };
  const g = v.g;
  g.strokeStyle = '#334155';
  g.setLineDash(w.current ? [] : [3, 3]);
  g.strokeRect(slot.x, slot.y, slot.w, slot.h);
  g.setLineDash([]);
  if (w.current) {
    const job = w.current.d.msg.job;
    const color = job.executions > 1 || job.completions > 0 ? C.dup : MSG.processing;
    v.token(slot.x + slot.w / 2, slot.y + slot.h / 2 - 4, 10, color, job);
    if (slot.h > 24) v.mono(`#${job.id}`, slot.x + slot.w / 2, slot.y + slot.h - 5, C.text, 9, 'center');
    v.bar(slot.x, slot.y + slot.h - 2, slot.w, (sim.time - w.current.start) / (w.current.end - w.current.start), color);
  }

  // prefetch buffer: delivered to this process, not yet started
  const bx = slot.x + slot.w + 10;
  const per = Math.max(1, Math.floor((r.x + r.w - 10 - bx) / 12));
  const rows = Math.max(1, Math.floor(slot.h / 12));
  w.buffer.slice(0, per * rows).forEach((d, i) => {
    msgToken(v, bx + 5 + (i % per) * 12, slot.y + 6 + Math.floor(i / per) * 12, 8, d.msg, MSG.buffered);
  });
  if (w.buffer.length > per * rows) v.mono(`+${w.buffer.length - per * rows}`, r.x + r.w - 10, slot.y + slot.h, C.warn, 9, 'right');
  if (r.h > 86) v.mono(`ok ${w.stats.ok} · err ${w.stats.errors}${w.stats.ackFailed ? ` · ack lost ${w.stats.ackFailed}` : ''}`, r.x + 10, r.y + r.h - 8, C.muted, 9);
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
  for (const w of sim.consumers) {
    const wr = v.rects.get(w);
    if (!wr) continue;
    const busy = !!w.current;
    v.curve([wr.x + wr.w, wr.y + wr.h / 2], [box.x, box.y + box.h / 2], busy ? (err > 0.3 ? C.bad : '#64748b') : 'rgba(100,116,139,0.18)', busy ? 1.5 : 1, [5, 4]);
  }
}

function rabbitmq(v, b, r, sim) {
  const q = b.queues.get('tasks');
  v.box(r, C.panel, b.up ? C.line : C.bad, 10);
  v.text(`RabbitMQ  ${b.name}`, r.x + 14, r.y + 24, b.up ? C.text : C.bad, 15, 700);
  v.mono(`4.4 · heartbeat ${sim.cfg.heartbeat || 'off'}${sim.cfg.heartbeat ? 's' : ''}`, r.x + r.w - 14, r.y + 24, C.muted, 10, 'right');

  // default exchange -> binding -> queue
  const ex = { x: r.x + 14, y: r.y + 50, w: 120, h: 62 };
  v.box(ex, C.panel2, C.line, 6);
  v.text('exchange ""', ex.x + 10, ex.y + 22, C.text, 12, 600);
  v.mono('direct (default)', ex.x + 10, ex.y + 40, C.muted, 10);
  v.mono('routes by queue name', ex.x + 10, ex.y + 54, C.faint, 9);

  const qb = { x: ex.x + ex.w + 40, y: r.y + 44, w: r.x + r.w - 14 - (ex.x + ex.w + 40), h: 190 };
  v.curve([ex.x + ex.w, ex.y + ex.h / 2], [qb.x, ex.y + ex.h / 2], C.muted, 1.5);
  v.mono('key=tasks', ex.x + ex.w + 20, ex.y + ex.h / 2 - 6, C.faint, 9, 'center');
  v.box(qb, C.panel2, C.line, 6);
  v.text('queue "tasks"', qb.x + 10, qb.y + 18, C.text, 12, 600);
  v.mono('durable · classic', qb.x + 104, qb.y + 18, C.muted, 10);
  v.mono(`ready ${b.up ? q.ready.length : '-'}`, qb.x + qb.w - 10, qb.y + 18, C.muted, 11, 'right');
  v.mono('tail', qb.x + 10, qb.y + qb.h - 8, C.faint, 9);
  v.mono('head ->', qb.x + qb.w - 10, qb.y + qb.h - 8, C.faint, 9, 'right');
  const cols = Math.floor((qb.w - 20) / 13);
  const rows = Math.floor((qb.h - 46) / 13);
  const list = b.up ? q.ready : q.recovered;
  const visible = Math.min(list.length, cols * rows);
  for (let i = 0; i < visible; i++) {
    msgToken(v, qb.x + qb.w - 14 - (i % cols) * 13, qb.y + 34 + Math.floor(i / cols) * 13, 10, list[i], MSG.ready);
  }
  if (list.length > visible) v.mono(`+${list.length - visible} more`, qb.x + qb.w / 2, qb.y + qb.h - 8, C.warn, 10, 'center');

  // unacked deliveries, grouped by the consumer connection holding them
  const ua = { x: r.x + 14, y: qb.y + qb.h + 16, w: r.w - 28 };
  v.text('unacked deliveries', ua.x, ua.y + 4, C.text, 12, 600);
  v.mono('released by ack, requeued when the connection closes', ua.x + ua.w, ua.y + 4, C.faint, 9, 'right');
  let y = ua.y + 22;
  const conns = [...b.conns].filter((c) => c.client.kind === 'consumer');
  for (const conn of conns) {
    const n = conn.chan.unacked.size;
    v.mono(`${conn.client.name}`, ua.x, y + 4, C.muted, 10);
    v.mono(`${n}/${sim.cfg.prefetch || '∞'}`, ua.x + 96, y + 4, C.faint, 9);
    let i = 0;
    for (const { msg } of conn.chan.unacked.values()) {
      if (i > 28) break;
      msgToken(v, ua.x + 136 + i * 11, y, 8, msg, MSG.unacked);
      i++;
    }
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
    v.mono(conn.client.name, ua.x, yy, C.muted, 10);
    v.bar(ua.x + 100, yy - 5, 120, frac, frac > 0.75 ? C.bad : frac > 0.5 ? C.warn : C.good, 4);
    v.mono(`${silent.toFixed(1)}s silent${conn.chan.confirms ? ' · confirms' : ''}`, ua.x + 230, yy, frac > 0.5 ? C.warn : C.faint, 9);
    k++;
  }
  if (b.pendingFlush.length) v.mono(`awaiting disk flush: ${b.pendingFlush.length}`, r.x + r.w - 14, r.y + r.h - 8, C.faint, 9, 'right');

  if (!b.up) {
    const g = v.g;
    g.fillStyle = 'rgba(40,10,10,0.6)';
    g.fillRect(r.x + 1, r.y + 34, r.w - 2, r.h - 35);
    v.text('NODE DOWN', r.x + r.w / 2, r.y + r.h / 2 - 10, C.bad, 28, 800, 'center');
    v.mono(`on disk: ${q.recovered.length} persistent message(s) will be recovered`, r.x + r.w / 2, r.y + r.h / 2 + 16, C.text, 11, 'center');
  }
}

export const DRAWERS = { publisher, consumer, downstream, rabbitmq };
