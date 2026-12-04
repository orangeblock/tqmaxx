// 2D canvas renderer. Lays out the stack's columns, asks a per-kind drawer to paint
// each component, then draws connections and the frames travelling on them.

import { DRAWERS, FIXED, INNER, SIZE } from './drawers.js';
import { heartbeatOf } from '../amqp/client.js';

// The logical canvas grows with the container so the diagram fills it at 1:1 text size;
// below these sizes everything is scaled down instead.
const MIN_W = 900;
const MIN_H = 520;
const GUTTER = 44;
// Text smaller than this on screen is skipped rather than drawn illegibly.
const MIN_SCREEN_TEXT = 6.5;
// Where a column taller than the view starts, clear of the zoom buttons.
const SCROLL_TOP = 40;
// Tallest a split column (broker over Redis) is stretched; its contents' minimums can exceed it.
const SPLIT_MAX_H = 440;

export const C = {
  bg: '#0f1218', panel: '#161b25', panel2: '#1b2230', inset: '#11161f', line: '#2a3242', text: '#d6dce6',
  muted: '#8b95a7', faint: '#6b7588', accent: '#7dd3fc', bad: '#ef4444', warn: '#f5b942', good: '#4ade80',
  deadFill: '#2a1416', wire: '#5b6779', wireIdle: 'rgba(100,116,139,0.25)', frame: '#e2e8f0', control: '#94a3b8',
};

// Frames are told apart by shape, not colour: a frame carrying a task is drawn as that task's
// token, protocol frames as diamonds, heartbeats as dots. Only failures get a colour.
const FRAME_STYLE = {
  heartbeat: ['dot', C.wire, 4],
  reject: ['diamond', C.warn, 8],
  nack: ['diamond', C.warn, 8],
  close: ['diamond', C.bad, 9],
};

export class FlatView {
  constructor(container, onSelect) {
    this.container = container;
    this.onSelect = onSelect;
    this.selected = null;
    this.canvas = document.createElement('canvas');
    this.canvas.style.cssText = 'display:block;width:100%;height:100%;cursor:pointer';
    container.prepend(this.canvas);
    this.g = this.canvas.getContext('2d');
    this.hits = [];
    this.tokenHits = [];
    this.zoom = 1;
    this.lastTarget = new WeakMap();
    this.bindPointer();
    new ResizeObserver(() => this.resize()).observe(container);
    this.resize();
  }

  // Screen = logical * (fitScale * zoom) + (tx, ty)
  resize() {
    const dpr = devicePixelRatio;
    const w = this.container.clientWidth, h = this.container.clientHeight;
    this.canvas.width = w * dpr;
    this.canvas.height = h * dpr;
    this.dpr = dpr;
    const avail = h - 12;
    this.fitScale = Math.min(1, w / MIN_W, avail / MIN_H);
    this.W = w / this.fitScale;
    this.H = avail / this.fitScale;
    if (this.zoom === 1) this.fit();
  }

  fit() {
    this.zoom = 1;
    this.scale = this.fitScale;
    this.tx = 0;
    this.ty = 6;
  }

  zoomAt(factor, sx, sy) {
    const z = Math.max(0.5, Math.min(8, this.zoom * factor));
    const lx = (sx - this.tx) / this.scale, ly = (sy - this.ty) / this.scale;
    this.zoom = z;
    this.scale = this.fitScale * z;
    this.tx = sx - lx * this.scale;
    this.ty = sy - ly * this.scale;
  }

  // Wheel scrolls, drag pans, double-click fits; a drag is not a click.
  bindPointer() {
    const cv = this.canvas;
    const local = (e) => {
      const b = cv.getBoundingClientRect();
      return [e.clientX - b.left, e.clientY - b.top];
    };
    // Wheel scrolls; ctrl/cmd + wheel (and trackpad pinch, which sets ctrlKey) zooms at the cursor.
    cv.addEventListener('wheel', (e) => {
      e.preventDefault();
      // deltaMode 1 = lines (Firefox mouse wheel)
      const k = e.deltaMode === 1 ? 33 : 1;
      if (e.ctrlKey || e.metaKey) {
        // clamp so one wheel notch is at most ~1.5x
        const dy = Math.max(-100, Math.min(100, e.deltaY * k));
        this.zoomAt(Math.exp(-dy * 0.004), ...local(e));
      } else {
        this.tx -= e.deltaX * k;
        this.ty -= e.deltaY * k;
        // at fit, vertical scrolling stops at the diagram's top and bottom; dragging is free
        if (this.zoom === 1 && this.contentH) {
          const viewH = cv.clientHeight;
          this.ty = Math.max(Math.min(6, viewH - 6 - this.contentH * this.scale), Math.min(6, this.ty));
        }
      }
    }, { passive: false });
    let drag = null;
    cv.addEventListener('pointerdown', (e) => {
      drag = { x: e.clientX, y: e.clientY, moved: false };
      cv.setPointerCapture(e.pointerId);
    });
    cv.addEventListener('pointermove', (e) => {
      if (!drag) return;
      const dx = e.clientX - drag.x, dy = e.clientY - drag.y;
      if (!drag.moved && Math.hypot(dx, dy) < 4) return;
      drag.moved = true;
      cv.style.cursor = 'grabbing';
      this.tx += dx;
      this.ty += dy;
      drag.x = e.clientX;
      drag.y = e.clientY;
    });
    cv.addEventListener('pointerup', (e) => {
      if (drag && !drag.moved) this.pick(...local(e));
      drag = null;
      cv.style.cursor = 'pointer';
    });
    cv.addEventListener('dblclick', () => this.fit());
    for (const b of this.container.querySelectorAll('[data-zoom]')) {
      b.onclick = () => {
        const w = this.container.clientWidth, h = this.container.clientHeight;
        if (b.dataset.zoom === 'fit') this.fit();
        else this.zoomAt(b.dataset.zoom === 'in' ? 1.8 : 1 / 1.8, w / 2, h / 2);
      };
    }
  }

  update(sim) {
    this.sim = sim;
  }

  render() {
    const sim = this.sim;
    if (!sim) return;
    const g = this.g;
    g.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    g.fillStyle = C.bg;
    g.fillRect(0, 0, this.canvas.width, this.canvas.height);
    g.setTransform(this.dpr * this.scale, 0, 0, this.dpr * this.scale, this.dpr * this.tx, this.dpr * this.ty);
    this.hits = [];
    this.tokenHits = [];
    this.connHits = [];
    this.selectedRects = [];
    this.selectedTokens = [];
    this.ports = new Map();
    this.inner = new Map();

    const rects = this.layout(sim);
    this.rects = rects;
    const viewH = this.canvas.height / this.dpr;
    // connections underneath components
    const conns = sim.network.connections;
    for (const [comp, r] of rects) this.ports.set(comp.id, portFor(comp, r));
    for (const [comp, r] of rects) if (INNER[comp.kind]) this.inner.set(comp.id, INNER[comp.kind](comp, r, this));
    for (const conn of conns) this.drawConnection(conn, rects);
    for (const [comp, r] of rects) {
      // parent first so hits registered by the drawer (queue, pool process...) win
      this.hit(r, { kind: comp.kind, id: comp.id });
      DRAWERS[comp.kind](this, comp, r, sim);
    }
    for (const conn of conns) this.drawFrames(conn, rects);
    this.drawSelection();
    this.drawScrollbar(viewH);
  }

  // A thin thumb on the right edge when the diagram is taller than the view.
  drawScrollbar(viewH) {
    const full = this.contentH * this.scale;
    if (this.zoom !== 1 || full <= viewH - 12) return;
    const g = this.g;
    g.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    const h = Math.max(30, (viewH * viewH) / full);
    const y = Math.max(0, Math.min(1, (6 - this.ty) / (full - viewH + 12))) * (viewH - h);
    g.fillStyle = C.wire;
    g.beginPath();
    g.roundRect(this.canvas.width / this.dpr - 6, y, 4, h, 2);
    g.fill();
  }

  // Columns side by side. Each item gets its column share but never less than its kind's
  // minimum height; when a column needs more than the view, the canvas grows and scrolls.
  layout(sim) {
    const cols = sim.stack.layout(sim);
    const usable = this.W - GUTTER * (cols.length - 1) - 20;
    const gap = 14;
    const plan = cols.map((col) => {
      const w = usable * col.w;
      return { col, w, mins: col.items.map((item) => SIZE[item.kind]?.(item, w) ?? 0) };
    });
    const heights = ({ col, mins }, H) => {
      const n = mins.length;
      const free = H - 20 - gap * (n - 1);
      // split: fixed shares of the column height; otherwise equal rows of at most 170
      let hs = mins.map((m, i) => (FIXED.has(col.items[i].kind) ? m
        : Math.max(m, col.split ? Math.min(free, SPLIT_MAX_H - gap * (n - 1)) * col.split[i] : Math.min(170, free / Math.max(n, 1)))));
      // items above their minimum give back height before the column overflows
      const over = hs.reduce((a, b) => a + b, 0) - free;
      const slack = hs.map((h, i) => h - mins[i]);
      const totalSlack = slack.reduce((a, b) => a + b, 0);
      if (over > 0 && totalSlack > 0) hs = hs.map((h, i) => h - slack[i] * Math.min(1, over / totalSlack));
      return hs;
    };
    // shares are of the view's height, so a tall column does not stretch the others
    const all = plan.map((p) => heights(p, this.H));
    const totals = all.map((hs) => hs.reduce((a, b) => a + b, 0) + gap * (hs.length - 1));
    const fits = (t) => t + 20 <= this.H;
    this.contentH = Math.max(this.H, ...totals.map((t) => (fits(t) ? 0 : t + SCROLL_TOP + 10)));
    const rects = new Map();
    let x = 10;
    plan.forEach((p, c) => {
      const hs = all[c];
      // a column that fits is centred in the view; a taller one starts below the zoom buttons
      let y = fits(totals[c]) ? (this.H - totals[c]) / 2 : SCROLL_TOP;
      p.col.items.forEach((item, i) => {
        rects.set(item, { x, y, w: p.w, h: hs[i] });
        y += hs[i] + gap;
      });
      x += p.w + GUTTER;
    });
    return rects;
  }

  // Where a connection meets its server. On a node with an inner layout (RabbitMQ), a
  // publisher's line ends at the exchange it publishes to and a consumer's at its row in the
  // queue it consumes from; a frame naming an exchange or queue travels to that one.
  serverPort(conn, rects, frame = null) {
    const b = rects.get(conn.server);
    const client = this.ports.get(conn.client.id);
    if (!b || !client) return null;
    const left = client[0] < b.x;
    const inner = this.inner.get(conn.server.id);
    const rows = !left && inner?.consumers.get(conn);
    if (rows) {
      const row = (frame?.queue && rows.get(frame.queue)) ?? rows.values().next().value;
      return [row.x + row.w, row.y + row.h / 2];
    }
    const t = inner && this.innerTarget(inner, conn, frame, left);
    if (t) return [left ? t.x : t.x + t.w, t.y + Math.min(t.h / 2, 19)];
    const y = Math.max(b.y + 30, Math.min(b.y + b.h - 20, client[1]));
    return [left ? b.x : b.x + b.w, y];
  }

  innerTarget(inner, conn, frame, left) {
    const byName = (name) => (left ? inner.exchanges.get(name) ?? inner.queues.get(name) : inner.queues.get(name));
    let t = null;
    if (frame?.type === 'publish') t = byName(frame.exchange || frame.routingKey);
    else if (frame?.type === 'deliver') t = inner.queues.get(frame.queue);
    if (t) {
      this.lastTarget.set(conn, t);
      return t;
    }
    const own = conn.client.queues?.[0] ?? conn.client.queue;
    return (own && inner.queues.get(own)) ?? this.lastTarget.get(conn)
      ?? (left ? inner.exchanges.values().next().value : null) ?? inner.queues.values().next().value;
  }

  endpoints(conn, rects, frame = null) {
    const c = this.ports.get(conn.client.id);
    const s = this.serverPort(conn, rects, frame);
    return c && s ? { client: c, server: s } : null;
  }

  // Line style: red dashed = partitioned, amber dashed = one side closed, faint = closed;
  // a silent connection turns amber then red as it nears its heartbeat timeout.
  drawConnection(conn, rects) {
    const ends = this.endpoints(conn, rects);
    if (!ends) return;
    const half = conn.open.client !== conn.open.server;
    let color = C.wire, dash = null, width = 1.5;
    if (conn.partitioned) { color = C.bad; dash = [6, 5]; }
    else if (half) { color = C.warn; dash = [3, 4]; }
    else if (conn.dead) { color = C.wireIdle; dash = [2, 4]; }
    else {
      const hb = conn.server.kind === 'rabbitmq' && conn.open.server ? heartbeatOf(conn, this.sim.cfg) : 0;
      const frac = hb ? (this.sim.time - conn.lastHeard.server) / hb : 0;
      if (frac > 0.75) color = C.bad;
      else if (frac > 0.5) color = C.warn;
    }
    const id = `conn:${conn.id}`;
    if (this.selected?.id === id) { color = C.accent; width = 2.5; }
    this.curve(ends.client, ends.server, color, width, dash);
    const pts = [];
    for (let i = 0; i <= 16; i++) pts.push(bez(ends.client, ends.server, i / 16));
    this.connHits.push({ pts, ref: { kind: 'connection', id, conn: conn.id } });
    if (conn.partitioned) {
      const [mx, my] = bez(ends.client, ends.server, 0.5);
      const g = this.g;
      g.strokeStyle = C.bad;
      g.lineWidth = 2.5;
      g.beginPath();
      g.moveTo(mx - 6, my - 6); g.lineTo(mx + 6, my + 6);
      g.moveTo(mx + 6, my - 6); g.lineTo(mx - 6, my + 6);
      g.stroke();
    }
  }

  // Stalled frames queue up at the sender, one token apart, up to 40% of the line; the rest
  // are counted above the sender's end of the line.
  drawFrames(conn, rects) {
    const stalled = conn.partitioned || conn.hostGone;
    const queued = { client: 0, server: 0 };
    const hidden = { client: 0, server: 0 };
    conn.frames.forEach((f) => {
      const ends = this.endpoints(conn, rects, f.frame);
      if (!ends) return;
      const from = ends[f.from], to = ends[conn.peer(f.from)];
      let t = Math.min(1, f.t);
      if (stalled) {
        const step = 12 / Math.max(1, Math.hypot(to[0] - from[0], to[1] - from[1]));
        const k = queued[f.from]++;
        if ((k + 1) * step > 0.4) { hidden[f.from]++; return; }
        t = (k + 0.5) * step;
      }
      const [x, y] = bez(from, to, t);
      const job = f.frame.msg?.job ?? null;
      const style = FRAME_STYLE[f.frame.type];
      if (style) this.token(x, y, style[2], style[1], null, { shape: style[0] });
      else if (job) this.token(x, y, 9, C.frame, job);
      else this.token(x, y, 7, C.control, null, { shape: 'diamond' });
    });
    for (const side of ['client', 'server']) {
      if (!hidden[side]) continue;
      const ends = this.endpoints(conn, rects);
      if (!ends) continue;
      const from = ends[side], to = ends[conn.peer(side)];
      const away = to[0] >= from[0];
      this.mono(`+${hidden[side]} more`, from[0] + (away ? 4 : -4), from[1] - 8, C.muted, 10, away ? 'left' : 'right');
    }
  }

  // ---------- primitives used by drawers ----------

  curve(a, b, color, width = 1, dash = null) {
    const g = this.g;
    const dx = Math.max(40, Math.abs(b[0] - a[0]) / 2) * (b[0] >= a[0] ? 1 : -1);
    g.beginPath();
    g.moveTo(...a);
    g.bezierCurveTo(a[0] + dx, a[1], b[0] - dx, b[1], ...b);
    g.strokeStyle = color;
    g.lineWidth = width;
    g.setLineDash(dash || []);
    g.stroke();
    g.setLineDash([]);
  }

  box(r, fill, stroke = C.line, radius = 8) {
    const g = this.g;
    g.beginPath();
    g.roundRect(r.x, r.y, r.w, r.h, radius);
    g.fillStyle = fill;
    g.fill();
    g.strokeStyle = stroke;
    g.lineWidth = stroke === C.line ? 1 : 2;
    g.stroke();
  }

  // maxW (optional) cuts the string with an ellipsis so it stays inside its box; a string
  // with no room for even one character is not drawn.
  text(s, x, y, color = C.text, size = 12, weight = 400, align = 'left', maxW = Infinity) {
    this.draw(s, x, y, color, size, align, maxW, `${weight} ${size}px ui-sans-serif, system-ui, -apple-system, sans-serif`);
  }

  mono(s, x, y, color = C.muted, size = 11, align = 'left', maxW = Infinity) {
    this.draw(s, x, y, color, size, align, maxW, `${size}px ui-monospace, monospace`);
  }

  measure(s, size, { weight = 400, mono = false } = {}) {
    this.g.font = mono ? `${size}px ui-monospace, monospace` : `${weight} ${size}px ui-sans-serif, system-ui, -apple-system, sans-serif`;
    return this.g.measureText(s).width;
  }

  draw(s, x, y, color, size, align, maxW, font) {
    if (size * this.scale < MIN_SCREEN_TEXT) return;
    const g = this.g;
    g.font = font;
    s = String(s);
    if (g.measureText(s).width > maxW) {
      let n = s.length - 1;
      while (n > 0 && g.measureText(`${s.slice(0, n)}…`).width > maxW) n--;
      if (n === 0) return;
      s = `${s.slice(0, n).trimEnd()}…`;
    }
    g.fillStyle = color;
    g.textAlign = align;
    g.fillText(s, x, y);
  }

  // A job with shape 'round' is drawn as a circle (a second task type). Frames without a
  // job use shape 'diamond' or 'dot'.
  // Every token of the selected message is drawn in a lighter tint of its state colour, and
  // gets an outline in the selection colour at the end of the frame.
  token(x, y, size, color, job, { hollow = false, ring = null, alpha = 1, shape = null } = {}) {
    const g = this.g;
    const radius = job?.shape === 'round' || shape === 'dot' ? size / 2 : 2;
    const picked = job && job === this.selectedJob;
    if (picked) {
      color = tint(color);
      this.selectedTokens.push({ x, y, size, radius });
    }
    g.globalAlpha = alpha;
    g.beginPath();
    if (shape === 'diamond') {
      const h = size * 0.65;
      g.moveTo(x, y - h); g.lineTo(x + h, y); g.lineTo(x, y + h); g.lineTo(x - h, y); g.closePath();
    } else {
      g.roundRect(x - size / 2, y - size / 2, size, size, radius);
    }
    if (hollow) {
      g.strokeStyle = color;
      g.lineWidth = 1.5;
      g.stroke();
    } else {
      g.fillStyle = color;
      g.fill();
    }
    if (ring) {
      g.strokeStyle = ring;
      g.lineWidth = 1.5;
      g.beginPath();
      g.roundRect(x - size / 2 - 2, y - size / 2 - 2, size + 4, size + 4, radius + 1);
      g.stroke();
    }
    g.globalAlpha = 1;
    if (job) this.tokenHits.push({ x, y, r: Math.max(size, 8), job });
  }

  bar(x, y, w, frac, color, h = 3) {
    const g = this.g;
    g.fillStyle = C.line;
    g.fillRect(x, y, w, h);
    g.fillStyle = color;
    g.fillRect(x, y, w * Math.max(0, Math.min(1, frac)), h);
  }

  hit(r, ref) {
    this.hits.push({ r, ref });
    if (this.selected && this.selected.id === ref.id) this.selectedRects.push(r);
  }

  // Drawn last so neighbours painted after the selected part cannot cover it. One part can
  // appear in several places, e.g. a connection's consumer row in each queue.
  drawSelection() {
    const g = this.g;
    g.strokeStyle = C.accent;
    g.lineWidth = 2;
    g.setLineDash([]);
    for (const r of this.selectedRects) {
      g.beginPath();
      g.roundRect(r.x - 4, r.y - 4, r.w + 8, r.h + 8, 10);
      g.stroke();
    }
    // outside the amber redelivered ring, so both stay visible
    g.lineWidth = 1.5;
    for (const t of this.selectedTokens) {
      const pad = 4;
      g.beginPath();
      g.roundRect(t.x - t.size / 2 - pad, t.y - t.size / 2 - pad, t.size + pad * 2, t.size + pad * 2, t.radius + pad);
      g.stroke();
    }
  }

  pick(sx, sy) {
    const x = (sx - this.tx) / this.scale;
    const y = (sy - this.ty) / this.scale;
    for (let i = this.tokenHits.length - 1; i >= 0; i--) {
      const t = this.tokenHits[i];
      if (Math.abs(x - t.x) <= t.r / 2 + 2 && Math.abs(y - t.y) <= t.r / 2 + 2) return this.select({ kind: 'job', job: t.job });
    }
    const near = 5 / this.scale;
    for (const { pts, ref } of this.connHits) {
      for (let i = 1; i < pts.length; i++) {
        if (segDist(x, y, pts[i - 1], pts[i]) <= near) return this.select(ref);
      }
    }
    for (let i = this.hits.length - 1; i >= 0; i--) {
      const { r, ref } = this.hits[i];
      if (x >= r.x && x <= r.x + r.w && y >= r.y && y <= r.y + r.h) return this.select(ref);
    }
    this.select(null);
  }

  select(ref) {
    this.selected = ref && ref.kind !== 'job' ? ref : null;
    this.selectedJob = ref?.kind === 'job' ? ref.job : null;
    this.onSelect(ref);
  }
}

function portFor(comp, r) {
  if (comp.kind === 'producer' || comp.kind === 'beat') return [r.x + r.w, r.y + r.h / 2];
  return [r.x, r.y + r.h / 2];
}

// Mixes a #rrggbb colour 55% of the way to white; other colour formats are returned as is.
function tint(color) {
  const m = /^#([0-9a-f]{6})$/i.exec(color);
  if (!m) return color;
  const n = parseInt(m[1], 16);
  const mix = (c) => Math.round(c + (255 - c) * 0.55);
  return `rgb(${mix(n >> 16)}, ${mix((n >> 8) & 255)}, ${mix(n & 255)})`;
}

function segDist(x, y, [ax, ay], [bx, by]) {
  const dx = bx - ax, dy = by - ay;
  const t = Math.max(0, Math.min(1, ((x - ax) * dx + (y - ay) * dy) / (dx * dx + dy * dy || 1)));
  return Math.hypot(x - ax - t * dx, y - ay - t * dy);
}

export function bez(a, b, t) {
  const dx = Math.max(40, Math.abs(b[0] - a[0]) / 2) * (b[0] >= a[0] ? 1 : -1);
  const p1 = [a[0] + dx, a[1]], p2 = [b[0] - dx, b[1]];
  const u = 1 - t;
  return [
    u * u * u * a[0] + 3 * u * u * t * p1[0] + 3 * u * t * t * p2[0] + t * t * t * b[0],
    u * u * u * a[1] + 3 * u * u * t * p1[1] + 3 * u * t * t * p2[1] + t * t * t * b[1],
  ];
}
