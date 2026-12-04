// 2D canvas renderer. Lays out the stack's columns, asks a per-kind drawer to paint
// each component, then draws connections and the frames travelling on them.

import { DRAWERS } from './drawers.js';

const W = 1280;
const H = 720;
const GUTTER = 70;

export const C = {
  bg: '#0f1218', panel: '#161b25', panel2: '#1b2230', line: '#2a3242', text: '#d6dce6',
  muted: '#8b95a7', faint: '#4b5563', accent: '#7dd3fc', bad: '#ef4444', warn: '#f5b942', good: '#4ade80', dup: '#e879f9',
};

const FRAME_STYLE = {
  publish: ['#4ea1ff', 9], deliver: ['#f5b942', 9], ack: ['#4ade80', 7], reject: ['#ff8a3d', 7],
  confirm: ['#2dd4bf', 6], heartbeat: ['#64748b', 4], close: ['#ef4444', 8], consume: ['#a78bfa', 6], 'confirm.select': ['#a78bfa', 5],
  cmd: ['#f97316', 7], reply: ['#fdba74', 5], message: ['#c084fc', 7],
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
    // leave room for the colour legend, which wraps onto more rows in a narrow view
    const legend = this.container.querySelector('#legend')?.offsetHeight ?? 16;
    this.fitScale = Math.min(w / W, (h - legend - 14) / H);
    if (this.zoom === 1) this.fit();
  }

  fit() {
    const w = this.container.clientWidth;
    this.zoom = 1;
    this.scale = this.fitScale;
    this.tx = (w - W * this.scale) / 2;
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

  // Wheel zooms at the cursor, drag pans, double-click fits; a drag is not a click.
  bindPointer() {
    const cv = this.canvas;
    const local = (e) => {
      const b = cv.getBoundingClientRect();
      return [e.clientX - b.left, e.clientY - b.top];
    };
    cv.addEventListener('wheel', (e) => {
      e.preventDefault();
      // deltaMode 1 = lines (Firefox mouse wheel); clamp so one wheel notch is at most ~1.5x
      const dy = Math.max(-100, Math.min(100, e.deltaMode === 1 ? e.deltaY * 33 : e.deltaY));
      this.zoomAt(Math.exp(-dy * 0.004), ...local(e));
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
    this.ports = new Map();

    const rects = this.layout(sim);
    this.rects = rects;
    // connections underneath components
    const conns = sim.network.connections;
    for (const [comp, r] of rects) this.ports.set(comp.id, portFor(comp, r));
    for (const conn of conns) this.drawConnection(conn, rects);
    for (const [comp, r] of rects) {
      // parent first so hits registered by the drawer (queue, pool process...) win
      this.hit(r, { kind: comp.kind, id: comp.id });
      DRAWERS[comp.kind](this, comp, r, sim);
    }
    for (const conn of conns) this.drawFrames(conn, rects);
  }

  layout(sim) {
    const cols = sim.stack.layout(sim);
    const usable = W - GUTTER * (cols.length - 1) - 20;
    const rects = new Map();
    let x = 10;
    for (const col of cols) {
      const w = usable * col.w;
      const n = col.items.length;
      const gap = 14;
      const free = H - 20 - gap * (n - 1);
      // split: fixed shares of the column height; otherwise equal rows of at most 150
      const hs = col.items.map((_, i) => (col.split ? free * col.split[i] : Math.min(150, free / Math.max(n, 1))));
      const total = hs.reduce((a, b) => a + b, 0) + (n - 1) * gap;
      let y = (H - total) / 2;
      col.items.forEach((item, i) => {
        rects.set(item, { x, y, w, h: hs[i] });
        y += hs[i] + gap;
      });
      x += w + GUTTER;
    }
    return rects;
  }

  // Where a connection meets the broker: left edge for producers, right edge for consumers,
  // at the client's height so lines stay mostly horizontal.
  brokerPort(conn, rects) {
    const b = rects.get(conn.server);
    const client = this.ports.get(conn.client.id);
    if (!b || !client) return null;
    const left = client[0] < b.x;
    const y = Math.max(b.y + 50, Math.min(b.y + b.h - 20, client[1]));
    return [left ? b.x : b.x + b.w, y];
  }

  endpoints(conn, rects) {
    const c = this.ports.get(conn.client.id);
    const s = this.brokerPort(conn, rects);
    return c && s ? { client: c, server: s } : null;
  }

  drawConnection(conn, rects) {
    const ends = this.endpoints(conn, rects);
    if (!ends) return;
    const half = conn.open.client !== conn.open.server;
    let color = 'rgba(100,116,139,0.5)', dash = null;
    if (conn.partitioned) { color = C.bad; dash = [6, 5]; }
    else if (half) { color = C.warn; dash = [3, 4]; }
    else if (conn.dead) { color = 'rgba(100,116,139,0.2)'; dash = [2, 4]; }
    this.curve(ends.client, ends.server, color, 1.5, dash);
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

  drawFrames(conn, rects) {
    const ends = this.endpoints(conn, rects);
    if (!ends) return;
    conn.frames.forEach((f, i) => {
      const from = ends[f.from], to = ends[conn.peer(f.from)];
      const [color, size] = FRAME_STYLE[f.frame.type] ?? ['#ffffff', 6];
      // stalled frames pile up at the sender
      const t = conn.partitioned || conn.hostGone ? Math.min(0.12, i * 0.01) : Math.min(1, f.t);
      const [x, y] = bez(from, to, t);
      this.token(x, y, size, color, f.frame.msg?.job ?? null);
    });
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

  text(s, x, y, color = C.text, size = 12, weight = 400, align = 'left') {
    const g = this.g;
    g.font = `${weight} ${size}px ui-sans-serif, system-ui, -apple-system, sans-serif`;
    g.fillStyle = color;
    g.textAlign = align;
    g.fillText(s, x, y);
  }

  mono(s, x, y, color = C.muted, size = 11, align = 'left') {
    const g = this.g;
    g.font = `${size}px ui-monospace, monospace`;
    g.fillStyle = color;
    g.textAlign = align;
    g.fillText(s, x, y);
  }

  // A job with shape 'round' is drawn as a circle (a second task type).
  token(x, y, size, color, job, { hollow = false, ring = null, alpha = 1 } = {}) {
    const g = this.g;
    const radius = job?.shape === 'round' ? size / 2 : 2;
    g.globalAlpha = alpha;
    g.beginPath();
    g.roundRect(x - size / 2, y - size / 2, size, size, radius);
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
    g.fillStyle = '#262d3a';
    g.fillRect(x, y, w, h);
    g.fillStyle = color;
    g.fillRect(x, y, w * Math.max(0, Math.min(1, frac)), h);
  }

  hit(r, ref) {
    this.hits.push({ r, ref });
    if (this.selected && this.selected.id === ref.id) {
      const g = this.g;
      g.beginPath();
      g.roundRect(r.x - 4, r.y - 4, r.w + 8, r.h + 8, 10);
      g.strokeStyle = C.accent;
      g.lineWidth = 2;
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
    for (let i = this.hits.length - 1; i >= 0; i--) {
      const { r, ref } = this.hits[i];
      if (x >= r.x && x <= r.x + r.w && y >= r.y && y <= r.y + r.h) return this.select(ref);
    }
    this.select(null);
  }

  select(ref) {
    this.selected = ref && ref.kind !== 'job' ? ref : null;
    this.onSelect(ref);
  }
}

function portFor(comp, r) {
  if (comp.kind === 'producer' || comp.kind === 'beat') return [r.x + r.w, r.y + r.h / 2];
  return [r.x, r.y + r.h / 2];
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
