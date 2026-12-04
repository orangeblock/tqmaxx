// Panels around the canvas: scenarios, knobs, inspector, event log, charts, headline.
// Everything stack-specific comes from the stack preset.

import { REFS } from './refs.js';

const $ = (sel) => document.querySelector(sel);
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]);
// For text content only (not attributes or <option>): lets long snake_case identifiers wrap after an underscore.
const prose = (s) => esc(s).replace(/_/g, '_<wbr>');

function refLinks(ids) {
  if (!ids?.length) return '';
  const items = ids.map((id) => {
    const r = REFS[id];
    if (!r) return `<li class="bad">missing ref ${esc(id)}</li>`;
    if (r.assumption) return `<li class="assumption" title="Not stated in the docs: an assumption">${prose(r.title)}</li>`;
    return `<li><a href="${r.url}" target="_blank" rel="noopener">${prose(r.title)}</a></li>`;
  });
  return `<details class="refs"><summary>Sources (${ids.length})</summary><ul>${items.join('')}</ul></details>`;
}

export class UI {
  constructor(app) {
    this.app = app;
    this.selection = null;
    this.openGroups = new Set();
    this.bindTopBar();
  }

  get sim() {
    return this.app.sim;
  }

  get stack() {
    return this.app.stack;
  }

  bindTopBar() {
    $('#play').onclick = () => this.app.togglePause();
    $('#reset').onclick = () => this.app.loadScenario(this.app.scenario);
    document.querySelectorAll('[data-speed]').forEach((b) => {
      b.onclick = () => {
        this.app.speed = Number(b.dataset.speed);
        document.querySelectorAll('[data-speed]').forEach((x) => x.classList.toggle('on', x === b));
      };
    });
    const drawers = [
      ['#toggle-left', 'no-left', 'scenarios and knobs', '‹', '›'],
      ['#toggle-right', 'no-right', 'inspector and events', '›', '‹'],
      ['#toggle-bottom', 'no-bottom', 'charts', '›', '‹'],
    ];
    this.drawers = {};
    const narrow = matchMedia('(max-width: 600px)');
    for (const [id, cls, what, close, open] of drawers) {
      const btn = $(id);
      const set = (shown) => {
        // a narrow screen has room for only one side pane
        if (shown && narrow.matches && cls !== 'no-bottom') this.drawers[cls === 'no-left' ? 'no-right' : 'no-left'](false);
        document.body.classList.toggle(cls, !shown);
        btn.textContent = shown ? close : open;
        btn.title = `${shown ? 'Hide' : 'Show'} ${what}`;
        btn.setAttribute('aria-expanded', shown);
      };
      btn.onclick = () => set(document.body.classList.contains(cls));
      this.drawers[cls] = set;
    }
    if (narrow.matches) this.drawers['no-left'](false);
    const key = $('#key-toggle');
    key.onclick = () => {
      const legend = $('#legend');
      legend.hidden = !legend.hidden;
      key.classList.toggle('on', !legend.hidden);
      key.setAttribute('aria-expanded', !legend.hidden);
    };
    document.addEventListener('keydown', (e) => {
      if (e.code === 'Space' && e.target === document.body) { e.preventDefault(); this.app.togglePause(); }
    });
  }

  // Legend buttons toggle series; when any are selected only those lines are drawn.
  buildCharts() {
    const root = $('#charts');
    root.innerHTML = '';
    this.charts = this.stack.charts.map((ch) => {
      const el = document.createElement('div');
      el.className = 'chart';
      el.innerHTML = `<div class="chart-legend"><span>${esc(ch.title)}</span>${ch.lines
        .map(([key, color, name, dashed]) => `<button class="series${dashed ? ' dashed' : ''}" data-key="${key}" style="--c:${color}" title="Show only selected series" hidden>${esc(name)}</button>`)
        .join('')}</div><div class="chart-plot"><canvas></canvas></div>`;
      root.appendChild(el);
      const chart = { def: ch, canvas: el.querySelector('canvas'), sel: new Set(), buttons: [...el.querySelectorAll('.series')] };
      const legend = el.querySelector('.chart-legend');
      // a vertical mouse wheel scrolls the legend sideways
      legend.addEventListener('wheel', (e) => {
        if (Math.abs(e.deltaY) <= Math.abs(e.deltaX) || legend.scrollWidth <= legend.clientWidth) return;
        e.preventDefault();
        legend.scrollLeft += e.deltaY;
      }, { passive: false });
      const buttons = [...el.querySelectorAll('.series')];
      for (const b of buttons) {
        b.onclick = () => {
          const k = b.dataset.key;
          chart.sel.has(k) ? chart.sel.delete(k) : chart.sel.add(k);
          for (const x of buttons) {
            x.classList.toggle('on', chart.sel.has(x.dataset.key));
            x.classList.toggle('off', chart.sel.size > 0 && !chart.sel.has(x.dataset.key));
          }
          this.drawCharts();
        };
      }
      return chart;
    });
  }

  // Only series that have been non-zero in this run are listed and drawn.
  drawCharts() {
    const series = this.sim.series;
    for (const c of this.charts) {
      const active = c.def.lines.filter(([k]) => c.sel.has(k) || series.some((p) => p[k]));
      const keys = new Set(active.map(([k]) => k));
      for (const b of c.buttons) b.hidden = !keys.has(b.dataset.key);
      drawChart(c.canvas, series, active, c.sel);
    }
  }

  stackLoaded() {
    const st = this.stack;
    this.buildScenarioPicker();
    this.buildKnobs();
    this.buildCharts();
  }

  // A dropdown listing the scenarios under their group headings.
  buildScenarioPicker() {
    const st = this.stack;
    const root = $('#scenarios');
    const groups = [...new Set(st.scenarios.map((sc) => sc.group))];
    root.innerHTML = `<button type="button" class="pk-trigger" aria-haspopup="true" aria-expanded="false"><span class="pk-current"><small></small><span></span></span><span class="pk-caret">▾</span></button>
      <div class="pk-panel" hidden><div class="pk-list">${groups.map((g) => `<div class="pk-group" role="group" aria-label="${esc(g)}"><div class="pk-heading">${esc(g)}</div>${st.scenarios.filter((sc) => sc.group === g)
        .map((sc) => `<button type="button" class="pk-item" data-id="${sc.id}">${esc(sc.name)}</button>`).join('')}</div>`).join('')}</div></div>`;
    const trigger = root.querySelector('.pk-trigger');
    const panel = root.querySelector('.pk-panel');
    const items = [...panel.querySelectorAll('.pk-item')];
    const open = (on) => {
      panel.hidden = !on;
      trigger.setAttribute('aria-expanded', on);
      if (on) (panel.querySelector('.pk-item.current') ?? items[0]).focus();
    };
    trigger.onclick = () => open(panel.hidden);
    panel.onclick = (e) => {
      const item = e.target.closest('.pk-item');
      if (!item) return;
      open(false);
      trigger.focus();
      this.app.loadScenario(st.scenarios.find((sc) => sc.id === item.dataset.id));
    };
    panel.onkeydown = (e) => {
      const i = items.indexOf(document.activeElement);
      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault();
        items[(i + (e.key === 'ArrowDown' ? 1 : items.length - 1)) % items.length].focus();
      } else if (e.key === 'Escape') {
        open(false);
        trigger.focus();
      }
    };
    document.addEventListener('click', (e) => { if (!root.contains(e.target)) open(false); });
  }

  scenarioLoaded(sc) {
    const root = $('#scenarios');
    root.querySelector('.pk-current small').textContent = sc.group;
    root.querySelector('.pk-current span').textContent = sc.name;
    for (const item of root.querySelectorAll('.pk-item')) item.classList.toggle('current', item.dataset.id === sc.id);
    $('#watch').innerHTML = `<p>${prose(sc.watch)}</p>${refLinks(sc.refs)}`;
    $('#log').innerHTML = '';
    this.syncKnobs();
    this.app.view.selected = null;
    this.app.view.selectedJob = null;
    this.select(null);
  }

  buildKnobs() {
    const root = $('#controls');
    root.innerHTML = '';
    this.inputs = [];
    for (const k of this.stack.knobs) {
      if (k.group) root.insertAdjacentHTML('beforeend', `<h4>${k.group}</h4>`);
      else root.appendChild(this.knobRow(k, this.inputs));
    }
  }

  // One setting: a slider, checkbox or select. Reads and writes sim.cfg[k.key], or k.get / k.set.
  knobRow(k, list) {
    const row = document.createElement('label');
    row.className = 'ctl';
    const r = k.ref && REFS[k.ref];
    const ref = r?.url ? ` <a class="ref" href="${r.url}" target="_blank" rel="noopener" title="${esc(r.title)}">docs</a>` : '';
    let input;
    if (k.options) {
      input = document.createElement('select');
      input.innerHTML = k.options.map(([v, t]) => `<option value="${v}">${t}</option>`).join('');
      input.onchange = () => this.setKnob(k, k.num ? Number(input.value) : input.value);
      row.innerHTML = `<span><span>${prose(k.label)}${ref}</span></span>`;
    } else if (k.bool) {
      input = document.createElement('input');
      input.type = 'checkbox';
      input.onchange = () => this.setKnob(k, input.checked);
      row.classList.add('bool');
      row.innerHTML = `<span><span>${prose(k.label)}${ref}</span></span>`;
    } else {
      input = document.createElement('input');
      Object.assign(input, { type: 'range', min: k.min, max: k.max, step: k.step });
      input.oninput = () => this.setKnob(k, Number(input.value));
      row.innerHTML = `<span><span>${prose(k.label)}${ref}</span><output></output></span>`;
    }
    row.appendChild(input);
    const entry = { k, input, out: row.querySelector('output') };
    list.push(entry);
    if (this.sim) this.syncKnob(entry);
    return row;
  }

  setKnob(k, v) {
    if (k.set) k.set(this.sim, v);
    else this.sim.cfg[k.key] = v;
    this.syncKnobs();
  }

  syncKnob({ k, input, out }) {
    const v = k.get ? k.get(this.sim) : this.sim.cfg[k.key];
    if (document.activeElement !== input) {
      if (k.bool) input.checked = v;
      else input.value = v;
    }
    if (out) out.textContent = k.fmt ? k.fmt(v) : k.pct ? `${Math.round(v * 100)}%` : v;
  }

  syncKnobs() {
    for (const e of this.inputs) this.syncKnob(e);
    for (const e of this.inspectorInputs ?? []) this.syncKnob(e);
  }

  // ---------- inspector ----------

  select(ref) {
    this.selection = ref;
    const el = $('#inspector');
    if (!ref) {
      el.innerHTML = '<p class="muted">Click a component or any message to inspect it.</p>';
      this.inspectorInputs = [];
      return;
    }
    // the inspector must be on screen before it is filled: "Read more" measures the text
    if (document.body.classList.contains('no-right')) this.drawers['no-right'](true);
    this.inspectorInputs = [];
    if (ref.kind === 'job') {
      el.innerHTML = `<h3>Message #${ref.job.id}</h3><div class="actions"></div><div class="live"></div>${messageHtml(ref.job)}`;
      this.renderActions(el.querySelector('.actions'), this.stack.jobActions?.(this.sim, ref.job), ref);
      this.refreshInspector();
      return;
    }
    const info = this.stack.inspect[ref.kind](this.sim, ref);
    if (!info) return this.select(null);
    el.innerHTML = `<h3>${esc(info.title)}</h3><p class="explain clamp">${prose(info.explain)}</p>
      <button class="link more" hidden>Read more</button>${refLinks(info.refs)}
      <div class="actions"></div><div class="knobs"></div><div class="live"></div>`;
    const explain = el.querySelector('.explain');
    const more = el.querySelector('.more');
    more.hidden = explain.scrollHeight <= explain.clientHeight + 1;
    more.onclick = () => {
      const open = explain.classList.toggle('clamp');
      more.textContent = open ? 'Read more' : 'Show less';
    };
    this.renderActions(el.querySelector('.actions'), info.actions, ref);
    // Settings come in groups ({ group } entries), each a collapsible section that stays open
    // or closed across selections.
    this.inspectorInputs = [];
    let box = null;
    for (const k of info.settings || []) {
      if (k.group || !box) {
        const name = k.group ?? 'Settings';
        const d = document.createElement('details');
        d.open = this.openGroups.has(name);
        d.ontoggle = () => (d.open ? this.openGroups.add(name) : this.openGroups.delete(name));
        d.innerHTML = `<summary>${prose(name)}</summary>`;
        if (k.apply) {
          const [label, fn] = k.apply;
          const b = Object.assign(document.createElement('button'), { className: 'apply-all', textContent: label });
          b.onclick = () => { fn(); this.syncKnobs(); };
          d.appendChild(b);
        }
        el.querySelector('.knobs').appendChild(d);
        box = d;
        if (k.group) continue;
      }
      box.appendChild(this.knobRow(k, this.inspectorInputs));
    }
    this.refreshInspector();
  }

  // Actions are [label, fn, group]. Groups are shown in order of first use; 'Faults' inject
  // failures and are styled apart from the rest.
  renderActions(root, actions = [], ref) {
    const groups = new Map();
    for (const [label, fn, group = ''] of actions) {
      if (!groups.has(group)) groups.set(group, []);
      groups.get(group).push([label, fn]);
    }
    const named = groups.size > 1 || !groups.has('');
    for (const [group, list] of groups) {
      const box = document.createElement('div');
      box.className = `group${group === 'Faults' ? ' faults' : ''}`;
      if (named && group) box.innerHTML = `<h5>${esc(group)}</h5>`;
      for (const [label, fn] of list) {
        const b = document.createElement('button');
        b.textContent = label;
        b.onclick = () => { fn(); this.select(ref); };
        box.appendChild(b);
      }
      root.appendChild(box);
    }
  }

  refreshInspector() {
    const ref = this.selection;
    const live = document.querySelector('#inspector .live');
    if (!ref || !live) return;
    const kv = (rows) => `<table>${rows.map(([k, v]) => `<tr><td>${k}</td><td>${v}</td></tr>`).join('')}</table>`;
    let html;
    if (ref.kind === 'job') {
      const j = ref.job;
      html = kv([
        ['Fate', j.fate === 'lost' ? '<b class="bad">lost</b>' : esc(j.fate)],
        ['Times processed', j.executions || 0],
        ['Times succeeded', j.completions > 1 ? `<b class="dup">${j.completions}</b>` : j.completions],
        ['Age', `${(this.sim.time - j.createdAt).toFixed(1)}s`],
        ...(this.stack.jobRows?.(this.sim, j) ?? []),
      ]);
      html += '<h4>History</h4><ol class="hist">' + j.history.map((h) => `<li><time>${h.t.toFixed(1)}</time>${prose(h.msg)}</li>`).join('') + '</ol>';
    } else {
      const info = this.stack.inspect[ref.kind](this.sim, ref);
      if (!info) { live.innerHTML = '<p class="muted">This component has exited.</p>'; return; }
      html = kv(info.rows);
      for (const t of info.tables ?? []) {
        html += `<h4>${esc(t.title)}</h4>`;
        html += t.rows.length
          ? `<table class="grid"><tr>${t.head.map((h) => `<th>${esc(h)}</th>`).join('')}</tr>${t.rows.map((r, i) => `<tr data-conn="${t.conns?.[i] ?? ''}">${r.map((c) => `<td>${c}</td>`).join('')}</tr>`).join('')}</table>`
          : '<p class="muted">none</p>';
      }
      if (info.jobs?.length) {
        html += '<h4>Holding</h4>' + info.jobs.slice(0, 20).map((j) => `<a data-job="${j.id}">#${j.id}</a>`).join(' ');
        this.jobLinks = new Map(info.jobs.map((j) => [j.id, j]));
      }
    }
    live.innerHTML = html;
    live.querySelectorAll('a[data-job]').forEach((a) => {
      a.onclick = () => this.app.view.select({ kind: 'job', job: this.jobLinks.get(Number(a.dataset.job)) });
    });
    live.querySelectorAll('tr[data-conn]:not([data-conn=""])').forEach((tr) => {
      tr.onclick = () => this.app.view.select({ kind: 'connection', id: `conn:${tr.dataset.conn}`, conn: Number(tr.dataset.conn) });
    });
  }

  // ---------- log, headline, charts ----------

  addLog(e) {
    const el = $('#log');
    const row = document.createElement('div');
    row.className = `ev ${e.level}`;
    row.innerHTML = `<time>${e.t.toFixed(1)}s</time>${prose(e.msg)}`;
    el.prepend(row);
    while (el.childElementCount > 150) el.lastChild.remove();
  }

  // Core stats and non-zero alerts in the top bar, the rest in the "More" popover.
  refresh() {
    const rows = this.stack.headline(this.sim);
    const top = rows.filter(([, v, , tier]) => tier === 'core' || (tier === 'alert' && v));
    const rest = rows.filter((r) => !top.includes(r));
    $('#stats').innerHTML = top.map(([k, v, cls = '']) => `<div class="stat ${cls}"><b>${v}</b><span>${k}</span></div>`).join('');
    $('#more-stats .pop').innerHTML = `<table>${rest.map(([k, v]) => `<tr><td>${esc(k)}</td><td>${v}</td></tr>`).join('')}</table>`;
    $('#clock').textContent = `${this.sim.time.toFixed(0)}s`;
    this.syncKnobs();
    this.refreshInspector();
    this.drawCharts();
  }
}

// The task message as the producer built it. Static, so it is rendered once.
function messageHtml(j) {
  if (!j.message) return '';
  const kv = (rows) => `<table>${rows.map(([k, v]) => `<tr><td>${k}</td><td>${v}</td></tr>`).join('')}</table>`;
  const fmt = (k, v) => {
    if (v === null) return '<span class="muted">null</span>';
    if (k === 'eta' || k === 'expires') return `t=${v.toFixed(1)}s (sim time)`;
    return esc(Array.isArray(v) ? JSON.stringify(v) : v);
  };
  const { properties, headers, body } = j.message;
  return '<h4>AMQP properties</h4>' + kv(Object.entries(properties).map(([k, v]) => [k, fmt(k, v)]))
    + '<h4>Headers (protocol 2)</h4>' + kv(Object.entries(headers).map(([k, v]) => [k, fmt(k, v)]))
    + `<h4>Body (args, kwargs, embed)</h4><code class="body">${esc(body)}</code>`
    + refLinks(['CEL-PROTOCOL-V2', 'CEL-SERIALIZER', 'CEL-DELIVERY-MODE']);
}

function drawChart(canvas, series, lines, sel) {
  const dpr = devicePixelRatio;
  const W = canvas.clientWidth, H = canvas.clientHeight;
  if (canvas.width !== W * dpr || canvas.height !== H * dpr) { canvas.width = W * dpr; canvas.height = H * dpr; }
  const g = canvas.getContext('2d');
  g.setTransform(dpr, 0, 0, dpr, 0, 0);
  g.clearRect(0, 0, W, H);
  const pad = { l: 30, r: 8, t: 6, b: 6 };
  const shown = sel.size ? lines.filter(([k]) => sel.has(k)) : lines;
  const max = Math.max(4, ...series.flatMap((p) => shown.map(([k]) => p[k])));
  g.font = '10px ui-monospace, monospace';
  g.fillStyle = '#8b95a7';
  g.strokeStyle = '#2a3242';
  g.beginPath();
  for (const f of [0, 0.5, 1]) {
    const y = pad.t + (H - pad.t - pad.b) * (1 - f);
    g.moveTo(pad.l, y);
    g.lineTo(W - pad.r, y);
    g.fillText(Math.round(max * f * 10) / 10, 2, y + 3);
  }
  g.stroke();
  if (series.length < 2) return;
  const t0 = series[0].t, t1 = series.at(-1).t;
  const x = (t) => pad.l + ((t - t0) / Math.max(1, t1 - t0)) * (W - pad.l - pad.r);
  const y = (v) => pad.t + (H - pad.t - pad.b) * (1 - v / max);
  for (const [k, color, , dashed] of shown) {
    g.strokeStyle = color;
    g.lineWidth = 1.5;
    g.setLineDash(dashed ? [4, 3] : []);
    g.beginPath();
    series.forEach((p, i) => (i ? g.lineTo(x(p.t), y(p[k])) : g.moveTo(x(p.t), y(p[k]))));
    g.stroke();
  }
  g.setLineDash([]);
}
