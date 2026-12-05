/* pgflow console - single page UI for pgasync / pgflow via PostgREST.
 * No build step; plain ES2020.  Talks only to the pgflow_api schema.
 */
'use strict';

/* ---------------------------------------------------------------- utils */

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];

function esc(v) {
  if (v === null || v === undefined) return '';
  return String(v).replace(/[&<>"']/g, c => (
    { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function fmtTime(ts) {
  if (!ts) return '';
  const d = new Date(ts);
  return d.toLocaleString(undefined, {
    month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit',
  });
}

function ago(ts) {
  if (!ts) return '';
  const s = (Date.now() - new Date(ts).getTime()) / 1000;
  if (s < 60) return `${Math.max(0, Math.round(s))}s ago`;
  if (s < 3600) return `${Math.round(s / 60)}m ago`;
  if (s < 86400) return `${Math.round(s / 3600)}h ago`;
  return `${Math.round(s / 86400)}d ago`;
}

/* grid timestamp: local time to the second (date added when not today);
   relative age in the tooltip */
function timeCell(ts) {
  if (!ts) return '<span class="muted">-</span>';
  const d = new Date(ts);
  const time = d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  const today = d.toDateString() === new Date().toDateString();
  const txt = today ? time : `${d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' })} ${time}`;
  return `<span class="tabnum" title="${esc(fmtTime(ts))} (${esc(ago(ts))})">${esc(txt)}</span>`;
}

function json(v, indent = 2) {
  if (v === null || v === undefined) return '';
  if (typeof v === 'string') {
    try { return JSON.stringify(JSON.parse(v), null, indent); } catch { return v; }
  }
  return JSON.stringify(v, null, indent);
}

function shortJson(v) {
  if (v === null || v === undefined) return '';
  const s = typeof v === 'string' ? v : JSON.stringify(v);
  return s.length > 80 ? s.slice(0, 77) + '...' : s;
}

const STATUS_CLASS = {
  finished: 'good', ok: 'good', idle: 'good', true: 'good',
  running: 'run', 'running steps': 'run', 'running async': 'wait', yielded: 'wait',
  ready: 'mute', pending: 'mute',
  paused: 'warn', cancelled: 'warn', canceled: 'warn', deferred: 'warn',
  failed: 'bad', timed_out: 'bad', doa: 'bad', false: 'bad',
};

function badge(text, cls) {
  if (text === null || text === undefined || text === '') return '';
  const key = String(text).toLowerCase();
  let c = cls || STATUS_CLASS[key];
  if (!c) {
    if (key.startsWith('running')) c = 'run';
    else if (key.includes('stuck') || key.includes('not running') || key.includes('critical')) c = 'bad';
    else if (key.includes('starting') || key.includes('maintenance') || key.includes('overloaded') || key.includes('disabled') || key.includes('never')) c = 'warn';
    else c = '';
  }
  return `<span class="badge ${c}">${esc(text)}</span>`;
}

function toast(msg, isError = false) {
  const el = document.createElement('div');
  el.className = 'toast' + (isError ? ' error' : '');
  el.textContent = msg;
  $('#toasts').appendChild(el);
  setTimeout(() => el.remove(), isError ? 9000 : 4000);
}

/* ---------------------------------------------------------------- api */

const DEFAULT_API = window.PGFLOW_API || '/api';

const settings = {
  get api() {
    return localStorage.getItem('pgflow.api') || DEFAULT_API;
  },
  set api(v) { localStorage.setItem('pgflow.api', v); },
  get token() { return localStorage.getItem('pgflow.token') || ''; },
  set token(v) { v ? localStorage.setItem('pgflow.token', v) : localStorage.removeItem('pgflow.token'); },
};

class ApiError extends Error {
  constructor(status, body) {
    const msg = (body && (body.message || body.hint)) || `HTTP ${status}`;
    super(body && body.details && !String(msg).includes(body.details) ? `${msg}\n${body.details}` : msg);
    this.status = status;
    this.body = body;
  }
}

async function request(method, path, { params, body, headers = {}, count, base: baseOverride, noAuth, quiet } = {}) {
  const base = (baseOverride || settings.api).replace(/\/$/, '');
  const qs = params ? '?' + new URLSearchParams(
    Object.entries(params).filter(([, v]) => v !== undefined && v !== null && v !== '')).toString() : '';
  const h = { Accept: 'application/json', ...headers };
  if (settings.token && !noAuth) h.Authorization = `Bearer ${settings.token}`;
  if (body !== undefined) h['Content-Type'] = 'application/json';
  if (count) h.Prefer = `count=${count}`;
  const page = state.page;
  const t0 = performance.now();
  const res = await fetch(base + path + qs, {
    method, headers: h, body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  meterRequest(res, performance.now() - t0);
  const text = await res.text();
  /* a read for a page that has since been left: never settle, so the old
     page's code stops here instead of rendering into (or reporting errors
     about) elements that are gone; actions (POST) always finish */
  if (method === 'GET' && page !== state.page) return new Promise(() => {});
  let data = null;
  if (text) { try { data = JSON.parse(text); } catch { data = text; } }
  if (!res.ok) {
    if (!quiet && res.status === 401 && data && /JWT/i.test(data.message || '') && location.hash !== '#/settings') {
      /* expired or invalid token: send the user to the connection page once */
      toast(`Authentication failed: ${data.message}. Paste a new token.`, true);
      location.hash = '#/settings';
    }
    throw new ApiError(res.status, data);
  }
  if (count) {
    const range = res.headers.get('Content-Range') || '';
    const total = range.split('/')[1];
    return { rows: data, total: total && total !== '*' ? Number(total) : null };
  }
  return data;
}

/* ---------------------------------------------------------------- refresh
 * Pages refresh on a short base interval, adapted to the database's work: a
 * refresh may take up to REFRESH_SHARE of the time, so when one costs more,
 * the next waits longer (cost / REFRESH_SHARE), and as refreshes get cheaper
 * again the wait returns to the base.  A refresh's cost is the sum of its
 * requests' database time, the load it puts on the database (its requests
 * may run in parallel):
 *   - PostgREST's transaction time, when it reports server timing
 *     (server-timing-enabled; the Server-Timing header)
 *   - else the time to the response headers: database time, plus
 *     PostgREST's own work and the network round trip, but no download
 * Refreshes are chained: one starts only after the last finished.
 */
const REFRESH_SHARE = 0.33;

/* refreshes in progress: each sums the cost of the requests made meanwhile */
const meters = new Set();

function meterRequest(res, headersMs) {
  if (!meters.size) return;
  /* e.g. 'jwt;dur=0.1, parse;dur=0.2, plan;dur=0.1, transaction;dur=12.4,
   * response;dur=0.3' */
  const m = /(?:^|,)\s*transaction;dur=([\d.]+)/.exec(res.headers.get('Server-Timing') || '');
  const cost = m ? Number(m[1]) : headersMs;
  for (const meter of meters) {
    meter.cost += cost;
    meter.server = meter.server && !!m;
  }
}

/* Run fn every ms (the base interval), adapted to its cost (above), while
 * auto refresh is on, the page is visible and no dialog is open.
 */
function every(ms, fn) {
  let timer = null, stopped = false;
  const tick = async () => {
    let wait = ms;
    if (state.autoRefresh && !document.hidden && !$('#modal').open) {
      const meter = { cost: 0, server: true };
      meters.add(meter);
      try { await fn(); } catch { /* pages report their own errors */ } finally { meters.delete(meter); }
      wait = Math.max(ms, meter.cost / REFRESH_SHARE);
      const el = $('label.refresh');
      if (el) el.title = `refreshing every ${(wait / 1000).toFixed(1)}s`
        + ` (base ${(ms / 1000).toFixed(1)}s); the last refresh took ${Math.round(meter.cost)} ms`
        + ` of ${meter.server ? 'database time' : 'time to response (no server timing)'}`;
    }
    if (!stopped) timer = setTimeout(tick, wait);
  };
  timer = setTimeout(tick, ms);
  state.timers.push(() => { stopped = true; clearTimeout(timer); });
}

const api = {
  get: (view, params, opts = {}) => request('GET', '/' + view, { params, ...opts }),
  rpc: (fn, body = {}) => request('POST', '/rpc/' + fn, { body }),
  rpcGet: (fn, params) => request('GET', '/rpc/' + fn, { params }),
};

/* ---------------------------------------------------------------- state */

const state = {
  who: null,
  /* bumped on each route(): which page a read was made for */
  page: 0,
  timers: [],
  autoRefresh: localStorage.getItem('pgflow.autorefresh') !== 'off',
};

const can = {
  view: () => state.who && state.who.can_view,
  operate: () => state.who && state.who.can_operate,
  admin: () => state.who && state.who.can_admin,
};

function clearTimers() {
  state.timers.forEach(stop => stop());
  state.timers = [];
  /* a refresh stopped mid-request (above) never ends: drop its meter */
  meters.clear();
  (state.cleanup || []).forEach(fn => fn());
  state.cleanup = [];
}

/* fit-to-window layout is active (matches the media query in app.css) */
const FIT_QUERY = '(min-width: 1000px) and (min-height: 560px)';
const fitActive = () => app().classList.contains('fit') && window.matchMedia(FIT_QUERY).matches;

/* call fn (debounced) when the window is resized, for the current page only */
function onResize(fn, ms = 150) {
  let t;
  const h = () => { clearTimeout(t); t = setTimeout(fn, ms); };
  window.addEventListener('resize', h);
  state.cleanup = state.cleanup || [];
  state.cleanup.push(() => { clearTimeout(t); window.removeEventListener('resize', h); });
}

/* A draggable divider between the two columns of a fit page's grid: the
 * left column takes 15% to 85% of the width; double-click goes back to the
 * page's own split.  Kept per page (localStorage key).  Only shown in the fit
 * layout (app.css); onMove follows each move (to refit a graph, say).
 */
const SPLIT_MIN = 0.15, SPLIT_MAX = 0.85;

function columnSplitter(grid, key, onMove = () => {}) {
  const bar = document.createElement('div');
  bar.className = 'vsplit';
  bar.title = 'drag to resize; double-click to reset';
  grid.appendChild(bar);
  const apply = f => {
    grid.style.gridTemplateColumns = f == null ? '' : `minmax(0, ${f}fr) minmax(0, ${1 - f}fr)`;
  };
  /* the bar sits in the gap between the columns */
  const place = () => {
    const cols = getComputedStyle(grid).gridTemplateColumns.split(' ').map(parseFloat);
    const gap = parseFloat(getComputedStyle(grid).columnGap) || 0;
    if (cols.length >= 2) bar.style.left = `${cols[0] + gap / 2}px`;
    /* below a row of tiles across the top, if there is one */
    const tiles = $('.fit-tiles', grid);
    bar.style.top = tiles ? `${tiles.offsetHeight + (parseFloat(getComputedStyle(grid).rowGap) || 0)}px` : '0';
  };
  let saved = null;
  try { saved = Number(localStorage.getItem(key)) || null; } catch { /* none */ }
  if (saved) apply(Math.min(SPLIT_MAX, Math.max(SPLIT_MIN, saved)));
  /* and when the tiles fill in (they set where the bar starts) */
  const ro = new ResizeObserver(place);
  ro.observe(grid);
  if ($('.fit-tiles', grid)) ro.observe($('.fit-tiles', grid));

  let f = saved;
  bar.addEventListener('pointerdown', ev => {
    ev.preventDefault();
    bar.setPointerCapture(ev.pointerId);
    bar.classList.add('dragging');
    const move = e => {
      const r = grid.getBoundingClientRect();
      f = Math.min(SPLIT_MAX, Math.max(SPLIT_MIN, (e.clientX - r.left) / r.width));
      apply(f); place(); onMove();
    };
    const up = () => {
      bar.classList.remove('dragging');
      bar.removeEventListener('pointermove', move);
      bar.removeEventListener('pointerup', up);
      if (f != null) try { localStorage.setItem(key, f.toFixed(3)); } catch { /* not kept */ }
    };
    bar.addEventListener('pointermove', move);
    bar.addEventListener('pointerup', up);
  });
  bar.addEventListener('dblclick', () => {
    f = null; apply(null); place(); onMove();
    try { localStorage.removeItem(key); } catch { /* none */ }
  });
}

function refreshToggle() {
  return `<label class="refresh"><input type="checkbox" id="autorefresh" ${state.autoRefresh ? 'checked' : ''}> auto refresh</label>`;
}

function bindRefreshToggle() {
  const el = $('#autorefresh');
  if (el) el.onchange = () => {
    state.autoRefresh = el.checked;
    localStorage.setItem('pgflow.autorefresh', el.checked ? 'on' : 'off');
  };
}

/* true if the response looks like it came from the pgflow API */
function isWhoami(rows) {
  return Array.isArray(rows) && rows[0] && typeof rows[0].role === 'string';
}

async function loadWho() {
  try {
    const rows = await request('GET', '/whoami', { quiet: true });
    if (!isWhoami(rows)) throw new Error(`${settings.api} did not answer like the pgflow API`);
    state.who = rows[0];
    state.whoError = null;
  } catch (e) {
    state.who = null;
    state.whoError = e;
    /* A saved token that's rejected (expired, or signed with another
     * deployment's secret) is useless.  If this deployment allows access
     * without a token, drop it and carry on anonymously; otherwise send the
     * user to the Connection page for a new one.
     */
    if (e instanceof ApiError && e.status === 401 && settings.token) {
      let anon = null;
      try {
        const rows = await request('GET', '/whoami', { noAuth: true, quiet: true });
        if (isWhoami(rows) && rows[0].can_view) anon = rows[0];
      } catch { /* no anonymous access either */ }
      if (anon) {
        settings.token = '';
        state.who = anon;
        state.whoError = null;
        toast(`Your saved token was rejected (${e.message}), so it was dropped. Continuing without a token: ` +
          `anonymous ${anon.can_operate ? 'operate' : 'view'}. Paste a new token on the Connection page for more.`);
      } else if (location.hash !== '#/settings') {
        toast(`Authentication failed: ${e.message}. Paste a new token.`, true);
        location.hash = '#/settings';
      }
    }
    /* A remembered API URL (e.g. from a non-Docker setup) may no longer be
     * valid.  If the default same-origin endpoint works, switch to it.  Auth
     * failures are left alone: the URL is fine, the token is not.
     */
    if (settings.api !== DEFAULT_API && !(e instanceof ApiError && e.status === 401)) {
      try {
        const rows = await request('GET', '/whoami', { base: DEFAULT_API });
        if (isWhoami(rows)) {
          const old = settings.api;
          settings.api = DEFAULT_API;
          toast(`Could not reach the API at ${old}; switched to ${DEFAULT_API}.`);
          return loadWho();
        }
      } catch { /* default does not work either; report the original error */ }
    }
  }
  const w = state.who;
  $('#who').innerHTML = w
    ? (w.anonymous
      ? (w.can_view ? `anonymous (${w.can_operate ? 'operate' : 'view'})` : 'not signed in')
      : `${esc(w.role.replace('pgflow_', ''))}${w.can_view ? '' : ' (no access)'}`)
    : 'not connected';
  $('#dbname').textContent = w ? `db: ${w.database}` : ' ';
}

/* ---------------------------------------------------------------- tables */

/* cols: [{ key, label, render?(row), cls? }] */
function table(rows, cols, { onRow, rowKey, empty = 'Nothing here.' } = {}) {
  if (!rows || !rows.length) return `<div class="empty">${esc(empty)}</div>`;
  const head = cols.map(c => `<th>${esc(c.label)}</th>`).join('');
  const body = rows.map((r, i) => {
    const tds = cols.map(c => {
      const v = c.render ? c.render(r) : esc(r[c.key]);
      return `<td class="${c.cls || ''}">${v ?? ''}</td>`;
    }).join('');
    return `<tr data-i="${i}" ${rowKey ? `data-key="${esc(r[rowKey])}"` : ''} class="${onRow ? 'click' : ''}">${tds}</tr>`;
  }).join('');
  return `<div class="table-wrap"><table class="data"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
}

function bindRows(container, rows, onRow) {
  $$('tbody tr', container).forEach(tr => {
    tr.addEventListener('click', ev => {
      if (ev.target.closest('button, a, input, select')) return;
      onRow(rows[Number(tr.dataset.i)], ev);
    });
  });
}

function pager(offset, limit, total, shown) {
  const end = offset + shown;
  return `<div class="pager">
    <span>${shown ? `${offset + 1}-${end}` : '0'}${total !== null && total !== undefined ? ` of ${total}` : ''}</span>
    <button class="small" data-page="prev" ${offset <= 0 ? 'disabled' : ''}>Prev</button>
    <button class="small" data-page="next" ${(total !== null && total !== undefined ? end >= total : shown < limit) ? 'disabled' : ''}>Next</button>
  </div>`;
}

/* ---------------------------------------------------------------- modal */

function modal(html, onSubmit) {
  const dlg = $('#modal');
  dlg.classList.remove('wide');
  dlg.innerHTML = `<form method="dialog">${html}</form>`;
  const form = $('form', dlg);
  form.addEventListener('submit', async ev => {
    const btn = ev.submitter;
    if (btn && btn.value === 'cancel') return;
    ev.preventDefault();
    try {
      if (btn) btn.disabled = true;
      const keep = await onSubmit(new FormData(form), form);
      if (keep !== true) dlg.close();
    } catch (e) {
      const errEl = $('.form-error', form);
      if (errEl) errEl.textContent = e.message; else toast(e.message, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  });
  dlg.showModal();
  const first = $('input:not([type=hidden]), textarea, select', form);
  if (first) first.focus();
  return form;
}

function confirmDialog(title, text, okLabel, fn, danger = true) {
  modal(`<h3>${esc(title)}</h3><div>${text}</div>
    <div class="form-error err-text"></div>
    <div class="buttons"><button value="cancel" formnovalidate>Close</button>
    <button class="${danger ? 'danger' : 'primary'}" value="ok">${esc(okLabel)}</button></div>`, fn);
}

async function act(fn, okMsg, after) {
  try {
    const r = await fn();
    if (okMsg) toast(typeof okMsg === 'function' ? okMsg(r) : okMsg);
    if (after) await after(r);
    return r;
  } catch (e) {
    toast(e.message, true);
    throw e;
  }
}

/* ---------------------------------------------------------------- graphs */

let vizPromise = null;
function viz() {
  if (!vizPromise) vizPromise = window.Viz ? Viz.instance() : Promise.reject(new Error('viz.js not loaded'));
  return vizPromise;
}

const NODE_FILL = {
  Pending: '#eceef1', Running: '#cfe3fb', 'Running Steps': '#cfe3fb', 'Running Async': '#e6dcfa',
  Finished: '#cdeed3', Failed: '#f9cfcf', Cancelled: '#f6e3b8', Unknown: '#eceef1', config: '#e8eefc',
};
const NODE_BORDER = {
  Pending: '#8a9099', Running: '#1b64be', 'Running Steps': '#1b64be', 'Running Async': '#6f42c1',
  Finished: '#0a8a1f', Failed: '#c62f30', Cancelled: '#9a6400', Unknown: '#8a9099', config: '#2370cd',
};

function dq(s) { return '"' + String(s).replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"'; }
function hl(s) { return esc(s); }

/* edge colours on a run: by the parent's outcome, faint while it's not done */
const EDGE_DONE = { Finished: '#0a8a1f', Failed: '#c62f30', Cancelled: '#9a6400' };
const EDGE_WAITING = '#c5c9cf';

/* step progress bar segments, in drawing order */
const STEP_BAR = [
  ['finished', '#0a8a1f'], ['failed', '#c62f30'], ['running', '#1b64be'], ['yielded', '#6f42c1'],
  ['pending', '#c5c9cf'],
];
const STEP_BAR_WIDTH = 120;   /* pt */

/* A node's step progress as a bar of fixed-width cells, one per non-empty
 * state, sized by largest remainder so the widths always sum to the bar.
 * progress: {finished, failed, running, pending}
 */
function stepBar(progress) {
  const segs = STEP_BAR.map(([k, color]) => ({ color, n: Math.max(0, Number(progress[k]) || 0) }))
    .filter(x => x.n > 0);
  const total = segs.reduce((a, x) => a + x.n, 0);
  if (!total) return '';
  segs.forEach(x => { x.exact = x.n / total * STEP_BAR_WIDTH; x.w = Math.max(1, Math.floor(x.exact)); });
  let spare = STEP_BAR_WIDTH - segs.reduce((a, x) => a + x.w, 0);
  for (const x of [...segs].sort((a, b) => (b.exact - b.w) - (a.exact - a.w))) {
    if (spare <= 0) break;
    x.w++; spare--;
  }
  /* the 1pt minimum can overshoot: take it back from the widest */
  while (spare < 0) { segs.reduce((a, x) => x.w > a.w ? x : a).w--; spare++; }
  const cells = segs.map(x => `<TD WIDTH="${x.w}" HEIGHT="5" FIXEDSIZE="TRUE" BGCOLOR="${x.color}"></TD>`).join('');
  /* the table is fixed too: in a node wider than the bar, graphviz would
   * otherwise stretch it and spread the extra width as gaps between cells */
  return `<TR><TD><TABLE BORDER="0" CELLBORDER="0" CELLSPACING="0" CELLPADDING="0" WIDTH="${STEP_BAR_WIDTH}" HEIGHT="5" FIXEDSIZE="TRUE"><TR>${cells}</TR></TABLE></TD></TR>`;
}

/* ids of the start and end nodes: no flow node can have these names */
const START_ID = '<start>', END_ID = '<end>';
const isTerminal = id => id === START_ID || id === END_ID;

/* nodes: [{node, id?, cluster?, target, status?, lines: [], progress?,
 *   runsFlow?, stepsFlow?}]
 * id: the node's id in the graph (default: node).  A node drawn inside an
 * expanded flow node has a path id (see expandGraph), as a node can be in
 * both flows
 * cluster: the key of the expanded flow node the node is drawn in
 * runsFlow: the flow a node runs (node_to_flow): drawn with a double border
 * and a ⊞ marker (a collapsed sub-process, as in BPMN)
 * stepsFlow: the flow each of a node's steps runs (steps_to_flow): a ⦀
 * marker (BPMN's parallel multi-instance), as the node runs many
 * edges: [{parent, child, continue_on_failure, ltail?, lhead?, from?}]
 * ltail / lhead: the edge leaves / enters an expanded flow node (its key)
 * from: {node, status} of the expanded flow node an edge leaves: it colours
 * the edge, as the flow node's outcome is what its children wait for
 * clusters: [{key, parent?, node, flow, status?, lines}]: expanded flow nodes
 * terminals: {starts: [{id, lhead?}], ends: [{id, ltail?, from?}]}: the
 * nodes start feeds and end is fed by (default: worked out from the edges)
 * start: label lines for the start node (the flow, the run)
 */
function buildDot(nodes, edges, { rankdir = 'TB', selected, start = [], clusters = [], terminals } = {}) {
  if (rankdir !== 'LR') rankdir = 'TB';
  const idOf = n => n.id ?? n.node;
  const out = [
    'digraph flow {',
    `  graph [rankdir=${rankdir} bgcolor="transparent" nodesep=0.35 ranksep=0.45 pad=0.2${clusters.length ? ' compound=true' : ''}];`,
    '  node [shape=plain fontname="Helvetica" fontsize=11];',
    '  edge [color="#8a9099" arrowsize=0.7 penwidth=1.2];',
  ];
  const nodeLine = n => {
    const st = n.status || 'config';
    const fill = NODE_FILL[st] || NODE_FILL.Unknown;
    const border = NODE_BORDER[st] || NODE_BORDER.Unknown;
    const pen = idOf(n) === selected ? 3 : 1;
    const rows = (n.lines || []).filter(Boolean)
      .map(l => `<TR><TD><FONT POINT-SIZE="9" COLOR="#3c4148">${hl(l)}</FONT></TD></TR>`).join('');
    const bar = n.progress ? stepBar(n.progress) : '';
    /* a yielded node is waiting for an external finish (a callback),
     * holding no worker: dashed */
    const style = st === 'Running Async' ? 'ROUNDED,DASHED' : 'ROUNDED';
    const waitTip = n.runsFlow ? `running flow ${n.runsFlow}` : 'waiting for a callback (yielded)';
    let tip = n.node + (n.status ? ' - ' + (st === 'Running Async' ? waitTip : n.status) : '');
    if (n.runsFlow) tip += ` (runs flow ${n.runsFlow}: click to open)`;
    if (n.stepsFlow) tip += ` (each step runs flow ${n.stepsFlow})`;
    const markerRow = (glyph, text) =>
      `<TR><TD><FONT POINT-SIZE="11" COLOR="${border}">${glyph}</FONT> <FONT POINT-SIZE="9" COLOR="#3c4148">${hl(text)}</FONT></TD></TR>`;
    const marker = n.runsFlow ? markerRow('⊞', n.runsFlow)
      : n.stepsFlow ? markerRow('⦀', `each step: ${n.stepsFlow}`) : '';
    const inner = `<TABLE BORDER="${pen}" CELLBORDER="0" CELLSPACING="0" CELLPADDING="5" COLOR="${border}" BGCOLOR="${fill}" STYLE="${style}">`
      + `<TR><TD><B><FONT COLOR="#191919">${hl(n.node)}</FONT></B></TD></TR>${bar}${rows}${marker}</TABLE>`;
    /* a flow node: the same box inside a second border */
    const label = n.runsFlow
      ? `<TABLE BORDER="1" CELLBORDER="0" CELLSPACING="0" CELLPADDING="2" COLOR="${border}" STYLE="${style}"><TR><TD>${inner}</TD></TR></TABLE>`
      : inner;
    return `${dq(idOf(n))} [tooltip=${dq(tip)} label=<${label}>];`;
  };
  /* nodes, each inside the expanded flow nodes (clusters) it is drawn in */
  const inCluster = new Map(), subClusters = new Map();
  const add = (m, k, v) => { if (!m.has(k)) m.set(k, []); m.get(k).push(v); };
  for (const n of nodes) add(inCluster, n.cluster || '', n);
  for (const c of clusters) add(subClusters, c.parent || '', c);
  const emit = (key, indent) => {
    for (const n of inCluster.get(key) || []) out.push(indent + nodeLine(n));
    for (const c of subClusters.get(key) || []) {
      const st = c.status || 'config';
      const border = NODE_BORDER[st] || NODE_BORDER.Unknown;
      const rows = (c.lines || []).filter(Boolean)
        .map(l => `<TR><TD ALIGN="LEFT"><FONT POINT-SIZE="9" COLOR="#3c4148">${hl(l)}</FONT></TD></TR>`).join('');
      const head = `<TD ALIGN="LEFT">`
        + `<FONT POINT-SIZE="11" COLOR="${border}">⊟</FONT> <B><FONT COLOR="#191919">${hl(c.node)}</FONT></B>`
        + ` <FONT POINT-SIZE="9" COLOR="#3c4148">runs ${hl(c.flow)}${c.status ? ' - ' + hl(c.status) : ''}</FONT></TD>`;
      out.push(`${indent}subgraph ${dq('cluster_' + c.key)} {`);
      out.push(`${indent}  graph [label=<<TABLE BORDER="0" CELLSPACING="0" CELLPADDING="1"><TR>${head}</TR>${rows}</TABLE>>`
        + ` labeljust=l fontname="Helvetica" fontsize=11 style="rounded${st === 'Running Async' ? ',dashed' : ''}" color="${border}" penwidth=1.5 bgcolor="#f7f8fa"];`);
      emit(c.key, indent + '  ');
      out.push(`${indent}}`);
    }
  };
  emit('', '  ');
  /* on a run, an edge shows how far the run got: coloured by its parent's
   * outcome once the parent is done, faint while the parent is still pending
   * or running.  A flow definition (no status) keeps the plain edges. */
  const byId = new Map(nodes.map(n => [idOf(n), n]));
  const edgeAttrs = (parent, { dashed = false, tip = '', from, ltail, lhead, extra = '' } = {}) => {
    const a = extra ? [extra] : [];
    const name = from ? from.node : (byId.get(parent) || { node: parent }).node;
    const st = from ? from.status : (byId.get(parent) || {}).status;
    if (st) {
      const done = EDGE_DONE[st];
      a.push(done ? `color="${done}" penwidth=1.6` : `color="${EDGE_WAITING}"`);
      tip = [tip, done ? `${name} ${st.toLowerCase()}` : `waiting for ${name}`].filter(Boolean).join('; ');
    }
    if (dashed) a.push('style=dashed');
    if (tip) a.push(`tooltip=${dq(tip)}`);
    if (ltail) a.push(`ltail=${dq('cluster_' + ltail)}`);
    if (lhead) a.push(`lhead=${dq('cluster_' + lhead)}`);
    return a.length ? ` [${a.join(' ')}]` : '';
  };
  for (const e of edges) {
    out.push(`  ${dq(e.parent)} -> ${dq(e.child)}${edgeAttrs(e.parent, {
      dashed: e.continue_on_failure, tip: e.continue_on_failure ? 'continues on failure' : '',
      from: e.from, ltail: e.ltail, lhead: e.lhead })};`);
  }
  if (nodes.length) {
    /* start feeds every node without a parent; every node without a child
     * feeds end */
    let t = terminals;
    if (!t) {
      const ids = new Set(nodes.map(idOf));
      const hasParent = new Set(), hasChild = new Set();
      for (const e of edges) {
        if (ids.has(e.parent) && ids.has(e.child)) { hasParent.add(e.child); hasChild.add(e.parent); }
      }
      t = {
        starts: [...ids].filter(i => !hasParent.has(i)).map(id => ({ id })),
        ends: [...ids].filter(i => !hasChild.has(i)).map(id => ({ id })),
      };
    }
    /* markers, not routines: white ovals, whatever the run's state */
    const marker = (id, lines, rank) => {
      const [first, ...rest] = lines;
      const sub = rest.filter(Boolean).map(l => `<BR/><FONT POINT-SIZE="9" COLOR="#3c4148">${hl(l)}</FONT>`).join('');
      out.push(`  ${dq(id)} [shape=ellipse style=filled fillcolor="#ffffff" color="#8a9099" penwidth=1 margin="0.12,0.04"`
        + ` tooltip=${dq(lines.filter(Boolean).join(' '))} label=<<B><FONT COLOR="#191919">${hl(first)}</FONT></B>${sub}>];`);
      out.push(`  { rank=${rank}; ${dq(id)}; }`);
    };
    marker(START_ID, ['start', ...start], 'min');
    marker(END_ID, ['end'], 'max');
    const term = 'color="#b5bac2" arrowsize=0.6';
    const cl = (k, v) => v ? ` ${k}=${dq('cluster_' + v)}` : '';
    for (const s of t.starts) out.push(`  ${dq(START_ID)} -> ${dq(s.id)} [${term}${cl('lhead', s.lhead)}];`);
    for (const e of t.ends) {
      const st = e.from ? e.from.status : (byId.get(e.id) || {}).status;
      out.push(`  ${dq(e.id)} -> ${dq(END_ID)}${st
        ? edgeAttrs(e.id, { from: e.from, ltail: e.ltail, extra: 'arrowsize=0.6' })
        : ` [${term}${cl('ltail', e.ltail)}]`};`);
    }
  }
  out.push('}');
  return out.join('\n');
}

/* separates the parts of the key of a node drawn inside an expanded flow
 * node (flow node › node); not expected in node names */
const KEY_SEP = ' › ';

/* Expand flow nodes in place.  graph: {nodes, edges}, in buildDot's form;
 * expanded: Map of flow node key -> {nodes, edges, lines} of the flow (or the
 * run) the node runs.  A top level node's key is its name; a node drawn
 * inside an expanded flow node is keyed by its path (outer › inner).
 * An expanded node becomes a cluster of its flow's nodes, entered through
 * its first root and left through its first leaf (lhead / ltail, so the
 * edges stop at the cluster's border).  Returns buildDot's nodes and edges,
 * and its clusters and terminals options.
 */
function expandGraph({ nodes, edges }, expanded = new Map()) {
  const outNodes = [], outEdges = [], clusters = [];
  const level = (nodes, edges, prefix, cluster) => {
    const entry = new Map(), exit = new Map();
    for (const n of nodes) {
      const key = prefix + n.node;
      const sub = n.runsFlow && expanded.get(key);
      if (sub && sub.nodes.length) {
        clusters.push({ key, parent: cluster, node: n.node, flow: n.runsFlow, status: n.status, lines: sub.lines });
        const t = level(sub.nodes, sub.edges, key + KEY_SEP, key);
        entry.set(n.node, { id: t.starts[0].id, lhead: key });
        exit.set(n.node, { id: t.ends[0].id, ltail: key, from: { node: n.node, status: n.status } });
      } else {
        outNodes.push({ ...n, id: key, cluster });
        entry.set(n.node, { id: key });
        exit.set(n.node, { id: key });
      }
    }
    const hasParent = new Set(), hasChild = new Set();
    for (const e of edges) {
      const s = exit.get(e.parent), t = entry.get(e.child);
      if (!s || !t) continue;
      hasParent.add(e.child);
      hasChild.add(e.parent);
      outEdges.push({ parent: s.id, child: t.id, continue_on_failure: e.continue_on_failure,
        ltail: s.ltail, lhead: t.lhead, from: s.from });
    }
    return {
      starts: nodes.filter(n => !hasParent.has(n.node)).map(n => entry.get(n.node)),
      ends: nodes.filter(n => !hasChild.has(n.node)).map(n => exit.get(n.node)),
    };
  };
  const terminals = level(nodes, edges, '', undefined);
  return { nodes: outNodes, edges: outEdges, clusters, terminals };
}

/* graph nodes of a run (flow_run_nodes rows), in buildDot's form */
function runGraphNodes(nodes) {
  return nodes.map(n => n.node_to_flow ? {
    /* runs a flow: progress is the child run's nodes */
    node: n.node, status: n.status, runsFlow: n.node_to_flow, childRun: n.child_flow_id,
    progress: n.child_flow_id ? {
      finished: n.child_finished, failed: n.child_failed,
      running: n.child_running, yielded: n.child_yielded,
      pending: n.child_nodes - n.child_finished - n.child_failed - n.child_running - n.child_yielded,
    } : null,
    lines: [n.target,
      n.child_flow_id ? `run #${n.child_flow_id}: ${n.child_finished}/${n.child_nodes} nodes done${n.child_failed ? `, ${n.child_failed} failed` : ''}` : null,
      n.run_time || null],
  } : ({
    node: n.node, status: n.status, stepsFlow: n.steps_to_flow || undefined,
    /* steps_yielded (absent on older libraries) is the part of steps_running waiting
     * for a callback */
    progress: n.steps > 0 ? {
      finished: n.steps_finished, failed: n.steps_failed,
      running: n.steps_running - (n.steps_yielded || 0), yielded: n.steps_yielded || 0,
      pending: n.steps - n.steps_finished - n.steps_failed - n.steps_running,
    } : null,
    lines: [n.target,
      n.steps > 0 ? `steps: ${n.steps_finished}/${n.steps} done${n.steps_failed ? `, ${n.steps_failed} failed` : ''}${n.steps_running - (n.steps_yielded || 0) ? `, ${n.steps_running - (n.steps_yielded || 0)} running` : ''}${n.steps_yielded ? `, ${n.steps_yielded} waiting` : ''}` : null,
      n.run_time || null],
  }));
}

/* the graph of the flow a flow node runs, to expand the node: its run, or
 * the flow's configuration while there is no run yet (one round trip) */
async function childGraph(flow, runId) {
  if (runId) {
    const [nodes, deps] = await Promise.all([
      api.get('flow_run_nodes', { flow_id: 'eq.' + runId, order: 'node' }),
      api.get('flow_run_dependencies', { flow_id: 'eq.' + runId }),
    ]);
    return { nodes: runGraphNodes(nodes), edges: deps, lines: [`run #${runId}`], runId, flow };
  }
  const cfg = await api.rpcGet('flow_config', { _flow: flow });
  /* runId null: a flow node of a run, whose child run has not started */
  return { ...configGraphData(cfg), lines: runId === null ? ['not started'] : [], flow };
}

/* load the graphs of the flows that flow nodes run, to expand them all,
 * nested ones included (configure_flow rejects cycles).  nodes: graph nodes
 * (runsFlow, childRun).  One level at a time, and each level's child runs in
 * two requests per 10 runs (flow_id=in.(...)) rather than two per run: over HTTP/1.1 a
 * browser holds at most 6 requests to a host at once, and a page with many
 * flow nodes would queue them behind each other, a round trip per 6 */
async function loadExpanded(nodes, prefix = '', into = new Map()) {
  let level = nodes.filter(n => n.runsFlow).map(n => ({ n, key: prefix + n.node }));
  while (level.length) {
    const ids = [...new Set(level.map(({ n }) => n.childRun).filter(Boolean))];
    const runs = new Map(ids.map(id => [String(id), { nodes: [], deps: [] }]));
    /* at most 10 runs a request, so a level of many large child flows stays
       well under the API's row cap (db-max-rows) */
    const chunks = [];
    for (let i = 0; i < ids.length; i += 10) chunks.push(ids.slice(i, i + 10));
    try {
      await Promise.all(chunks.map(async chunk => {
        const inList = `in.(${chunk.join(',')})`;
        const [nodesAll, depsAll] = await Promise.all([
          api.get('flow_run_nodes', { flow_id: inList, order: 'flow_id,node' }),
          api.get('flow_run_dependencies', { flow_id: inList }),
        ]);
        nodesAll.forEach(r => runs.get(String(r.flow_id))?.nodes.push(r));
        depsAll.forEach(r => runs.get(String(r.flow_id))?.deps.push(r));
      }));
    } catch (e) { toast(e.message, true); return into; }
    const next = [];
    await Promise.all(level.map(async ({ n, key }) => {
      try {
        const run = n.childRun && runs.get(String(n.childRun));
        const sub = run
          ? { nodes: runGraphNodes(run.nodes), edges: run.deps, lines: [`run #${n.childRun}`], runId: n.childRun, flow: n.runsFlow }
          : await childGraph(n.runsFlow, n.childRun);
        into.set(key, sub);
        sub.nodes.filter(c => c.runsFlow).forEach(c => next.push({ n: c, key: key + KEY_SEP + c.node }));
      } catch (e) { toast(e.message, true); }
    }));
    level = next;
  }
  return into;
}

/* expand flow nodes in the graphs: for the page only, so every flow and
   run opens collapsed */
const expandFlows = {
  label: v => v ? 'Collapse flows' : 'Expand flows',
};

/* the expanded flow node a graph node id is drawn in ('' at the top) */
const clusterOf = id => id.includes(KEY_SEP) ? id.slice(0, id.lastIndexOf(KEY_SEP)) : '';

/* natural size of a viz.js svg in CSS px (graphviz emits pt) */
function svgNaturalSize(svg) {
  const px = v => {
    const n = parseFloat(v);
    return /pt$/.test(v) ? n * 4 / 3 : n;
  };
  return { w: px(svg.getAttribute('width')), h: px(svg.getAttribute('height')) };
}

const MAX_FIT_ZOOM = 1.25;   /* "Fit" never enlarges more than this */
const MIN_ZOOM = 0.05;
const MAX_ZOOM = 6;

/* scale factor that fits a w x h graph into the container */
function fitScale(container, w, h) {
  const cw = container.clientWidth - 16, ch = container.clientHeight - 16;
  if (cw <= 0 || ch <= 0 || !w || !h) return 1;
  return Math.min(MAX_FIT_ZOOM, cw / w, ch / h);
}

/* ---- pan / zoom viewer ------------------------------------------------------
 * A .graph container becomes a fixed viewport holding the svg at its natural
 * size, positioned with translate(tx, ty) scale(s).  The view state lives on
 * the container element (container._pz), so re-rendering a new svg into the
 * same container (auto refresh, status changes) keeps the zoom and position.
 * Until the user pans or zooms, the view tracks "fit": centered and scaled to
 * the panel, re-fitting when the panel or the graph changes size.
 *
 *   wheel / trackpad pinch: zoom at the pointer    drag: pan
 *   + / - buttons: zoom at the center               Fit: reset to fit
 *   keyboard (graph focused): + - 0 and arrow keys
 */
function panZoom(container) {
  if (container._pz) return container._pz;
  container.classList.add('pz');
  container.tabIndex = 0;
  container.setAttribute('aria-label', 'Graph: drag to pan, scroll to zoom');
  container.innerHTML = `<div class="pz-stage"></div>
    <div class="pz-ctl" aria-label="zoom controls">
      <button class="small" data-z="out" title="Zoom out (-)">&minus;</button>
      <span class="pz-level" title="Zoom level"></span>
      <button class="small" data-z="in" title="Zoom in (+)">+</button>
      <button class="small" data-z="fit" title="Fit to panel (0)">Fit</button>
    </div>`;
  const pz = container._pz = { s: 1, tx: 0, ty: 0, user: false, dragged: false };
  const stage = $('.pz-stage', container);

  const zoomAt = (x, y, factor) => {
    if (!$('svg', stage)) return;
    const s2 = Math.min(MAX_ZOOM, Math.max(MIN_ZOOM, pz.s * factor));
    pz.tx = x - (x - pz.tx) * (s2 / pz.s);
    pz.ty = y - (y - pz.ty) * (s2 / pz.s);
    pz.s = s2;
    pz.user = true;
    applyView(container);
  };
  const zoomCenter = f => zoomAt(container.clientWidth / 2, container.clientHeight / 2, f);
  const pan = (dx, dy) => { pz.tx += dx; pz.ty += dy; pz.user = true; applyView(container); };
  const fit = () => { pz.user = false; applyView(container); };
  pz.fit = fit;

  container.addEventListener('wheel', e => {
    e.preventDefault();
    const r = container.getBoundingClientRect();
    /* trackpad pinch arrives as ctrl+wheel with small deltas */
    const k = e.ctrlKey ? 0.01 : 0.0015;
    zoomAt(e.clientX - r.left, e.clientY - r.top, Math.exp(-e.deltaY * k));
  }, { passive: false });

  /* drag to pan; a drag of more than a few px suppresses the click so that
   * panning across a node does not select it
   */
  let drag = null;
  container.addEventListener('pointerdown', e => {
    if (e.button !== 0 || e.target.closest('.pz-ctl')) return;
    drag = { id: e.pointerId, x: e.clientX, y: e.clientY, tx: pz.tx, ty: pz.ty, moved: false };
  });
  container.addEventListener('pointermove', e => {
    if (!drag || e.pointerId !== drag.id) return;
    const dx = e.clientX - drag.x, dy = e.clientY - drag.y;
    if (!drag.moved && Math.hypot(dx, dy) < 4) return;
    if (!drag.moved) {
      drag.moved = true;
      container.setPointerCapture(e.pointerId);
      container.classList.add('dragging');
    }
    pz.tx = drag.tx + dx;
    pz.ty = drag.ty + dy;
    pz.user = true;
    applyView(container);
  });
  const endDrag = e => {
    if (!drag || e.pointerId !== drag.id) return;
    if (drag.moved) {
      pz.dragged = true;
      setTimeout(() => { pz.dragged = false; }, 0);
    }
    container.classList.remove('dragging');
    drag = null;
  };
  container.addEventListener('pointerup', endDrag);
  container.addEventListener('pointercancel', endDrag);
  container.addEventListener('click', e => {
    if (pz.dragged) { e.stopPropagation(); e.preventDefault(); }
  }, true);

  $$('[data-z]', container).forEach(b => b.addEventListener('click', e => {
    e.stopPropagation();
    if (b.dataset.z === 'in') zoomCenter(1.25);
    if (b.dataset.z === 'out') zoomCenter(1 / 1.25);
    if (b.dataset.z === 'fit') fit();
  }));
  container.addEventListener('dblclick', e => {
    if (e.target.closest('.pz-ctl, g.node')) return;
    const r = container.getBoundingClientRect();
    zoomAt(e.clientX - r.left, e.clientY - r.top, e.shiftKey ? 1 / 1.6 : 1.6);
  });
  container.addEventListener('keydown', e => {
    const step = 40;
    const keys = {
      '+': () => zoomCenter(1.25), '=': () => zoomCenter(1.25), '-': () => zoomCenter(1 / 1.25),
      0: fit, ArrowLeft: () => pan(step, 0), ArrowRight: () => pan(-step, 0),
      ArrowUp: () => pan(0, step), ArrowDown: () => pan(0, -step),
    };
    if (keys[e.key]) { e.preventDefault(); keys[e.key](); }
  });

  /* keep "fit" in sync with the panel size until the user takes over */
  if (window.ResizeObserver) {
    new ResizeObserver(() => { if (!pz.user) applyView(container); }).observe(container);
  }
  return pz;
}

function applyView(container) {
  const pz = container._pz;
  const svg = pz && $('.pz-stage svg', container);
  if (!svg) return;
  const { w, h } = svgNaturalSize(svg);
  /* On normally scrolling pages, size the viewer to the graph (between 220px
   * and 60% of the window) instead of a fixed box with empty bands.  Fit
   * pages get their height from the layout.
   */
  if (!fitActive() && !pz.user) {
    const k = Math.min(MAX_FIT_ZOOM, (container.clientWidth - 16) / w);
    const target = Math.round(Math.min(Math.max(h * k + 16, 220), window.innerHeight * 0.6));
    if (Math.abs(container.clientHeight - target) > 1) container.style.height = `${target}px`;
  } else if (fitActive()) {
    container.style.height = '';
  }
  if (!pz.user) {
    pz.s = fitScale(container, w, h);
    pz.tx = (container.clientWidth - w * pz.s) / 2;
    pz.ty = (container.clientHeight - h * pz.s) / 2;
  }
  svg.style.width = `${w}px`;
  svg.style.height = `${h}px`;
  svg.style.transform = `translate(${pz.tx}px, ${pz.ty}px) scale(${pz.s})`;
  $('.pz-level', container).textContent = `${Math.round(pz.s * 100)}%`;
}

/* Pick the orientation that shows the graph largest in the panel (top-down
 * wins ties, within 5%).
 */
async function pickRankdir(container, nodes, edges, opts = {}) {
  if (!container.clientWidth || !container.clientHeight) return 'TB';
  const v = await viz();
  let best = 'TB', bestK = -1;
  for (const dir of ['TB', 'LR']) {
    const { w, h } = svgNaturalSize(v.renderSVGElement(buildDot(nodes, edges, { ...opts, rankdir: dir })));
    const k = fitScale(container, w, h);
    if (k > bestK * 1.05) { best = dir; bestK = k; }
  }
  return best;
}

const LAYOUT_LABEL = { auto: 'Layout: auto', TB: 'Layout: top-down', LR: 'Layout: left-right' };
const LAYOUT_NEXT = { auto: 'TB', TB: 'LR', LR: 'auto' };

/* Graphviz misplaces the arrowhead of an edge that ends at a cluster's
 * border (lhead, an edge into an expanded flow node): the line is clipped to
 * the border, but the arrowhead is left short of it, small and skewed.  Draw
 * such an arrowhead again, with its tip at the end of the line.  A well
 * placed arrowhead's base is at the end of its line (the line stops where
 * the arrowhead starts).  The svg must be in the document (path lengths).
 */
function fixClusterArrows(svg) {
  for (const g of $$('g.edge', svg)) {
    const path = $('path', g), head = $('polygon', g);
    if (!path || !head) continue;
    const pts = head.getAttribute('points').trim().split(/\s+/).map(p => p.split(',').map(Number));
    if (pts.length < 3) continue;
    const len = path.getTotalLength();
    const end = path.getPointAtLength(len);
    const base = [(pts[0][0] + pts[2][0]) / 2, (pts[0][1] + pts[2][1]) / 2];
    if (Math.hypot(base[0] - end.x, base[1] - end.y) < 1) continue;
    /* the line's direction at its end */
    const back = path.getPointAtLength(Math.max(0, len - 2));
    const d = Math.hypot(end.x - back.x, end.y - back.y);
    if (!d) continue;
    const ux = (end.x - back.x) / d, uy = (end.y - back.y) / d;
    /* Graphviz's normal arrow: 10 x arrowsize long, 0.35 of that wide on
     * each side; arrowsize is 0.7 (0.6 from start) */
    const size = $('title', g).textContent.startsWith(START_ID) ? 6 : 7;
    const bx = end.x - ux * size, by = end.y - uy * size, w = size * 0.35;
    const p = (x, y) => `${x.toFixed(2)},${y.toFixed(2)}`;
    head.setAttribute('points', [p(bx - uy * w, by + ux * w), p(end.x, end.y),
      p(bx + uy * w, by - ux * w), p(bx - uy * w, by + ux * w)].join(' '));
  }
}

/* Render dot into a pan/zoom viewer.  Pass { resetView: true } when the graph
 * changes shape in a way that makes the old position meaningless (layout
 * direction changed, a different graph).
 */
async function renderGraph(container, dot, onNodeClick, { resetView = false } = {}) {
  const pz = panZoom(container);
  const stage = $('.pz-stage', container);
  if (resetView) pz.user = false;
  try {
    const v = await viz();
    const svg = v.renderSVGElement(dot);
    stage.innerHTML = '';
    stage.appendChild(svg);
    fixClusterArrows(svg);
    applyView(container);
    if (onNodeClick) {
      $$('g.node', svg).forEach(g => {
        const title = $('title', g);
        if (!title || isTerminal(title.textContent)) return;
        g.addEventListener('click', () => onNodeClick(title.textContent));
      });
    }
  } catch (e) {
    stage.innerHTML = `<div class="pz-error"><div class="err-text">Graph rendering failed: ${esc(e.message)}</div><pre>${esc(dot)}</pre></div>`;
  }
}

function graphLegend(run = true) {
  const items = run
    ? ['Pending', 'Running', 'Running Async', 'Finished', 'Failed', 'Cancelled']
    : [];
  const label = { 'Running Async': 'Waiting (yielded)' };
  return `<div class="legend">${items.map(s =>
    `<span><i style="background:${NODE_FILL[s]};border-color:${NODE_BORDER[s]}${s === 'Running Async' ? ';border-style:dashed' : ''}"></i>${label[s] || s}</span>`).join('')}
    <span><i style="background:#fff;border-color:#8a9099;outline:1px solid #8a9099;outline-offset:1px"></i>⊞ flow node</span>
    <span>⦀ steps run a flow</span>
    <span><svg width="26" height="8"><line x1="0" y1="4" x2="26" y2="4" stroke="#8a9099" stroke-width="1.5"></line></svg>stop on failure</span>
    <span><svg width="26" height="8"><line x1="0" y1="4" x2="26" y2="4" stroke="#8a9099" stroke-width="1.5" stroke-dasharray="4 3"></line></svg>continue on failure</span></div>`;
}

/* ---------------------------------------------------------------- chart */

function throughputChart(el, rows) {
  /* height follows the panel in the fit layout (minus the legend), else 180 */
  const fitH = fitActive() ? el.clientHeight - 30 : 0;
  /* y axis: round the top up to a nice value (1, 2, 2.5, 5 x 10^k) and label
     compactly (12K, 1.5M) so large counts fit; the left margin follows the
     widest label */
  const peak = Math.max(1, ...rows.map(r => Number(r.finished) + Number(r.failed)));
  const mag = 10 ** Math.floor(Math.log10(peak));
  const max = [1, 2, 4, 5, 10].map(f => f * mag).find(v => v >= peak);
  const ticks = Number.isInteger(max / 2) ? [0, max / 2, max] : [0, max];
  const fmt = v => v < 1000 ? String(v)
    : new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 1 }).format(v);
  const padL = 10 + 6.5 * Math.max(...ticks.map(t => fmt(t).length));
  const W = Math.max(320, Math.round(el.clientWidth || 720)), H = Math.max(70, Math.min(320, fitH || 180)), padR = 8, padT = 10, padB = 22;
  const n = rows.length;
  const bw = (W - padL - padR) / n;
  const y = v => padT + (H - padT - padB) * (1 - v / max);
  let bars = '';
  rows.forEach((r, i) => {
    const x = padL + i * bw + 1;
    const w = Math.max(1, bw - 2);
    const yf = y(r.finished);
    const hf = (H - padB) - yf;
    if (r.finished > 0) bars += `<rect x="${x}" y="${yf}" width="${w}" height="${hf}" rx="1.5" fill="var(--series-1)"></rect>`;
    if (r.failed > 0) {
      const top = y(r.finished + r.failed);
      const h = Math.max(1, yf - top - (r.finished > 0 ? 2 : 0));
      bars += `<rect x="${x}" y="${top}" width="${w}" height="${h}" rx="1.5" fill="var(--critical)"></rect>`;
    }
    bars += `<rect class="hit" data-i="${i}" x="${padL + i * bw}" y="${padT}" width="${bw}" height="${H - padT - padB}" fill="transparent"></rect>`;
  });
  const grid = ticks.map(t => `<line x1="${padL}" x2="${W - padR}" y1="${y(t)}" y2="${y(t)}" stroke="var(--border)" stroke-width="1"></line>
    <text x="${padL - 6}" y="${y(t) + 4}" text-anchor="end" font-size="10" fill="var(--text-2)">${fmt(t)}</text>`).join('');
  const lbl = i => new Date(rows[i].minute).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
  const xl = [[0, 'start'], [Math.floor(n / 2), 'middle'], [n - 1, 'end']].map(([i, anchor]) =>
    `<text x="${anchor === 'start' ? padL : anchor === 'end' ? W - padR : padL + i * bw + bw / 2}" y="${H - 6}" text-anchor="${anchor}" font-size="10" fill="var(--text-2)">${lbl(i)}</text>`).join('');
  el.innerHTML = `<div class="chart"><svg viewBox="0 0 ${W} ${H}" style="height:${H}px" role="img" aria-label="Tasks completed per minute, last hour">${grid}${bars}${xl}</svg><div class="tip"></div></div>
    <div class="legend"><span><i style="background:var(--series-1)"></i>Finished</span><span><i style="background:var(--critical)"></i>Failed</span></div>`;
  const tip = $('.tip', el);
  const chart = $('.chart', el);
  $$('rect.hit', el).forEach(r => {
    r.addEventListener('mousemove', ev => {
      const d = rows[Number(r.dataset.i)];
      tip.innerHTML = `<b>${lbl(Number(r.dataset.i))}</b><br>Finished: ${Number(d.finished).toLocaleString()}<br>Failed: ${Number(d.failed).toLocaleString()}`;
      tip.style.display = 'block';
      const b = chart.getBoundingClientRect();
      tip.style.left = Math.min(ev.clientX - b.left + 12, b.width - 120) + 'px';
      tip.style.top = (ev.clientY - b.top - 10) + 'px';
    });
    r.addEventListener('mouseleave', () => { tip.style.display = 'none'; });
  });
}

/* ---------------------------------------------------------------- pages */

const app = () => $('#app');

function head(title, extra = '', crumbs = '') {
  return `${crumbs ? `<div class="crumbs">${crumbs}</div>` : ''}<div class="page-head"><h1>${esc(title)}</h1><div class="grow"></div>${extra}</div>`;
}

/* pages of their own for nodes and targets */
const nodeHref = n => `#/nodes/${encodeURIComponent(n)}`;
const targetHref = t => `#/targets/${encodeURIComponent(t)}`;
const targetLink = t => t ? `<a href="${targetHref(t)}">${esc(t)}</a>` : '';
const poolLink = p => p ? `<a href="#/pools/${encodeURIComponent(p)}">${esc(p)}</a>` : '';

function errorBox(e) {
  return `<div class="card"><div class="err-text">${esc(e.message)}</div></div>`;
}

/* ---------- dashboard */

async function pageDashboard() {
  /* fit-to-window: orchestrator | tiles on top, chart | workers in the
     middle, recent runs fills the rest with as many rows as fit */
  app().classList.add('fit');
  app().innerHTML = head('Dashboard', refreshToggle()) + `
    <div class="dash-grid fit-body">
      <div id="orch" class="card fill dash-orch"></div>
      <div id="tiles" class="tiles dash-tiles"></div>
      <div class="card fill"><h2>Task throughput (last hour, per minute)</h2><div id="chart" class="scroll chart-box"></div></div>
      <div class="card fill"><h2>Workers<span class="grow"></span><a href="#/targets">targets and pools</a></h2><div id="workers" class="scroll"></div></div>
      <div class="card fill dash-recent"><h2>Recent flow runs<span class="grow"></span><a href="#/runs">all runs</a></h2><div id="recent" class="scroll nowrap"></div></div>
    </div>`;
  bindRefreshToggle();

  /* rows that fit in a panel: measured row height (first estimate 31px) */
  let rowH = 0;
  const fitRows = (box, fallback) => {
    if (!fitActive()) return fallback;
    const th = $('thead', box);
    const headH = th ? th.getBoundingClientRect().height : 30;
    return Math.max(2, Math.floor((box.clientHeight - headH - 2) / (rowH || 31)));
  };

  const load = async () => {
    try {
      const [srv, dash, thr, workers, pools, recent] = await Promise.all([
        api.get('server_info'),
        api.get('dashboard'),
        api.get('task_throughput'),
        api.get('workers', { select: 'target,task_id' }),
        api.get('pool_summary'),
        api.get('flow_runs', { order: 'flow_id.desc', limit: fitRows($('#recent'), 10) }),
      ]);
      renderOrchestrator($('#orch'), srv[0], load);
      const d = dash[0];
      const tiles = [
        ['Flows running', d.flows_running], ['Flows started 24h', d.flows_started_24h],
        ['Flows failed 24h', d.flows_failed_24h, d.flows_failed_24h > 0],
        ['Tasks done 1h', d.tasks_processed_1h], ['Tasks failed 1h', d.tasks_failed_1h, d.tasks_failed_1h > 0],
        ['Tasks pending', capped(d.tasks_pending, 100000)], ['Tasks running', d.tasks_running], ['Tasks yielded', d.tasks_yielded],
      ];
      $('#tiles').innerHTML = tiles.map(([l, v, bad]) =>
        `<div class="tile"><div class="label">${esc(l)}</div><div class="value ${bad ? 'bad' : ''}">${esc(v)}</div></div>`).join('');
      throughputChart($('#chart'), thr);
      $('#workers').innerHTML = workerPanel(workers, pools[0]);
      $('#recent').innerHTML = runsTable(recent);
      bindRows($('#recent'), recent, r => { location.hash = `#/runs/${r.flow_id}`; });
      /* first render: measure the real row height and refit once */
      const tr = $('tbody tr', $('#recent'));
      if (tr && fitActive()) {
        const h = tr.getBoundingClientRect().height;
        if (Math.abs(h - rowH) > 0.5) { rowH = h; load(); }
      }
    } catch (e) {
      $('#orch').innerHTML = `<div class="err-text">${esc(e.message)}</div>`;
    }
  };
  await load();
  every(2000, load);
  onResize(load);
}

/* The dashboard's worker panel: slots by state (running a task; idle with
 * a connection kept open to a target; free), overall and for the busiest
 * targets, and one line for the concurrency pools, as there can be dozens
 * (a pool per customer).  The detail is on Targets and pools.
 */
const WORKER_TARGET_ROWS = 4;

function workerPanel(slots, pools) {
  const running = slots.filter(w => w.task_id != null).length;
  const idle = slots.filter(w => w.task_id == null && w.target != null).length;
  const free = slots.length - running - idle;
  const pct = (n, of) => `${of ? (100 * n / of).toFixed(2) : 0}%`;
  const bar = (r, i, of, title) => `<div class="wk-bar" title="${esc(title)}">`
    + `<div class="r" style="width:${pct(r, of)}"></div><div class="i" style="width:${pct(i, of)}"></div></div>`;

  /* targets: the busiest first; past WORKER_TARGET_ROWS + 1, the rest are
   * folded into one row */
  const byTarget = new Map();
  for (const w of slots) {
    if (w.target == null) continue;
    const t = byTarget.get(w.target) || { target: w.target, running: 0, idle: 0 };
    if (w.task_id != null) t.running++; else t.idle++;
    byTarget.set(w.target, t);
  }
  const targets = [...byTarget.values()].sort((a, b) =>
    b.running - a.running || (b.running + b.idle) - (a.running + a.idle) || a.target.localeCompare(b.target));
  const shown = targets.length > WORKER_TARGET_ROWS + 1 ? targets.slice(0, WORKER_TARGET_ROWS) : targets;
  const rest = targets.slice(shown.length);
  if (rest.length) {
    shown.push({ other: rest.length,
      running: rest.reduce((n, t) => n + t.running, 0), idle: rest.reduce((n, t) => n + t.idle, 0) });
  }
  const targetRows = shown.map(t => {
    const of = t.running + t.idle;
    const name = t.other ? `<span class="muted">${t.other} other targets</span>` : targetLink(t.target);
    return `<div class="wk-row"><span class="name" title="${esc(t.target || '')}">${name}</span>`
      + bar(t.running, t.idle, of, `${t.running} running, ${t.idle} idle with a connection`)
      + `<span class="n">${t.running} / ${of}</span></div>`;
  }).join('');

  /* pools: at their limit while tasks wait for them */
  let poolLine = '';
  if (pools && pools.pools_active > 0) {
    const held = `${Number(pools.tasks_held).toLocaleString()}${pools.tasks_held_capped ? '+' : ''}`;
    poolLine = '<div class="wk-sep"></div><div class="wk-pools">' + (pools.pools_at_limit > 0
      ? `<span class="pill warn">${pools.pools_at_limit} ${pools.pools_at_limit === 1 ? 'pool' : 'pools'} at the limit</span>`
        + `<span>of ${pools.pools_active} active, holding back ${held} ready ${held === '1' ? 'task' : 'tasks'}</span>`
      : `<span class="pill">no pool at its limit</span><span>${pools.pools_active} active</span>`) + '</div>';
  }

  return `<div class="wk-big"><span><b>${running}</b>running</span><span><b>${idle}</b>idle, connected</span>`
    + `<span><b>${free}</b>free</span><span><b>${slots.length}</b>slots</span></div>`
    + '<div class="wk-row"><span class="name all">All workers</span>'
    + bar(running, idle, slots.length, `${running} running, ${idle} idle with a connection, ${free} free`)
    + `<span class="n">${running} / ${slots.length}</span></div>`
    + (targetRows ? `<div class="wk-sep"></div>${targetRows}` : '')
    + poolLine
    + '<div class="legend wk-legend"><span><i class="wk-r"></i>running</span><span><i class="wk-i"></i>idle, connected</span>'
    + '<span><i class="wk-f"></i>free</span></div>';
}

function renderOrchestrator(el, s, reload) {
  if (!s) { el.innerHTML = '<div class="muted">No orchestrator information.</div>'; return; }
  const running = !!s.server_pid;
  const btns = [];
  if (can.operate() && running) {
    btns.push(s.paused
      ? '<button class="primary" data-act="resume">Resume</button>'
      : '<button data-act="pause">Pause</button>');
  }
  if (can.admin()) {
    btns.push(running
      ? '<button class="danger" data-act="stop">Stop</button>'
      : '<button class="primary" data-act="start">Start</button>');
  }
  el.innerHTML = `<h2>Orchestrator ${badge(s.status)}<span class="grow"></span><span class="actions">${btns.join('')}</span></h2>
    <dl class="kv">
      <dt>PID</dt><dd>${esc(s.server_pid ?? '-')} ${s.uptime ? `<span class="muted">up ${esc(String(s.uptime).split('.')[0])}</span>` : ''}</dd>
      <dt>Workers</dt><dd>${esc(s.running_workers)} busy / ${esc(s.workers)} slots</dd>
      <dt>Tasks</dt><dd>${esc(capped(s.pending_tasks, 100000))} pending, ${esc(s.running_tasks)} running, ${esc(s.yielded_tasks)} yielded</dd>
      ${snapshotRow(s)}
      <dt>Loop time</dt><dd>${esc(s.loop_time_recent || s.loop_time || '-')}${s.loop_timing ? ` <span class="muted mono" style="font-size:11.5px" title="microseconds per loop segment">[${Object.entries(s.loop_timing).map(([k, v]) => `${esc(k)} ${esc(v)}`).join(' · ')}]</span>` : ''}${s.tasks_per_sec !== null && s.tasks_per_sec !== undefined ? ` <span class="muted">(${esc(s.tasks_per_sec)} tasks/sec)</span>` : ''}</dd>
      ${s.longest_running_task_id ? `<dt>Longest task</dt><dd><a href="#/tasks/${s.longest_running_task_id}">#${s.longest_running_task_id}</a> for ${esc(s.longest_running_task_duration)}</dd>` : ''}
      <dt>Last message</dt><dd class="mono">${esc(s.last_message)}</dd>
    </dl>`;
  $$('[data-act]', el).forEach(b => b.onclick = () => {
    const a = b.dataset.act;
    if (a === 'pause') act(() => api.rpc('pause_orchestrator'), 'Pause requested', reload);
    if (a === 'resume') act(() => api.rpc('resume_orchestrator'), 'Resume requested', reload);
    if (a === 'stop') confirmDialog('Stop orchestrator',
      'The orchestrator will exit at the end of its current cycle. Running tasks are left as they are and will be presumed failed on next startup. If a pg_cron watchdog is configured it will restart the orchestrator.',
      'Stop', async () => { await api.rpc('stop_orchestrator'); toast('Stop requested'); setTimeout(reload, 1500); });
    if (a === 'start') modal(`<h3>Start orchestrator</h3>
      <div class="muted">Launches <code>CALL async.main()</code> in a detached background session. For production, prefer a pg_cron watchdog.</div>
      <label><input type="checkbox" name="force"> Force (terminate any orchestrator holding the lock)</label>
      <div class="form-error err-text"></div>
      <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="primary" value="ok">Start</button></div>`,
      async fd => {
        const r = await api.rpc('start_orchestrator', { _force: fd.get('force') === 'on' });
        toast(r);
        setTimeout(reload, 2500);
      });
  });
}

/* ---------- flow runs */

function runsTable(rows) {
  return table(rows, [
    { label: 'ID', cls: 'num', render: r => `<a href="#/runs/${r.flow_id}">${r.flow_id}</a>` },
    { label: 'Flow', render: r => `<a href="#/flows/${encodeURIComponent(r.flow)}">${esc(r.flow)}</a>` },
    { label: 'Status', render: r => badge(r.status) },
    { label: 'Nodes', render: r => `${r.count_finished_nodes}/${r.count_nodes}${r.count_failed_nodes ? ` <span class="err-text">(${r.count_failed_nodes} failed)</span>` : ''}` },
    { label: 'Started', render: r => timeCell(r.created) },
    { key: 'run_time', label: 'Run time' },
    { label: 'First error', cls: 'trunc', render: r => r.first_error ? `<span class="err-text" title="${esc(r.first_error)}">${esc(r.first_error.split('\n')[0])}</span>` : '' },
  ], { onRow: true, empty: 'No flow runs match.' });
}

async function pageRuns(query) {
  const q = new URLSearchParams(query);
  let limit = 50;
  let offset = Number(q.get('offset') || 0);
  /* runs started by a flow node of another run (sub-flows) are hidden
     unless asked for: a large nested run would bury the top level runs, the
     ones watched and cancelled.  Runs started by steps are always listed.
     A flow or ID filter is explicit, so it shows them */
  const explicit = !!(q.get('flow') || q.get('id'));
  const showChildren = explicit || q.get('children') === '1';
  let configs = [];
  try { configs = await api.get('flow_configs', { select: 'flow', order: 'flow' }); } catch { /* ignore */ }

  app().classList.add('fit');
  app().innerHTML = head('Flow runs', `${refreshToggle()}${can.operate() ? '<button class="primary" id="newrun">Run a flow</button>' : ''}`) + `
    <div class="card fill fit-body runs-body">
      <div class="filters">
        <label>Flow <select id="f-flow"><option value="">all</option>${configs.map(c => `<option ${q.get('flow') === c.flow ? 'selected' : ''}>${esc(c.flow)}</option>`).join('')}</select></label>
        <label>Status <select id="f-status"><option value="">any</option>${['Running', 'Finished', 'Failed', 'Cancelled'].map(s => `<option ${q.get('status') === s ? 'selected' : ''}>${s}</option>`).join('')}</select></label>
        <label>Flow ID <input id="f-id" type="number" style="width:110px" value="${esc(q.get('id') || '')}"></label>
        <label title="${explicit ? 'a flow or ID filter includes sub-flow runs' : 'runs started by a flow node of another run (runs started by steps are always listed)'}"><input type="checkbox" id="f-children" ${showChildren ? 'checked' : ''} ${explicit ? 'disabled' : ''}> show sub-flow runs</label>
      </div>
      <div id="runs-scroll" class="scroll nowrap"></div>
      <div id="runs-pager"></div>
    </div>`;
  bindRefreshToggle();

  /* rows that fit in the panel: measured row height, or a first estimate */
  let rowH = 0;
  const fitLimit = () => {
    if (!fitActive()) return 50;
    const box = $('#runs-scroll');
    const th = $('thead', box);
    const headH = th ? th.getBoundingClientRect().height : 34;
    return Math.max(3, Math.floor((box.clientHeight - headH - 2) / (rowH || 34)));
  };

  const applyFilters = () => {
    const p = new URLSearchParams();
    if ($('#f-flow').value) p.set('flow', $('#f-flow').value);
    if ($('#f-status').value) p.set('status', $('#f-status').value);
    if ($('#f-id').value) p.set('id', $('#f-id').value);
    if ($('#f-children').checked && !$('#f-children').disabled) p.set('children', '1');
    location.hash = '#/runs' + (p.toString() ? '?' + p : '');
  };
  ['#f-flow', '#f-status', '#f-children'].forEach(s => { $(s).onchange = applyFilters; });
  $('#f-id').onchange = applyFilters;
  if ($('#newrun')) $('#newrun').onclick = () => runFlowDialog(null, configs.map(c => c.flow));

  const load = async (refit = true) => {
    if (refit) limit = fitLimit();
    const params = { order: 'flow_id.desc', limit, offset };
    if (q.get('flow')) params.flow = 'eq.' + q.get('flow');
    if (q.get('status')) params.status = 'eq.' + q.get('status');
    if (q.get('id')) params.flow_id = 'eq.' + q.get('id');
    if (!showChildren) params.started_by_flow_node = 'is.false';
    try {
      const { rows, total } = await api.get('flow_runs', params, { count: 'exact' });
      $('#runs-scroll').innerHTML = runsTable(rows);
      $('#runs-pager').innerHTML = pager(offset, limit, total, rows.length);
      bindRows($('#runs-scroll'), rows, r => { location.hash = `#/runs/${r.flow_id}`; });
      $$('[data-page]', $('#runs-pager')).forEach(b => b.onclick = () => {
        offset = Math.max(0, offset + (b.dataset.page === 'next' ? limit : -limit));
        load();
      });
      /* first render: measure the real row height and refit once */
      const box = $('#runs-scroll');
      const tr = $('tbody tr', box);
      if (tr && fitActive()) {
        const h = tr.getBoundingClientRect().height;
        if (Math.abs(h - rowH) > 0.5) {
          rowH = h;
          if (fitLimit() !== limit) return load();
        }
        /* still overflowing (borders, rounding): drop the extra rows */
        const over = box.scrollHeight - box.clientHeight;
        if (over > 1 && limit > 3) {
          limit = Math.max(3, limit - Math.ceil(over / rowH));
          return load(false);
        }
      }
    } catch (e) { $('#runs-scroll').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; }
  };
  await load();
  every(2000, () => load(false));
  onResize(() => load());
}

/* Flow arguments.  With an argument_schema (an object with properties), the
 * dialog shows a form generated from the schema and the JSON text side by
 * side, kept in sync both ways: editing a field rewrites the JSON, and
 * editing the JSON (once it parses) refills the form.  Keys the form doesn't
 * know are kept.  Without a schema, only the JSON text box is shown.  The
 * server validates the arguments either way.
 */
function schemaTypes(s) { return [].concat(s && s.type || []); }

function argKind(s) {
  const types = schemaTypes(s);
  if (Array.isArray(s.enum)) return 'enum';
  if (types.length === 1 && types[0] === 'boolean') return 'boolean';
  if (types.length === 1 && (types[0] === 'integer' || types[0] === 'number')) return 'number';
  if (types.length === 1 && types[0] === 'string') return 'string';
  return 'json';
}

function argField(name, s, required) {
  const label = esc(s.title || name) + (required ? ' *' : '');
  const help = s.description ? `<small class="muted">${esc(s.description)}</small>` : '';
  const kind = argKind(s);
  const attrs = `data-arg="${esc(name)}" data-kind="${kind}"`;
  let input;
  if (kind === 'enum') {
    input = `<select ${attrs}>${required ? '' : '<option value=""></option>'}${s.enum.map((v, i) =>
      `<option value="${i}">${esc(typeof v === 'string' ? v : JSON.stringify(v))}</option>`).join('')}</select>`;
  } else if (kind === 'boolean') {
    return `<label class="field-check"><input type="checkbox" ${attrs}> ${label}${help}</label>`;
  } else if (kind === 'number') {
    const lim = ['minimum', 'maximum'].map(k => s[k] !== undefined ? ` ${k.slice(0, 3)}="${s[k]}"` : '').join('');
    input = `<input type="number" ${attrs} step="${schemaTypes(s)[0] === 'integer' ? 1 : 'any'}"${lim}${required ? ' required' : ''}>`;
  } else if (kind === 'string') {
    const t = { 'date': 'date', 'date-time': 'datetime-local', 'time': 'time' }[s.format] || 'text';
    input = `<input type="${t}" ${attrs} data-format="${esc(s.format || '')}"${t === 'datetime-local' ? ' step="1"' : ''}${required ? ' required' : ''}>`;
  } else {
    input = `<textarea rows="2" class="mono" ${attrs} placeholder="JSON"></textarea>`;
  }
  return `<label class="field"><span>${label}</span>${input}${help}</label>`;
}

/* datetime-local has no zone: values carry the browser's offset */
function localWithOffset(v) {
  const d = new Date(v), off = -d.getTimezoneOffset(), a = Math.abs(off);
  return v + (v.length === 16 ? ':00' : '') + (off < 0 ? '-' : '+') +
    String(Math.floor(a / 60)).padStart(2, '0') + ':' + String(a % 60).padStart(2, '0');
}
function toLocalInput(v) {
  const d = new Date(v);
  if (isNaN(d)) return '';
  const p = x => String(x).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/* form -> values; a field left empty means the key is absent */
function readArgForm(box, schema) {
  const out = {};
  $$('[data-arg]', box).forEach(el => {
    const name = el.dataset.arg, kind = el.dataset.kind, v = el.value;
    if (kind === 'boolean') { out[name] = el.checked; return; }
    if (v === '') return;
    if (kind === 'enum') out[name] = schema.properties[name].enum[Number(v)];
    else if (kind === 'number') out[name] = Number(v);
    else if (kind === 'json') {
      try { out[name] = JSON.parse(v); } catch (e) { throw new Error(`${name}: not valid JSON (${e.message})`); }
    }
    else if (el.dataset.format === 'date-time') out[name] = localWithOffset(v);
    else out[name] = v;
  });
  return out;
}

/* values -> form */
function fillArgForm(box, schema, args) {
  $$('[data-arg]', box).forEach(el => {
    const name = el.dataset.arg, kind = el.dataset.kind, has = Object.prototype.hasOwnProperty.call(args, name), v = args[name];
    if (kind === 'boolean') { el.checked = has ? v === true : false; return; }
    if (!has || v === null) { el.value = ''; return; }
    if (kind === 'enum') {
      const i = schema.properties[name].enum.findIndex(e => JSON.stringify(e) === JSON.stringify(v));
      el.value = i < 0 ? '' : String(i);
    } else if (kind === 'json') el.value = JSON.stringify(v);
    else if (el.dataset.format === 'date-time') el.value = toLocalInput(v);
    else el.value = typeof v === 'object' ? JSON.stringify(v) : String(v);
  });
}

/* properties in display order: "x-order" (a list of names) first, then the
 * rest.  Needed because jsonb doesn't keep the order keys were written in.
 */
function orderedProps(schema) {
  const props = Object.entries(schema.properties || {});
  const order = Array.isArray(schema['x-order']) ? schema['x-order'] : [];
  const rank = k => { const i = order.indexOf(k); return i < 0 ? order.length : i; };
  return props.map((p, i) => [p, i]).sort((a, b) => rank(a[0][0]) - rank(b[0][0]) || a[1] - b[1]).map(([p]) => p);
}

/* default arguments from the schema's top-level defaults */
function schemaDefaults(schema) {
  const out = {};
  orderedProps(schema).forEach(([k, s]) => { if (s && s.default !== undefined) out[k] = s.default; });
  return out;
}

function renderArgs(box, schema) {
  const formable = !!(schema && schema.properties && typeof schema.properties === 'object' &&
    (!schema.type || schema.type === 'object'));
  const start = formable ? schemaDefaults(schema) : {};
  const textarea = `<textarea name="args" rows="${formable ? 9 : 6}" class="mono args-json">${esc(JSON.stringify(start, null, 2))}</textarea>`;
  if (!formable) {
    box.innerHTML = `<label class="field"><span>Arguments (JSON, passed to every node as flow_arguments)</span>${textarea}</label>`;
    return;
  }
  const req = new Set(schema.required || []);
  /* the schema's top-level description describes the flow, not its arguments */
  box.innerHTML = `${schema.description ? `<p class="flow-description">${esc(schema.description)}</p>` : ''}
    <div class="field"><span>Arguments</span></div>
    <div class="args-split">
      <div class="arg-form">${orderedProps(schema).map(([k, s]) => argField(k, s || {}, req.has(k))).join('')}</div>
      <label class="field"><span>JSON (edit either side)</span>${textarea}<small class="muted args-status">Checked against the flow's argument schema when the run starts.</small></label>
    </div>`;
  const ta = $('.args-json', box), status = $('.args-status', box);
  const known = new Set(Object.keys(schema.properties));
  fillArgForm(box, schema, start);
  /* form -> JSON, keeping keys the form doesn't show */
  $('.arg-form', box).addEventListener('input', () => {
    let current = {};
    try { const p = JSON.parse(ta.value); if (p && typeof p === 'object' && !Array.isArray(p)) current = p; } catch { /* rewritten below */ }
    try {
      const extra = Object.fromEntries(Object.entries(current).filter(([k]) => !known.has(k)));
      ta.value = JSON.stringify({ ...readArgForm(box, schema), ...extra }, null, 2);
      status.textContent = 'Checked against the flow\'s argument schema when the run starts.';
      status.classList.remove('err-text');
    } catch (e) { status.textContent = e.message; status.classList.add('err-text'); }
  });
  /* JSON -> form, once it parses to an object */
  ta.addEventListener('input', () => {
    let v;
    try { v = JSON.parse(ta.value); } catch (e) { status.textContent = 'Not valid JSON yet: ' + e.message; status.classList.add('err-text'); return; }
    if (!v || typeof v !== 'object' || Array.isArray(v)) { status.textContent = 'Arguments must be a JSON object'; status.classList.add('err-text'); return; }
    fillArgForm(box, schema, v);
    const unknown = Object.keys(v).filter(k => !known.has(k));
    status.textContent = unknown.length ? `Not in the schema: ${unknown.join(', ')}` : 'Checked against the flow\'s argument schema when the run starts.';
    status.classList.toggle('err-text', unknown.length > 0 && schema.additionalProperties === false);
  });
}

async function runFlowDialog(flow, flows) {
  let nodes = [];
  if (flow) {
    try { nodes = await api.get('flow_config_nodes', { flow: 'eq.' + flow, select: 'node', order: 'node' }); } catch { /* ignore */ }
  }
  const schemaOf = async f => {
    if (!f) return null;
    try { return (await api.get('flow_configs', { flow: 'eq.' + f, select: 'argument_schema' }))[0]?.argument_schema || null; }
    catch { return null; }
  };
  const schema = await schemaOf(flow);
  const form = modal(`<h3>Run flow</h3>
    <label class="field"><span>Flow</span>${flow
      ? `<input name="flow" value="${esc(flow)}" readonly>`
      : `<select name="flow" required><option value=""></option>${flows.map(f => `<option>${esc(f)}</option>`).join('')}</select>`}</label>
    <div id="args-box"></div>
    <label class="field"><span>Priority (optional, -99..99, lower runs first)</span><input name="priority" type="number" min="-99" max="99"></label>
    ${nodes.length ? `<div class="field"><span>Only run these nodes (optional; others resolve as empty)</span><div class="checklist">${nodes.map(n => `<label><input type="checkbox" name="only" value="${esc(n.node)}">${esc(n.node)}</label>`).join('')}</div></div>` : ''}
    <div class="form-error err-text"></div>
    <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="primary" value="ok">Run</button></div>`,
  async fd => {
    /* the JSON text is always current: the form writes through to it */
    let args;
    try { args = JSON.parse(fd.get('args') || '{}'); } catch (e) { throw new Error('Arguments are not valid JSON: ' + e.message); }
    const only = fd.getAll('only');
    const id = await api.rpc('run_flow', {
      _flow: fd.get('flow'), _arguments: args,
      _only_these_nodes: only.length ? only : null,
      _priority: fd.get('priority') === '' ? null : Number(fd.get('priority')),
    });
    toast(`Started flow run #${id}`);
    location.hash = `#/runs/${id}`;
  });
  if (flow) form.closest('dialog').classList.toggle('wide', !!schema);
  const box = $('#args-box', form);
  renderArgs(box, schema);
  const sel = $('select[name=flow]', form);
  if (sel) sel.onchange = async () => {
    const s = await schemaOf(sel.value);
    form.closest('dialog').classList.toggle('wide', !!s);
    renderArgs(box, s);
  };
}

/* ---------- run detail */

async function pageRun(id, pickNode = null) {
  let run;
  try {
    const rows = await api.get('flow_runs', { flow_id: 'eq.' + id });
    run = rows[0];
  } catch (e) { app().innerHTML = head(`Flow run #${id}`) + errorBox(e); return; }
  if (!run) { app().innerHTML = head(`Flow run #${id}`) + errorBox(new Error('Not found')); return; }

  const view = {
    /* a node picked from the URL (#/runs/id?node=x): its tasks show */
    selected: pickNode,
    rankdir: localStorage.getItem('pgflow.rankdir') || 'auto',
    taskStatus: '',
    tab: 'nodes',
    expand: false,   /* flow nodes drawn expanded */
  };

  /* layout: side column (summary, arguments) | graph above a tabbed
   * nodes / tasks panel.  On large windows it fills the viewport exactly and
   * long content scrolls inside its own panel (see main.fit in app.css).
   */
  app().classList.add('fit');
  app().innerHTML = head(`${run.flow} #${run.flow_id}`, `${refreshToggle()}<span id="run-actions" class="actions"></span>`,
    `<a href="#/runs">Flow runs</a> / <a href="#/flows/${encodeURIComponent(run.flow)}">${esc(run.flow)}</a>`) + `
    <div class="run-grid fit-body">
      <div class="side">
        <div class="card fill" id="summary"></div>
        <div class="card fill args-card"><h2>Arguments</h2>
          <div class="scroll"><pre id="args"></pre><div id="children"></div></div></div>
      </div>
      <div class="card fill"><h2>Graph<span class="grow"></span><span class="graph-tools">
        <button class="small" id="expand" hidden>${expandFlows.label(view.expand)}</button>
        <button class="small" id="orient">${LAYOUT_LABEL[view.rankdir] || 'Layout'}</button>
        <button class="small" id="dot">Library graphviz</button></span></h2>
        <div class="graph" id="graph"></div>${graphLegend()}</div>
      <div class="card fill"><h2><span class="tabs">
          <button data-tab="nodes" class="on">Nodes<span class="n" id="n-nodes"></span></button>
          <button data-tab="tasks">Tasks<span class="n" id="n-tasks"></span></button></span>
        <span id="task-filter" class="muted"></span><span class="grow"></span>
        <select id="ts" hidden><option value="">any status</option>${['Pending', 'Running', 'Running Steps', 'Running Async', 'Finished', 'Failed', 'Cancelled'].map(s => `<option>${s}</option>`).join('')}</select></h2>
        <div id="nodes" class="scroll nowrap"></div>
        <div id="tasks" class="scroll nowrap" hidden></div></div>
    </div>`;
  bindRefreshToggle();

  const showTab = tab => {
    view.tab = tab;
    $$('.tabs button').forEach(b => b.classList.toggle('on', b.dataset.tab === tab));
    $('#nodes').hidden = tab !== 'nodes';
    $('#tasks').hidden = tab !== 'tasks';
    $('#ts').hidden = tab !== 'tasks';
    $('#task-filter').hidden = tab !== 'tasks';
  };
  $$('.tabs button').forEach(b => { b.onclick = () => showTab(b.dataset.tab); });
  if (pickNode) showTab('tasks');
  /* picking a node (graph or table) shows that node's tasks */
  const selectNode = node => { view.selected = node; showTab('tasks'); load(true); };
  /* graph click: a flow node opens its child run, once there is one; a node
   * inside an expanded flow node opens the run it is in */
  const clickNode = id => {
    const g = graphData && graphData.shown.nodes.find(x => x.id === id);
    if (g && g.childRun) { location.hash = `#/runs/${g.childRun}`; return; }
    const sub = graphData && graphData.expanded.get(clusterOf(id));
    if (sub) { location.hash = sub.runId ? `#/runs/${sub.runId}` : `#/flows/${encodeURIComponent(sub.flow)}`; return; }
    selectNode(id);
  };
  /* expand / collapse the flow nodes: reloads the run, and its child runs.
   * The graph changes size, so fit it again (and let auto layout pick its
   * direction afresh) rather than keep a pan or zoom that may now be off it
   */
  $('#expand').onclick = () => {
    view.expand = !view.expand;
    $('#expand').textContent = expandFlows.label(view.expand);
    const pz = $('#graph')._pz;
    if (pz) pz.user = false;
    load(true);
  };

  $('#orient').onclick = () => {
    view.rankdir = LAYOUT_NEXT[view.rankdir] || 'auto';
    localStorage.setItem('pgflow.rankdir', view.rankdir);
    $('#orient').textContent = LAYOUT_LABEL[view.rankdir];
    drawGraph(true, true);
  };
  $('#dot').onclick = async () => {
    const dot = await act(() => api.rpcGet('flow_graphviz', { _flow_id: id }));
    modal(`<h3>graphviz source (flow.graphviz)</h3><pre>${esc(dot)}</pre>
      <div class="buttons"><button value="cancel">Close</button></div>`, () => {});
  };
  $('#ts').onchange = () => { view.taskStatus = $('#ts').value; loadTasks(); };

  let nodesCache = [];
  let lastGraphKey = '';
  let graphData = null;

  /* draw (or just re-size) the graph from the last loaded data */
  const drawGraph = async (force = false, resetView = false) => {
    if (!graphData) return;
    const g = graphData.shown;
    const ends = { start: [`${run.flow} #${run.flow_id}`], clusters: g.clusters, terminals: g.terminals };
    const container = $('#graph');
    panZoom(container); /* sets up the viewport so the layout can be sized to it */
    /* in auto layout, keep the current direction once the user has panned or
     * zoomed, so a refresh can't flip the graph under them
     */
    const keep = view.rankdir === 'auto' && container._pz.user && view.autoDir;
    const dir = view.rankdir === 'auto'
      ? (keep ? view.autoDir : (view.autoDir = await pickRankdir(container, g.nodes, g.edges, ends)))
      : view.rankdir;
    const dot = buildDot(g.nodes, g.edges, { ...ends, rankdir: dir, selected: view.selected });
    if (force || dot !== lastGraphKey) {
      lastGraphKey = dot;
      await renderGraph(container, dot, clickNode, { resetView });
    } else {
      applyView(container);
    }
  };
  onResize(() => drawGraph());

  const renderActions = () => {
    const b = [];
    if (can.operate()) {
      if (!run.complete) {
        b.push('<button data-a="prio">Set priority</button>');
        b.push('<button class="danger" data-a="cancel">Cancel run</button>');
      } else {
        b.push('<button class="primary" data-a="rerun">Re-run</button>');
      }
    }
    $('#run-actions').innerHTML = b.join('');
    $$('[data-a]', $('#run-actions')).forEach(btn => btn.onclick = () => {
      const a = btn.dataset.a;
      if (a === 'cancel') confirmDialog('Cancel flow run', `Cancel run #${id} of <b>${esc(run.flow)}</b>? Running synchronous tasks are cancelled and child flows are cancelled too.`,
        'Cancel run', async () => { await api.rpc('cancel_flow', { _flow_id: id }); toast('Cancelled'); load(true); });
      if (a === 'rerun') confirmDialog('Re-run flow', `Start a new run of <b>${esc(run.flow)}</b> with the same arguments?`, 'Re-run',
        async () => { const nid = await api.rpc('rerun_flow', { _flow_id: id }); toast(`Started run #${nid}`); location.hash = `#/runs/${nid}`; }, false);
      if (a === 'prio') modal(`<h3>Set priority</h3>
        <div class="muted">Applies to all unfinished tasks of this run and its child flows. Lower values run first.</div>
        <label class="field"><span>Priority (-99..99)</span><input name="p" type="number" min="-99" max="99" required value="${esc(run.force_priority ?? 0)}"></label>
        <div class="form-error err-text"></div>
        <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="primary" value="ok">Apply</button></div>`,
        async fd => { await api.rpc('set_flow_priority', { _flow_id: id, _priority: Number(fd.get('p')) }); toast('Priority updated'); load(true); });
    });
  };

  let argsLoaded = false;
  const renderSummary = () => {
    $('#summary').innerHTML = `<h2>Run ${badge(run.status)}</h2><div class="scroll"><dl class="kv">
      <dt>Flow</dt><dd><a href="#/flows/${encodeURIComponent(run.flow)}">${esc(run.flow)}</a></dd>
      <dt>Started</dt><dd>${esc(fmtTime(run.created))}</dd>
      <dt>Finished</dt><dd>${esc(fmtTime(run.processed) || '-')}</dd>
      <dt>Run time</dt><dd>${esc(run.run_time)}</dd>
      <dt>Nodes</dt><dd>${run.count_finished_nodes} finished, ${run.count_failed_nodes} failed, ${run.count_nodes} total</dd>
      ${run.force_priority !== null ? `<dt>Priority</dt><dd>${esc(run.force_priority)}</dd>` : ''}
      ${run.only_these_nodes ? `<dt>Only nodes</dt><dd>${esc(run.only_these_nodes.join(', '))}</dd>` : ''}
      ${run.parent_flow_id ? `<dt>Parent</dt><dd><a href="#/runs/${run.parent_flow_id}">flow #${run.parent_flow_id}</a> (task <a href="#/tasks/${run.parent_task_id}">#${run.parent_task_id}</a>)</dd>` : ''}
      ${run.first_error ? `<dt>First error</dt><dd><pre class="err-text">${esc(run.first_error)}</pre></dd>` : ''}
    </dl></div>`;
    /* a run's arguments never change, and they can be large: fetched once,
       on their own (flow_runs doesn't carry them) */
    if (!argsLoaded) {
      argsLoaded = true;
      api.rpcGet('flow_run_arguments', { _flow_id: id })
        .then(a => { $('#args').textContent = json(a); })
        .catch(e => { $('#args').textContent = e.message; });
    }
  };

  const loadTasks = async () => {
    const params = { flow_id: 'eq.' + id, order: 'task_id.desc', limit: 500 };
    if (view.selected) params.node = 'eq.' + view.selected;
    if (view.taskStatus) params.status = 'eq.' + view.taskStatus;
    $('#task-filter').innerHTML = view.selected ? `node <b>${esc(view.selected)}</b> <button class="small" id="clearsel">clear</button>` : '';
    if ($('#clearsel')) $('#clearsel').onclick = () => { view.selected = null; load(true); };
    try {
      const tasks = await api.get('flow_run_tasks', params);
      $('#n-tasks').textContent = tasks.length >= 500 ? '500+' : tasks.length;
      $('#tasks').innerHTML = table(tasks, [
        { label: 'Task', cls: 'num', render: r => `<a href="#/tasks/${r.task_id}">${r.task_id}</a>` },
        { key: 'type', label: 'Type' },
        { key: 'node', label: 'Node' },
        { label: 'Status', render: r => badge(r.status) },
        { label: 'Step args', cls: 'trunc mono', render: r => r.type === 'Step' ? esc(shortJson(r.step_arguments)) : '' },
        { key: 'started', label: 'Started' },
        { key: 'run_time', label: 'Run time' },
        { label: 'Error', cls: 'trunc', render: r => r.processing_error ? `<span class="err-text" title="${esc(r.processing_error)}">${esc(r.processing_error.split('\n')[0])}</span>` : '' },
        { label: '', render: r => !can.operate() || r.complete ? '' : [
          String(r.status).startsWith('Running') ? `<button class="small" data-fin="${r.task_id}">finish</button> <button class="small" data-fail="${r.task_id}">fail</button>` : '',
          r.type === 'Step' ? `<button class="small" data-prio="${r.task_id}">priority</button>` : ''].join(' ') },
      ], { onRow: true, empty: 'No tasks yet.' });
      bindRows($('#tasks'), tasks, r => { location.hash = `#/tasks/${r.task_id}`; });
      $$('[data-fin], [data-fail]', $('#tasks')).forEach(b => b.onclick = () => {
        const failed = 'fail' in b.dataset;
        const tid = Number(b.dataset.fin || b.dataset.fail);
        confirmDialog(`${failed ? 'Fail' : 'Finish'} task #${tid}`,
          `Resolve this task as if its asynchronous callback had reported ${failed ? 'failure' : 'success'}?`,
          failed ? 'Fail task' : 'Finish task',
          async () => { await api.rpc('finish_tasks', { _task_ids: [tid], _failed: failed }); toast('Done'); setTimeout(() => load(true), 800); }, failed);
      });
      $$('[data-prio]', $('#tasks')).forEach(b => b.onclick = () => modal(`<h3>Step priority (task #${b.dataset.prio})</h3>
        <label class="field"><span>Priority (-99..99)</span><input name="p" type="number" min="-99" max="99" required value="0"></label>
        <div class="form-error err-text"></div>
        <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="primary" value="ok">Apply</button></div>`,
        async fd => { await api.rpc('set_step_priority', { _flow_id: id, _task_id: Number(b.dataset.prio), _priority: Number(fd.get('p')) }); toast('Priority updated'); }));
    } catch (e) { $('#tasks').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; }
  };

  const load = async (force = false) => {
    try {
      const [runs, nodes, deps, children] = await Promise.all([
        api.get('flow_runs', { flow_id: 'eq.' + id }),
        api.get('flow_run_nodes', { flow_id: 'eq.' + id, order: 'node' }),
        api.get('flow_run_dependencies', { flow_id: 'eq.' + id }),
        api.get('flow_runs', { parent_flow_id: 'eq.' + id, order: 'flow_id', limit: 200, select: 'flow_id,flow,status,run_time' }),
      ]);
      run = runs[0];
      nodesCache = nodes;
      renderSummary();
      renderActions();

      $('#n-nodes').textContent = nodes.length;
      $('#children').innerHTML = children.length ? `<h2 style="margin-top:12px">Child flows (${children.length})</h2>` +
        children.map(c => `<a href="#/runs/${c.flow_id}">#${c.flow_id}</a> ${badge(c.status)}`).join(' ') : '';

      const gnodes = runGraphNodes(nodes);
      $('#expand').hidden = !gnodes.some(n => n.runsFlow);
      const expanded = view.expand ? await loadExpanded(gnodes) : new Map();
      graphData = { expanded, shown: expandGraph({ nodes: gnodes, edges: deps }, expanded) };
      await drawGraph(force);

      $('#nodes').innerHTML = table(nodes, [
        { key: 'node', label: 'Node', render: r => `<b>${esc(r.node)}</b>` },
        { label: 'Target', render: r => targetLink(r.target) },
        { label: 'Status', render: r => badge(r.status) },
        { label: 'Steps', render: r => r.steps ? `${r.steps_finished}/${r.steps}${r.steps_failed ? ` <span class="err-text">${r.steps_failed} failed</span>` : ''}${r.steps_running ? ` <span class="muted">${r.steps_running} running</span>` : ''}` : '<span class="muted">-</span>' },
        { label: 'Started', render: r => timeCell(r.started) },
        { label: 'Finished', render: r => timeCell(r.finished) },
        { key: 'run_time', label: 'Run time' },
        { label: '', render: r => (can.operate() && run.complete && ['Finished', 'Failed'].includes(r.status))
          ? `<button class="small" data-restart="${esc(r.node)}">Restart from here</button>` : '' },
      ], { onRow: true });
      bindRows($('#nodes'), nodes, r => selectNode(r.node));
      $$('[data-restart]', $('#nodes')).forEach(b => b.onclick = () => confirmDialog('Restart from node',
        `Re-run node <b>${esc(b.dataset.restart)}</b> and reset every node downstream of it in run #${id}?`,
        'Restart', async () => { await api.rpc('restart_flow', { _flow_id: id, _node: b.dataset.restart }); toast('Restarted'); load(true); }, false));

      await loadTasks();
    } catch (e) { toast(e.message, true); }
  };
  await load(true);
  every(1000, () => { if (!run.complete || nodesCache.some(n => n.in_progress)) return load(); });
}

/* ---------- flow configs */

/* the Flows page's search, kept while moving between pages */
let flowSearch = '';

async function pageFlows() {
  /* fit layout: the grid scrolls inside its panel, header row stays put */
  app().classList.add('fit');
  app().innerHTML = head('Flows', `<input id="flow-search" type="search" placeholder="search flows" style="width:200px" value="${esc(flowSearch)}">${refreshToggle()}${can.operate() ? '<span class="actions"><button class="small" id="run-clear" hidden>Clear</button><button class="primary" id="run-sel" disabled>Run selected</button></span>' : ''}<span class="actions" id="demo-btns"></span>${can.admin() ? '<a class="btn" href="#/flows-new">New flow</a>' : ''}`) +
    '<div class="card fill fit-body"><div class="scroll" id="list"></div></div>';
  bindRefreshToggle();

  /* demo flows (sql/demo_flows.sql): admins install / drop them from here */
  const demoButtons = async () => {
    if (!can.admin()) return;
    let d;
    try { [d] = await api.get('demo'); } catch { return; }
    const el = $('#demo-btns');
    if (!d || !d.available) { el.innerHTML = ''; return; }
    el.innerHTML = (d.flows ? '<button class="danger" id="demo-drop">Drop demo flows</button>' : '') +
      `<button id="demo-install">${d.flows ? 'Reinstall' : 'Install'} demo flows</button>`;
    $('#demo-install').onclick = () => confirmDialog(`${d.flows ? 'Reinstall' : 'Install'} demo flows`,
      `Creates the <code>demo.*</code> example and stress-test flows and the <code>DEMO_WIDE</code>, <code>DEMO_NARROW</code> and <code>DEMO_ASYNC</code> targets, and <code>demo.fake_page</code>'s (<code>config</code>, <code>analysis</code> and its servers) (runs <code>CALL demo.install()</code>).${d.flows ? ' Existing demo flow configurations are replaced; run history is kept.' : ''}`,
      d.flows ? 'Reinstall' : 'Install', async () => {
        const n = await api.rpc('install_demo');
        toast(`${n} demo flows installed`);
        await demoButtons(); await load();
      }, false);
    if ($('#demo-drop')) $('#demo-drop').onclick = () => confirmDialog('Drop demo flows',
      `Removes all ${d.flows} <code>demo.*</code> flows, their nodes and <b>their run history</b> (runs <code>CALL demo.uninstall()</code>). ` +
      (d.running ? `<div class="notice" style="margin-top:8px">${d.running} demo run(s) are still running: cancel them first.</div>` : '') +
      'The demo targets and the demo routines stay; they can be reinstalled at any time.',
      'Drop', async () => {
        const n = await api.rpc('drop_demo');
        toast(`${n} demo flows dropped`);
        await demoButtons(); await load();
      });
  };

  /* several flows run at once, each with its default arguments (those its
     argument schema gives); a flow that can't run that way (a required
     argument with no default) can't be picked */
  const picked = new Set();
  let pickAnchor = null;
  const updatePicked = () => {
    if (!$('#run-sel')) return;
    $('#run-sel').disabled = picked.size === 0;
    $('#run-sel').textContent = picked.size ? `Run selected (${picked.size})` : 'Run selected';
    $('#run-clear').hidden = picked.size === 0;
  };
  if ($('#run-clear')) $('#run-clear').onclick = () => {
    picked.clear(); updatePicked();
    $$('[data-pick]', $('#list')).forEach(cb => { cb.checked = false; });
  };
  if ($('#run-sel')) $('#run-sel').onclick = () => {
    const flows = [...picked].sort();
    /* one flow: the usual run dialog, where its arguments can be changed */
    if (flows.length === 1) { runFlowDialog(flows[0]); return; }
    confirmDialog(`Run ${flows.length} ${flows.length === 1 ? 'flow' : 'flows'}`,
      `Start a run of each, with its default arguments:<ul class="run-list">${flows.map(f => `<li>${esc(f)}</li>`).join('')}</ul>`,
      'Run', async () => {
        const runs = await api.rpc('run_flows', { _flows: flows });
        picked.clear(); updatePicked();
        if (runs.length === 1) { location.hash = `#/runs/${runs[0].flow_id}`; return; }
        toast(`Started ${runs.length} runs`);
        load();
        /* after the confirm dialog closes (it's the same dialog) */
        setTimeout(() => modal(`<h3>Started ${runs.length} runs</h3><ul class="run-list">${runs.map(r => `<li><a href="#/runs/${r.flow_id}">#${r.flow_id}</a> ${esc(r.flow)}</li>`).join('')}</ul>
          <div class="buttons"><button value="cancel">Close</button></div>`, () => {}), 0);
      }, false);
  };

  const load = async () => {
    try {
      /* most recently run first (likely the interesting ones), then by name */
      const all = await api.get('flow_configs', { order: 'last_execution_time.desc.nullslast,flow' });
      /* every word must appear in the flow's name, case ignored */
      const words = flowSearch.toLowerCase().split(/\s+/).filter(Boolean);
      const rows = all.filter(r => words.every(w => r.flow.toLowerCase().includes(w)));
      const top = $('#list').scrollTop;
      const pickCol = can.operate() ? [{ label: '', render: r => r.default_arguments_error
        ? `<input type="checkbox" disabled title="${esc(`Can't run with default arguments: ${r.default_arguments_error}`)}">`
        : `<input type="checkbox" data-pick="${esc(r.flow)}" ${picked.has(r.flow) ? 'checked' : ''} title="run with its default arguments, with others picked">` }] : [];
      $('#list').innerHTML = table(rows, [
        ...pickCol,
        { label: 'Flow', render: r => `<a href="#/flows/${encodeURIComponent(r.flow)}"><b>${esc(r.flow)}</b></a>` },
        { key: 'count_nodes', label: 'Nodes', cls: 'num' },
        { key: 'count_runs', label: 'Runs', cls: 'num' },
        { key: 'count_flows_running', label: 'Running', cls: 'num' },
        { label: 'Last run', render: r => r.last_execution_flow_id ? `<a href="#/runs/${r.last_execution_flow_id}">#${r.last_execution_flow_id}</a> ${timeCell(r.last_execution_time)}` : '<span class="muted">never</span>' },
        { label: 'Last result', render: r => r.last_execution_success === null ? (r.last_execution_flow_id ? badge('Running') : '') : badge(r.last_execution_success ? 'Finished' : 'Failed') },
        { label: 'Last error', cls: 'trunc', render: r => r.last_error_message ? `<span class="err-text" title="${esc(r.last_error_message)}">${esc(r.last_error_message.split('\n')[0])}</span>` : '' },
        { label: '', render: r => can.operate() ? `<button class="small" data-run="${esc(r.flow)}">Run</button>` : '' },
      ], { onRow: true, empty: all.length ? 'No flow matches the search.' : 'No flows configured yet.' });
      $('#list').scrollTop = top;
      bindRows($('#list'), rows, r => { location.hash = `#/flows/${encodeURIComponent(r.flow)}`; });
      $$('[data-run]', $('#list')).forEach(b => b.onclick = () => runFlowDialog(b.dataset.run));
      /* a flow picked that has since gone (or can't run with defaults); one
         the search hides stays picked */
      for (const f of picked) if (!all.some(r => r.flow === f && !r.default_arguments_error)) picked.delete(f);
      updatePicked();
      /* shift-click sets every pickable flow from the last one clicked to
         this one as this one now is (the anchor is a flow, not a row: a
         refresh can reorder the rows) */
      const boxes = $$('[data-pick]', $('#list'));
      boxes.forEach(cb => cb.onclick = ev => {
        const i = boxes.indexOf(cb);
        const a = boxes.findIndex(b => b.dataset.pick === pickAnchor);
        const range = ev.shiftKey && a >= 0 ? boxes.slice(Math.min(a, i), Math.max(a, i) + 1) : [cb];
        for (const b of range) {
          b.checked = cb.checked;
          b.checked ? picked.add(b.dataset.pick) : picked.delete(b.dataset.pick);
        }
        pickAnchor = cb.dataset.pick;
        updatePicked();
      });
    } catch (e) { $('#list').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; }
  };
  let searchTimer;
  $('#flow-search').oninput = ev => {
    flowSearch = ev.target.value;
    clearTimeout(searchTimer);
    searchTimer = setTimeout(load, 150);
  };

  await Promise.all([load(), demoButtons()]);
  every(3000, load);
}

function configGraphData(cfg) {
  const nodes = (cfg.nodes || []).map(n => ({
    node: n.node,
    lines: [n.target || '(no target)',
      n.routine || n.node_routine ? `routine: ${n.node_routine || n.routine}` : null,
      n.step_routine ? `steps: ${n.step_routine}` : null,
      n.steps && n.steps.length ? `${n.steps.length} static step(s)` : null,
      n.empty ? 'empty node' : null],
    runsFlow: n.node_to_flow || undefined,
    stepsFlow: n.steps_to_flow || undefined,
  }));
  const edges = [];
  for (const n of cfg.nodes || []) {
    for (const d of n.dependencies || []) {
      edges.push({ parent: d.parent, child: n.node, continue_on_failure: !!d.continue_on_failure });
    }
  }
  return { nodes, edges };
}

/* ---------- syntax highlighting for the Code panel (no library: a small
   tokenizer for PL/pgSQL / SQL, and one for JSON).  Returns HTML. */

const SQL_KEYWORDS = new Set(`
  select from where and or not null is in as on join left right full inner outer cross lateral
  union intersect except all distinct group by order having limit offset fetch first next rows only
  insert into values update set delete returning with recursive case when then else end
  create replace function procedure returns return language declare begin if elsif elseif
  loop for foreach while exit continue array slice reverse raise exception notice warning info
  debug log perform execute using strict found call commit rollback do true false between like
  ilike similar exists any some cast asc desc nulls last over partition window filter conflict
  nothing default security definer invoker stable immutable volatile parallel safe unsafe
  restricted cost setof table out inout variadic constant alias type rowtype record sqlstate
  sqlerrm get diagnostics row_count open close cursor assert lock skip locked nowait share key
  new old trigger each statement before after instead of temp temporary truncate analyze vacuum
  grant revoke to view materialized index unique primary foreign references check constraint
  drop alter add column schema extension cascade restrict exists collate at zone interval
  current_date current_timestamp current_user session_user localtime localtimestamp
  coalesce nullif greatest least query format stacked context hint detail errcode message
  `.trim().split(/\s+/));

const SQL_TYPES = new Set(`
  int integer bigint smallint int2 int4 int8 serial bigserial smallserial text varchar char
  character varying bool boolean numeric decimal real float4 float8 double precision money
  json jsonb date time timestamp timestamptz uuid bytea void oid regclass regproc regprocedure
  regtype regnamespace regrole xid xid8 tsvector tsquery inet cidr macaddr point anyelement
  anyarray anycompatible pg_snapshot name refcursor bit
  `.trim().split(/\s+/));

function highlightSql(src) {
  const re = /(--[^\n]*|\/\*[\s\S]*?\*\/)|(\$[A-Za-z_]\w*\$|\$\$)|([Ee]?'(?:[^']|'')*'?)|("(?:[^"]|"")*"?)|(\$\d+)|(\b\d+(?:\.\d+)?\b)|([A-Za-z_][\w$]*)(?=(\s*\()?)/g;
  let out = '', last = 0, m;
  while ((m = re.exec(src)) !== null) {
    out += esc(src.slice(last, m.index));
    const tok = m[0];
    let cls = null;
    if (m[1]) cls = 'hl-com';
    else if (m[2]) cls = 'hl-dq';
    else if (m[3]) cls = 'hl-str';
    else if (m[4]) cls = 'hl-ident';
    else if (m[5]) cls = 'hl-param';
    else if (m[6]) cls = 'hl-num';
    else if (m[7]) {
      const w = tok.toLowerCase();
      const prev = src.slice(Math.max(0, m.index - 1), m.index);
      if (prev === '.') cls = m[8] ? 'hl-fn' : null;          /* schema.name: only calls */
      else if (SQL_TYPES.has(w)) cls = 'hl-type';
      else if (SQL_KEYWORDS.has(w)) cls = 'hl-kw';
      else if (m[8]) cls = 'hl-fn';
    }
    out += cls ? `<span class="${cls}">${esc(tok)}</span>` : esc(tok);
    last = re.lastIndex;
  }
  return out + esc(src.slice(last));
}

function highlightJson(src) {
  const re = /("(?:[^"\\]|\\.)*")(\s*:)?|\b(true|false|null)\b|(-?\b\d+(?:\.\d+)?(?:[eE][+-]?\d+)?\b)/g;
  let out = '', last = 0, m;
  while ((m = re.exec(src)) !== null) {
    out += esc(src.slice(last, m.index));
    if (m[1]) out += `<span class="${m[2] ? 'hl-key' : 'hl-str'}">${esc(m[1])}</span>${m[2] ? esc(m[2]) : ''}`;
    else if (m[3]) out += `<span class="hl-kw">${m[3]}</span>`;
    else out += `<span class="hl-num">${m[4]}</span>`;
    last = re.lastIndex;
  }
  return out + esc(src.slice(last));
}

/* An empty routine: configure_callback() gives the task an empty query
   string, which runs nothing and finishes.  (Not a NULL query: that's a
   queue mode task, waiting for get_tasks().) */
const noRoutine = (who, staticSteps) => `<span class="muted" title="The routine is empty (''): ${who === 'the node' ? 'the node task gets' : 'its step tasks get'} an empty query, which runs nothing and finishes.${who === 'the node' && staticSteps ? ` The node only wraps its ${staticSteps} static step${staticSteps === 1 ? '' : 's'}, which do the work.` : ''}">none</span>`;

/* what the Code panel says when a routine's source wasn't found */
function codeNotFound(c) {
  const lines = [`-- ${c.routine}: not found in the orchestrator's database`];
  const targets = c.targets || [];
  const errors = c.lookup_errors || {};
  for (const t of targets) {
    lines.push(errors[t]
      ? `--   target ${t}: couldn't be searched (${errors[t]})`
      : `--   target ${t}: searched, not found`);
  }
  if (!targets.length) lines.push('--   (no target to search: it runs in the orchestrator\'s database)');
  return lines.join('\n');
}

async function pageFlow(name) {
  let cfg;
  try { cfg = await api.rpcGet('flow_config', { _flow: name }); } catch (e) { app().innerHTML = head(name) + errorBox(e); return; }
  if (!cfg) { app().innerHTML = head(name) + errorBox(new Error('Flow not found')); return; }
  const btns = [];
  btns.push('<span id="last-run" class="last-run"></span>');
  if (can.operate()) btns.push('<button class="primary" id="run">Run</button>');
  if (can.admin()) btns.push(`<a class="btn" href="#/flows/${encodeURIComponent(name)}/edit">Edit</a>`);

  /* fit layout: graph above a tabbed nodes / recent runs panel, code down the
     right side; long content scrolls inside its own panel */
  app().classList.add('fit');
  app().innerHTML = head(name, `<span class="actions">${btns.join('')}</span>`, '<a href="#/flows">Flows</a>') + `
    <div class="flow-grid fit-body">
      <div class="card fill flow-graph"><h2>Dependency graph<span class="grow"></span><button class="small" id="expand" hidden></button> <button class="small" id="orient">Rotate</button></h2><div class="graph" id="graph"></div>${graphLegend(false)}</div>
      <div class="card fill flow-tabs"><h2><span class="tabs">
          <button data-tab="nodes" class="on">Nodes<span class="n" id="n-nodes"></span></button>
          <button data-tab="runs">Recent runs</button></span>
        <span class="grow"></span><a href="#/runs?flow=${encodeURIComponent(name)}" id="all-runs" hidden>all runs</a></h2>
        <div id="nodes" class="scroll nowrap"></div>
        <div id="runs" class="scroll nowrap" hidden></div></div>
      <div class="card fill flow-code" id="code-card"><h2>Code<span class="grow"></span><select id="code-sel" aria-label="Code to show"></select></h2>
        <div id="code-meta" class="muted code-meta"></div><pre id="code-src" class="code-src"></pre></div>
    </div>`;
  if ($('#run')) $('#run').onclick = () => runFlowDialog(name);
  const showTab = tab => {
    $$('.flow-tabs .tabs button').forEach(b => b.classList.toggle('on', b.dataset.tab === tab));
    $('#nodes').hidden = tab !== 'nodes';
    $('#runs').hidden = tab !== 'runs';
    $('#all-runs').hidden = tab !== 'runs';
  };
  $$('.flow-tabs .tabs button').forEach(b => { b.onclick = () => showTab(b.dataset.tab); });

  /* code: configuration JSON, the routine(s) that configure the flow, and
     the node / step routines its tasks call */
  /* started together; the routines can take a moment (they may be looked up
     on the targets), so the Code panel and the routine links fill in when
     they arrive instead of holding up the page */
  const codeP = api.rpcGet('flow_code', { _flow: name }).then(c => c || []).catch(e => { toast(e.message, true); return []; });
  const nodesP = api.get('flow_config_nodes', { flow: 'eq.' + name, order: 'node' });
  const runsP = api.get('flow_runs', { flow: 'eq.' + name, order: 'flow_id.desc', limit: 10, select: 'flow_id,status,created,run_time' });
  const cfgEntry = { label: 'Configuration JSON', meta: 'as stored; the shape accepted by flow.configure_flow()', src: json(cfg), lang: 'json' };
  let entries = [cfgEntry];
  const codeEntries = code => [cfgEntry,
    ...code.map(c => ({
      label: `${c.role}: ${c.routine}`,
      meta: (c.role === 'configuration' ? 'configures this flow (calls flow.configure_flow)'
        : c.role === 'concurrency group' ? 'concurrency_group_routine: picks the concurrency pool for each node\'s tasks'
        /* other entries name the nodes that call the routine */
        : !c.nodes || !c.nodes.length ? c.role
        : `${c.role} for ${c.nodes.length > 4 ? `${c.nodes.length} nodes` : c.nodes.join(', ')}`)
        + (c.found_on && c.found_on !== 'orchestrator' ? ` · source from target ${c.found_on}` : ''),
      /* the source is fetched when the routine is first shown */
      src: undefined,
      c,
    }))];
  const loadSource = (e) => {
    e.src = '-- loading…';
    api.rpcGet('routine_source', { _flow: name, _routine: e.c.name || e.c.routine })
      .then(r => {
        e.src = r.source || codeNotFound({ ...e.c, ...r });
        if (r.routine) e.label = `${e.c.role}: ${r.routine}`;
        if (r.found_on && r.found_on !== 'orchestrator' && !e.meta.includes('source from')) e.meta += ` · source from target ${r.found_on}`;
      })
      .catch(err => { e.src = `-- ${err.message}`; })
      .finally(() => {
        const i = entries.indexOf(e);
        if (i >= 0) {
          $('#code-sel').options[i].textContent = e.label;
          if ($('#code-sel').value === String(i)) showCode(i);
        }
      });
  };
  const fillCodeSel = () => { $('#code-sel').innerHTML = entries.map((e, i) => `<option value="${i}">${esc(e.label)}</option>`).join(''); };
  fillCodeSel();
  const showCode = i => {
    if (entries[i].src === undefined) loadSource(entries[i]);
    $('#code-sel').value = String(i);
    $('#code-meta').textContent = entries[i].meta;
    $('#code-src').innerHTML = entries[i].lang === 'json' ? highlightJson(entries[i].src) : highlightSql(entries[i].src);
    $('#code-src').scrollTop = 0;
  };
  $('#code-sel').onchange = () => showCode(Number($('#code-sel').value));
  showCode(0);
  /* index of the routine a node / step of a node calls */
  const codeFor = (node, kind) => entries.findIndex(e => e.c && e.c.nodes && e.c.nodes.includes(node) && e.c.role.includes(kind));
  const codeLink = (label, node, kind) => {
    const i = codeFor(node, kind);
    return i > 0 ? `<a href="#" data-code="${i}" title="show code">${esc(label)}</a>` : esc(label);
  };

  let rankdir = localStorage.getItem('pgflow.rankdir') === 'LR' ? 'LR' : 'TB';
  let selected = null;
  const g = configGraphData(cfg);
  /* flow nodes drawn expanded: the graphs of the flows they run */
  let expand = false, expanded = new Map(), shown = expandGraph(g);
  const draw = (resetView = false) => renderGraph($('#graph'), buildDot(shown.nodes, shown.edges,
    { rankdir, selected, start: [name], clusters: shown.clusters, terminals: shown.terminals }), id => {
    /* a flow node opens the flow it runs; a node inside an expanded flow node
     * opens the flow it is in */
    const n = shown.nodes.find(x => x.id === id);
    if (n && n.runsFlow) { location.hash = `#/flows/${encodeURIComponent(n.runsFlow)}`; return; }
    const sub = expanded.get(clusterOf(id));
    if (sub) { location.hash = `#/flows/${encodeURIComponent(sub.flow)}`; return; }
    selected = id; draw(); highlight(true); followCode(id);
  }, { resetView });
  const setExpand = async () => {
    $('#expand').textContent = expandFlows.label(expand);
    expanded = expand ? await loadExpanded(g.nodes) : new Map();
    shown = expandGraph(g, expanded);
  };
  $('#expand').hidden = !g.nodes.some(n => n.runsFlow);
  $('#expand').onclick = async () => { expand = !expand; await setExpand(); draw(true); };
  await setExpand();
  $('#orient').onclick = () => { rankdir = rankdir === 'TB' ? 'LR' : 'TB'; localStorage.setItem('pgflow.rankdir', rankdir); draw(true); };
  columnSplitter($('.flow-grid'), 'pgflow.split.flow', () => applyView($('#graph')));
  draw();

  const nodes = await nodesP;
  $('#n-nodes').textContent = nodes.length;
  const renderNodes = () => {
  $('#nodes').innerHTML = table(nodes, [
    { key: 'node', label: 'Node', render: r => `<a href="${nodeHref(r.node)}"><b>${esc(r.node)}</b></a>` },
    { label: 'Target', render: r => targetLink(r.target) },
    /* the routine is picked as pgflow does (the first one set, '' included);
       '' means the node, or its steps, run nothing themselves */
    { label: 'Routine', cls: 'mono', render: r => { if (r.empty) return ''; if (r.node_to_flow) return '<span class="muted" title="flow.run_node_flow() runs the flow">runs a flow</span>'; const s = r.node_routine ?? r.routine ?? r.node; return s === '' ? noRoutine('the node', r.static_steps) : codeLink(s, r.node, 'node'); } },
    { label: 'Step routine', cls: 'mono', render: r => { const s = r.step_routine ?? (r.static_steps ? (r.routine ?? r.node) : null); return s === '' ? noRoutine('its steps') : s ? codeLink(s, r.node, 'step') : ''; } },
    { label: 'Static steps', cls: 'num', render: r => r.static_steps ? `<a href="${nodeHref(r.node)}?steps" title="the node's steps and their arguments">${r.static_steps}</a>` : '0' },
    { label: 'Options', render: r => [r.empty && 'empty', r.synchronous && 'synchronous', !r.all_steps_must_complete && 'steps may fail', r.steps_to_flow && `steps→${r.steps_to_flow}`, r.node_to_flow && `runs flow ${r.node_to_flow}`, r.priority !== null && `priority ${r.priority}`, r.track_yielded && r.track_yielded !== 'steps' && `track yielded: ${r.track_yielded}`].filter(Boolean).map(esc).join(', ') },
    { label: 'Timeouts', render: r => [r.node_timeout && `node ${r.node_timeout}`, r.step_timeout && `step ${r.step_timeout}`].filter(Boolean).map(esc).join(', ') },
  ], { rowKey: 'node' });
  $$('[data-code]', $('#nodes')).forEach(a => a.onclick = ev => {
    ev.preventDefault();
    showCode(Number(a.dataset.code));
    $('#code-card').scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  });
  };
  renderNodes();
  codeP.then(code => {
    entries = codeEntries(code);
    fillCodeSel();
    const cfgIdx = entries.findIndex(e => e.c && e.c.role === 'configuration');
    if ($('#code-sel').value === '0') showCode(cfgIdx > 0 ? cfgIdx : 0);
    renderNodes();
    highlight();
  });
  /* the selected node's row: outlined, and (when picked in the graph)
   * scrolled into view in the Nodes tab */
  const highlight = (reveal = false) => {
    let row = null;
    $$('#nodes tbody tr').forEach(tr => {
      const on = tr.dataset.key === selected;
      tr.style.outline = on ? '2px solid var(--accent)' : '';
      if (on) row = tr;
    });
    if (reveal && row) { showTab('nodes'); row.scrollIntoView({ block: 'nearest', inline: 'nearest' }); }
  };
  /* the Code panel follows the selected node: its routine, else (empty, or
   * '' with static steps doing the work) its step routine */
  const followCode = node => {
    const i = codeFor(node, 'node') > 0 ? codeFor(node, 'node') : codeFor(node, 'step');
    if (i > 0) showCode(i);
  };

  /* the last run, next to Run: kept current while the page is open */
  let failedAt = { flowId: null, node: null };
  const lastRun = async () => {
    const [r] = await api.get('flow_runs', { flow: 'eq.' + name, order: 'flow_id.desc', limit: 1,
      select: 'flow_id,status,complete,created,run_time,count_nodes,count_finished_nodes' });
    if (!r) { $('#last-run').innerHTML = '<span class="muted">never run</span>'; return; }
    let detail = `${ago(r.created)} · ${r.run_time}`;
    if (!r.complete) detail = `${r.count_finished_nodes}/${r.count_nodes} nodes · ${r.run_time}`;
    else if (r.status === 'Failed') {
      if (failedAt.flowId !== r.flow_id) {
        const f = await api.get('flow_run_nodes', { flow_id: 'eq.' + r.flow_id, status: 'eq.Failed', select: 'node', order: 'finished', limit: 1 });
        failedAt = { flowId: r.flow_id, node: f[0] ? f[0].node : null };
      }
      if (failedAt.node) detail = `at ${failedAt.node} · ${detail}`;
    }
    $('#last-run').innerHTML = `<a href="#/runs/${r.flow_id}">Last run #${r.flow_id}</a>${badge(r.status)}<span class="muted">${esc(detail)}</span>`;
  };
  lastRun().catch(() => {});
  every(3000, lastRun);

  const runs = await runsP;
  $('#runs').innerHTML = table(runs, [
    { label: 'ID', render: r => `<a href="#/runs/${r.flow_id}">#${r.flow_id}</a>` },
    { label: 'Status', render: r => badge(r.status) },
    { label: 'Started', render: r => timeCell(r.created) },
    { key: 'run_time', label: 'Run time' },
  ], { onRow: true, empty: 'Never run.' });
  bindRows($('#runs'), runs, r => { location.hash = `#/runs/${r.flow_id}`; });
}

const FLOW_TEMPLATE = {
  nodes: [
    { node: 'my_extract', target: 'SELF' },
    { node: 'my_transform', target: 'SELF', step_routine: 'my_transform_step', dependencies: [{ parent: 'my_extract' }] },
    { node: 'my_report', target: 'SELF', dependencies: [{ parent: 'my_transform', continue_on_failure: true }] },
  ],
};

function validateConfig(cfg) {
  const problems = [];
  if (!cfg || !Array.isArray(cfg.nodes) || !cfg.nodes.length) { problems.push('"nodes" must be a non-empty array'); return problems; }
  const names = new Set();
  const re = /^[a-z]+[a-z_0-9]*\.?[a-z_0-9]*$/;
  for (const n of cfg.nodes) {
    if (!n.node) { problems.push('every node needs a "node" name'); continue; }
    if (!re.test(n.node)) problems.push(`node name "${n.node}" must be lowercase [a-z][a-z_0-9]* (optionally schema.name)`);
    if (names.has(n.node)) problems.push(`duplicate node "${n.node}"`);
    names.add(n.node);
    if (!n.target) problems.push(`node "${n.node}" has no target`);
  }
  const children = {};
  for (const n of cfg.nodes) {
    for (const d of n.dependencies || []) {
      if (!names.has(d.parent)) problems.push(`node "${n.node}" depends on unknown node "${d.parent}"`);
      (children[d.parent] = children[d.parent] || []).push(n.node);
    }
  }
  /* cycle detection */
  const color = {};
  const visit = (v, path) => {
    if (color[v] === 1) { problems.push(`dependency cycle: ${[...path, v].join(' -> ')}`); return true; }
    if (color[v] === 2) return false;
    color[v] = 1;
    for (const c of children[v] || []) if (visit(c, [...path, v])) return true;
    color[v] = 2;
    return false;
  };
  for (const v of names) if (visit(v, [])) break;
  return problems;
}

async function pageFlowEdit(name) {
  const isNew = !name;
  let cfg = FLOW_TEMPLATE;
  let targets = [];
  try {
    if (!isNew) cfg = await api.rpcGet('flow_config', { _flow: name });
    targets = (await api.get('target_names', { select: 'target', order: 'target' })).map(t => t.target);
  } catch (e) { app().innerHTML = head('Edit flow') + errorBox(e); return; }

  app().innerHTML = head(isNew ? 'New flow' : `Edit ${name}`, '',
    `<a href="#/flows">Flows</a>${isNew ? '' : ` / <a href="#/flows/${encodeURIComponent(name)}">${esc(name)}</a>`}`) + `
    <div class="split">
      <div class="card">
        ${isNew ? '<label class="field" style="display:flex;flex-direction:column;gap:4px;margin-bottom:10px"><span class="muted">Flow name</span><input id="fname" placeholder="my_flow" pattern="[a-z][a-z_0-9]*(\.[a-z][a-z_0-9]*)?"></label>' : ''}
        <h2>Configuration (JSON)</h2>
        <textarea id="cfg" rows="28" spellcheck="false"></textarea>
        <div id="problems" class="err-text" style="margin-top:8px"></div>
        <div class="filters" style="margin-top:10px">
          <label><input type="checkbox" id="append"> append (merge into existing configuration instead of replacing)</label>
          <div class="grow" style="flex:1"></div>
          <button class="primary" id="save">Save configuration</button>
        </div>
      </div>
      <div>
        <div class="card"><h2>Preview</h2><div class="graph" id="graph"></div>${graphLegend(false)}</div>
        <div class="card"><h2>Reference</h2>
          <div class="muted" style="font-size:12.5px">
          Each node calls a stored procedure taking <code>flow.callback_arguments_t</code>. Node fields:
          <ul>
          <li><code>node</code> (required) - name; default procedure to call</li>
          <li><code>target</code> - async target to run on. Known: ${targets.map(t => `<code>${esc(t)}</code>`).join(', ')}</li>
          <li><code>routine</code>, <code>node_routine</code>, <code>step_routine</code> - override the procedure</li>
          <li><code>dependencies</code> - <code>[{"parent": "...", "continue_on_failure": false}]</code></li>
          <li><code>steps</code> - static step argument objects, e.g. <code>[{"id": 1}]</code></li>
          <li><code>all_steps_must_complete</code> (default true), <code>empty</code>, <code>synchronous</code></li>
          <li><code>steps_to_flow</code> - each step spawns a run of this flow</li>
          <li><code>node_to_flow</code> - the node runs this flow with its own arguments, and fails if that run does not succeed (no routine or steps; the target must finish asynchronously)</li>
          <li><code>priority</code>, <code>node_timeout</code>, <code>step_timeout</code> (intervals, e.g. "30 minutes")</li>
          <li><code>track_yielded</code> - which yielded (async) tasks count against concurrency: <code>steps</code> (default), <code>node</code>, <code>all</code>, <code>none</code>, <code>target</code></li>
          </ul>
          Top level: <code>concurrency_group_routine</code> (optional). Saving without "append" removes nodes, dependencies and static steps not present in the document.
          </div></div>
      </div>
    </div>`;
  const ta = $('#cfg');
  ta.value = json(cfg);
  let rankdir = localStorage.getItem('pgflow.rankdir') || 'TB';
  let timer;
  const preview = () => {
    let parsed;
    try { parsed = JSON.parse(ta.value); } catch (e) { $('#problems').textContent = 'JSON: ' + e.message; return; }
    const probs = validateConfig(parsed);
    $('#problems').innerHTML = probs.map(esc).join('<br>');
    const g = configGraphData(parsed);
    const known = new Set(g.nodes.map(n => n.node));
    renderGraph($('#graph'), buildDot(g.nodes, g.edges.filter(e => known.has(e.parent)), { rankdir }));
  };
  ta.addEventListener('input', () => { clearTimeout(timer); timer = setTimeout(preview, 300); });
  ta.addEventListener('keydown', e => {
    if (e.key === 'Tab') { e.preventDefault(); const s = ta.selectionStart; ta.setRangeText('  ', s, ta.selectionEnd, 'end'); }
  });
  preview();

  $('#save').onclick = async () => {
    const flow = isNew ? $('#fname').value.trim() : name;
    if (!/^[a-z][a-z_0-9]*$/.test(flow)) { toast('Flow name must match [a-z][a-z_0-9]*', true); return; }
    let parsed;
    try { parsed = JSON.parse(ta.value); } catch (e) { toast('Invalid JSON: ' + e.message, true); return; }
    const probs = validateConfig(parsed);
    if (probs.length && !$('#append').checked) { toast('Fix the problems first:\n' + probs.join('\n'), true); return; }
    await act(() => api.rpc('configure_flow', { _flow: flow, _configuration: parsed, _append: $('#append').checked }),
      'Configuration saved', () => { location.hash = `#/flows/${encodeURIComponent(flow)}`; });
  };
}

/* ---------- tasks */

/* priority -99 is the system's (async housekeeping): shown as SYS */
const SYSTEM_PRIORITY = -99;
const prioCell = r => r.priority === SYSTEM_PRIORITY
  ? '<span class="muted" title="system task (priority -99): async housekeeping">SYS</span>' : esc(r.priority);

async function pageTasks(query) {
  const q = new URLSearchParams(query);
  const limit = 100;
  let offset = 0;
  let targets = [];
  /* internal tasks: on async's internal target (control.self_target,
     normally async.self: plumbing such as async.finish deliveries to the
     orchestrator), or at the system priority (-99: housekeeping such as
     async.count_tasks).  Hidden unless "show internal" is ticked (or, for
     the internal target, it's the target chosen) */
  let selfTarget = null;
  try {
    const rows = await api.get('target_names', { select: 'target,is_self_target', order: 'target' });
    targets = rows.map(t => t.target);
    selfTarget = (rows.find(t => t.is_self_target) || {}).target || null;
  } catch { /* ignore */ }
  const selected = new Set();

  /* fit layout: filters and pager fixed, the grid scrolls inside the panel */
  app().classList.add('fit');
  app().innerHTML = head('Tasks', `${refreshToggle()}<span class="actions">${can.admin() ? '<button id="push">Push task</button>' : ''}${can.operate() ? '<button id="finishsel" disabled>Finish selected</button><button id="failsel" disabled>Fail selected</button><button class="danger" id="cancelsel" disabled>Cancel selected</button>' : ''}</span>`) + `
    <div class="card fill fit-body">
      <div class="filters">
        <label>State <select id="f-state"><option value="">any</option>${['READY', 'RUNNING', 'YIELDED', 'FINISHED'].map(s => `<option ${q.get('state') === s ? 'selected' : ''}>${s}</option>`).join('')}</select></label>
        <label><input type="checkbox" id="f-failed" ${q.get('failed') === '1' ? 'checked' : ''}> failed only</label>
        <label>Target <select id="f-target"><option value="">any</option>${targets.map(t => `<option value="${esc(t)}" ${q.get('target') === t ? 'selected' : ''}>${esc(t)}${t === selfTarget ? ' (internal)' : ''}</option>`).join('')}</select></label>
        <label title="Tasks on ${esc(selfTarget || 'async\'s internal target')} (async plumbing, such as delivering finish events to the orchestrator) and system tasks (priority -99: housekeeping)"><input type="checkbox" id="f-internal" ${q.get('internal') === '1' ? 'checked' : ''}> show internal</label>
        <label>Flow ID <input id="f-flow" type="number" style="width:100px" value="${esc(q.get('flow_id') || '')}"></label>
        <label>Query contains <input id="f-q" style="width:180px" value="${esc(q.get('q') || '')}"></label>
        <label>Source <input id="f-src" style="width:140px" value="${esc(q.get('source') || '')}"></label>
      </div>
      <div id="tasks" class="scroll nowrap"></div>
      <div id="tasks-pager"></div>
    </div>`;
  bindRefreshToggle();

  const apply = () => {
    const p = new URLSearchParams();
    if ($('#f-state').value) p.set('state', $('#f-state').value);
    if ($('#f-failed').checked) p.set('failed', '1');
    if ($('#f-target').value) p.set('target', $('#f-target').value);
    if ($('#f-internal') && $('#f-internal').checked) p.set('internal', '1');
    if ($('#f-flow').value) p.set('flow_id', $('#f-flow').value);
    if ($('#f-q').value) p.set('q', $('#f-q').value);
    if ($('#f-src').value) p.set('source', $('#f-src').value);
    location.hash = '#/tasks' + (p.toString() ? '?' + p : '');
  };
  $$('.filters select, .filters input').forEach(el => { el.onchange = apply; });

  if ($('#push')) $('#push').onclick = () => modal(`<h3>Push ad-hoc task</h3>
    <div class="notice">The query runs on the selected target with the target's credentials.</div>
    <label class="field"><span>Target</span><select name="target" required>${targets.map(t => `<option>${esc(t)}</option>`).join('')}</select></label>
    <label class="field"><span>Query</span><textarea name="query" rows="5" required placeholder="CALL my_procedure()"></textarea></label>
    <label class="field"><span>Priority (0..99, lower runs first)</span><input name="priority" type="number" min="0" max="99" value="0"></label>
    <label class="field"><span>Concurrency pool (optional; defaults to target)</span><input name="pool"></label>
    <label class="field"><span>Timeout (optional interval, e.g. 10 minutes)</span><input name="timeout"></label>
    <div class="form-error err-text"></div>
    <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="primary" value="ok">Push</button></div>`,
  async fd => {
    const id = await api.rpc('push_task', {
      _query: fd.get('query'), _target: fd.get('target'), _priority: Number(fd.get('priority') || 0),
      _concurrency_pool: fd.get('pool') || null, _timeout: fd.get('timeout') || null,
    });
    toast(`Pushed task #${id}`);
    location.hash = `#/tasks/${id}`;
  });

  const updateSel = () => { ['#cancelsel', '#finishsel', '#failsel'].forEach(id => { if ($(id)) $(id).disabled = selected.size === 0; }); };
  const finishSel = failed => modal(`<h3>${failed ? 'Fail' : 'Finish'} ${selected.size} task(s)</h3>
    <div class="muted">Resolves the tasks as if their callback had reported ${failed ? 'failure' : 'success'} (async.finish). Use this for tasks on asynchronous targets that are waiting on a callback that will never arrive. Flow nodes and runs continue accordingly.</div>
    <label class="field"><span>Message (optional)</span><input name="msg"></label>
    <div class="form-error err-text"></div>
    <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="${failed ? 'danger' : 'primary'}" value="ok">${failed ? 'Fail' : 'Finish'}</button></div>`,
  async fd => {
    const n = await api.rpc('finish_tasks', { _task_ids: [...selected].map(Number), _failed: failed, _message: fd.get('msg') || null });
    toast(`${n} task(s) ${failed ? 'failed' : 'finished'}`);
    selected.clear(); updateSel(); load();
  });
  if ($('#finishsel')) $('#finishsel').onclick = () => finishSel(false);
  if ($('#failsel')) $('#failsel').onclick = () => finishSel(true);
  if ($('#cancelsel')) $('#cancelsel').onclick = () => confirmDialog('Cancel tasks',
    `Cancel ${selected.size} task(s)? Running tasks are cancelled where possible.`, 'Cancel tasks',
    async () => { await api.rpc('cancel_tasks', { _task_ids: [...selected].map(Number) }); toast('Cancel requested'); selected.clear(); updateSel(); load(); });

  const load = async () => {
    const params = { order: 'task_id.desc', limit, offset, select: 'task_id,state,finish_status,failed,target,concurrency_pool,priority,source,entered,run_time,query,processing_error,flow_id,node' };
    if (q.get('state')) params.state = 'eq.' + q.get('state');
    if (q.get('failed') === '1') params.failed = 'is.true';
    if (q.get('target')) params.target = 'eq.' + q.get('target');
    else if (selfTarget && q.get('internal') !== '1') params.target = 'neq.' + selfTarget;
    if (q.get('internal') !== '1' && q.get('target') !== selfTarget) params.or = '(priority.is.null,priority.neq.-99)';
    if (q.get('flow_id')) params.flow_id = 'eq.' + q.get('flow_id');
    if (q.get('q')) params.query = `ilike.*${q.get('q')}*`;
    if (q.get('source')) params.source = `ilike.*${q.get('source')}*`;
    try {
      const rows = await api.get('tasks', params);
      const cols = [
        { label: 'ID', cls: 'num', render: r => `<a href="#/tasks/${r.task_id}">${r.task_id}</a>` },
        { label: 'State', render: r => badge(r.state === 'FINISHED' ? (r.finish_status || 'FINISHED') : r.state, r.state === 'FINISHED' && r.failed ? 'bad' : undefined) },
        { label: 'Target', render: r => targetLink(r.target) },
        { label: 'Prio', cls: 'num', render: prioCell },
        { label: 'Entered', render: r => timeCell(r.entered) },
        { key: 'run_time', label: 'Run time' },
        { label: 'Flow', render: r => r.flow_id ? `<a href="#/runs/${r.flow_id}">#${r.flow_id}</a> <span class="muted">${esc(r.node)}</span>` : '' },
        { key: 'source', label: 'Source' },
        { label: 'Query / error', cls: 'trunc mono', render: r => r.processing_error ? `<span class="err-text" title="${esc(r.processing_error)}">${esc(r.processing_error.split('\n')[0])}</span>` : `<span title="${esc(r.query)}">${esc(r.query)}</span>` },
      ];
      if (can.operate()) cols.unshift({ label: '', render: r => r.state !== 'FINISHED' ? `<input type="checkbox" data-sel="${r.task_id}" ${selected.has(String(r.task_id)) ? 'checked' : ''}>` : '' });
      const top = $('#tasks').scrollTop;
      /* the ID opens the task; the row itself doesn't (its cells hold
         other links, and a checkbox) */
      $('#tasks').innerHTML = table(rows, cols, { empty: 'No tasks match.' });
      $('#tasks').scrollTop = top;
      $('#tasks-pager').innerHTML = pager(offset, limit, null, rows.length);
      $$('[data-sel]', $('#tasks')).forEach(cb => cb.onchange = () => { cb.checked ? selected.add(cb.dataset.sel) : selected.delete(cb.dataset.sel); updateSel(); });
      $$('[data-page]', $('#tasks-pager')).forEach(b => b.onclick = () => { offset = Math.max(0, offset + (b.dataset.page === 'next' ? limit : -limit)); $('#tasks').scrollTop = 0; load(); });
    } catch (e) { $('#tasks').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; $('#tasks-pager').innerHTML = ''; }
  };
  await load();
  every(2000, load);
}

async function pageTask(id) {
  let selfTarget = null;
  try { selfTarget = ((await api.get('target_names', { is_self_target: 'is.true', select: 'target' }))[0] || {}).target || null; } catch { /* ignore */ }
  const load = async () => {
    let t;
    try { t = (await api.get('tasks', { task_id: 'eq.' + id }))[0]; } catch (e) { app().innerHTML = head(`Task #${id}`) + errorBox(e); return null; }
    if (!t) { app().innerHTML = head(`Task #${id}`) + errorBox(new Error('Task not found (it may have been purged)')); return null; }
    /* internal: async's own target, or the system priority (the API
       refuses to run their queries too) */
    t.internal = t.priority === SYSTEM_PRIORITY || t.target === selfTarget;
    const b = [];
    if (can.operate()) {
      if (t.state !== 'FINISHED') {
        b.push('<button data-a="finish">Mark finished</button>');
        b.push('<button data-a="fail">Mark failed</button>');
        b.push('<button class="danger" data-a="cancel">Cancel</button>');
      }
      else if (!t.flow_id && !t.internal) b.push('<button data-a="restart">Restart</button>');
      if (!t.internal && t.query) b.push('<button data-a="invoke">Run query as new task</button>');
    }
    const status = t.state === 'FINISHED' ? (t.finish_status || 'FINISHED') : t.state;
    app().innerHTML = head(`Task #${t.task_id}`, `${refreshToggle()}<span class="actions">${b.join('')}</span>`, '<a href="#/tasks">Tasks</a>') + `
      <div class="split">
        <div class="card"><h2>Task ${badge(status, t.state === 'FINISHED' && t.failed ? 'bad' : undefined)}</h2><dl class="kv">
          <dt>Target</dt><dd>${targetLink(t.target)}</dd>
          <dt>Concurrency pool</dt><dd>${esc(t.concurrency_pool)}</dd>
          <dt>Priority</dt><dd>${t.priority === SYSTEM_PRIORITY ? 'SYSTEM (-99): async housekeeping' : esc(t.priority)}</dd>
          ${t.internal ? '<dt>Internal</dt><dd>yes: async\'s own work, not run from here</dd>' : ''}
          <dt>Source</dt><dd>${esc(t.source)}</dd>
          ${t.flow_id ? `<dt>Flow</dt><dd><a href="#/runs/${t.flow_id}?node=${encodeURIComponent(t.node)}">run #${t.flow_id}</a>, node <a href="${nodeHref(t.node)}">${esc(t.node)}</a></dd>` : ''}
          <dt>Entered</dt><dd>${esc(fmtTime(t.entered))}</dd>
          <dt>Started</dt><dd>${esc(fmtTime(t.consumed) || '-')}</dd>
          ${t.yielded ? `<dt>Yielded</dt><dd>${esc(fmtTime(t.yielded))}</dd>` : ''}
          <dt>Finished</dt><dd>${esc(fmtTime(t.processed) || '-')}</dd>
          <dt>Run time</dt><dd>${esc(t.run_time || '-')}</dd>
          ${t.times_up ? `<dt>Times out</dt><dd>${esc(fmtTime(t.times_up))}</dd>` : ''}
          ${t.eligible_when ? `<dt>Deferred until</dt><dd>${esc(fmtTime(t.eligible_when))}</dd>` : ''}
          <dt>Asynchronous finish</dt><dd>${t.asynchronous_finish ? 'yes' : 'no'}</dd>
        </dl></div>
        <div class="card"><h2>Task data</h2><pre>${esc(json(t.task_data))}</pre></div>
      </div>
      <div class="card"><h2>Query</h2><pre>${esc(t.query || '(none - externally processed task)')}</pre></div>
      ${t.processing_error ? `<div class="card"><h2>Error</h2><pre class="err-text">${esc(t.processing_error)}</pre></div>` : ''}`;
    bindRefreshToggle();
    $$('[data-a]').forEach(btn => btn.onclick = () => {
      if (btn.dataset.a === 'cancel') confirmDialog('Cancel task', `Cancel task #${id}?`, 'Cancel task',
        async () => { await api.rpc('cancel_tasks', { _task_ids: [Number(id)] }); toast('Cancel requested'); setTimeout(load, 800); });
      if (btn.dataset.a === 'finish' || btn.dataset.a === 'fail') {
        const failed = btn.dataset.a === 'fail';
        modal(`<h3>Mark task #${id} ${failed ? 'failed' : 'finished'}</h3>
          <div class="muted">Resolves the task as if its callback had reported ${failed ? 'failure' : 'success'}.</div>
          <label class="field"><span>Message (optional)</span><input name="msg"></label>
          <div class="form-error err-text"></div>
          <div class="buttons"><button value="cancel" formnovalidate>Close</button><button class="${failed ? 'danger' : 'primary'}" value="ok">${failed ? 'Mark failed' : 'Mark finished'}</button></div>`,
        async fd => { await api.rpc('finish_tasks', { _task_ids: [Number(id)], _failed: failed, _message: fd.get('msg') || null }); toast('Done'); setTimeout(load, 800); });
      }
      if (btn.dataset.a === 'invoke') confirmDialog('Run query as a new task',
        `Push this task's query to <b>${esc(t.target)}</b> as a new task, in pool <b>${esc(t.concurrency_pool)}</b>?`
        + (t.flow_id ? ' <br><br>It runs on its own: run #' + esc(t.flow_id) + ' doesn\'t track it, and the query still names this task.' : '')
        + (t.asynchronous_finish ? ' <br><br>Its target finishes tasks by callback: the new task waits for one.' : ''),
        'Run query', async () => { const nid = await api.rpc('invoke_task_query', { _task_id: Number(id) }); toast(`Pushed task #${nid}`); location.hash = `#/tasks/${nid}`; }, false);
      if (btn.dataset.a === 'restart') confirmDialog('Restart task', `Put task #${id} back on the queue?`, 'Restart',
        async () => { await api.rpc('restart_task', { _task_id: Number(id) }); toast('Restarted'); setTimeout(load, 800); }, false);
    });
    return t;
  };
  const t = await load();
  every(2000, async () => { if ($('#modal').open) return; const cur = await api.get('tasks', { task_id: 'eq.' + id, select: 'state' }); if (cur[0] && t && cur[0].state !== 'FINISHED') return load(); });
}

/* ---------- targets, pools, workers, configuration */

/* The oldest snapshot in the database (async 4.0's v_server_info): while
   one is held, vacuum can't clean up after the orchestrator and every cycle
   slows down.  Shown once it's 10 seconds old, flagged after a minute. */
function snapshotRow(s) {
  if (!s.oldest_snapshot_age) return '';
  const secs = intervalSeconds(s.oldest_snapshot_age);
  if (secs < 10) return '';
  const who = s.oldest_snapshot_kind === 'session'
    ? `pid ${esc(s.oldest_snapshot_pid)}, ${esc(s.oldest_snapshot_user || '?')}`
    : `${esc(s.oldest_snapshot_kind)} ${esc(s.oldest_snapshot_query || '')}`;
  return `<dt>Oldest snapshot</dt><dd class="${secs >= 60 ? 'err-text' : ''}" title="${esc(s.oldest_snapshot_query || '')}">${esc(String(s.oldest_snapshot_age).split('.')[0])} <span class="muted">(${who})${secs >= 60 ? ' holding back vacuum' : ''}</span></dd>`;
}
/* PostgREST renders an interval as text: "HH:MM:SS[.frac]", maybe "N days" */
function intervalSeconds(v) {
  const m = String(v).match(/(?:(\d+) days? )?(\d+):(\d+):(\d+(?:\.\d+)?)/);
  return m ? (+(m[1] || 0)) * 86400 + (+m[2]) * 3600 + (+m[3]) * 60 + (+m[4]) : 0;
}

/* counts the API stops at cap + 1 (queued tasks, read from an index):
 * show "10,000+" rather than a misleadingly exact number */
const capped = (n, cap) => (n > cap ? `${cap.toLocaleString()}+` : n);

/* set a pool's limit until the orchestrator restarts (or back to the
 * configured one, or the default for a pool made on the fly) */
function poolLimitDialog(p, after) {
  let reset = false;
  const form = modal(`<h3>Set limit: ${esc(p.concurrency_pool)}</h3>
    <div class="muted">How many workers the pool may use, starting now, until the orchestrator restarts. Lowering it doesn't stop running tasks. ${p.configured === false
            ? `The pool was made on the fly, with the default limit, ${esc(p.max_workers)}.`
            : `The configured limit is ${esc(p.max_workers)}.`}</div>
    <label class="field"><span>Workers</span><input name="n" type="number" min="0" required value="${esc(p.pool_limit ?? p.max_workers)}"></label>
    <div class="form-error err-text"></div>
    <div class="buttons"><button value="cancel" formnovalidate>Close</button>${p.limit_overridden ? `<button value="reset" formnovalidate data-reset>Use ${p.configured === false ? 'default' : 'configured'}</button>` : ''}<button class="primary" value="ok">Apply</button></div>`,
  async fd => {
    const n = await api.rpc('set_pool_limit', { _concurrency_pool: p.concurrency_pool, _max_workers: reset ? null : Number(fd.get('n')) });
    toast(`${p.concurrency_pool}: limit ${n}${reset ? ` (${p.configured === false ? 'default' : 'configured'})` : ' until restart'}`);
    after();
  });
  const rb = $('[data-reset]', form);
  if (rb) rb.addEventListener('click', () => { reset = true; });
}

async function pageTargets() {
  /* fit layout: targets on top, pools | workers fill the rest; each panel
     scrolls inside itself.  Orchestrator settings live on #/server-settings */
  app().classList.add('fit');
  app().innerHTML = head('Targets & pools', `${refreshToggle()}${can.admin() ? '<button class="primary" id="editcfg">Edit configuration</button>' : ''}`) + `
    <div class="tp-grid fit-body">
      <div class="card fill tp-wide"><h2>Targets</h2><div id="targets" class="scroll nowrap"></div></div>
      <div class="card fill"><h2>Concurrency pools</h2><div id="pools" class="scroll nowrap"></div></div>
      <div class="card fill"><h2>Workers<span class="grow"></span><label class="refresh"><input type="checkbox" id="allw"> show idle slots</label></h2><div id="workers" class="scroll nowrap"></div></div>
    </div>`;
  /* keep each panel's scroll position across the 5s refresh */
  const keepScroll = (id, html) => { const el = $(id); const t = el.scrollTop; el.innerHTML = html; el.scrollTop = t; };
  bindRefreshToggle();
  if ($('#editcfg')) $('#editcfg').onclick = () => { location.hash = '#/config'; };

  /* tasks entered per target: a heavier query, refreshed once a minute and
     never waited for: the tables show without it, and fill in when it
     arrives */
  let activity = {}, activityAt = 0;
  const loadActivity = () => {
    if (Date.now() - activityAt < 60000) return;
    activityAt = Date.now();
    api.get('target_activity')
      .then(rows => { activity = Object.fromEntries(rows.map(a => [a.target, a])); load(); })
      .catch(() => { /* keep the last counts */ });
  };
  const load = async () => {
    try {
      const wp = { order: 'slot' };
      if (!$('#allw').checked) wp.task_id = 'not.is.null';
      const [targets, pools, workers] = await Promise.all([
        api.get('targets', { order: 'target' }), api.get('concurrency_pools', { order: 'configured.desc,concurrency_pool' }),
        api.get('workers', wp),
      ]);
      loadActivity();
      for (const t of targets) {
        const a = activity[t.target] || {};
        const known = Object.keys(activity).length > 0;
        t.tasks_entered_1h = a.tasks_entered_1h ?? (known ? 0 : '');
        t.tasks_entered_24h = a.tasks_entered_24h ?? (known ? 0 : '');
      }
      keepScroll('#targets', table(targets, [
        { label: 'Target', render: r => `<a href="${targetHref(r.target)}"><b>${esc(r.target)}</b></a>${r.is_self_target ? ' <span class="muted">(internal)</span>' : r.is_builtin ? ' <span class="muted">(built-in)</span>' : ''}` },
        { label: 'Connection', cls: 'mono trunc', render: r => `<span title="${esc(r.connection_string)}">${esc(r.connection_string)}</span>` },
        { key: 'max_concurrency', label: 'Max', cls: 'num' },
        { key: 'active_workers', label: 'Active', cls: 'num' },
        { label: 'Pending', cls: 'num', render: r => capped(r.tasks_pending, 10000), title: 'queued in the target\'s own pool' },
        { key: 'tasks_running', label: 'Running', cls: 'num' },
        { key: 'tasks_yielded', label: 'Yielded', cls: 'num' },
        { key: 'tasks_entered_1h', label: '1h', cls: 'num', title: 'tasks entered in the last hour (refreshed each minute; estimated above 20,000)' },
        { key: 'tasks_entered_24h', label: '24h', cls: 'num', title: 'tasks entered in the last day (refreshed each minute; estimated above 20,000)' },
        { label: 'Async finish', render: r => r.asynchronous_finish ? 'yes' : '' },
        { key: 'default_timeout', label: 'Timeout' },
        { key: 'flow_nodes', label: 'Flow nodes', cls: 'num' },
        { label: '', render: r => can.admin() ? `<button class="small" data-test="${esc(r.target)}">Test</button>` : '' },
      ]));
      $$('[data-test]').forEach(b => b.onclick = async () => {
        b.disabled = true;
        const r = await act(() => api.rpc('test_target', { _target: b.dataset.test })).finally(() => { b.disabled = false; });
        toast(`${b.dataset.test}: ${r}`, r !== 'ok');
      });
      keepScroll('#pools', table(pools, [
        { label: 'Pool', render: r => `${poolLink(r.concurrency_pool)}${r.is_target_pool ? ` <a class="muted" href="${targetHref(r.concurrency_pool)}">(target)</a>` : ''}`
          + (r.configured === false ? ' <span class="muted" title="made on the fly for its tasks (not configured); listed while it has work">(on the fly)</span>' : '') },
        { label: 'Usage', render: r => { const lim = r.pool_limit ?? r.max_workers;
          return `<div style="display:flex;gap:8px;align-items:center"><div class="bar-fill"><div style="width:${Math.min(100, 100 * r.workers / Math.max(1, lim))}%"></div></div>${r.workers}/${lim}${r.limit_overridden ? ` <span class="muted" title="set for now, until the orchestrator restarts">(set; ${r.configured === false ? 'default' : 'configured'} ${r.max_workers})</span>` : ''}</div>`; } },
        { label: 'Pending', cls: 'num', render: r => capped(r.pending_tasks, 10000) },
        { label: '', render: r => can.operate() ? `<button class="small" data-limit="${esc(r.concurrency_pool)}">Set limit</button>` : '' },
      ]));
      $$('[data-limit]').forEach(b => b.onclick = () => poolLimitDialog(pools.find(x => x.concurrency_pool === b.dataset.limit), load));
      keepScroll('#workers', table(workers, [
        { key: 'slot', label: 'Slot', cls: 'num' },
        { label: 'Target', render: r => targetLink(r.target) },
        { label: 'Task', render: r => r.task_id ? `<a href="#/tasks/${r.task_id}">${r.task_id}</a>` : '<span class="muted">idle</span>' },
        { label: 'Pool', render: r => poolLink(r.concurrency_pool) },
        { key: 'priority', label: 'Prio', cls: 'num' },
        { key: 'running_for_pretty', label: 'Running for' },
        { label: 'Query', cls: 'trunc mono', render: r => `<span title="${esc(r.query)}">${esc(r.query)}</span>` },
      ], { empty: 'No busy workers.' }));
    } catch (e) { $('#targets').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; }
  };
  $('#allw').onchange = load;
  await load();
  every(2000, load);
}

/* ---------- orchestrator settings */

async function pageServerSettings() {
  app().innerHTML = head('Settings', `${refreshToggle()}${can.admin() ? '<a class="btn primary" href="#/config">Edit configuration</a>' : ''}`) + `
    <div class="card settings-card"><h2>Orchestrator settings</h2><div id="control"></div></div>`;
  bindRefreshToggle();
  const load = async () => {
    try {
      const control = await api.get('control');
      const c = control[0] || {};
      $('#control').innerHTML = `<dl class="kv">
        ${['workers', 'idle_sleep', 'default_timeout', 'task_keep_duration', 'light_maintenance_sleep', 'heavy_maintenance_sleep', 'self_target', 'self_connection_string', 'self_concurrency', 'default_concurrency_pool_workers', 'synchronous_commit', 'debug_log']
          .map(k => { const v = k === 'synchronous_commit' && c[k] == null ? 'inherited from the server' : (c[k] ?? '');
            return `<dt>${esc(k)}</dt><dd class="${k.includes('connection') ? 'mono' : ''}" title="${esc(v)}">${esc(v)}</dd>`; }).join('')}
        <dt>loop routines</dt><dd class="mono">${esc((c.loop_routines || []).join(', '))}</dd>
        <dt>last maintenance</dt><dd>light ${timeCell(c.last_light_maintenance)}, heavy ${timeCell(c.last_heavy_maintenance)}</dd>
      </dl>${can.admin() ? `<div style="margin-top:10px"><button class="small" id="dbg">${c.debug_log ? 'Disable' : 'Enable'} debug log</button></div>` : ''}`;
      if ($('#dbg')) $('#dbg').onclick = () => act(() => api.rpc('set_debug_log', { _enabled: !c.debug_log }), 'Updated', load);
    } catch (e) { $('#control').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; }
  };
  await load();
  every(5000, load);
}

const CONTROL_FIELDS = [
  ['workers', 'number', 'Max concurrent connections across all targets'],
  ['idle_sleep', 'number', 'Seconds to sleep when idle'],
  ['default_timeout', 'text', 'Default task timeout (interval)'],
  ['task_keep_duration', 'text', 'How long finished tasks are kept (interval)'],
  ['light_maintenance_sleep', 'text', 'Light maintenance interval'],
  ['heavy_maintenance_sleep', 'text', 'Heavy maintenance interval'],
  ['self_connection_string', 'text', 'Connection string the orchestrator uses to reach itself'],
  ['self_concurrency', 'number', 'Workers reserved for internal tasks'],
  ['default_concurrency_pool_workers', 'number', 'Default max workers for ad-hoc pools'],
  ['synchronous_commit', 'select', 'Commit durability of the orchestrator session (applied when it starts)',
    [['', 'inherit from the server'], ['off', 'off'], ['local', 'local'], ['on', 'on'], ['remote_write', 'remote_write'], ['remote_apply', 'remote_apply']]],
];

async function pageConfig() {
  if (!can.admin()) { app().innerHTML = head('Configuration') + errorBox(new Error('Requires the pgflow_admin role.')); return; }
  let cfg;
  try { cfg = await api.rpcGet('async_config'); } catch (e) { app().innerHTML = head('Configuration') + errorBox(e); return; }
  const original = new Set((cfg.targets || []).map(t => t.target));

  app().innerHTML = head('Async configuration', '<button class="primary" id="save">Save</button>', '<a href="#/targets">Targets &amp; pools</a>') + `
    <div class="notice">This replaces the whole async configuration (async.configure). Targets or pools removed here are deleted, and <b>deleting a target also deletes its task history</b>. Targets used by flow nodes cannot be removed.</div>
    <div class="card"><h2>Orchestrator</h2><div class="grid two" id="control"></div></div>
    <div class="card"><h2>Targets<span class="grow"></span><button class="small" id="addt">Add target</button></h2><div id="targets"></div></div>
    <div class="card"><h2>Extra concurrency pools<span class="grow"></span><button class="small" id="addp">Add pool</button></h2>
      <div class="muted" style="margin-bottom:8px;font-size:12.5px">Every target already has a pool of the same name. Add pools here to throttle groups of tasks across targets.</div><div id="pools"></div></div>
    <div class="card"><h2>JSON preview</h2><pre id="preview"></pre></div>`;

  $('#control').innerHTML = CONTROL_FIELDS.map(([k, type, help, options]) => `
    <label class="field" style="display:flex;flex-direction:column;gap:3px"><span class="muted" style="font-size:12px">${esc(k)} - ${esc(help)}</span>
    ${type === 'select'
      ? `<select data-c="${k}">${options.map(([v, l]) => `<option value="${esc(v)}"${(cfg.control[k] ?? '') === v ? ' selected' : ''}>${esc(l)}</option>`).join('')}</select>`
      : `<input data-c="${k}" type="${type}" ${type === 'number' ? 'step="any"' : ''} value="${esc(cfg.control[k] ?? '')}">`}</label>`).join('');

  const targetRow = t => `<tr>
    <td><input data-f="target" value="${esc(t.target || '')}" style="width:140px" ${original.has(t.target) ? 'readonly title="rename not supported"' : ''}></td>
    <td><input data-f="connection_string" value="${esc(t.connection_string || '')}" style="width:100%;min-width:260px" class="mono"></td>
    <td><input data-f="max_concurrency" type="number" value="${esc(t.max_concurrency ?? 8)}" style="width:70px"></td>
    <td><input data-f="default_timeout" value="${esc(t.default_timeout || '')}" style="width:100px" placeholder="interval"></td>
    <td style="text-align:center"><input data-f="asynchronous_finish" type="checkbox" ${t.asynchronous_finish ? 'checked' : ''}></td>
    <td style="text-align:center"><input data-f="concurrency_track_yielded" type="checkbox" ${t.concurrency_track_yielded ? 'checked' : ''}></td>
    <td>${t.target === 'SELF' ? '<span class="muted" title="created by async.main(); kept automatically">built-in</span>' : '<button class="small danger" data-del>Remove</button>'}</td></tr>`;
  const poolRow = p => `<tr><td><input data-f="concurrency_pool" value="${esc(p.concurrency_pool || '')}"></td>
    <td><input data-f="max_workers" type="number" value="${esc(p.max_workers ?? 4)}" style="width:80px"></td>
    <td><button class="small danger" data-del>Remove</button></td></tr>`;

  $('#targets').innerHTML = `<div class="table-wrap"><table class="data"><thead><tr><th>Target</th><th>Connection string</th><th>Max</th><th>Timeout</th><th>Async finish</th><th>Track yielded</th><th></th></tr></thead><tbody>${cfg.targets.map(targetRow).join('')}</tbody></table></div>`;
  $('#pools').innerHTML = `<div class="table-wrap"><table class="data"><thead><tr><th>Pool</th><th>Max workers</th><th></th></tr></thead><tbody>${cfg.concurrency_pools.map(poolRow).join('')}</tbody></table></div>`;

  const collect = () => {
    const control = {};
    $$('[data-c]').forEach(i => {
      /* a select's empty choice means null (e.g. inherit synchronous_commit) */
      if (i.tagName === 'SELECT') { control[i.dataset.c] = i.value === '' ? null : i.value; return; }
      if (i.value === '') return;
      control[i.dataset.c] = i.type === 'number' ? Number(i.value) : i.value;
    });
    const rows = (sel) => $$(sel + ' tbody tr').map(tr => {
      const o = {};
      $$('[data-f]', tr).forEach(i => {
        if (i.type === 'checkbox') o[i.dataset.f] = i.checked;
        else if (i.value !== '') o[i.dataset.f] = i.type === 'number' ? Number(i.value) : i.value;
      });
      return o;
    });
    return { control, targets: rows('#targets'), concurrency_pools: rows('#pools') };
  };
  const refreshPreview = () => { $('#preview').textContent = json(collect()); };
  const bindDel = () => $$('[data-del]').forEach(b => b.onclick = () => { b.closest('tr').remove(); refreshPreview(); });
  app().oninput = refreshPreview;
  $('#addt').onclick = () => { $('#targets tbody').insertAdjacentHTML('beforeend', targetRow({})); bindDel(); refreshPreview(); };
  $('#addp').onclick = () => { $('#pools tbody').insertAdjacentHTML('beforeend', poolRow({})); bindDel(); refreshPreview(); };
  bindDel();
  refreshPreview();

  $('#save').onclick = () => {
    const next = collect();
    if (next.targets.some(t => !t.target || !t.connection_string)) { toast('Every target needs a name and a connection string', true); return; }
    const removed = [...original].filter(t => !next.targets.some(n => n.target === t));
    confirmDialog('Apply configuration',
      removed.length ? `The following targets will be <b>deleted along with their task history</b>: ${removed.map(esc).join(', ')}. Continue?` : 'Apply this configuration?',
      'Apply', async () => { await api.rpc('configure_async', { _configuration: next }); toast('Configuration applied'); location.hash = '#/targets'; },
      removed.length > 0);
  };
}

/* ---------- server log */

async function pageLog() {
  app().innerHTML = head('Server log', `<label class="refresh"><input type="checkbox" id="follow" checked> follow</label>
    <label class="refresh"><input type="checkbox" id="hidetiming" checked> hide timing lines</label>
    <input id="grep" placeholder="filter (substring)" style="width:200px"><button id="clear">Clear</button>`) + '<div class="log" id="log"></div>';
  let lastId = null;
  const logEl = $('#log');
  const append = rows => {
    const hide = $('#hidetiming').checked;
    const html = rows.filter(r => !(hide && /^tasks\/sec:/.test(r.message)))
      .map(r => `<div class="${esc(r.level)}"><span class="t">${esc(fmtTime(r.happened))}</span><span class="t">${esc(r.level)}</span>${esc(r.message)}</div>`).join('');
    const atBottom = logEl.scrollTop + logEl.clientHeight >= logEl.scrollHeight - 30;
    logEl.insertAdjacentHTML('beforeend', html);
    while (logEl.children.length > 3000) logEl.firstChild.remove();
    if (atBottom || $('#follow').checked) logEl.scrollTop = logEl.scrollHeight;
  };
  const poll = async () => {
    try {
      const rows = await api.rpcGet('tail_log', { _after_id: lastId, _grep: $('#grep').value || undefined, _limit: 1000 });
      if (rows.length) { lastId = rows[rows.length - 1].id; append(rows); }
    } catch (e) { toast(e.message, true); }
  };
  const reset = async () => {
    logEl.innerHTML = '';
    const grep = $('#grep').value;
    /* seed with the last 300 matching lines */
    const params = { order: 'id.desc', limit: 300 };
    if (grep) params.message = `ilike.*${grep}*`;
    try {
      const rows = (await api.get('server_log', params)).reverse();
      lastId = rows.length ? rows[rows.length - 1].id : null;
      if (lastId === null) {
        const last = await api.get('server_log', { order: 'id.desc', limit: 1, select: 'id' });
        lastId = last.length ? last[0].id : 0;
      }
      append(rows);
    } catch (e) { logEl.innerHTML = `<div class="ERROR">${esc(e.message)}</div>`; }
  };
  let t;
  $('#grep').oninput = () => { clearTimeout(t); t = setTimeout(reset, 400); };
  $('#hidetiming').onchange = reset;
  $('#clear').onclick = () => { logEl.innerHTML = ''; };
  await reset();
  every(1000, () => { if ($('#follow') && $('#follow').checked) return poll(); });
}

/* ---------- settings */

async function pageSettings() {
  app().innerHTML = head('Connection') + `
    <div class="card" style="max-width:760px">
      <label class="field" style="display:flex;flex-direction:column;gap:4px;margin-bottom:12px"><span class="muted">PostgREST URL</span><input id="s-api" value="${esc(settings.api)}"></label>
      <label class="field" style="display:flex;flex-direction:column;gap:4px;margin-bottom:12px"><span class="muted">Access token (JWT). Generate one with <code>scripts/make_token.py</code>; leave empty if your proxy injects it.</span>
        <textarea id="s-token" rows="4">${esc(settings.token)}</textarea></label>
      <div class="actions"><button class="primary" id="s-save">Save &amp; test</button><button id="s-clear">Sign out</button><button id="s-reset" title="use ${esc(DEFAULT_API)}">Reset URL to default</button></div>
      <div id="s-result" style="margin-top:14px"></div>
    </div>`;
  const show = () => {
    const w = state.who;
    $('#s-result').innerHTML = w
      ? `<dl class="kv"><dt>Role</dt><dd>${esc(w.role)}${w.anonymous ? ' (no token)' : ''}</dd><dt>Database</dt><dd>${esc(w.database)}</dd>
         <dt>Permissions</dt><dd>${[w.can_view && 'view', w.can_operate && 'operate', w.can_admin && 'admin'].filter(Boolean).join(', ') || '<span class="err-text">none - supply a token</span>'}</dd></dl>
         ${w.anonymous && w.can_view ? `<div class="muted" style="margin-top:8px">This console allows ${w.can_operate ? 'viewing and operating' : 'viewing'} without a token. Paste a token above for ${w.can_operate ? 'admin' : 'more'} access.</div>` : ''}`
      : `<span class="err-text">${state.whoError && state.whoError.status === 401
        ? 'The token was rejected: ' + esc(state.whoError.message)
        : `Cannot reach the API at <code>${esc(settings.api)}</code>` + (state.whoError ? ': ' + esc(state.whoError.message) : '.')}</span>`;
  };
  show();
  $('#s-save').onclick = async () => {
    settings.api = $('#s-api').value.trim();
    settings.token = $('#s-token').value.trim();
    await loadWho();
    show();
    if (can.view()) toast('Connected');
  };
  $('#s-reset').onclick = async () => {
    localStorage.removeItem('pgflow.api');
    $('#s-api').value = settings.api;
    await loadWho();
    show();
  };
  $('#s-clear').onclick = async () => { settings.token = ''; $('#s-token').value = ''; await loadWho(); show(); };
}

/* ---------- nodes */

/* A node's routines, picked as pgflow picks them (flow_routine_refs() in
 * pgflow_api.sql): the node routine, unless the node is empty or runs a
 * flow; the step routine, when the node has steps to call it with.  '' is
 * pgflow's "no work here".
 */
function nodeRoutines(n) {
  const node = n.empty || n.node_to_flow ? null : (n.node_routine ?? n.routine ?? n.node);
  const step = n.step_routine != null || (n.node_routine != null && n.routine != null) || n.static_steps > 0
    ? (n.step_routine ?? n.routine ?? n.node) : null;
  return { node, step };
}

/* median and 90th percentile of a list of seconds, as "8.2s (90% within
 * 14s)" */
function typicalTime(secs) {
  if (!secs.length) return '-';
  const s = [...secs].sort((a, b) => a - b);
  const at = p => s[Math.min(s.length - 1, Math.floor(p * s.length))];
  const f = v => v < 60 ? `${v.toFixed(v < 10 ? 1 : 0)}s` : v < 3600 ? `${(v / 60).toFixed(1)}m` : `${(v / 3600).toFixed(1)}h`;
  return s.length < 5 ? f(at(0.5)) : `${f(at(0.5))} (90% within ${f(at(0.9))})`;
}

/* A node: its configuration (the same in every flow it's in), its static
 * steps, its routines, and how it did in its last runs.  Its tasks are on
 * the run page, a run at a time (each run row opens the run with the node
 * picked).
 */
const NODE_STEP_ROWS = 1000;

async function pageNode(name, query) {
  let rows, steps;
  try {
    [rows, steps] = await Promise.all([
      api.get('flow_config_nodes', { node: 'eq.' + name, order: 'flow' }),
      api.get('node_steps', { node: 'eq.' + name, limit: NODE_STEP_ROWS + 1 }),
    ]);
  } catch (e) { app().innerHTML = head(name) + errorBox(e); return; }
  if (!rows.length) { app().innerHTML = head(name, '', '<a href="#/flows">Flows</a>') + errorBox(new Error('Node not found in any flow')); return; }
  const n = rows[0];
  const flows = rows.map(r => r.flow);
  const r = nodeRoutines(n);
  const flowLink = f => `<a href="#/flows/${encodeURIComponent(f)}">${esc(f)}</a>`;
  const routineText = v => v === '' ? noRoutine(v === r.node ? 'the node' : 'its steps', n.static_steps) : `<span class="mono">${esc(v)}</span>`;

  const options = [n.empty && 'empty', n.synchronous && 'synchronous', !n.all_steps_must_complete && 'steps may fail',
    n.priority !== null && `priority ${n.priority}`, n.track_yielded && n.track_yielded !== 'steps' && `track yielded: ${n.track_yielded}`]
    .filter(Boolean).map(esc).join(', ');
  const timeouts = [n.node_timeout && `node ${n.node_timeout}`, n.step_timeout && `step ${n.step_timeout}`].filter(Boolean).map(esc).join(', ');
  const shownSteps = steps.slice(0, NODE_STEP_ROWS);

  /* fit layout: tiles on top; configuration over a recent runs / static
     steps panel on the left, code down the right; long content scrolls
     inside its own panel */
  app().classList.add('fit');
  app().innerHTML = head(name, refreshToggle(), `<a href="#/flows">Flows</a>${flows.length === 1 ? ` / ${flowLink(flows[0])}` : ''}`) + `
    <div class="node-grid fit-body">
      <div id="node-tiles" class="tiles fit-tiles"></div>
      <div class="card fill node-cfg"><h2>Configuration</h2><div class="scroll"><dl class="kv">
        <dt>Target</dt><dd>${n.target ? targetLink(n.target) : '<span class="muted">none: runs in the orchestrator\'s database</span>'}</dd>
        <dt>${flows.length === 1 ? 'Flow' : 'Flows'}</dt><dd>${rows.map(x => flowLink(x.flow) + (x.terminate_on_failure ? ' <span class="muted">(a failure ends the run)</span>' : '')).join(', ')}</dd>
        ${n.node_to_flow ? `<dt>Runs flow</dt><dd>${flowLink(n.node_to_flow)}</dd>` : ''}
        ${n.steps_to_flow ? `<dt>Steps run flow</dt><dd>${flowLink(n.steps_to_flow)}</dd>` : ''}
        ${r.node != null ? `<dt>Routine</dt><dd>${routineText(r.node)}</dd>` : ''}
        ${r.step != null ? `<dt>Step routine</dt><dd>${routineText(r.step)}</dd>` : ''}
        <dt>Static steps</dt><dd>${n.static_steps ? `<a href="#" id="to-steps">${n.static_steps}</a>` : '0'}</dd>
        ${options ? `<dt>Options</dt><dd>${options}</dd>` : ''}
        ${timeouts ? `<dt>Timeouts</dt><dd>${timeouts}</dd>` : ''}
      </dl></div></div>
      <div class="card fill node-tabs" id="steps"><h2><span class="tabs">
          <button data-tab="runs" class="on" title="a run opens with this node picked, showing its tasks">Recent runs<span class="n" id="n-runs"></span></button>
          <button data-tab="steps">Static steps<span class="n">${n.static_steps}${steps.length > NODE_STEP_ROWS ? ` (first ${NODE_STEP_ROWS.toLocaleString()})` : ''}</span></button></span></h2>
        <div id="node-runs" class="scroll nowrap"></div>
        <div id="node-steps" class="scroll" hidden>${table(shownSteps, [
          { label: '#', cls: 'num', render: s => String(shownSteps.indexOf(s) + 1) },
          { label: 'Arguments', cls: 'mono', render: s => esc(JSON.stringify(s.arguments)) },
        ], { empty: 'No static steps: the node runs its routine once.' })}</div></div>
      <div class="card fill node-code"><h2>Code<span class="grow"></span><select id="code-sel" aria-label="Routine to show" hidden></select></h2>
        <div id="code-meta" class="muted code-meta"></div><pre id="code-src" class="code-src"></pre></div>
    </div>`;
  bindRefreshToggle();
  columnSplitter($('.node-grid'), 'pgflow.split.node');
  const showTab = tab => {
    $$('.node-tabs .tabs button').forEach(b => b.classList.toggle('on', b.dataset.tab === tab));
    $('#node-runs').hidden = tab !== 'runs';
    $('#node-steps').hidden = tab !== 'steps';
  };
  $$('.node-tabs .tabs button').forEach(b => { b.onclick = () => showTab(b.dataset.tab); });
  if ($('#to-steps')) $('#to-steps').onclick = ev => { ev.preventDefault(); showTab('steps'); };

  /* code: the node routine first, unless there is none (or it's ''), then
   * the step routine */
  const code = [r.node && { role: 'node routine', routine: r.node }, r.step && { role: 'step routine', routine: r.step }].filter(Boolean);
  const showCode = i => {
    const c = code[i];
    if (!c) { $('#code-meta').textContent = n.node_to_flow ? 'The node runs a flow; it has no routine of its own.' : 'No routine: the node runs nothing itself.'; return; }
    $('#code-sel').value = String(i);
    $('#code-meta').textContent = c.role;
    if (c.src === undefined) {
      c.src = '-- loading…';
      api.rpcGet('routine_source', { _flow: flows[0], _routine: c.routine })
        .then(x => {
          c.src = x.source || codeNotFound({ routine: c.routine, ...x });
          if (x.found_on && x.found_on !== 'orchestrator') c.meta = ` · source from target ${x.found_on}`;
        })
        .catch(e => { c.src = `-- ${e.message}`; })
        .finally(() => { if ($('#code-sel') && $('#code-sel').value === String(i)) showCode(i); });
    }
    $('#code-meta').textContent = c.role + (c.meta || '');
    $('#code-src').innerHTML = highlightSql(c.src);
  };
  $('#code-sel').innerHTML = code.map((c, i) => `<option value="${i}">${esc(c.role)}: ${esc(c.routine)}</option>`).join('');
  $('#code-sel').hidden = code.length < 2;
  $('#code-sel').onchange = () => showCode(Number($('#code-sel').value));
  showCode(0);

  const loadRuns = async () => {
    let runs;
    try { runs = await api.rpcGet('node_runs', { _node: name, _limit: 20 }); } catch (e) { $('#node-runs').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; return; }
    const done = runs.filter(x => x.status === 'Finished').length;
    const failed = runs.filter(x => x.status === 'Failed').length;
    const secs = runs.filter(x => x.started && x.finished).map(x => (new Date(x.finished) - new Date(x.started)) / 1000);
    const tiles = [
      ['Target', n.target ? targetLink(n.target) : '<span class="muted">none</span>'],
      [flows.length === 1 ? 'Flow' : 'Flows', flows.length === 1 ? flowLink(flows[0]) : String(flows.length)],
      [`Last ${runs.length} runs`, runs.length ? `${done} ok${failed ? ` · <span class="err-text">${failed} failed</span>` : ''}` : '<span class="muted">never run</span>'],
      ['Typical run time', esc(typicalTime(secs))],
    ];
    $('#n-runs').textContent = runs.length;
    $('#node-tiles').innerHTML = tiles.map(([l, v]) => `<div class="tile"><div class="label">${esc(l)}</div><div class="value small">${v}</div></div>`).join('');
    const top = $('#node-runs').scrollTop;
    $('#node-runs').innerHTML = table(runs, [
      { label: 'Run', render: x => `<a href="#/runs/${x.flow_id}?node=${encodeURIComponent(name)}">#${x.flow_id}</a>` },
      ...(flows.length > 1 ? [{ key: 'flow', label: 'Flow' }] : []),
      { label: 'Node status', render: x => badge(x.status) },
      { label: 'Run status', render: x => badge(x.run_status) },
      { label: 'Steps', render: x => x.steps ? `${x.steps_finished}/${x.steps}${x.steps_failed ? ` <span class="err-text">${x.steps_failed} failed</span>` : ''}` : '<span class="muted">-</span>' },
      { label: 'Started', render: x => timeCell(x.started) },
      { key: 'run_time', label: 'Run time' },
    ], { onRow: true, empty: 'Not run yet.' });
    $('#node-runs').scrollTop = top;
    bindRows($('#node-runs'), runs, x => { location.hash = `#/runs/${x.flow_id}?node=${encodeURIComponent(name)}`; });
  };
  await loadRuns();
  if (new URLSearchParams(query).has('steps')) { showTab('steps'); $('#steps').scrollIntoView({ block: 'nearest' }); }
  every(3000, loadRuns);
}

/* ---------- a target */

/* A target: its configuration, its pool, the flow nodes that run on it, and
 * what its workers are running now.  Its task history is on Tasks, filtered
 * to it (linked).
 */
async function pageTarget(name) {
  /* fit layout: tiles on top; configuration over flow nodes | running now */
  app().classList.add('fit');
  app().innerHTML = head(name, `${refreshToggle()}<span class="actions">${can.admin() ? '<button id="test">Test connection</button>' : ''}</span>`,
    '<a href="#/targets">Targets &amp; pools</a>') + `
    <div class="tg-grid fit-body">
      <div id="t-tiles" class="tiles fit-tiles"></div>
      <div class="card fill tg-cfg"><h2>Configuration</h2><div id="t-cfg" class="scroll"></div></div>
      <div class="card fill tg-nodes"><h2>Flow nodes on this target<span class="n muted" id="t-nn"></span></h2><div id="t-nodes" class="scroll capped"></div></div>
      <div class="card fill tg-run"><h2>Running now<span class="grow"></span>
        <a href="#/tasks?target=${encodeURIComponent(name)}">all tasks</a>
        <a href="#/tasks?target=${encodeURIComponent(name)}&amp;failed=1">failed tasks</a></h2>
        <div id="t-workers" class="scroll nowrap"></div></div>
    </div>`;
  bindRefreshToggle();
  if ($('#test')) $('#test').onclick = async () => {
    $('#test').disabled = true;
    const r = await act(() => api.rpc('test_target', { _target: name })).finally(() => { $('#test').disabled = false; });
    toast(`${name}: ${r}`, r !== 'ok');
  };

  /* nodes change rarely: once */
  api.get('flow_config_nodes', { target: 'eq.' + name, select: 'flow,node', order: 'node,flow' }).then(nodes => {
    $('#t-nn').textContent = nodes.length ? ` ${nodes.length}` : '';
    $('#t-nodes').innerHTML = table(nodes, [
      { label: 'Node', render: x => `<a href="${nodeHref(x.node)}">${esc(x.node)}</a>` },
      { label: 'Flow', render: x => `<a href="#/flows/${encodeURIComponent(x.flow)}">${esc(x.flow)}</a>` },
    ], { empty: 'No flow node runs here.' });
  }).catch(e => { $('#t-nodes').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; });

  /* tasks entered: the heavier query, once a minute, not waited for */
  let activity = null, activityAt = 0;
  const loadActivity = () => {
    if (Date.now() - activityAt < 60000) return;
    activityAt = Date.now();
    api.get('target_activity', { target: 'eq.' + name })
      .then(rows => { activity = rows[0] || { tasks_entered_1h: 0, tasks_entered_24h: 0 }; load(); })
      .catch(() => { /* keep the last counts */ });
  };
  const load = async () => {
    try {
      const [targets, pools, workers] = await Promise.all([
        api.get('targets', { target: 'eq.' + name }),
        api.get('concurrency_pools', { concurrency_pool: 'eq.' + name }),
        api.get('workers', { target: 'eq.' + name, task_id: 'not.is.null', order: 'slot' }),
      ]);
      const t = targets[0];
      if (!t) { $('#t-cfg').innerHTML = errorBox(new Error('Target not found')); return; }
      loadActivity();
      const p = pools[0];
      const lim = p ? (p.pool_limit ?? p.max_workers) : t.max_concurrency;
      const tiles = [
        ['Workers', `${p ? p.workers : workers.length} / ${lim}`],
        ['Pending', capped(t.tasks_pending, 10000)],
        ['Running', t.tasks_running], ['Yielded', t.tasks_yielded],
        ['Entered 1h', activity ? Number(activity.tasks_entered_1h).toLocaleString() : '…'],
        ['Entered 24h', activity ? Number(activity.tasks_entered_24h).toLocaleString() : '…'],
      ];
      $('#t-tiles').innerHTML = tiles.map(([l, v]) => `<div class="tile"><div class="label">${esc(l)}</div><div class="value">${esc(v)}</div></div>`).join('');
      $('#t-cfg').innerHTML = `<dl class="kv">
        ${t.is_self_target ? '<dt>Kind</dt><dd>internal: async plumbing, such as delivering finish events</dd>' : t.is_builtin ? '<dt>Kind</dt><dd>built-in: tasks pushed to the orchestrator\'s own database</dd>' : ''}
        <dt>Connection</dt><dd class="mono">${esc(t.connection_string)}</dd>
        <dt>Max concurrency</dt><dd>${esc(t.max_concurrency)}</dd>
        <dt>Pool limit</dt><dd>${p ? `${esc(lim)} <span class="muted">(${poolLink(name)})</span>${p.limit_overridden ? ` <span class="muted">(set until the orchestrator restarts; configured ${esc(p.max_workers)})</span>` : ''}` : esc(t.max_concurrency)}</dd>
        <dt>Asynchronous finish</dt><dd>${t.asynchronous_finish ? 'yes: tasks finish by callback' : 'no'}</dd>
        <dt>Default timeout</dt><dd>${esc(t.default_timeout || '-')}</dd>
        <dt>Track yielded</dt><dd>${t.concurrency_track_yielded ? 'yes: yielded tasks hold a worker slot' : 'no'}</dd>
      </dl>`;
      const top = $('#t-workers').scrollTop;
      $('#t-workers').innerHTML = table(workers, [
        { key: 'slot', label: 'Slot', cls: 'num' },
        { label: 'Task', render: x => `<a href="#/tasks/${x.task_id}">${x.task_id}</a>` },
        { key: 'concurrency_pool', label: 'Pool' },
        { key: 'priority', label: 'Prio', cls: 'num' },
        { key: 'running_for_pretty', label: 'Running for' },
        { label: 'Query', cls: 'trunc mono', render: x => `<span title="${esc(x.query)}">${esc(x.query)}</span>` },
      ], { empty: 'Nothing running on this target.' });
      $('#t-workers').scrollTop = top;
    } catch (e) { $('#t-cfg').innerHTML = `<div class="err-text">${esc(e.message)}</div>`; }
  };
  await load();
  every(2000, load);
}

/* ---------- a concurrency pool */

/* A pool: its limit (and where it comes from), what's running in it, and
 * what waits for it, next to run first.  Pools made on the fly (one per
 * customer, say, from a flow's concurrency group routine) are listed only
 * while they have work.
 */
const POOL_WAITING_ROWS = 50;

async function pagePool(name) {
  /* fit layout: tiles on top; running over waiting, each scrolling inside */
  app().classList.add('fit');
  app().innerHTML = head(name, `${refreshToggle()}<span id="pool-tags" class="actions pool-tags"></span><span class="actions">${can.operate() ? '<button id="limit" hidden>Set limit</button>' : ''}</span>`,
    '<a href="#/targets">Targets &amp; pools</a>') + `
    <div class="pl-grid fit-body">
      <div><div id="p-tiles" class="tiles fit-tiles"></div><div id="p-about" class="muted" style="margin-top:8px"></div></div>
      <div class="card fill"><h2>Running<span class="n muted" id="p-nrun"></span></h2><div id="p-running" class="scroll nowrap"></div></div>
      <div class="card fill"><h2>Waiting, next to run first<span class="n muted" id="p-nwait"></span></h2><div id="p-waiting" class="scroll nowrap"></div></div>
    </div>`;
  bindRefreshToggle();

  let pool = null;
  if ($('#limit')) $('#limit').onclick = () => { if (pool) poolLimitDialog(pool, load); };
  const flowCell = x => x.flow_id ? `<a href="#/runs/${x.flow_id}?node=${encodeURIComponent(x.node || '')}">#${x.flow_id}</a> <span class="muted">${esc(x.node || '')}</span>` : '';
  const queryCell = x => `<span title="${esc(x.query)}">${esc(x.query)}</span>`;
  const since = ts => ts ? esc(ago(ts).replace(' ago', '')) : '';

  const load = async () => {
    try {
      const [pools, tasks] = await Promise.all([
        api.get('concurrency_pools', { concurrency_pool: 'eq.' + name }),
        api.rpcGet('pool_tasks', { _pool: name, _limit: POOL_WAITING_ROWS }),
      ]);
      pool = pools[0] || null;
      if (!pool) {
        $('#p-tiles').innerHTML = '';
        $('#pool-tags').innerHTML = '';
        $('#p-about').innerHTML = 'This pool has no work now. Pools made on the fly are listed only while they have work.';
        $('#p-running').innerHTML = $('#p-waiting').innerHTML = '<div class="empty">Nothing.</div>';
        if ($('#limit')) $('#limit').hidden = true;
        return;
      }
      if ($('#limit')) $('#limit').hidden = false;
      const running = tasks.filter(x => x.kind === 'running');
      const waiting = tasks.filter(x => x.kind === 'waiting');
      const lim = pool.pool_limit ?? pool.max_workers;
      const atLimit = pool.pending_tasks > 0 && pool.workers >= lim;
      const targets = [...new Set(tasks.map(x => x.target))];
      if (pool.is_target_pool && !targets.includes(name)) targets.unshift(name);

      $('#pool-tags').innerHTML = (pool.is_target_pool ? `<span class="muted">pool of target ${targetLink(name)}</span>`
        : pool.configured === false ? '<span class="muted">made on the fly</span>' : '<span class="muted">configured</span>')
        + (atLimit ? badge('at its limit', 'warn') : '');
      const pct = Math.min(100, 100 * pool.workers / Math.max(1, lim));
      const tiles = [
        ['Workers', `${pool.workers} / ${esc(lim)}<div class="bar-fill" style="margin-top:6px"><div style="width:${pct}%"></div></div>`],
        ['Waiting', esc(capped(pool.pending_tasks, 10000))],
        ['Next in line waited', waiting.length ? since(waiting[0].entered) : '-'],
        [targets.length === 1 ? 'Target' : 'Targets', targets.length ? targets.map(targetLink).join(', ') : '<span class="muted">-</span>'],
      ];
      $('#p-tiles').innerHTML = tiles.map(([l, v]) => `<div class="tile"><div class="label">${esc(l)}</div><div class="value small">${v}</div></div>`).join('');

      /* where the limit comes from; for a pool made on the fly, what made it */
      const source = pool.limit_overridden
        ? `set until the orchestrator restarts (${pool.configured === false ? 'the default' : 'configured'} is ${esc(pool.max_workers)})`
        : pool.configured === false ? 'the default, default_concurrency_pool_workers' : 'configured';
      const makers = [...new Map(tasks.filter(x => x.concurrency_group_routine).map(x => [x.flow, x.concurrency_group_routine])).entries()];
      $('#p-about').innerHTML = `Limit ${esc(lim)}: ${source}.`
        + (pool.configured === false && !pool.is_target_pool && makers.length
          ? ` Made by ${makers.map(([f, r]) => `<span class="mono">${esc(r)}</span>, the concurrency group routine of <a href="#/flows/${encodeURIComponent(f)}">${esc(f)}</a>`).join('; ')}.` : '');

      $('#p-nrun').textContent = running.length ? ` ${running.length}` : '';
      const tops = [$('#p-running').scrollTop, $('#p-waiting').scrollTop];
      $('#p-running').innerHTML = table(running, [
        { label: 'Task', render: x => `<a href="#/tasks/${x.task_id}">${x.task_id}</a>` },
        { label: 'Target', render: x => targetLink(x.target) },
        { label: 'Flow', render: flowCell },
        { label: 'Running for', render: x => since(x.consumed) },
        { label: 'Query', cls: 'trunc mono', render: queryCell },
      ], { empty: 'Nothing running in this pool.' });
      $('#p-nwait').textContent = waiting.length ? ` ${capped(pool.pending_tasks, 10000)}${pool.pending_tasks > waiting.length ? `, first ${waiting.length} shown` : ''}` : '';
      $('#p-waiting').innerHTML = table(waiting, [
        { label: 'Task', render: x => `<a href="#/tasks/${x.task_id}">${x.task_id}</a>` },
        { label: 'Prio', cls: 'num', render: prioCell },
        { label: 'Target', render: x => targetLink(x.target) },
        { label: 'Flow', render: flowCell },
        { label: 'Waiting', render: x => since(x.entered) },
        { label: 'Query', cls: 'trunc mono', render: queryCell },
      ], { empty: 'Nothing waiting for this pool.' });
      [$('#p-running').scrollTop, $('#p-waiting').scrollTop] = tops;
    } catch (e) { $('#p-about').innerHTML = `<span class="err-text">${esc(e.message)}</span>`; }
  };
  await load();
  every(2000, load);
}

/* ---------------------------------------------------------------- router */

const routes = [
  [/^#\/dashboard$/, () => pageDashboard(), 'dashboard'],
  [/^#\/runs(?:\?(.*))?$/, m => pageRuns(m[1] || ''), 'runs'],
  [/^#\/runs\/(\d+)(?:\?node=([^&]*))?$/, m => pageRun(Number(m[1]), m[2] ? decodeURIComponent(m[2]) : null), 'runs'],
  [/^#\/flows$/, () => pageFlows(), 'flows'],
  [/^#\/flows-new$/, () => pageFlowEdit(null), 'flows'],
  [/^#\/flows\/([^/]+)\/edit$/, m => pageFlowEdit(decodeURIComponent(m[1])), 'flows'],
  [/^#\/flows\/([^/]+)$/, m => pageFlow(decodeURIComponent(m[1])), 'flows'],
  [/^#\/tasks(?:\?(.*))?$/, m => pageTasks(m[1] || ''), 'tasks'],
  [/^#\/tasks\/(\d+)$/, m => pageTask(Number(m[1])), 'tasks'],
  [/^#\/targets$/, () => pageTargets(), 'targets'],
  [/^#\/targets\/([^/?]+)$/, m => pageTarget(decodeURIComponent(m[1])), 'targets'],
  [/^#\/pools\/([^/?]+)$/, m => pagePool(decodeURIComponent(m[1])), 'targets'],
  [/^#\/nodes\/([^/?]+)(?:\?(.*))?$/, m => pageNode(decodeURIComponent(m[1]), m[2] || ''), 'flows'],
  [/^#\/config$/, () => pageConfig(), 'targets'],
  [/^#\/server-settings$/, () => pageServerSettings(), 'server-settings'],
  [/^#\/log$/, () => pageLog(), 'log'],
  [/^#\/settings$/, () => pageSettings(), 'settings'],
];

async function route() {
  const page = ++state.page;
  clearTimers();
  app().oninput = null;
  app().classList.remove('fit');
  const dlg = $('#modal');
  if (dlg.open) dlg.close();
  let hash = location.hash || '#/dashboard';
  if (!can.view() && hash !== '#/settings') hash = '#/settings';
  for (const [re, fn, nav] of routes) {
    const m = hash.match(re);
    if (m) {
      $$('nav.side a').forEach(a => a.classList.toggle('active', a.dataset.nav === nav));
      app().innerHTML = '<div class="muted">Loading...</div>';
      try { await fn(m); } catch (e) { if (page === state.page) app().innerHTML = errorBox(e); }
      return;
    }
  }
  location.hash = '#/dashboard';
}

window.addEventListener('hashchange', route);
(async () => {
  const p = new URLSearchParams(location.search);
  if (p.get('api')) settings.api = p.get('api');
  await loadWho();
  route();
})();
