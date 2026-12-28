'use strict';
// Compute wall: one screen of live devices and active eval lanes (ticket 1242).
// Reads the same /api/state stream and /api/evals as the dashboard. Text only via textContent.
const $ = id => document.getElementById(id);
const NAMES = {'obelisk-services/gpu-0': 'Obelisk', 'claude-services-slice/gpu-0': 'Slice', 'wafer-services/gpu-metal': 'Wafer'};
const LIVE_S = 3600;
let state = null, evals = null, loading = false;

function el(tag, text, cls) { const e = document.createElement(tag); if (text != null) e.textContent = text; if (cls) e.className = cls; return e; }
function ago(seconds) {
  if (seconds == null || !isFinite(seconds)) return 'unknown';
  const s = Math.max(0, Math.round(seconds));
  if (s < 90) return s + 's'; if (s < 5400) return Math.round(s / 60) + 'm';
  if (s < 172800) return Math.round(s / 3600) + 'h'; return Math.round(s / 86400) + 'd';
}
function ts(iso) { const t = Date.parse(iso || ''); return isNaN(t) ? null : t / 1000; }
function gb(mb) { return mb == null ? '?' : (mb / 1024).toFixed(1); }
function who(l) { return [l.service_id || l.agent_id || 'unknown', l.model].filter(Boolean).join(' · '); }
// An exclusive lease carries no memory_mb: it reserves the whole device. A sized lease with no size is unknown, never zero.
function size(l) { return l.exclusive ? 'whole device' : l.memory_mb != null ? `${gb(l.memory_mb)} GB` : 'size unknown'; }
function row(label, value, cls) { const r = el('div', null, 'row'); r.append(el('span', label)); r.append(el('b', value, cls)); return r; }

function executionsFor(resource) {
  const sources = Object.entries(state.sources || {}).filter(([key, src]) =>
    key.startsWith('queue:') && src.queue_kind === 'model' && src.resource_ids?.includes(resource));
  if (!sources.length) return null;
  const rows = [];
  for (const [, src] of sources) {
    const queue = state.current.queues?.[src.source_id];
    if (!src.ok || !(state.now - src.checked < 90) || !queue?.executions) return null;
    rows.push(...Object.values(queue.executions).filter(x => x.resource_id === resource));
  }
  return rows;
}
// A model-service reader reports turns: one row per turn, with its call count. Journal rows carry no turn.
function turnText(x) {
  if (x.turn == null) return '';
  return [`turn ${x.turn}`, x.calls == null ? null : `${x.calls} call${x.calls === 1 ? '' : 's'}`,
    x.delivered == null ? null : x.calls_seen < x.calls ? `${x.delivered} of last ${x.calls_seen} delivered` : `${x.delivered} delivered`,
    x.purpose && x.purpose !== 'foreground' ? x.purpose : null,
    x.lease_id ? 'lease ' + String(x.lease_id).slice(-6) : null].filter(Boolean).join(' · ');
}
function sinceCall(x, now) { return x.latest_accepted == null ? '' : ' · last call ' + ago(now - x.latest_accepted); }
function hostFor(resource) {
  const hosts = state?.current?.hosts || {};
  return Object.values(hosts).find(h => (h.resource_ids || []).includes(resource));
}

function renderDevices() {
  const now = state.now, box = $('devices');
  const resources = Object.values(state.current?.resources || {})
    .filter(r => now - (ts(r.last_stats) || 0) < LIVE_S)
    .sort((a, b) => (NAMES[a.id] || a.id).localeCompare(NAMES[b.id] || b.id));
  box.replaceChildren(...resources.map(r => {
    const card = el('div', null, 'card'), u = r.utilisation || {};
    const h = el('h3', NAMES[r.id] || r.device_id || r.id); h.append(el('small', r.id)); card.append(h);
    const pct = u.memory_total_mb ? Math.round(100 * u.memory_used_mb / u.memory_total_mb) : null;
    card.append(row('Memory', pct == null ? 'unknown' : `${gb(u.memory_used_mb)} / ${gb(u.memory_total_mb)} GB · ${pct}%`, pct > 90 ? 'bad' : pct > 75 ? 'warn' : ''));
    const bar = el('div', null, 'bar'), fill = el('i'); fill.style.width = (pct || 0) + '%'; bar.append(fill); card.append(bar);
    if (u.compute_pct != null) card.append(row('Compute', Math.round(u.compute_pct) + '%'));
    const host = hostFor(r.id);
    if (host) {
      const swap = /used = ([0-9.]+[KMGT]?)/.exec(host.swap || '');
      const pressure = host.pressure === '1' ? 'normal' : host.pressure === '2' ? 'warning' : host.pressure === '4' ? 'critical' : 'unknown';
      card.append(row('Pressure · swap', `${pressure} · ${swap ? swap[1] : '?'}`, pressure === 'normal' ? 'ok' : pressure === 'unknown' ? '' : 'bad'));
    }
    const ex = executionsFor(r.id), running = (ex || []).filter(x => x.state === 'running'), queued = (ex || []).filter(x => x.state === 'queued');
    card.append(row('Gateway calls', ex === null ? 'unknown · journal unavailable' : `${running.length} running · ${queued.length} queued`, running.length ? 'ok' : ''));
    const leases = (r.leases || []).filter(l => l.status === 'active');
    const source = state.sources?.['resource:' + r.id];
    const fresh = source?.ok && now - source.checked < 60;
    card.append(row('Leases held', fresh ? String(leases.length) : 'unknown · registry stale'));
    const list = el('ul');
    for (const l of leases) {
      const li = el('li'); li.append(el('span', `${fresh ? '' : 'last observed · '}${who(l)} · ${size(l)}${l.priority && l.priority !== 'normal' ? ' · ' + l.priority : ''}`));
      li.append(el('span', 'held ' + ago(now - (ts(l.granted_at) || now)))); list.append(li);
    }
    for (const l of r.unsettled || []) {
      const li = el('li');
      li.append(el('span', (fresh ? 'Unsettled' : 'Last observed unsettled') + ' · ' + who(l), 'warn'));
      li.append(el('span', size(l)));
      list.append(li);
    }
    for (const q of (r.queue || [])) {
      const li = el('li'); li.append(el('span', `waiting #${q.position ?? q.queue_position ?? '?'} · ${who(q)} · ${size(q)}${q.priority && q.priority !== 'normal' ? ' · ' + q.priority : ''}`, 'warn'));
      li.append(el('span', ago(now - (ts(q.created_at) || now)))); list.append(li);
    }
    for (const x of running) { const li = el('li'); li.append(el('span', '▶ ' + [x.owner || 'unknown', x.model, turnText(x)].filter(Boolean).join(' · '), 'ok')); li.append(el('span', 'running' + sinceCall(x, now))); list.append(li); }
    for (const x of (ex || []).filter(x => x.state === 'held' || (x.turn != null && x.state === 'uncertain'))) {
      const li = el('li'); li.append(el('span', '⏸ ' + [x.owner || 'unknown', x.model, turnText(x)].filter(Boolean).join(' · '), x.state === 'held' ? '' : 'warn'));
      li.append(el('span', (x.state === 'held' ? 'between calls' : 'state unknown') + sinceCall(x, now))); list.append(li);
    }
    if (queued.length) {
      const counts = Object.create(null);
      for (const x of queued) {
        const key = [x.owner || 'unknown', x.model].filter(Boolean).join(' · ');
        counts[key] = (counts[key] || 0) + 1;
      }
      const li = el('li'); li.append(el('span', 'calls waiting: ' + Object.entries(counts).sort((a, b) => b[1] - a[1]).map(([o, n]) => n > 1 ? `${o} ×${n}` : o).join(', '), 'warn'));
      li.append(el('span', `${queued.length}`)); list.append(li);
    }
    if (!list.childElementCount) list.append(el('li', fresh ? 'No active lease recorded' : 'Registry unavailable'));
    card.append(list);
    card.append(el('div', 'sampled ' + ago(now - ts(r.last_stats)) + ' ago', 'row'));
    return card;
  }));
}

function laneWhen(l) {
  const m = l.measurements || [];
  return Math.max(ts(l.scored_at) || 0, l.observed || 0, ...m.map(x => ts(x.finished_at) || 0));
}
function renderEvals() {
  if (!evals) return;
  const now = Date.now() / 1000, box = $('evals');
  const lanes = (evals.lanes || []).filter(l => !l.planned && !l.parked)
    .sort((a, b) => ((b.executions || []).length - (a.executions || []).length) || (laneWhen(b) - laneWhen(a)));
  box.replaceChildren(...lanes.map(l => {
    const card = el('div', null, 'card'), h = el('h3', l.label); h.append(el('small', l.host || '')); card.append(h);
    const active = (l.executions || []).length;
    if (active) card.append(el('span', `${active} running now`, 'pill run'));
    if (l.scores) {
      const pass = Object.values(l.scores).filter(Boolean).length, done = Object.keys(l.scores).length;
      card.append(row('Score', `${pass} / ${l.total || done}`, 'big'));
      if (done < (l.total || done)) card.append(row('Cases scored', `${done} of ${l.total}`));
    } else if (l.measurements) {
      const list = el('ul');
      for (const m of l.measurements.slice(0, 6)) {
        const li = el('li'); li.append(el('span', `${m.arm}`));
        li.append(el('span', `${m.correct_rows ?? '?'}/96 · ${m.input_tokens ? Math.round(m.input_tokens / 1000) + 'K tok' : ''}`)); list.append(li);
      }
      card.append(list);
    } else if (l.result) {
      card.append(row('Result', l.result.classification || 'recorded'));
    }
    const when = laneWhen(l);
    if (when) card.append(el('div', 'last result ' + ago(now - when) + ' ago', 'row'));
    return card;
  }));
}

// Derived states from /api/wall. An active holder with others waiting is the queue
// working (plain); a silent or unseen holder, or repeated errors, is marked.
function attentionText(a) {
  const where = NAMES[a.resource_id] || a.resource_id;
  if (a.kind === 'call_uncertain') {
    const behind = Object.entries(a.queued_owners || {}).map(([o, n]) => n > 1 ? `${o} ×${n}` : o).join(', ');
    return [`${where} · call uncertain ${a.uncertain_s == null ? '' : 'for ' + ago(a.uncertain_s) + ' '}· ${[a.owner || 'unknown', a.model].filter(Boolean).join(' · ')}`,
      `${a.service_id} can't confirm it ended · ` + (a.queued_behind ? `${a.queued_behind} queued in that service · ${behind}` : 'nothing queued in that service') + ` · call ${String(a.call).slice(0, 8)}`];
  }
  if (a.kind === 'waiting_behind_turn') {
    const who = Object.entries(a.waiting_owners || {}).map(([o, n]) => n > 1 ? `${o} ×${n}` : o).join(', ');
    const head = `${where} · ${a.waiting} waiting, longest ${ago(a.longest_wait_s)} · ${who}`;
    if (!(a.holders || []).length) return [head, a.level === 'attention' ? 'nothing visible is holding the device' : 'holder not visible: this journal lists calls, not held turns'];
    const h = a.holders[0], more = a.holders.length > 1 ? ` +${a.holders.length - 1} more` : '';
    const since = h.last_call_s == null ? null : ago(h.last_call_s);
    const call = h.state === 'running' ? (since ? `this call running ${since}` : 'a call running')
      : (h.state === 'held' ? 'between calls' : 'state unknown') + (since ? ` · last call ${since} ago` : ' · last call unknown');
    return [head, `held by ${[h.owner || 'unknown', h.model].filter(Boolean).join(' · ')}${more} · open ${h.open_at_least ? 'at least ' : ''}${ago(h.open_s)} · ${call}`.replace(' · open unknown', '')];
  }
  const seat = `${a.seat}@${String(a.thread || '').replace('thread-', '')}`;
  if (a.kind === 'turns_ending_in_error') return [seat, `${a.count} turns in a row ended in error, last ${ago(a.last_error_s)} ago`];
  if (a.kind === 'turn_open_no_event') return [seat, `turn open · no event for ${ago(a.quiet_s)}`];
  return [a.kind, ''];
}
function renderAttention() {
  const view = state.attention, box = $('attention'), head = $('attention-head');
  const states = view?.states || [], unknown = [...(view?.judged?.queues_unknown || []), ...(view?.judged?.rails_unknown || [])];
  const undated = Object.entries(view?.judged?.queued_without_time || {});
  const partial = Object.entries(view?.judged?.queues_incomplete || {});
  box.hidden = head.hidden = !states.length && !unknown.length && !undated.length && !partial.length;
  const cards = states.map(a => {
    const card = el('div', null, 'card'), [title, detail] = attentionText(a);
    card.append(el('div', title, a.level === 'attention' ? 'warn' : ''), el('div', detail, 'row'));
    return card;
  });
  if (unknown.length) {
    const card = el('div', null, 'card');
    card.append(el('div', 'Not judged'), el('div', unknown.join(', ') + ' · source not fresh, so nothing is claimed', 'row'));
    cards.push(card);
  }
  if (partial.length) {
    const card = el('div', null, 'card');
    card.append(el('div', 'Incomplete read', 'warn'), el('div', partial.map(([s, n]) => `${s} · not shown by its reader: ${n.calls} open calls · ${n.turns} turn summaries · ${n.images} open image jobs`).join(', '), 'row'));
    cards.push(card);
  }
  if (undated.length) {
    const card = el('div', null, 'card');
    card.append(el('div', 'Queued, wait unknown'), el('div', undated.map(([s, n]) => `${s} ×${n}`).join(', '), 'row'));
    cards.push(card);
  }
  box.replaceChildren(...cards);
}

function render() {
  if (!state) return;
  $('status').textContent = 'updated ' + new Date(state.now * 1000).toLocaleTimeString();
  renderAttention(); renderDevices(); renderEvals();
}
async function loadEvals() {
  try { const r = await fetch('/api/evals', {cache: 'no-store'}); if (r.ok) { evals = await r.json(); renderEvals(); } } catch {}
}
async function connect() {
  if (loading) return;
  loading = true;
  try {
    const r = await fetch('/api/wall', {cache: 'no-store', signal: AbortSignal.timeout(15000)});
    if (r.status === 401) { $('login').hidden = false; $('wall').hidden = true; return; }
    if (!r.ok) throw Error();
    state = await r.json();
    $('login').hidden = true; $('wall').hidden = false;
    render();
    if (!evals) void loadEvals();
  } catch {
    $('status').textContent = 'Refresh failed · retrying · last update ' +
      (state ? new Date(state.now * 1000).toLocaleTimeString() : 'unknown');
  } finally { loading = false; }
}
$('login').addEventListener('submit', async e => {
  e.preventDefault();
  const r = await fetch('/login', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({key: $('key').value})});
  if (r.ok) { $('key').value = ''; connect(); } else $('login-error').textContent = ' Key not accepted';
});
setInterval(connect, 5000);
setInterval(loadEvals, 30000);
connect();
