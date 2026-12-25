'use strict';
// Utilisation: one track per device from retained lease events (samcloud task 1814).
// Reads /api/utilisation only. Text reaches the page through textContent, never HTML.
const $ = id => document.getElementById(id);
const NAMES = {'obelisk-services/gpu-0': 'Obelisk', 'claude-services-slice/gpu-0': 'Slice', 'wafer-services/gpu-metal': 'Wafer'};
const SVG = 'http://www.w3.org/2000/svg';
let data = null, endAt = null, chosen = '', loading = false;

function el(tag, text, cls) { const e = document.createElement(tag); if (text != null) e.textContent = text; if (cls) e.className = cls; return e; }
function svg(tag, attrs) { const e = document.createElementNS(SVG, tag); for (const k in attrs) e.setAttribute(k, attrs[k]); return e; }
function gb(mb) { return mb == null ? '?' : (mb / 1024).toFixed(mb < 10240 ? 1 : 0); }
function clock(t, days) {
  const d = new Date(t * 1000);
  return d.toLocaleString([], days ? {weekday: 'short', hour: '2-digit', minute: '2-digit'} : {hour: '2-digit', minute: '2-digit'});
}
function name(r) { return NAMES[r.resource_id] || r.device_id || r.resource_id; }
function lane(s) { return s.service_id || s.holder || 'unattributed'; }

// The window the controls ask for, in Unix seconds. "Last night" is 18:00 to 08:00
// local time, the most recent one that has started.
function windowFor(choice, now, end) {
  if (choice === 'night') {
    if (end != null) return {start: end - 14 * 3600, end};
    const d = new Date(now * 1000); d.setHours(8, 0, 0, 0);
    let stop = d.getTime() / 1000;
    if (stop - 14 * 3600 > now) stop -= 86400;
    return {start: stop - 14 * 3600, end: stop};
  }
  const hours = Number(choice) || 12, stop = end == null ? now : end;
  return {start: stop - hours * 3600, end: stop};
}
// Peak of the series the scale has to hold when the device's memory is not known.
function scaleFor(r) {
  if (r.memory_total_mb) return r.memory_total_mb;
  let peak = 0;
  for (let i = 0; i < r.reserved.length; i++) peak = Math.max(peak, r.reserved[i] + r.unknown[i]);
  return peak || 1;
}
// A lane's colour comes from its name, so it is the same in every window and on
// every device. Within one track the seven lanes that reserved most keep a colour
// each (a clash moves the smaller lane to the next free one); the rest share grey.
const COLOURS = 7, OTHER = 7;
function hue(text) { let h = 0; for (const c of text) h = (h * 31 + c.charCodeAt(0)) >>> 0; return h % COLOURS; }
function colours(r) {
  const total = s => r.services[s].reduce((a, b) => a + b, 0);
  const ranked = Object.keys(r.services).sort((a, b) => total(b) - total(a) || a.localeCompare(b));
  const map = {}, taken = new Set();
  for (const s of ranked.slice(0, COLOURS)) {
    let c = hue(s); while (taken.has(c)) c = (c + 1) % COLOURS;
    taken.add(c); map[s] = c;
  }
  for (const s of ranked.slice(COLOURS)) map[s] = OTHER;
  return map;
}
function legend(r, only) {
  const map = colours(r), box = el('div', null, 'legend'), named = services(r, only).filter(s => map[s] !== OTHER);
  const rest = services(r, only).filter(s => map[s] === OTHER);
  for (const s of named.sort((a, b) => a.localeCompare(b))) { const item = el('span', s); item.prepend(svgDot(map[s])); box.append(item); }
  if (rest.length) { const item = el('span', rest.length === 1 ? rest[0] : `${rest.length} smaller lanes`); item.prepend(svgDot(OTHER)); box.append(item); }
  return box;
}
function svgDot(n) { const d = svg('svg', {viewBox: '0 0 10 10', class: 'dot'}); d.append(svg('rect', {x: 0, y: 0, width: 10, height: 10, rx: 2, class: 's' + n})); return d; }
function services(r, only) { return Object.keys(r.services).filter(s => !only || s === only); }
// What one bucket of a track means, in words. Unknown is said, never zero.
function bucketText(r, i, range, observed, only) {
  const from = range.start + i * range.bucket_seconds, days = range.end - range.start > 86400;
  const head = clock(from, days) + ' · ';
  if (!observed[i]) return head + 'not observed';
  const parts = services(r, only).filter(s => r.services[s][i] > 0).map(s => `${s} ${gb(r.services[s][i])} GB`);
  if (!only && r.unknown[i] > 0) parts.push(`${gb(r.unknown[i])} GB lease end not observed`);
  if (!only && r.waiting[i]) parts.push(`${r.waiting[i]} waiting`);
  if (!r.reporting[i]) parts.push('host not reporting');
  return head + (parts.length ? parts.join(' · ') : 'no lease held');
}

function drawTrack(r, only) {
  const range = data.range, n = range.buckets, H = 84, W = 1000, w = W / n, top = scaleFor(r);
  const box = svg('svg', {viewBox: `0 0 ${W} ${H}`, preserveAspectRatio: 'none', role: 'img'});
  const map = colours(r);
  for (let i = 0; i < n; i++) {
    if (data.future[i]) continue;
    const x = i * w, g = svg('g', {});
    const title = svg('title', {}); title.textContent = bucketText(r, i, range, data.observed, only); g.append(title);
    g.append(svg('rect', {x, y: 0, width: w, height: H, 'fill-opacity': 0}));
    if (!data.observed[i]) { g.append(svg('rect', {x, y: 0, width: w, height: H, class: 'gap'})); box.append(g); continue; }
    let y = H;
    for (const s of services(r, only)) {
      const h = Math.min(H, r.services[s][i] / top * H); if (h <= 0) continue;
      y -= h; g.append(svg('rect', {x, y: Math.max(0, y), width: w + .3, height: h, class: 's' + map[s]}));
    }
    if (!only && r.unknown[i] > 0) {
      const h = Math.min(y, r.unknown[i] / top * H); g.append(svg('rect', {x, y: y - h, width: w + .3, height: h, class: 'ended-unknown'}));
    }
    if (!only && r.waiting[i]) g.append(svg('rect', {x, y: 0, width: w + .3, height: 3, class: 'waiting'}));
    if (!r.reporting[i]) g.append(svg('rect', {x, y: H - 3, width: w + .3, height: 3, class: 'gap'}));
    box.append(g);
  }
  box.append(svg('rect', {x: 0, y: 0, width: W, height: H, class: 'frame'}));
  return box;
}
function summary(r) {
  let held = 0, seen = 0, peak = 0;
  for (let i = 0; i < r.reserved.length; i++) {
    if (!data.observed[i] || data.future[i]) continue;
    seen++; if (r.reserved[i] > 0) held++; peak = Math.max(peak, r.reserved[i]);
  }
  if (!seen) return 'not observed in this window';
  const share = Math.round(100 * held / seen);
  return `a lease held ${share}% of observed time · peak ${gb(peak)} GB` + (r.memory_total_mb ? ` of ${gb(r.memory_total_mb)} GB` : ' · device memory unknown');
}
function axis() {
  const range = data.range, days = range.end - range.start > 86400, a = el('div', null, 'axis');
  for (let k = 0; k <= 4; k++) a.append(el('span', clock(range.start + (range.end - range.start) * k / 4, days)));
  return a;
}
function drawLane(r, service) {
  const range = data.range, W = 1000, H = 22, span = range.end - range.start, box = svg('svg', {viewBox: `0 0 ${W} ${H}`, preserveAspectRatio: 'none', role: 'img'});
  const now = Math.min(range.end, range.now), at = t => (Math.max(range.start, Math.min(range.end, t)) - range.start) / span * W;
  for (const s of r.spans.filter(s => lane(s) === service)) {
    const size = s.memory_mb == null ? 'size unknown' : gb(s.memory_mb) + ' GB', label = [s.model, size, s.holder && s.holder !== service ? s.holder : null, s.lease_id.slice(-6)].filter(Boolean).join(' · ');
    if (s.queued != null) {
      const to = s.start != null ? s.start : s.end != null ? s.end : s.seen;
      if (to > range.start && s.queued < range.end) { const q = svg('rect', {x: at(s.queued), y: 2, width: Math.max(1, at(to) - at(s.queued)), height: 4, class: 'waiting'}); const t = svg('title', {}); t.textContent = `waiting · ${label} · from ${clock(s.queued, true)}`; q.append(t); box.append(q); }
    }
    if (s.start == null) continue;
    const heldTo = s.end != null ? s.end : s.open ? now : s.seen;
    if (heldTo > range.start && s.start < range.end) {
      const b = svg('rect', {x: at(s.start), y: 7, width: Math.max(1, at(heldTo) - at(s.start)), height: 13, class: 'held'});
      const t = svg('title', {}); t.textContent = `${label} · ${clock(s.start, true)} to ${s.end != null ? clock(s.end, true) + ' · ' + s.state : s.open ? 'now · still held' : clock(s.seen, true) + ' · end not observed'}`; b.append(t); box.append(b);
    }
    if (s.end == null && !s.open && s.seen < range.end) {
      const until = Math.min(now, s.seen + 6 * 3600);
      if (until > range.start && until > s.seen) box.append(svg('rect', {x: at(s.seen), y: 7, width: Math.max(1, at(until) - at(s.seen)), height: 13, class: 'ended-unknown'}));
    }
  }
  box.append(svg('rect', {x: 0, y: 0, width: W, height: H, class: 'frame'}));
  return box;
}
function renderDetail(only) {
  const box = $('detail'), r = data.resources.find(x => x.resource_id === chosen);
  if (!r) { box.hidden = true; return; }
  box.hidden = false;
  const lanes = [...new Set(r.spans.map(lane))].filter(s => !only || s === only).sort();
  const parts = [el('h2', `${name(r)} · lanes`)];
  if (!lanes.length) parts.push(el('p', 'No lease on this device touched this window.', 'key'));
  for (const service of lanes) {
    const row = el('div', null, 'lane'), label = el('span', service), mine = r.spans.filter(s => lane(s) === service);
    const models = [...new Set(mine.map(s => s.model).filter(Boolean))];
    label.append(el('small', `${mine.length} lease${mine.length === 1 ? '' : 's'}` + (models.length ? ' · ' + models.slice(0, 3).join(', ') : '')));
    row.append(label, drawLane(r, service)); parts.push(row);
  }
  if (r.spans_omitted) parts.push(el('p', `${r.spans_omitted} earlier leases not listed.`, 'key'));
  parts.push(axis());
  box.replaceChildren(...parts);
}
function fill(select, first, values, current) {
  select.replaceChildren(el('option', first), ...values.map(([v, t]) => { const o = el('option', t); o.value = v; return o; }));
  select.options[0].value = ''; select.value = values.some(([v]) => v === current) ? current : '';
}
function render() {
  if (!data) return;
  const only = $('lane').value, device = $('device').value, range = data.range;
  fill($('device'), 'All devices', data.resources.map(r => [r.resource_id, name(r)]), device);
  fill($('lane'), 'All lanes', [...new Set(data.resources.flatMap(r => Object.keys(r.services)))].sort().map(s => [s, s]), only);
  const days = range.end - range.start > 86400;
  $('range').textContent = `${clock(range.start, true)} to ${clock(range.end, true)} · ${Math.round(range.bucket_seconds / 60)} min per bar`;
  const gaps = data.observed.filter((ok, i) => !ok && !data.future[i]).length;
  $('status').textContent = gaps ? `${Math.round(gaps * range.bucket_seconds / 60)} min of this window not observed` : 'whole window observed';
  const rows = data.resources.filter(r => (!device || r.resource_id === device) && (!only || r.services[only]));
  $('tracks').replaceChildren(...rows.map(r => {
    const card = el('div', null, 'track' + (r.resource_id === chosen ? ' chosen' : '')), h = el('h2', name(r));
    h.append(el('small', summary(r) + (r.registry_fresh ? '' : ' · registry not fresh: open leases shown as unknown')));
    card.append(h, drawTrack(r, only), axis(), legend(r, only));
    card.addEventListener('click', () => { chosen = chosen === r.resource_id ? '' : r.resource_id; render(); });
    return card;
  }));
  if (!rows.length) $('tracks').replaceChildren(el('p', 'No device matches these filters in this window.', 'key'));
  renderDetail(only);
}
// The window's new end after Earlier (-1) or Later (+1); null means "follow now".
// A night steps by a whole day, so each step is the night before or after.
function stepped(choice, range, direction, now) {
  if (choice === 'night') {
    const end = range.end + direction * 86400;
    return end - 14 * 3600 > now ? null : end;
  }
  const end = range.end + direction * (range.end - range.start);
  return end >= now ? null : end;
}
async function load() {
  if (loading) return;
  loading = true;
  try {
    const w = windowFor($('span').value, Date.now() / 1000, endAt);
    const r = await fetch(`/api/utilisation?start=${w.start}&end=${w.end}&buckets=168`, {cache: 'no-store', signal: AbortSignal.timeout(30000)});
    if (r.status === 401) { $('login').hidden = false; $('page').hidden = true; return; }
    if (!r.ok) throw Error();
    data = await r.json();
    $('login').hidden = true; $('page').hidden = false;
    render();
  } catch { $('status').textContent = 'Could not load · retrying'; } finally { loading = false; }
}
function step(direction) {
  endAt = stepped($('span').value, data ? data.range : windowFor($('span').value, Date.now() / 1000, endAt), direction, Date.now() / 1000);
  load();
}
if (typeof document !== 'undefined' && $('span').addEventListener) {
  $('span').addEventListener('change', () => { endAt = null; load(); });
  $('older').addEventListener('click', () => step(-1));
  $('newer').addEventListener('click', () => step(1));
  $('latest').addEventListener('click', () => { endAt = null; load(); });
  $('device').addEventListener('change', render);
  $('lane').addEventListener('change', render);
  $('login').addEventListener('submit', async e => {
    e.preventDefault();
    const r = await fetch('/login', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({key: $('key').value})});
    if (r.ok) { $('key').value = ''; load(); } else $('login-error').textContent = ' Key not accepted';
  });
  setInterval(() => { if (endAt == null) load(); }, 60000);
  load();
}
