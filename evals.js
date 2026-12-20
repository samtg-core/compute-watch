const lanes = document.querySelector('#lanes');
const login = document.querySelector('#login');
const sync = document.querySelector('#sync');
function node(tag, value, cls) {
  const element = document.createElement(tag);
  element.textContent = value;
  if (cls) element.className = cls;
  return element;
}
function card(run) {
  const article = node('article', '', 'pool');
  article.append(node('span', run.host, 'eyebrow'), node('h2', run.label));
  if (run.run_type === 'provider-control') {
    const throughput = run.measurement === 'throughput';
    article.append(node('span', (throughput ? 'Raw speed · ' : 'Provider control · ') + run.state, 'badge'));
    const number = n => n.toLocaleString('en-US', {maximumFractionDigits: 2});
    const line = entries => {
      const parts = entries.filter(([n]) => Number.isFinite(n)).map(([n, tag]) => number(n) + ' ' + tag);
      if (parts.length) article.append(node('p', parts.join(' · ')));
    };
    line([[run.prompt_tokens, 'input tokens'], [run.input_done, 'read'], [run.reused, 'reused'],
          [run.prefill_tps, 'input tok/s']]);
    line([[run.generated, 'generated'], [run.decode_tps, 'output tok/s']]);
    line([[run.peak_gib, 'GiB peak footprint'], [run.reserved_gib, 'GiB reserved']]);
    line([[run.queue_s, 's queued'], [run.service_s, 's running'], [run.idle_s, 's to release']]);
    if (throughput && run.throughput_receipt) {
      article.append(node('p', 'No answer graded · lease released · receipt ' + run.throughput_receipt.slice(0, 12)));
    }
    if (!throughput && run.receipt) article.append(node('p', (run.exact ? 'Exact answer' : 'Answer mismatch') +
      ' · lease released · receipt ' + run.receipt.slice(0, 12)));
    if (Number.isFinite(run.observed)) article.append(node('small',
      'Local observation · ' + new Date(run.observed * 1000).toLocaleString()));
    return article;
  }
  if (run.run_type === 'qualification') {
    article.append(node('span', 'Qualification', 'badge'));
    const result = run.result;
    if (!result) {
      article.append(node('p', 'Verified qualification unavailable'));
      return article;
    }
    article.append(node('p', result.classification));
    article.append(node('p', `${result.provider} · macOS ${result.host_macos} · requires ${result.minimum_macos}+`));
    article.append(node('small', `Lease ${result.lease_state} · Ledger #${run.ledger}`));
    return article;
  }
  if (run.run_type === 'short-benchmark') {
    article.append(node('span', 'Short benchmark', 'badge'));
    if (!run.measurements) {
      article.append(node('p', 'Verified measurements unavailable'));
      return article;
    }
    for (const m of run.measurements) {
      const prefill = Number.isFinite(m.prefill_seconds) ? m.prefill_seconds.toFixed(2) + ' s prefill' : 'prefill time unavailable';
      const elapsed = Number.isFinite(m.wall_seconds) ? m.wall_seconds.toFixed(2) + ' s total' : 'total time unavailable';
      article.append(node('p', [
        (m.input_tokens?.toLocaleString() ?? '?') + ' tokens', m.cache_budget || 'Unknown cache budget',
        m.arm, 'repeat ' + m.repetition, (m.restored_tokens?.toLocaleString() ?? '?') + ' restored',
        prefill, elapsed, m.correct_rows + ' correct rows'
      ].join(' · ')));
    }
    article.append(node('small', `Ledger #${run.ledger}`));
    return article;
  }
  if (run.planned) {
    article.append(node('p', run.parked ? 'Parked' : 'Planned'));
    return article;
  }
  const statuses = [];
  if (run.parked) statuses.push('Parked for new cases');
  if (run.executions === null) statuses.push('Provider observation unavailable');
  else for (const execution of run.executions) {
    const parts = [execution.case, execution.state];
    if (Number.isInteger(execution.completed_calls)) parts.push(execution.completed_calls + ' calls complete');
    if (Number.isInteger(execution.elapsed_seconds)) {
      const seconds = execution.elapsed_seconds;
      const elapsed = seconds < 60 ? seconds + ' s' : Math.floor(seconds / 60) + ' min';
      if (execution.state === 'queued') parts.push(elapsed + ' since submission');
      if (execution.state === 'running') parts.push(elapsed + ' since dispatch');
    }
    if (Number.isInteger(execution.events)) parts.push(execution.events + ' stream events');
    statuses.push(parts.join(' · '));
  }
  const scores = run.scores && Object.entries(run.scores);
  if (!statuses.length) {
    if (scores && scores.length === run.total) statuses.push('Suite scored');
    else statuses.push('No active model call observed');
  }
  for (const status of statuses) article.append(node('span', status, 'badge'));
  if (scores) {
    article.append(node('p', run.models.join(' · '), 'small'));
    const passes = scores.filter(([, passed]) => passed).length;
    article.append(node('p', scores.length + ' / ' + run.total + ' scored · ' + passes + ' passed'));
    const details = node('details', '');
    details.append(node('summary', 'Published case results'));
    for (const [name, passed] of scores) details.append(node('div', name + ' · ' + (passed ? 'Pass' : 'Fail')));
    details.append(node('small', 'Ledger #' + run.ledger + ' · published ' + new Date(run.scored_at).toLocaleString()));
    article.append(details);
  } else article.append(node('p', 'Published scores unavailable'));
  article.append(node('p', run.controller === null ? 'Runner observation unavailable' :
    run.controller ? 'Runner or close observer present' : 'No local runner observed', 'small'));
  if (run.observed) article.append(node('small', 'Provider sampled ' + new Date(run.observed * 1000).toLocaleString()));
  return article;
}
const controls = document.querySelector('#eval-controls');
const filter = document.querySelector('#eval-filter');
const order = document.querySelector('#eval-order');
let observedRuns = [];
let renderedLanes = null;
function activityTime(run) {
  const published = Date.parse(run.scored_at || '');
  const active = (run.executions || []).map(call => call.started_at || run.observed || 0);
  return Math.max(0, run.run_type === "provider-control" ? run.observed || 0 : 0, ...active, Number.isFinite(published) ? published / 1000 : 0);
}
function renderRuns() {
  const query = filter.value.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const matching = observedRuns.filter(run => {
    const live = (run.executions || []).flatMap(call => [call.case, call.state]);
    const words = [run.host, run.label, ...(run.models || []), ...live,
      ...Object.keys(run.scores || {}), run.parked ? 'parked' : '',
      run.planned ? 'planned' : '', run.state || '', run.run_type || ''].join(' ').toLowerCase();
    return query.every(term => words.includes(term));
  });
  matching.sort((a, b) => order.value === 'host'
    ? a.host.localeCompare(b.host) || a.label.localeCompare(b.label)
    : (order.value === 'oldest' ? activityTime(a) - activityTime(b) : activityTime(b) - activityTime(a))
      || a.label.localeCompare(b.label));
  const revision = JSON.stringify(matching);
  if (revision === renderedLanes) return;
  const open = new Set(Array.from(lanes.querySelectorAll('article'), element =>
    element.querySelector('details[open]') ? element.dataset.runKey : null));
  const cards = matching.map(run => {
    const element = card(run);
    element.dataset.runKey = JSON.stringify([run.host, run.label]);
    const details = element.querySelector('details');
    if (details && open.has(element.dataset.runKey)) details.open = true;
    return element;
  });
  lanes.replaceChildren(...(cards.length ? cards : [node('p', 'No matching eval runs', 'empty')]));
  renderedLanes = revision;
}
filter.addEventListener('input', renderRuns);
order.addEventListener('change', renderRuns);
async function refresh() {
  try {
    const res = await fetch('/api/evals', {cache: 'no-store'});
    if (res.status === 401) {
      login.hidden = false;
      controls.hidden = true;
      observedRuns = [];
      lanes.replaceChildren();
      renderedLanes = null;
      sync.textContent = 'Viewer locked';
      return;
    }
    if (!res.ok) throw Error();
    const data = await res.json();
    login.hidden = true;
    controls.hidden = !data.lanes.length;
    observedRuns = data.lanes;
    renderRuns();
    sync.textContent = data.lanes.length ? 'Updated ' + new Date(data.at * 1000).toLocaleTimeString() : 'No eval runs configured';
  } catch {
    sync.textContent = 'Refresh failed · displayed observations may be stale';
  }
}
login.onsubmit = async event => {
  event.preventDefault();
  try {
    const res = await fetch('/login', {method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({key: document.querySelector('#key').value})});
    if (!res.ok) throw Error();
    login.reset();
    document.querySelector('#error').textContent = '';
    await refresh();
  } catch { document.querySelector('#error').textContent = 'Unable to unlock'; }
};
async function poll() { await refresh(); setTimeout(poll, 15000); }
poll();
