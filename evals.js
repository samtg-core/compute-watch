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
      article.append(node('p', `${m.input_tokens.toLocaleString()} tokens · ${m.cache_budget || 'Unknown cache budget'} · ${m.arm} · repeat ${m.repetition} · ` +
        `${m.restored_tokens.toLocaleString()} restored · ${m.prefill_seconds.toFixed(2)} s prefill · ` +
        `${m.wall_seconds.toFixed(2)} s total · ${m.correct_rows} correct rows`));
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
  else for (const execution of run.executions) statuses.push(execution.case + ' · ' + execution.state);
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
let renderedLanes = null;
async function refresh() {
  try {
    const res = await fetch('/api/evals', {cache: 'no-store'});
    if (res.status === 401) {
      login.hidden = false;
      lanes.replaceChildren();
      renderedLanes = null;
      sync.textContent = 'Viewer locked';
      return;
    }
    if (!res.ok) throw Error();
    const data = await res.json();
    login.hidden = true;
    const revision = JSON.stringify(data.lanes);
    if (revision !== renderedLanes) {
      lanes.replaceChildren(...data.lanes.map(card));
      renderedLanes = revision;
    }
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
