"""Fold one model-service reader document into the viewer's queue projection.

The observed service ships its own read-only reader, which prints one JSON
object describing its turns and calls. This module never runs it: it checks a
source's configuration and maps an already-read document. Only allowlisted
metadata is kept; every other field of the document is ignored.
"""
import datetime as dt
import hashlib
import json
import re

KIND = 'model-service-reader'
MAX_BYTES = 4 * 1024 * 1024
MAX_CALLS = 5000
INTERVAL = (5, 60, 30)   # lowest, highest, default seconds between reads
TIMEOUT = 12             # default hard limit for one read, in seconds
TAIL = (1, 1000)

# `uncertain` is a service's own word for a call it cannot confirm ended. It is
# a known state, distinct from a status this viewer does not recognise.
CALL_STATES = {'queued', 'running', 'complete', 'failed', 'cancelled', 'uncertain'}
# The service sets turn and call to `uncertain` together when it can't
# confirm an attempt ended; that is its own word, not an unknown one.
TURN_STATES = {'waiting', 'active', 'held', 'done', 'cancelled', 'uncertain'}
LIVE_STATES = ('queued', 'running', 'held', 'uncertain')
_TOKEN = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:/@+-]{0,159}')


class ReadError(ValueError):
    """A refusal whose text is fixed here, so it is safe to show."""


def _token(value):
    return value if isinstance(value, str) and _TOKEN.fullmatch(value) else None


def _number(value):
    return value if type(value) is int and value >= 0 else None


def _time(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None
    return parsed.replace(tzinfo=parsed.tzinfo or dt.timezone.utc).timestamp()


def _seconds(setting, name, low, high, default):
    value = setting.get(name, default)
    if type(value) not in (int, float) or not low <= value <= high:
        raise ReadError(f'{name} out of range')
    return value


def settings(setting):
    """Validated source settings. Nothing about a deployment is assumed here."""
    if not isinstance(setting, dict):
        raise ReadError('source setting must be an object')
    out = {}
    for name in ('name', 'route', 'service_id', 'reader'):
        value = setting.get(name)
        if not isinstance(value, str) or not value or value.startswith('-') or '\n' in value:
            raise ReadError(f'{name} required')
        out[name] = value
    resources = setting.get('resource_ids')
    if (not isinstance(resources, list) or len(resources) != 1
            or not isinstance(resources[0], str) or not resources[0]):
        raise ReadError('exactly one resource_id required')
    out['resource_ids'] = list(resources)
    tail = setting.get('tail')
    if type(tail) is not int or not TAIL[0] <= tail <= TAIL[1]:
        raise ReadError('tail required')
    out['tail'] = tail
    out['interval'] = _seconds(setting, 'interval', INTERVAL[0], INTERVAL[1], INTERVAL[2])
    out['timeout'] = _seconds(setting, 'timeout', 1, out['interval'], min(TIMEOUT, out['interval']))
    python = setting.get('python', 'python3')
    if not isinstance(python, str) or not python or python.startswith('-'):
        raise ReadError('python must be a path')
    out['python'] = python
    identity = setting.get('source_id')
    if identity is not None and (not isinstance(identity, str) or not identity):
        raise ReadError('source_id must be text')
    out['source_id'] = (identity or hashlib.sha256(json.dumps(
        [KIND, out['route'], out['service_id']]).encode()).hexdigest())[:12]
    return out


def command(setting):
    """Remote argv. -I -B -S: isolated, no bytecode written, no site imports."""
    return [setting['python'], '-IBS', setting['reader'], '--tail', str(setting['tail'])]


def parse(text):
    """One JSON object from the reader's output; transport banner lines dropped."""
    if isinstance(text, bytes):
        if len(text) > MAX_BYTES:
            raise ReadError('reader output too large')
        text = text.decode('utf-8', 'replace')
    elif len(text) > MAX_BYTES:
        raise ReadError('reader output too large')
    body = '\n'.join(line for line in text.splitlines()
                     if line.strip() and not line.startswith('Connecting to'))
    if not body:
        raise ReadError('reader printed nothing')
    try:
        document = json.loads(body)
    except ValueError:
        raise ReadError('reader output is not JSON') from None
    if not isinstance(document, dict):
        raise ReadError('reader output is not an object')
    return document


def _call(row):
    if not isinstance(row, dict):
        raise ReadError('call is not an object')
    ident, seat = _token(row.get('id')), _token(row.get('seat'))
    turn = row.get('seq')
    status, turn_state = row.get('status'), row.get('turn_state')
    if (ident is None or seat is None or type(turn) is not int or turn < 0
            or not isinstance(status, str) or not isinstance(turn_state, str)):
        raise ReadError('call is missing its identity or state')
    return {'id': ident, 'turn': turn, 'seat': seat,
            'status': status if status in CALL_STATES else None,
            'turn_state': turn_state if turn_state in TURN_STATES else None,
            'attempt': _number(row.get('attempt')),
            'delivered': type(row.get('delivered')) in (int, bool) and row['delivered'] > 0,
            'model': _token(row.get('model')),
            'purpose': _token(row.get('purpose')),
            'lease': _token(row.get('lease')),
            'grant': _token(row.get('grant')),
            'accepted': _time(row.get('accepted'))}


def _summary(row):
    """One turn of a bounded view: the reader's own counts over every call of
    the turn, including the ones it no longer prints as rows."""
    if not isinstance(row, dict):
        raise ReadError('turn summary is not an object')
    turn, seat, calls = row.get('seq'), _token(row.get('seat')), _number(row.get('calls'))
    delivered = _number(row.get('delivered'))
    if (type(turn) is not int or turn < 0 or seat is None or not calls
            or delivered is None or delivered > calls):
        raise ReadError('turn summary is missing its identity or counts')
    latest = row.get('latest') if isinstance(row.get('latest'), dict) else {}
    turn_state, status = row.get('turn_state'), latest.get('status')
    return {'turn': turn, 'seat': seat, 'calls': calls, 'delivered': delivered,
            'turn_state': turn_state if turn_state in TURN_STATES else None,
            'call_state': status if status in CALL_STATES else None,
            'model': _token(row.get('model')), 'grant': _token(row.get('grant')),
            'lease': _token(latest.get('lease')), 'latest_id': _token(latest.get('id')),
            'generations': _number(row.get('generations')),
            'first_accepted': _time(row.get('first_accepted')),
            'last_accepted': _time(row.get('last_accepted'))}


def _coverage(document):
    """(coverage, summaries by turn) for a bounded view, (None, {}) for a plain tail.

    A bounded view prints every undelivered call and each open turn's latest
    call as rows and one summary per turn for the rest. When even those rows
    passed the reader's limit it says `complete: false`: kept here, never hidden.
    """
    view = document.get('view')
    if not isinstance(view, dict) or view.get('mode') != 'bounded':
        return None, {}
    listed, complete = document.get('turns'), view.get('complete')
    omitted = view.get('omitted')
    if not isinstance(listed, list) or type(complete) is not bool or not isinstance(omitted, dict):
        raise ReadError('bounded view has no turn summaries or coverage')
    if view.get('fits') is not True:
        # The reader could show nothing truthfully. An empty call list here is
        # not an empty queue: refuse, so the source reads as not judged.
        raise ReadError('reader view does not fit its limit')
    # Calls, turn summaries and image jobs are different units of the same
    # shortfall. They are kept apart and never added together.
    left = {unit: _number(omitted.get(unit)) for unit in ('calls', 'turns', 'images')}
    if None in left.values() or complete == any(left.values()):
        raise ReadError('bounded view coverage does not match its counts')
    if len(listed) > MAX_CALLS:
        raise ReadError('reader output has too many turns')
    summaries = {}
    for row in listed:
        summary = _summary(row)
        if summary['turn'] in summaries:
            raise ReadError('turn summarised twice')
        summaries[summary['turn']] = summary
    return {'mode': 'bounded', 'complete': complete, 'folded': _number(view.get('folded')),
            'omitted_calls': left['calls'], 'omitted_turns': left['turns'],
            'omitted_images': left['images']}, summaries


def _turn_state(turn_states, latest):
    """One of the viewer's states. Anything unrecognised is uncertain, not idle."""
    if None in turn_states or len(turn_states) != 1 or latest['status'] is None:
        return 'uncertain'
    turn_state = next(iter(turn_states))
    if latest['status'] == 'uncertain' or turn_state == 'uncertain':
        # The service can't confirm this call ended. A closed turn doesn't
        # change that, so it is not reported complete.
        return 'uncertain'
    if turn_state == 'done':
        return 'failed' if latest['status'] == 'failed' else 'complete'
    if turn_state == 'cancelled':
        return 'cancelled'
    if latest['status'] in ('queued', 'running'):
        return latest['status']
    # No call is waiting or running, but the turn has not ended: the seat
    # holds its place between calls (the service's `held`, or `active`
    # after the latest call finished).
    return 'held' if turn_state in ('held', 'active') else 'uncertain'


def project(document, setting):
    """The queue projection for one reader document, or ReadError.

    A turn is one `executions` row, so the pages that count a model journal's
    running and queued calls count these the same way: a turn is `running`
    while one of its calls runs and `queued` while one waits for capacity.
    """
    if not isinstance(document, dict):
        raise ReadError('reader output is not an object')
    sample = _time(document.get('as_of'))
    if sample is None:
        raise ReadError('reader output has no as_of time')
    service, resource = document.get('service'), document.get('resource')
    if service is not None and service != setting['service_id']:
        raise ReadError('reader describes another service')
    if resource is not None and resource not in setting['resource_ids']:
        raise ReadError('reader describes another resource')
    resource = setting['resource_ids'][0]
    rows = document.get('calls')
    if not isinstance(rows, list):
        raise ReadError('reader output has no call list')
    if len(rows) > MAX_CALLS:
        raise ReadError('reader output has too many calls')
    coverage, summaries = _coverage(document)
    turns = {}
    for position, row in enumerate(rows):
        call = _call(row)
        call['position'] = position
        turns.setdefault(call['turn'], []).append(call)
    executions, shown = {}, {}
    for number, calls in turns.items():
        # A call not yet dispatched has no attempt number: it is the newest.
        calls.sort(key=lambda c: (c['attempt'] is None, c['attempt'] or 0, c['position']))
        latest = calls[-1]
        if len({c['seat'] for c in calls}) != 1:
            raise ReadError('turn has more than one seat')
        accepted = [c['accepted'] for c in calls if c['accepted'] is not None]
        attempts = [c['attempt'] for c in calls if c['attempt'] is not None]
        waiting = sum(c['attempt'] is None for c in calls)
        state = _turn_state({c['turn_state'] for c in calls}, latest)
        if state not in ('complete', 'failed', 'cancelled') and any(c['status'] == 'uncertain' for c in calls):
            state = 'uncertain'   # the service says so of an earlier call of this open turn
        shown[number] = {c['id'] for c in calls}
        executions[f'turn-{number}'] = {
            # Why a turn reads `uncertain`: the service's own word, or a state
            # this viewer does not recognise. They are not the same finding.
            **({'state_reason': 'service_uncertain' if any(
                c['status'] == 'uncertain' or c['turn_state'] == 'uncertain' for c in calls)
                else 'unrecognised'} if state == 'uncertain' else {}),
            'state': state,
            'owner': latest['seat'], 'model': latest['model'],
            'resource_id': resource, 'grant_id': latest['grant'],
            'lease_id': latest['lease'], 'turn': number,
            'turn_state': latest['turn_state'], 'call_state': latest['status'],
            'purpose': latest['purpose'],
            # The reader prints a tail, so early calls of a long turn may be
            # absent: `calls` counts by attempt number, `calls_seen` by rows.
            'calls': max(len(calls), max(attempts, default=0) + waiting),
            'calls_seen': len(calls),
            'delivered': sum(c['delivered'] for c in calls),
            'first_accepted': min(accepted, default=None),
            'latest_accepted': latest['accepted']}
    for number, summary in summaries.items():
        row = executions.get(f'turn-{number}')
        if row is None:
            # Summarised with none of its calls printed: only a view that left
            # rows out does this. Its latest call is not visible, so it is
            # uncertain here whatever the summary says, and it stays listed.
            if coverage['complete']:
                raise ReadError('complete view has a turn without its calls')
            row = executions[f'turn-{number}'] = {
                'state': 'uncertain', 'state_reason': 'partial_view',
                'owner': summary['seat'], 'model': summary['model'],
                'resource_id': resource, 'grant_id': summary['grant'], 'lease_id': summary['lease'],
                'turn': number, 'turn_state': summary['turn_state'], 'call_state': summary['call_state'],
                'purpose': None, 'calls_seen': 0, 'latest_accepted': summary['last_accepted']}
        elif row['owner'] != summary['seat'] or summary['calls'] < row['calls_seen']:
            raise ReadError('turn summary does not match its calls')
        elif (summary['turn_state'] not in ('done', 'cancelled')
              and summary['latest_id'] not in shown[number]):
            # The turn's latest call is not among the rows shown, so the rows
            # can't say what the turn is doing now. No held, running or queued
            # claim is made from them: the turn is unknown, at its true last time.
            if coverage['complete']:
                raise ReadError('complete view does not show a turn\'s latest call')
            row.update(state='uncertain', state_reason='partial_view', call_state=summary['call_state'],
                       lease_id=summary['lease'], purpose=None, latest_accepted=summary['last_accepted'])
        # The summary counts every call of the turn, so these are exact: the
        # true total, the true delivered count and the turn's real first call.
        row.update(rows=row['calls_seen'], calls=summary['calls'], calls_seen=summary['calls'],
                   delivered=summary['delivered'], calls_exact=True,
                   generations=summary['generations'])
        if summary['first_accepted'] is not None:
            row['first_accepted'] = summary['first_accepted']
        row.setdefault('first_accepted', None)
    totals = document.get('totals') if isinstance(document.get('totals'), dict) else {}
    claims = document.get('claims') if isinstance(document.get('claims'), list) else []
    return {**({'coverage': coverage} if coverage else {}),
            'source_id': setting['source_id'], 'service_id': setting['service_id'],
            'resource_ids': list(setting['resource_ids']), 'queue_kind': 'model',
            'reader': KIND, 'observed_at': sample, 'executions': executions,
            'accepting': document['accepting'] if isinstance(document.get('accepting'), bool) else None,
            'totals': {k: _number(totals.get(k)) for k in ('accepted', 'complete', 'delivered', 'terminal_turns')},
            'claims': [{'lease_id': _token(c.get('lease_id')), 'state': _token(c.get('state'))}
                       for c in claims[:32] if isinstance(c, dict)]}
