"""Derived states that want a person's eye. Read-only: nothing here posts,
nudges or repairs. Each state is computed from rows the viewer already holds,
and only from a source that is fresh; a stale or missing source yields no
state at all, because unknown is not the same as fine."""

WAIT_SECONDS = 600        # a turn waiting this long behind another is worth showing
QUIET_SECONDS = 1800      # an open rail turn with no event for this long
SILENT_SECONDS = 600      # a holder between calls with none accepted for this long, while others wait
OPEN_TURN_SECONDS = 86400 # an 'open' turn silent for longer is a holder that ended without closing it
ERROR_RUN_SECONDS = 86400 # a run of errors older than this is history, not a state
ERRORS_IN_A_ROW = 3       # rail turns that ended in error, one after another
SOURCE_FRESH_SECONDS = 90

OPEN = ('running', 'held', 'uncertain')


def _fresh(source, now):
    return bool(source and source.get('ok') and now - source.get('checked', 0) < SOURCE_FRESH_SECONDS)


def _number(value):
    return value if type(value) in (int, float) else None


def waiting_behind(current, sources, now):
    """Per resource: turns that have waited for capacity while another turn has
    the device. Only rows that carry their own accepted times can be judged;
    a journal row without them is left out, not counted as zero wait."""
    rows = {}
    for name, source in sources.items():
        if not name.startswith('queue:') or source.get('queue_kind') != 'model' or not _fresh(source, now):
            continue
        queue = (current.get('queues') or {}).get(source.get('source_id')) or {}
        for key, row in (queue.get('executions') or {}).items():
            resource = row.get('resource_id')
            if resource:
                rows.setdefault(resource, []).append((queue.get('service_id') or source.get('service_id'), key, row))
    found = []
    for resource, items in sorted(rows.items()):
        waiting = [(service, key, row) for service, key, row in items
                   if row.get('state') == 'queued' and _number(row.get('latest_accepted')) is not None
                   and now - row['latest_accepted'] >= WAIT_SECONDS]
        if not waiting:
            continue
        holders = [(service, key, row) for service, key, row in items if row.get('state') in OPEN]
        longest = max(now - row['latest_accepted'] for _, _, row in waiting)
        owners = {}
        for _, _, row in waiting:
            owner = row.get('owner') or 'unknown'
            owners[owner] = owners.get(owner, 0) + 1
        # One turn holding while others wait is the queue working. A running call
        # is being served as far as this viewer can know, however long it takes:
        # the row carries when a call was accepted and nothing about generation.
        # A holder between calls is normal while it runs a tool. The case to look
        # at is a holder that has made no call for a while, or no holder at all.
        def quiet(row):
            if row.get('state') == 'running':
                return False
            latest = _number(row.get('latest_accepted'))
            return latest is None or now - latest >= SILENT_SECONDS
        level = 'attention' if not holders or all(quiet(row) for _, _, row in holders) else 'info'
        found.append({
            'kind': 'waiting_behind_turn', 'level': level, 'resource_id': resource, 'waiting': len(waiting),
            'longest_wait_s': round(longest), 'waiting_owners': dict(sorted(owners.items())),
            'holders': [{'service_id': service, 'turn': row.get('turn'), 'owner': row.get('owner'),
                         'model': row.get('model'), 'state': row.get('state'), 'purpose': row.get('purpose'),
                         'calls': row.get('calls'),
                         # The tail may not reach the turn's first call: then it has been open at least this long.
                         'open_at_least': type(row.get('calls')) is int and type(row.get('calls_seen')) is int
                                          and row['calls'] > row['calls_seen'],
                         'open_s': round(now - row['first_accepted']) if _number(row.get('first_accepted')) is not None else None,
                         'last_call_s': round(now - row['latest_accepted']) if _number(row.get('latest_accepted')) is not None else None}
                        for service, key, row in sorted(holders, key=lambda item: item[2].get('first_accepted') or 0)],
            # A wait with no open turn on the device is its own finding: nothing visible is holding it.
            'held_by': 'turn' if holders else 'nothing this viewer can see'})
    return found


def rail_states(current, sources, now):
    found = []
    for key, row in sorted(current.items()):
        if not isinstance(row, dict) or '@' not in key or not row.get('source'):
            continue
        if not _fresh(sources.get(row['source']), now):
            continue
        seat, thread = row.get('seat'), row.get('thread')
        errors = row.get('errors_in_a_row')
        last_error = _number(row.get('last_error_at'))
        if (type(errors) is int and errors >= ERRORS_IN_A_ROW and last_error is not None
                and now - last_error < ERROR_RUN_SECONDS):
            found.append({'kind': 'turns_ending_in_error', 'level': 'attention', 'seat': seat, 'thread': thread,
                          'count': errors, 'last_error_s': round(now - last_error)})
        progress = _number(row.get('progress'))
        if (str(row.get('turn_state') or '').startswith('turn open') and progress is not None
                and QUIET_SECONDS <= now - progress < OPEN_TURN_SECONDS):
            found.append({'kind': 'turn_open_no_event', 'level': 'info', 'seat': seat, 'thread': thread,
                          'quiet_s': round(now - progress), 'tools': row.get('tools')})
    return found


def derive(current, sources, now):
    """Every derived state, plus which inputs could be judged at all."""
    queues = [name for name, source in sources.items()
              if name.startswith('queue:') and source.get('queue_kind') == 'model']
    rails = [name for name in sources if name.startswith('rail:')]
    return {'states': waiting_behind(current, sources, now) + rail_states(current, sources, now),
            'judged': {'queues': sorted(name for name in queues if _fresh(sources[name], now)),
                       'queues_unknown': sorted(name for name in queues if not _fresh(sources[name], now)),
                       'rails': sorted(name for name in rails if _fresh(sources[name], now)),
                       'rails_unknown': sorted(name for name in rails if not _fresh(sources[name], now))},
            'note': 'Derived from fresh sources only. A source listed as unknown was not judged; that is not a clean result.'}
