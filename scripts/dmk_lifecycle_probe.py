#!/usr/bin/env python3
"""Read owner-local DMK lifecycle status through the existing fleet transport."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


CHECK = r"""
import hashlib
import json
import math
import shlex
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# DMK blocks a paired run with this reason when the enrolled entry continues
# on a native session that neither its Codex binding nor its Claude selection
# captures.
UNSELECTED = 'native_source_unselected'
# One daily cycle and an hour of grace, as for a fresh receipt.
DAY = 90000
# How long a classified piece may wait for a decision, and the most characters
# that DMK puts in one.
WAIT = 7 * 86400
PIECE = 1800
# An unreadable comparison never clears a gap nor certifies health.
GAP = {'gap': 'dmk_review_nothing_new', 'unknown': 'dmk_review_source_unreadable', 'clear': None}
# Set only when every turn was compared with the captures, or when the capture
# was handed over on purpose. Without it nothing reads as healthy or slow.
compared = False

def properties(unit, *keys):
    result = subprocess.run(
        ['systemctl', *(['--user'] if sys.argv[1] == 'user' else []), 'show',
         unit, '-p', ','.join(keys)], capture_output=True, text=True,
        timeout=2, check=True)
    if len(result.stdout) > 16384:
        raise ValueError('unit properties too large')
    return dict(row.split('=', 1) for row in result.stdout.splitlines() if '=' in row)

def read(path):
    with Path(path).open('rb') as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError('receipt too large')
    return json.loads(raw)

def active_timer(timer, service):
    return (timer.get('LoadState') == 'loaded' and timer.get('ActiveState') == 'active'
            and service in timer.get('Triggers', '').split())


def unit_time(value):
    if not value:
        return None
    return int(subprocess.check_output(['date', '-d', value, '+%s'], text=True, timeout=2))


def open_store(path):
    # Never create journal files as the observing account inside the owner's
    # store: read a live WAL through its existing files, or a closed store as
    # immutable. None when it cannot be read that way.
    path = Path(path).resolve(strict=True)
    wal, shm = (Path(str(path) + suffix).exists() for suffix in ('-wal', '-shm'))
    if wal != shm:
        return None
    mode = 'mode=ro' if wal else 'immutable=1'
    return sqlite3.connect(path.as_uri() + '?' + mode, uri=True, timeout=2)


def turn_time(value):
    # The Gateway wrote both UTC ISO dates and '@<epoch>'.
    # None when it is neither.
    try:
        if value.startswith('@'):
            at = float(value[1:])
        else:
            at = datetime.fromisoformat(value[:26].split('+')[0].rstrip('Z')).replace(tzinfo=timezone.utc).timestamp()
    except (AttributeError, TypeError, ValueError):
        return None
    return at if math.isfinite(at) else None


def compare(inbox, registry, entry=None):
    global compared
    found = capture_gap(inbox, registry, entry)
    compared = found == 'clear'
    return GAP[found]


def capture_gap(inbox, registry, entry=None):
    # 'gap' when a completed turn has waited more than a day, since it ended,
    # with no capture after it; 'clear' when none has; 'unknown' when that
    # cannot be established. Reads dates only.
    try:
        con = open_store(inbox)
        if con is None:
            return 'unknown'
        try:
            last = con.execute('SELECT max(recorded_ns) FROM observations WHERE error IS NULL').fetchone()[0]
        finally:
            con.close()
        con = open_store(registry)
        if con is None:
            return 'unknown'
        try:
            query = "SELECT t.completed_at FROM turns t WHERE t.status = 'completed'"
            if entry:
                # No turn of a session that is not there proves nothing. Both
                # reads see the same moment of the store.
                human, bound = entry
                if type(human) is not int or type(bound) is not str or not bound:
                    return 'unknown'
                con.execute('BEGIN')
                if con.execute('SELECT 1 FROM sessions WHERE codex_thread_id = ? LIMIT 1',
                               (bound,)).fetchone() is None:
                    return 'unknown'
                query += (' AND t.from_user_id = ? AND t.session_id IN'
                          ' (SELECT id FROM sessions WHERE codex_thread_id = ?)')
            if con.execute("SELECT 1 FROM sqlite_master WHERE type = 'table'"
                           " AND name = 'interaction_native_messages'").fetchone():
                # An answer that the new core gave and the Gateway only wrote
                # down, by the mark it left with it: nothing ran here to be
                # captured. A store without that table has none.
                query += (' AND NOT EXISTS (SELECT 1 FROM interaction_native_messages m WHERE m.local_turn = t.id'
                          " AND m.native_turn GLOB 'newcore-turn:?*'"
                          " AND m.item_id = 'newcore:' || substr(m.native_turn, 14))")
            state, before = 'clear', time.time() - DAY
            for ended, in con.execute(query, entry or ()):
                # Turns with no capture at all, or no date, prove neither, and
                # hide no other turn that does.
                at = turn_time(ended)
                if last is None or at is None:
                    state = 'unknown'
                elif last / 1e9 < at < before:
                    return 'gap'
        finally:
            con.close()
        return state
    except (OSError, sqlite3.Error, AttributeError, TypeError, ValueError):
        return 'unknown'


def paired_gap(profile):
    # What a slow, quiet or unfinished review must not hide. None when the
    # source is captured, or when this profile names no conversation to compare.
    if 'conversation_db' not in profile:
        return None
    try:
        source = paired_source(profile)
        if source != 'current':
            return 'dmk_review_source_moved' if source == 'moved' else 'dmk_review_source_unreadable'
        config = read(Path(profile['state_dir']) / 'binding.json')
        entry = (config['human_id'], config['binding']['selected_session_id'])
    except (OSError, KeyError, TypeError, ValueError, sqlite3.Error):
        return 'dmk_review_source_unreadable'
    return compare(Path(profile['state_dir']) / 'capture.sqlite', profile['conversation_db'], entry)


def advancing(triage):
    # A review that still has pages left and completed some in this cycle.
    pages = triage.get('completed_pages')
    return triage.get('state') == 'pending' and type(pages) is int and pages > 0


def paired_source(profile):
    # Whether the paired conversation still runs on the bound native thread.
    # Paired review reads only the bound native thread. When the enrolled
    # conversation's latest turn ran on another native thread (for example a
    # changed general harness), its new dialogue is never reviewed.
    if 'conversation_db' not in profile:
        return 'unknown'
    try:
        config = read(Path(profile['state_dir']) / 'binding.json')
    except FileNotFoundError:
        return 'unknown'
    bound = config['binding']['selected_session_id']
    # An explicit Claude selection (DMK paired_claude select-claude) captures
    # the entry's selected Claude sessions too. Only their ids are read here;
    # DMK itself verifies the selection against its retained receipt.
    captured = {bound}
    try:
        selection = read(Path(profile['state_dir']) / 'claude-binding.json')
    except FileNotFoundError:
        selection = None
    if selection is not None:
        try:
            sessions = [item['session_id'] for item in selection['sessions']]
        except (KeyError, TypeError):
            return 'unknown'
        if not all(type(item) is str and item for item in sessions):
            return 'unknown'
        captured.update(sessions)
    con = open_store(profile['conversation_db'])
    if con is None:
        return 'unknown'
    try:
        row = con.execute(
            'SELECT t.native_thread_id FROM turns t JOIN sessions s ON s.id = t.session_id'
            ' WHERE s.codex_thread_id = ? AND t.from_user_id = ?'
            ' AND length(t.native_thread_id) > 0 ORDER BY t.id DESC LIMIT 1',
            (bound, config['human_id'])).fetchone()
    finally:
        con.close()
    return 'moved' if row is not None and row[0] not in captured else 'current'


def classified_evidence(state, triage, profile):
    source = paired_source(profile)
    if source == 'moved':
        return 'dmk_review_source_moved'
    classified = triage.get('classified_pages')
    if type(classified) is int and classified > 0:
        return 'healthy'
    # A quiet cycle may retain prior qualification. Initial empty runs cannot
    # establish it; require an actual completed decision under this inbox.
    candidates = list((state / 'triage' / 'packets').glob('*.json'))
    if len(candidates) > 2048:
        return 'observation_unreadable'
    for packet in sorted(candidates, key=lambda path: path.stat().st_mtime_ns, reverse=True):
        evidence = read(packet)
        if evidence.get('state') == 'classified' and evidence.get('decision') and evidence.get('sources'):
            return 'healthy'
    if classified == 0 and type(triage.get('completed_pages')) is int:
        # No dialogue is normal. A caught-up, fully captured cycle on the
        # verified bound thread is healthy; an unverifiable source still warns.
        return 'healthy' if source == 'current' else 'dmk_review_no_eligible_input'
    return 'dmk_review_unconfirmed'



def protected(profile, backup):
    verified = backup.get('verified_baselines')
    return ('backup_profile' not in profile
            or backup.get('state') == 'current' and type(verified) is int and verified >= 1)


def waiting(state, profile):
    # Paired sleep retains and classifies what was said. It writes no memory:
    # somebody applies or omits each piece with DMK's sleep_memory_review.py, and
    # that decision stays in the library's capture ledger. True when a piece has
    # waited longer than WAIT for it. Reads identifiers and states only.
    if 'backup_profile' not in profile:
        return False
    pieces = []
    for path in (state / 'triage' / 'packets').glob('*.json'):
        since = path.stat().st_mtime
        if since > time.time() - WAIT:
            continue
        packet = read(path)
        if packet['state'] in ('classified', 'needs_review'):
            pieces += [(since, source) for source in packet['sources']]
    if not pieces:
        return False
    owner = read(state / 'triage' / 'cursor.json')['binding_sha256']
    subject = read(state / 'binding.json')['binding']['subject']
    con = open_store(read(profile['backup_profile'])['database'])
    if con is None:
        raise ValueError('library unreadable')
    try:
        def columns(table):
            return {row[1] for row in con.execute(f'PRAGMA table_info({table})')}
        ledger = columns('capture_events')
        if not {'id', 'record_uid', 'revision', 'title', 'raw'} <= columns('chapters') \
                or ledger and not {'event_id', 'state'} <= ledger:
            raise ValueError('not a DMK library')
        # The ledger is created with the first decision.
        decided = {row[0] for row in con.execute(
            "SELECT event_id FROM capture_events WHERE state IN ('applied', 'omitted')"
            " AND event_id GLOB 'sleep-human:*'")} if ledger else set()
    finally:
        con.close()
    return any(not is_decided(source, owner, subject, decided)
               for _, source in sorted(pieces, key=lambda piece: piece[0]))


def is_decided(source, owner, subject, decided):
    # DMK names a decision by the hash of its source, start and end. The packet
    # keeps no end: a piece has at most PIECE characters, so each is tried.
    if not decided:
        return False
    ref = source.get('original_input_ref')
    start = source['start_char']
    named = json.dumps([subject, ref, start] if ref else [owner, source['source_id'], start],
                       ensure_ascii=False, separators=(',', ':'))
    known = hashlib.sha256((named[:-1] + ',').encode())
    for size in range(PIECE, 0, -1):
        tried = known.copy()
        tried.update(f'{start + size}]'.encode())
        if 'sleep-human:' + tried.hexdigest() in decided:
            return True
    return False


def unless_waiting(found, state, profile):
    # Only what would read as healthy or slow: a failure of the capture or of
    # its evidence is told first.
    if found in ('healthy', 'dmk_review_cycle_limited') and waiting(state, profile):
        return 'dmk_review_decision_waiting'
    return found


def paired_review():
    service = 'dmk-paired-sleep.service'
    timer = properties('dmk-paired-sleep.timer', 'LoadState', 'ActiveState', 'Triggers',
                       'LastTriggerUSec')
    if not active_timer(timer, service):
        return 'dmk_review_not_scheduled'
    fired = unit_time(timer.get('LastTriggerUSec'))
    if fired is None or not -60 <= time.time() - fired <= 90000:
        return 'dmk_review_unconfirmed'
    job = properties(service, 'LoadState', 'ActiveState', 'ExecStart', 'Result',
                     'ExecMainStartTimestamp')
    if job.get('LoadState') != 'loaded':
        return 'dmk_review_not_scheduled'
    started = unit_time(job.get('ExecMainStartTimestamp'))
    if started is None or started < fired or job.get('ActiveState') in ('activating', 'active'):
        return 'dmk_review_unconfirmed'

    argv = shlex.split(job['ExecStart'].split('argv[]=', 1)[1].split(' ;', 1)[0])
    profile = read(argv[argv.index('--profile') + 1])
    state = Path(profile['state_dir'])
    try:
        receipt = read(state / 'receiving.json')
        status = read(state / 'worker-status.json')
    except FileNotFoundError:
        return ('dmk_review_incomplete' if job.get('Result') != 'success'
                else 'dmk_review_unconfirmed')
    stamp = status.get('updated_ns')
    if (status.get('schema') != 'hmk.worker-status/v1' or status.get('owner') != 'paired-sleep'
            or type(stamp) is not int):
        return 'observation_unreadable'
    fresh = stamp / 1e9 >= started and -60 <= time.time() - stamp / 1e9 <= 90000
    triage = receipt.get('triage', {})
    if fresh and triage.get('reason_code') == 'dispatch_unresolved':
        return 'dmk_review_dispatch_unresolved'
    backup = receipt.get('backup', {})
    if fresh and 'backup_profile' in profile and backup.get('state') == 'failed':
        return 'dmk_review_incomplete'
    if fresh and receipt.get('state') == 'blocked' and receipt.get('reason_code') == UNSELECTED:
        return 'dmk_review_source_moved'
    if job.get('Result') != 'success' or (fresh and receipt.get('state') == 'blocked'):
        return 'dmk_review_sleep_blocked'
    if fresh:
        gap = paired_gap(profile)
        if gap:
            return gap
        if (advancing(triage) and triage == status.get('sleep_triage')
                and receipt.get('capture_complete') is True and protected(profile, backup)):
            return unless_waiting('dmk_review_cycle_limited', state, profile)
    if (not fresh or receipt.get('state') != 'caught_up' or receipt.get('capture_complete') is not True
            or triage != status.get('sleep_triage') or triage.get('state') != 'caught_up'):
        return 'dmk_review_unconfirmed'
    if not protected(profile, backup):
        return 'dmk_review_unconfirmed'
    return unless_waiting(classified_evidence(state, triage, profile), state, profile)

def this_cycle(timer, job, stamp, sleep):
    # The receipt belongs to the finished run of the last trigger, and that run
    # captured the whole paired conversation.
    fired = unit_time(timer.get('LastTriggerUSec'))
    started = unit_time(job.get('ExecMainStartTimestamp'))
    return not (fired is None or started is None or started < fired or stamp / 1e9 < started
                or not -60 <= time.time() - fired <= 90000
                or job.get('ActiveState') in ('active', 'activating')
                or sleep.get('source') != 'paired_conversation'
                or sleep.get('capture_complete') is not True)


def classify():
    timer = properties('hmk-memory-worker.timer', 'LoadState', 'ActiveState', 'Triggers',
                       'LastTriggerUSec')
    if not active_timer(timer, 'hmk-memory-worker.service'):
        return paired_review()
    job = properties('hmk-memory-worker.service', 'LoadState', 'ExecStart',
                     'ActiveState', 'ExecMainStartTimestamp')
    if job.get('LoadState') != 'loaded':
        return 'dmk_review_not_scheduled'
    argv = shlex.split(job['ExecStart'].split('argv[]=', 1)[1].split(' ;', 1)[0])
    profile = read(argv[argv.index('--profile') + 1])
    try:
        status = read(Path(profile['state_dir']) / 'worker-status.json')
    except FileNotFoundError:
        return 'dmk_review_unconfirmed'
    stamp = status['updated_ns']
    if status['schema'] != 'hmk.worker-status/v1' or type(stamp) is not int:
        raise ValueError('unexpected worker receipt')
    if not -60 <= time.time() - stamp / 1e9 <= 90000:
        return 'dmk_review_unconfirmed'
    phases = [status['phases'].get(name, {}) for name in ('capture', 'organization', 'index')]
    backup = status.get('backup', {}).get('state')
    sleep_selected = 'sleep_triage' in profile
    sleep = status.get('sleep_triage', {}) if sleep_selected else {}
    if any(
        phase.get('state') in ('pending', 'deferred', 'blocked')
        and phase.get('reason_code') == 'dispatch_unresolved'
        for phase in [*phases, sleep]
    ):
        return 'dmk_review_dispatch_unresolved'
    if sleep.get('state') == 'blocked' and sleep.get('reason_code') == UNSELECTED:
        return 'dmk_review_source_moved'
    if any(
        phase.get('state') in ('pending', 'deferred')
        and phase.get('reason_code') == 'source_context_budget_exceeded'
        for phase in phases
    ):
        return 'dmk_review_source_context_limited'
    stalled = any(
        phase.get('state') in ('pending', 'deferred')
        and phase.get('reason_code') not in ('navigation_budget_exhausted', 'index_budget_exhausted')
        for phase in phases
    )
    if stalled or backup == 'failed':
        return 'dmk_review_incomplete'
    if sleep.get('state') == 'blocked':
        return 'dmk_review_sleep_blocked'
    # Being slow is a warning; capturing nothing new is not being slow.
    paired = profile.get('sleep_triage', {}).get('paired_profile')
    gap = paired_gap(read(paired)) if paired else None
    if gap:
        return gap
    # A paused capture was handed over: its silence is intended.
    if not paired and phases[0].get('reason_code') == 'capture_paused':
        global compared
        compared = True
    elif not paired and len(sys.argv) > 2:
        gap = compare(profile['inbox'], sys.argv[2])
        if gap:
            return gap
    if any(
        phase.get('state') in ('pending', 'deferred')
        and phase.get('reason_code') in ('navigation_budget_exhausted', 'index_budget_exhausted')
        for phase in phases
    ):
        return 'dmk_review_cycle_limited'
    if sleep_selected:
        if advancing(sleep) and (not paired or this_cycle(timer, job, stamp, sleep)):
            return 'dmk_review_cycle_limited'
        if sleep.get('state') != 'caught_up':
            return 'dmk_review_unconfirmed'
    if status.get('state') == 'idle' and all(
            phase.get('state') in ('idle', 'complete') for phase in phases
    ) and backup == 'current':
        if paired is None:
            return 'healthy'
        if not this_cycle(timer, job, stamp, sleep):
            return 'dmk_review_unconfirmed'
        selected = read(paired)
        return classified_evidence(Path(selected['state_dir']), sleep, selected)
    return 'dmk_review_unconfirmed'

try:
    state = classify()
    if state in ('healthy', 'dmk_review_cycle_limited') and not compared:
        state = 'dmk_review_source_not_compared'
except (KeyError, IndexError, TypeError, ValueError, OSError, sqlite3.Error,
        subprocess.SubprocessError):
    state = 'observation_unreadable'
print(json.dumps({'schema': 'dm.monitor.dmk-lifecycle/v1', 'state': state}))
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--transport-module', type=Path, required=True)
    parser.add_argument('--inventory', type=Path, required=True)
    parser.add_argument('--target', required=True)
    parser.add_argument('--scope', choices=('system', 'user'), required=True)
    parser.add_argument('--conversation-db', help="the body's conversation store, for a worker without a paired profile")
    args = parser.parse_args()
    # The observer chooses the same installed transport and inventory as SysOps.
    sys.path.insert(0, str(args.transport_module))
    from preventive_sysops import target_command, validate

    config = json.loads(args.inventory.read_text())
    validate(config)
    target, = [t for t in config['targets'] if t['id'] == args.target]
    process = subprocess.run(
        target_command(target, ['/usr/bin/python3', '-I', '-B', '-', args.scope,
                                *([args.conversation_db] if args.conversation_db else [])]),
        input=CHECK, capture_output=True, text=True, timeout=8, check=True,
    )
    if len(process.stdout) > 4096:
        raise ValueError('unexpected receipt size')
    print(process.stdout.strip())


if __name__ == '__main__':
    main()
