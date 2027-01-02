"""Critical-service truth, durable transitions and exact uncertain replay."""
import json
import sqlite3
import subprocess
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
sys.path.insert(0,str(Path(__file__).parents[1]/'scripts'))
from client import Unavailable
from service_monitor import Monitor, probe, relocate_monitor, binding_digest, matrix_receiving, extend_monitor, refresh_code_monitor


def configuration(path):
    return dict(producer_id='fictional-services',observer_id='fictional-observer',
                receiving_scope='fictional-human',base_url='http://127.0.0.1:9',
                token_file=str(path/'token'),state_dir=str(path/'state'),
                targets=[dict(id='browser',resource_ref='fictional-browser',kind='webbridge',base_url='http://127.0.0.1:10086')])


class Probes(unittest.TestCase):
    def test_dmk_lifecycle_requires_closed_evidence(self):
        target = dict(kind='dmk_lifecycle', command=['/configured/dmk-lifecycle'])
        payload = dict(schema='dm.monitor.dmk-lifecycle/v1', state='dmk_review_not_scheduled')
        with patch('service_monitor.subprocess.run') as run:
            run.return_value.stdout = json.dumps(payload)
            self.assertEqual(probe(target), 'dmk_review_not_scheduled')
            run.return_value.stdout = json.dumps(dict(payload, state='dmk_review_source_context_limited'))
            self.assertEqual(probe(target), 'dmk_review_source_context_limited')
            run.return_value.stdout = json.dumps(dict(payload, transcript='private'))
            self.assertEqual(probe(target), 'observation_unreadable')
            run.return_value.stdout = json.dumps(dict(payload, state=['healthy']))
            self.assertEqual(probe(target), 'observation_unreadable')

    def test_dmk_probe_reports_blockers_and_requires_configured_sleep(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import time
        from dmk_lifecycle_probe import CHECK

        phases = {name: dict(state='complete') for name in ('capture', 'organization', 'index')}
        cases = [
            (dict(), phases, 'dmk_review_unconfirmed'),
            (dict(sleep_triage=dict(state='pending')), phases, 'dmk_review_unconfirmed'),
            (dict(sleep_triage=dict(state='pending', completed_pages=32)), phases, 'dmk_review_source_not_compared'),
            (dict(sleep_triage=dict(state='caught_up')), phases, 'dmk_review_source_not_compared'),
            (dict(sleep_triage=dict(state='blocked')), phases, 'dmk_review_sleep_blocked'),
            (dict(sleep_triage=dict(state='blocked', reason_code='native_source_unselected')),
             phases, 'dmk_review_source_moved'),
            (dict(), dict(phases, capture=dict(state='deferred',
                   reason_code='source_context_budget_exceeded')), 'dmk_review_source_context_limited'),
            (dict(), dict(phases, capture=dict(state='pending',
                   reason_code='dispatch_unresolved')), 'dmk_review_dispatch_unresolved'),
            (dict(sleep_triage=dict(state='pending')), dict(phases, capture=dict(
                   state='pending', reason_code='navigation_budget_exhausted')), 'dmk_review_source_not_compared'),
        ]
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            profile = state/'worker.json'
            profile.write_text(json.dumps(dict(state_dir=directory, sleep_triage={})))
            for extra, selected_phases, expected in cases:
                with self.subTest(expected=expected):
                    receipt = dict(schema='hmk.worker-status/v1', updated_ns=time.time_ns(),
                                   state='idle', backup=dict(state='current'),
                                   phases=selected_phases, **extra)
                    (state/'worker-status.json').write_text(json.dumps(receipt))
                    commands = [
                        Mock(stdout='LoadState=loaded\nActiveState=active\nTriggers=hmk-memory-worker.service\n'),
                        Mock(stdout=f'LoadState=loaded\nExecStart={{ argv[]=/program --profile {profile} ; }}\n'),
                    ]
                    output = StringIO()
                    with patch('sys.argv', ['probe', 'system']), patch('subprocess.run', side_effect=commands):
                        with redirect_stdout(output):
                            exec(CHECK, {})
                    self.assertEqual(json.loads(output.getvalue()), {
                        'schema': 'dm.monitor.dmk-lifecycle/v1', 'state': expected,
                    })

    def test_paired_review_requires_a_real_scheduled_result_and_eligible_decision(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import time
        from dmk_lifecycle_probe import CHECK

        now = int(time.time())
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            profile = state/'paired.json'
            stale = now - 100000
            cases = [
                (False, '', '', 'success', 0, now, None, 'dmk_review_not_scheduled'),
                (True, '', '', 'success', 0, now, None, 'dmk_review_unconfirmed'),
                (True, str(stale), str(stale), 'success', 1, now, None, 'dmk_review_unconfirmed'),
                (True, str(now-5), str(now-3), 'exit-code', 0, now, None, 'dmk_review_sleep_blocked'),
                (True, str(now-5), str(now-3), 'success', 0, now-8, None, 'dmk_review_unconfirmed'),
                (True, str(now-5), str(now-3), 'success', 0, now, None, 'dmk_review_unconfirmed'),
                (True, str(now-5), str(now-3), 'success', 0, now,
                 dict(state='current', verified_baselines=1), 'dmk_review_no_eligible_input'),
                (True, str(now-5), str(now-3), 'success', 1, now, None, 'dmk_review_source_not_compared'),
                (True, str(now-5), str(now-3), 'success', 1, now, {}, 'dmk_review_unconfirmed'),
                (True, str(now-5), str(now-3), 'success', 1, now, dict(state='current', verified_baselines=0), 'dmk_review_unconfirmed'),
                (True, str(now-5), str(now-3), 'exit-code', 1, now, dict(state='failed'), 'dmk_review_incomplete'),
                (True, str(now-5), str(now-3), 'success', 1, now, dict(state='current', verified_baselines=1), 'dmk_review_source_not_compared'),
            ]
            for active, trigger, start, result, classified, stamp, backup, expected in cases:
                with self.subTest(expected=expected, trigger=trigger, start=start, stamp=stamp):
                    triage = dict(state='caught_up', classified_pages=classified)
                    if expected == 'dmk_review_no_eligible_input':
                        triage['completed_pages'] = 0
                    selection = dict(state_dir=directory)
                    receipt = dict(state='caught_up', capture_complete=True, triage=triage)
                    if backup is not None:
                        selection['backup_profile'] = '/example/owner-backup.json'
                        receipt['backup'] = backup
                    profile.write_text(json.dumps(selection))
                    (state/'receiving.json').write_text(json.dumps(receipt))
                    (state/'worker-status.json').write_text(json.dumps(dict(
                        schema='hmk.worker-status/v1', owner='paired-sleep',
                        updated_ns=stamp*10**9, sleep_triage=triage)))
                    timed = 'active' if active else 'inactive'
                    commands = [
                        Mock(stdout='LoadState=not-found\nActiveState=inactive\n'),
                        Mock(stdout=f'LoadState=loaded\nActiveState={timed}\n'
                                    f'Triggers=dmk-paired-sleep.service\nLastTriggerUSec={trigger}\n'),
                        Mock(stdout=f'LoadState=loaded\nActiveState=inactive\nResult={result}\n'
                                    f'ExecMainStartTimestamp={start}\n'
                                    f'ExecStart={{ argv[]=/program --profile {profile} ; }}\n'),
                    ]
                    output = StringIO()
                    with (patch('sys.argv', ['probe', 'system']),
                          patch('subprocess.run', side_effect=commands),
                          patch('subprocess.check_output', side_effect=lambda args, **kw: args[2]),
                          redirect_stdout(output)):
                        exec(CHECK, {})
                    self.assertEqual(json.loads(output.getvalue())['state'], expected)

    def test_quiet_paired_cycle_is_healthy_only_on_its_bound_native_thread(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import sqlite3
        import time
        from dmk_lifecycle_probe import CHECK

        now = int(time.time())
        bound, moved = 'bound-native-thread', 'other-native-thread'
        claude, other = 'selected-claude-session', 'unselected-claude-session'
        cases = [
            ([bound], 0, False, None, 'healthy'),
            ([bound, moved], 0, False, None, 'dmk_review_source_moved'),
            ([bound, moved], 1, False, None, 'dmk_review_source_moved'),
            ([moved, bound], 0, False, None, 'healthy'),
            ([], 0, False, None, 'healthy'),
            ([bound], 0, True, None, 'healthy'),
            ([bound, moved], 0, True, None, 'dmk_review_source_moved'),
            # An explicit Claude selection captures its listed sessions only.
            ([bound, claude], 0, False, [claude], 'healthy'),
            ([bound, claude], 0, True, [claude], 'healthy'),
            ([claude, bound], 0, False, [claude], 'healthy'),
            ([bound, claude, other], 0, False, [claude], 'dmk_review_source_moved'),
            ([bound, claude], 0, False, [], 'dmk_review_source_moved'),
            # An unreadable selection cannot verify the source, whatever was reviewed.
            ([bound, claude], 0, False, 'malformed', 'dmk_review_source_unreadable'),
            ([bound, claude], 1, False, 'malformed', 'dmk_review_source_unreadable'),
            ([bound, claude], 0, False, [None], 'dmk_review_source_unreadable'),
        ]
        for threads, classified, live, selection, expected in cases:
            with self.subTest(threads=threads, classified=classified, live=live, selection=selection), \
                    tempfile.TemporaryDirectory() as directory:
                state = Path(directory)
                if selection is not None:
                    (state/'claude-binding.json').write_text(json.dumps(
                        dict(schema='dmk.paired-claude-selection/v1', sessions='malformed')
                        if selection == 'malformed' else
                        dict(schema='dmk.paired-claude-selection/v1', receipt_sha256='0'*64,
                             sessions=[dict(session_id=item, first_turn=1, transcript='/private')
                                       for item in selection])))
                registry = state/'native.sqlite3'
                con = sqlite3.connect(registry)
                con.execute('PRAGMA journal_mode=WAL')
                con.executescript(
                    'CREATE TABLE sessions(id INTEGER PRIMARY KEY, codex_thread_id TEXT);'
                    'CREATE TABLE turns(id INTEGER PRIMARY KEY, session_id INTEGER,'
                    ' from_user_id INTEGER, native_thread_id TEXT, status TEXT, completed_at TEXT);'
                    'CREATE TABLE conversation_inputs(local_turn INTEGER);')
                con.execute('INSERT INTO sessions VALUES (1, ?)', (bound,))
                con.executemany('INSERT INTO turns(session_id, from_user_id, native_thread_id)'
                                ' VALUES (1, 7, ?)', [(thread,) for thread in threads])
                con.execute('INSERT INTO conversation_inputs SELECT id FROM turns')
                # An internal notice on another thread moves nothing.
                con.execute("INSERT INTO turns(session_id, from_user_id, native_thread_id) VALUES (1, 7, 'notice')")
                con.execute('INSERT INTO turns(session_id, from_user_id, native_thread_id)'
                            ' VALUES (1, 7, NULL)')
                con.commit()
                if not live:
                    con.close()
                    self.assertFalse(Path(str(registry) + '-wal').exists())
                inbox = sqlite3.connect(state/'capture.sqlite')
                inbox.execute('CREATE TABLE observations(recorded_ns INTEGER, error TEXT)')
                inbox.commit(); inbox.close()
                (state/'binding.json').write_text(json.dumps(dict(
                    human_id=7, binding=dict(selected_session_id=bound))))
                profile = state/'paired.json'
                profile.write_text(json.dumps(dict(state_dir=directory, conversation_db=str(registry))))
                triage = dict(state='caught_up', classified_pages=classified, completed_pages=classified)
                (state/'receiving.json').write_text(json.dumps(dict(
                    state='caught_up', capture_complete=True, triage=triage)))
                (state/'worker-status.json').write_text(json.dumps(dict(
                    schema='hmk.worker-status/v1', owner='paired-sleep',
                    updated_ns=now*10**9, sleep_triage=triage)))
                commands = [
                    Mock(stdout='LoadState=not-found\nActiveState=inactive\n'),
                    Mock(stdout='LoadState=loaded\nActiveState=active\n'
                                f'Triggers=dmk-paired-sleep.service\nLastTriggerUSec={now-5}\n'),
                    Mock(stdout='LoadState=loaded\nActiveState=inactive\nResult=success\n'
                                f'ExecMainStartTimestamp={now-3}\n'
                                f'ExecStart={{ argv[]=/program --profile {profile} ; }}\n'),
                ]
                output = StringIO()
                with (patch('sys.argv', ['probe', 'system']),
                      patch('subprocess.run', side_effect=commands),
                      patch('subprocess.check_output', side_effect=lambda args, **kw: args[2]),
                      redirect_stdout(output)):
                    exec(CHECK, {})
                self.assertEqual(json.loads(output.getvalue())['state'], expected)
                if live:
                    con.close()
                else:
                    # A closed owner store gains no journal files from the observer.
                    self.assertEqual(sorted(path.name for path in state.glob('native.sqlite3*')),
                                     ['native.sqlite3'])

    def test_paired_run_blocked_on_unselected_native_source_is_source_moved(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import time
        from dmk_lifecycle_probe import CHECK

        now = int(time.time())
        for reason, expected in (('native_source_unselected', 'dmk_review_source_moved'),
                                 ('observation_unreadable', 'dmk_review_sleep_blocked')):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as directory:
                state = Path(directory)
                profile = state/'paired.json'
                profile.write_text(json.dumps(dict(state_dir=directory)))
                (state/'receiving.json').write_text(json.dumps(dict(
                    state='blocked', reason_code=reason, alert_id='fictional-alert')))
                (state/'worker-status.json').write_text(json.dumps(dict(
                    schema='hmk.worker-status/v1', owner='paired-sleep', updated_ns=now*10**9)))
                commands = [
                    Mock(stdout='LoadState=not-found\nActiveState=inactive\n'),
                    Mock(stdout='LoadState=loaded\nActiveState=active\n'
                                f'Triggers=dmk-paired-sleep.service\nLastTriggerUSec={now-5}\n'),
                    Mock(stdout='LoadState=loaded\nActiveState=failed\nResult=exit-code\n'
                                f'ExecMainStartTimestamp={now-3}\n'
                                f'ExecStart={{ argv[]=/program --profile {profile} ; }}\n'),
                ]
                output = StringIO()
                with (patch('sys.argv', ['probe', 'system']),
                      patch('subprocess.run', side_effect=commands),
                      patch('subprocess.check_output', side_effect=lambda args, **kw: args[2]),
                      redirect_stdout(output)):
                    exec(CHECK, {})
                self.assertEqual(json.loads(output.getvalue())['state'], expected)

    def test_slow_review_never_hides_that_nothing_new_is_captured(self):
        from contextlib import redirect_stdout
        from datetime import datetime, timezone
        from io import StringIO
        import sqlite3
        from dmk_lifecycle_probe import CHECK

        now = int(time.time())
        hour = 3600
        iso = lambda ago: datetime.fromtimestamp(now-ago*hour, timezone.utc).isoformat()
        mirror = ('newcore-turn:c:d', 'newcore:c:d')
        slow, nothing, moved, unsure = ('dmk_review_' + s for s in (
            'cycle_limited', 'nothing_new', 'source_moved', 'source_unreadable'))
        # hours since the last capture; completed turns (end, native thread, mark of its message); body; state
        both = ('conversation_inputs', 'incoming_updates')
        cases = [
            (20, [(iso(30), 'bound'), (iso(10), 'bound')], 'paired', slow),
            (60, [(iso(50), 'bound'), (iso(1), 'bound')], 'paired', nothing),
            (60, [(f'@{now-50*hour}', 'bound')], 'paired', nothing),
            (60, [(iso(70), 'bound')], 'paired', slow),
            (2, [(iso(1), 'other')], 'paired', moved),
            (60, [(iso(50), 'other')], 'store', nothing),
            (20, [(iso(10), 'other')], 'store', slow),
            # The wait counts from the end of the turn, and IDs give no order.
            (60, [(iso(24), 'other')], 'store', slow),
            (60, [(iso(26), 'other'), (iso(70), 'other')], 'store', nothing),
            (60, [(iso(50), 'other')], 'paused', slow),
            # An answer of the new core that the Gateway wrote down: nothing to capture, and it hides nothing.
            (60, [(iso(50), 'bound', mirror)], 'paired', slow),
            (60, [(iso(50), 'other', mirror)], 'store', slow),
            (60, [('not a date', 'other', mirror)], 'store', slow),
            (60, [(iso(50), 'other', mirror), (iso(48), 'other')], 'store', nothing),
            (60, [(iso(48), 'bound'), (iso(50), 'bound', mirror)], 'paired', nothing),
            # Only the whole mark says so.
            (60, [(iso(50), 'other', ('native-turn', 'newcore:c:d'))], 'store', nothing),
            (60, [(iso(50), 'other', ('newcore-turn:c:d', 'item'))], 'store', nothing),
            (60, [(iso(50), 'other', ('newcore-turn:c:d', 'newcore:c:e'))], 'store', nothing),
            (60, [(iso(50), 'other', ('newcore-turn:', 'newcore:'))], 'store', nothing),
            # A notice on the same account is nobody's message: it is no gap, and hides none.
            (60, [(iso(50), 'bound', 'notice')], 'paired', slow),
            (60, [(iso(50), 'other', 'notice'), ('not a date', 'other', 'notice')], 'store', slow),
            (None, [(iso(50), 'bound', 'notice')], 'paired', slow),
            (60, [(iso(48), 'bound'), (iso(50), 'bound', 'notice')], 'paired', nothing),
            # Either way in links it, and a store without messages cannot say it.
            (60, [(iso(50), 'bound', 'telegram')], 'paired', nothing),
            (60, [(iso(50), 'bound', 'notice')], 'paired', unsure, ()),
            (60, [(iso(50), 'other')], 'store', unsure, ()),
            (60, [(iso(50), 'bound', 'telegram')], 'paired', nothing, ('incoming_updates',)),
            # In a topic the link is the instruction; one that a session wrote is not the person's.
            (60, [(iso(50), 'other', 'topic')], 'store', nothing),
            (60, [(iso(50), 'other', 'session')], 'store', slow),
            (60, [(iso(50), 'other', 'session'), (iso(49), 'other', 'topic')], 'store', nothing),
            # Without its author, an instruction neither hides the person's latest turn nor their gap.
            (30, [(iso(50), 'other', 'telegram'), (iso(49), 'bound', 'session')], 'paired',
             moved),
            (30, [(iso(50), 'other', 'telegram'), (iso(49), 'bound', 'session')], 'paired', unsure,
             both, 'no authors'),
            (60, [(iso(50), 'bound', 'topic')], 'paired', nothing),
            (60, [(iso(50), 'bound', 'topic')], 'paired', unsure, both, 'null author'),
            (60, [(iso(50), 'other', 'topic')], 'store', unsure, both, 'no authors'),
            (60, [(iso(50), 'bound', 'topic')], 'paired', unsure, both, 'null input'),
            # Stores with direct links only need no authors.
            (60, [(iso(50), 'bound', 'telegram')], 'paired', nothing, both, 'no instructions'),
            # What cannot be compared clears nothing.
            (None, [(iso(50), 'other')], 'store', unsure),
            (None, [], 'store', slow),
            (60, [('not a date', 'other')], 'store', unsure),
            (60, [(None, 'other')], 'store', unsure),
            (60, [('@NaN', 'other')], 'store', unsure),
            (60, [('not a date', 'other'), (iso(48), 'other')], 'store', nothing),
            (60, [(iso(48), 'other'), ('not a date', 'other')], 'store', nothing),
            ('absent', [(iso(50), 'other')], 'store', unsure),
            ('absent', [(iso(50), 'bound')], 'paired', unsure),
            # An enrolled session that is gone is not a quiet one.
            (60, [(iso(48), 'bound')], 'rebound', unsure),
            (60, [], 'rebound', unsure),
            (60, [(iso(48), 'bound')], 'unbound', unsure),
            (60, [], 'paired', slow),
            # No store is named: neither healthy nor slow.
            (60, [(iso(50), 'other')], 'unnamed', 'dmk_review_source_not_compared'),
        ]
        for last, turns, kind, expected, *rest in cases:
            kept, broken = (*rest, None) if len(rest) == 1 else rest or (both, None)
            for caught_up in (False, True):
                with (self.subTest(kind=kind, expected=expected, last=last, caught_up=caught_up),
                      tempfile.TemporaryDirectory() as directory):
                    state = Path(directory)
                    if last != 'absent':
                        con = sqlite3.connect(state/'capture.sqlite')
                        con.execute('CREATE TABLE observations(recorded_ns INTEGER, error TEXT)')
                        if last:
                            con.execute('INSERT INTO observations VALUES (?, NULL)', ((now-last*hour)*10**9,))
                        con.commit(); con.close()
                    con = sqlite3.connect(state/'native.sqlite3')
                    con.executescript(
                        'CREATE TABLE sessions(id INTEGER PRIMARY KEY, codex_thread_id TEXT);'
                        'CREATE TABLE turns(id INTEGER PRIMARY KEY, session_id INTEGER, from_user_id INTEGER,'
                        ' native_thread_id TEXT, status TEXT, completed_at TEXT);'
                        "INSERT INTO sessions VALUES (1, '%s');" % ('replacement' if kind == 'rebound' else 'bound'))
                    con.executemany("INSERT INTO turns(session_id, from_user_id, completed_at, native_thread_id, status)"
                                    " VALUES (1, 7, ?, ?, 'completed')", [turn[:2] for turn in turns])
                    for table, link in (('conversation_inputs', 'local_turn'), ('incoming_updates', 'turn_id')):
                        if table in kept:
                            con.execute(f'CREATE TABLE {table}({link} INTEGER)')
                            con.executemany(f'INSERT INTO {table} VALUES (?)', [
                                (n,) for n, turn in enumerate(turns, 1) if turn[2:] not in (('notice',), ('topic',), ('session',))
                                and (turn[2:] == ('telegram',)) == (table == 'incoming_updates')])
                    asked = [(n, turn[2]) for n, turn in enumerate(turns, 1) if turn[2:] in (('topic',), ('session',))]
                    if asked or broken == 'no instructions':
                        con.execute('CREATE TABLE interaction_instructions(input_id INTEGER, doc TEXT)')
                        con.executemany('INSERT INTO interaction_instructions VALUES (?, ?)', [
                            (None if broken == 'null input' else n, json.dumps(dict(local_turn=n))) for n, _ in asked])
                    if asked and broken != 'no authors':
                        con.execute('CREATE TABLE interaction_session_authors(input_id INTEGER)')
                        con.executemany('INSERT INTO interaction_session_authors VALUES (?)',
                                        [(n,) for n, author in asked if author == 'session']
                                        + [(None,)] * (broken == 'null author'))
                    marked = [(*turn[2], n) for n, turn in enumerate(turns, 1)
                              if len(turn) > 2 and isinstance(turn[2], tuple)]
                    if marked:  # an older store has no such table
                        con.execute('CREATE TABLE interaction_native_messages(native_turn TEXT, item_id TEXT,'
                                    ' local_turn INTEGER)')
                        con.executemany('INSERT INTO interaction_native_messages VALUES (?, ?, ?)',
                                        marked)
                    con.commit(); con.close()
                    (state/'binding.json').write_text(json.dumps(dict(
                        human_id=7, binding=dict(selected_session_id=None if kind == 'unbound' else 'bound'))))
                    (state/'pair.json').write_text(json.dumps(dict(
                        state_dir=directory, conversation_db=str(state/'native.sqlite3'))))
                    paired = dict(paired_profile=str(state/'pair.json')) if kind in ('paired', 'rebound', 'unbound') else {}
                    worker = state/'worker.json'
                    worker.write_text(json.dumps(dict(state_dir=directory, inbox=str(state/'capture.sqlite'),
                                                      sleep_triage=paired)))
                    phases = {name: dict(state='complete') for name in ('capture', 'organization', 'index')}
                    if kind == 'paused':
                        phases['capture'] = dict(state='idle', reason_code='capture_paused')
                    (state/'worker-status.json').write_text(json.dumps(dict(
                        schema='hmk.worker-status/v1', updated_ns=now*10**9, state='idle',
                        backup=dict(state='current'), phases=phases,
                        sleep_triage=dict(state='caught_up' if caught_up else 'pending', completed_pages=32,
                                          classified_pages=1, source='paired_conversation', capture_complete=True))))
                    commands = [
                        Mock(stdout='LoadState=loaded\nActiveState=active\n'
                                    f'Triggers=hmk-memory-worker.service\nLastTriggerUSec={now-5}\n'),
                        Mock(stdout=f'LoadState=loaded\nActiveState=inactive\nExecMainStartTimestamp={now-3}\n'
                                    f'ExecStart={{ argv[]=/program --profile {worker} ; }}\n'),
                    ]
                    arguments = ['probe', 'system'] + ([] if kind in ('paired', 'rebound', 'unbound', 'unnamed') else [str(state/'native.sqlite3')])
                    output = StringIO()
                    with (patch('sys.argv', arguments), patch('subprocess.run', side_effect=commands),
                          patch('subprocess.check_output', side_effect=lambda args, **kw: args[2]),
                          redirect_stdout(output)):
                        exec(CHECK, {})
                    self.assertEqual(json.loads(output.getvalue())['state'],
                                     'healthy' if caught_up and expected == slow else expected)

    def test_every_review_error_is_delivered_once_when_it_begins(self):
        from service_monitor import DMK_LIFECYCLE_STATES
        warnings = {'dmk_review_no_eligible_input', 'dmk_review_cycle_limited', 'dmk_review_source_not_compared'}
        errors = sorted(DMK_LIFECYCLE_STATES - warnings - {'healthy'})
        day = 86400
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            cfg = configuration(path)
            cfg['targets'] = [dict(id='review', resource_ref='fictional-memory', kind='dmk_lifecycle',
                                   command=['/configured/dmk-lifecycle'])]
            notices = {}
            def call(method, route, value):
                # The service's rule: one delivery per incident and state.
                if value.get('processing_state') == 'open':
                    notices.setdefault(value['incident_id'], (value['severity'], value['summary']))
                return {k: value[k] for k in ('producer_id', 'incident_id', 'revision') if k in value}
            client = Mock(); client.call.side_effect = call
            monitor = Monitor(cfg, client)
            now = 2_000_000_000
            texts = {}
            def see(reason, after=61):
                nonlocal now
                now += after
                known = set(notices)
                monitor.transition(cfg['targets'][0], reason, now)
                monitor.flush()
                return [notices[key] for key in notices if key not in known]
            for error in errors:
                see('healthy')
                (severity, texts[error]), = see(error)
                self.assertEqual(severity, 'error')
            self.assertEqual(len(set(texts.values())), len(errors))
            for before in sorted(DMK_LIFECYCLE_STATES):
                for error in errors:
                    if before == error:
                        continue
                    with self.subTest(before=before, error=error):
                        see('healthy')
                        see(before)
                        self.assertEqual(see(error), [('error', texts[error])])
                        # Repeated, hidden for a while and back: the same episode.
                        hidden = 'dmk_review_cycle_limited' if before == 'healthy' else before
                        self.assertEqual(see(error, 5) + see(error) + see(hidden) + see(error, day), [])
                        # Away for more than a day: it begins again.
                        see('dmk_review_cycle_limited')
                        self.assertEqual(see(error, 2*day), [('error', texts[error])])
            monitor.close()

    def test_supervised_pair_does_not_inherit_old_scope_or_empty_run_as_health(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import time
        from dmk_lifecycle_probe import CHECK
        now = int(time.time())
        phases = {name: dict(state='complete') for name in ('capture', 'organization', 'index')}
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory)
            pair = local/'pair.json'
            pair.write_text(json.dumps(dict(state_dir=directory)))
            worker = local/'profile.json'
            worker.write_text(json.dumps(dict(state_dir=directory, sleep_triage=dict(paired_profile=str(pair)))))
            cases = [
                ('', now-3, 'paired_conversation', 1, 'dmk_review_unconfirmed'),
                (str(now-5), now-6, 'paired_conversation', 1, 'dmk_review_unconfirmed'),
                (str(now-5), now-3, 'previous_capture', 1, 'dmk_review_unconfirmed'),
                (str(now-5), now-3, 'paired_conversation', 0, 'dmk_review_unconfirmed'),
                (str(now-5), now-3, 'paired_conversation', 1, 'dmk_review_source_not_compared'),
            ]
            for last, start, source, classified, expected in cases:
                with self.subTest(last=last, source=source, classified=classified):
                    status = dict(schema='hmk.worker-status/v1', updated_ns=now*10**9,
                                  state='idle', backup=dict(state='current'), phases=phases,
                                  sleep_triage=dict(state='caught_up', source=source, capture_complete=True,
                                                    classified_pages=classified))
                    (local/'worker-status.json').write_text(json.dumps(status))
                    commands = [
                        Mock(stdout='LoadState=loaded\nActiveState=active\n'
                                    f'Triggers=hmk-memory-worker.service\nLastTriggerUSec={last}\n'),
                        Mock(stdout='LoadState=loaded\nActiveState=inactive\n'
                                    f'ExecMainStartTimestamp={start}\nExecStart={{ argv[]=/program --profile {worker} ; }}\n'),
                    ]
                    output = StringIO()
                    with (patch('sys.argv', ['probe', 'user']),
                          patch('subprocess.run', side_effect=commands),
                          patch('subprocess.check_output', side_effect=lambda args, **kw: args[2]),
                          redirect_stdout(output)):
                        exec(CHECK, {})
                    self.assertEqual(json.loads(output.getvalue())['state'], expected)
    def test_matrix_reader_only_defers_recent_orderly_transitions(self):
        from subprocess import CompletedProcess
        target = dict(id='matrix', resource_ref='host', kind='unit', unit='matrix.service',
                      scope='system', receiving_command=['/selected-reader'])
        cases = [
            ('inactive', 'success', '0', '100000000', 164, 'healthy', 'unit_inactive', True),
            ('active', 'success', '0', '100000000', 164, 'matrix_status_socket_missing',
             'matrix_status_socket_missing', True),
            ('active', 'success', '0', '100000000', 175, 'matrix_status_socket_missing',
             'matrix_status_socket_missing', False),
            ('active', 'success', '0', '100000000', 164, 'healthy', 'healthy', False),
            ('active', 'success', '1', '100000000', 164, 'matrix_status_socket_missing',
             'matrix_status_socket_missing', False),
            ('active', 'success', '0', '0', 164, 'matrix_status_socket_missing',
             'matrix_status_socket_missing', False),
            ('active', 'success', '0', '100000000', 164, 'matrix_roster_invalid',
             'matrix_roster_invalid', False),
            ('failed', 'exit-code', '0', '100000000', 164, 'healthy', 'unit_inactive', False),
        ]
        for state, result, restarts, exited, now, reading, expected, pending in cases:
            with self.subTest(state=state, result=result, reading=reading, now=now):
                props = (f'LoadState=loaded\nActiveState={state}\nResult={result}\n'
                         f'NRestarts={restarts}\nActiveExitTimestampMonotonic={exited}\n'
                         'ActiveEnterTimestampMonotonic=150000000\n')
                selected = dict(target)
                with patch('service_monitor.subprocess.run', return_value=CompletedProcess(
                        [], 0, stdout=props)), patch('service_monitor.matrix_receiving',
                        return_value=reading), patch('service_monitor.time.monotonic', return_value=now):
                    self.assertEqual(probe(selected), expected)
                self.assertEqual(selected.get('_matrix_restart_pending', False), pending)

    def test_conversation_access_requires_full_roster_and_reports_binding_failure(self):
        from subprocess import CompletedProcess
        origins = ['https://first.dmn.homes', 'https://second.dmn.homes']
        target = dict(id='conversation-access', resource_ref='host', kind='conversation_access',
                      command=['/usr/bin/python3', '/selected/access_probe.py', *origins])
        with tempfile.TemporaryDirectory() as directory:
            cfg = configuration(Path(directory))
            Monitor.validate(dict(cfg, targets=[*cfg['targets'], target]))
            with self.assertRaises(ValueError):
                Monitor.validate(dict(cfg, targets=[dict(target, command=target['command'] + [origins[0]])]))
        for states, exit_code, expected in (
                (['ready', 'ready'], 0, 'healthy'),
                (['ready', 'receiver_binding_changed'], 1, 'conversation_access_needs_requalification'),
                (['unexpected_entry_response', 'ready'], 1, 'conversation_entry_unavailable'),
                (['ready'], 0, 'observation_unreadable'),
                (['ready', 'alerts_binding_changed'], 0, 'observation_unreadable'),
                (['ready', 'ready'], 2, 'observation_unreadable')):
            output = json.dumps(dict(schema='daimonapp.conversation-access-observation/v1',
                                     scope='anonymous_public_entry', receivers=[
                                         dict(origin=origin, state=state)
                                         for origin, state in zip(origins, states)]))
            with self.subTest(states=states, exit_code=exit_code), patch(
                    'service_monitor.subprocess.run',
                    return_value=CompletedProcess(target['command'], exit_code, output, '')), patch(
                    'service_monitor.time.sleep'):
                self.assertEqual(probe(target), expected)

    def test_conversation_access_confirms_transient_failure_twice(self):
        # A Home over a slow tunnel (about 3.2 s per probe) can miss two probes
        # in a row while staying reachable: confirm at 4 s and again at 8 s.
        from subprocess import CompletedProcess
        origins = ['https://first.dmn.homes', 'https://second.dmn.homes']
        target = dict(id='conversation-access', resource_ref='host', kind='conversation_access',
                      command=['/usr/bin/python3', '/selected/access_probe.py', *origins])
        def result(states):
            return CompletedProcess(target['command'], 0 if set(states) == {'ready'} else 1, json.dumps(dict(
                schema='daimonapp.conversation-access-observation/v1', scope='anonymous_public_entry',
                receivers=[dict(origin=origin, state=state) for origin, state in zip(origins, states)])), '')
        ready = ['ready', 'ready']
        down = ['transport_unavailable', 'ready']
        for name, reads, expected, sleeps in (
                ('healthy first', [ready], 'healthy', []),
                ('recovers at 4 s', [down, ready], 'healthy', [4]),
                ('recovers at 8 s', [down, ['unexpected_entry_response', 'ready'], ready], 'healthy', [4, 8]),
                ('both receivers recover at 8 s',
                 [['unexpected_access_response', 'transport_unavailable'], down, ready], 'healthy', [4, 8]),
                ('confirmed twice', [down, ['unexpected_entry_response', 'ready'], down],
                 'conversation_entry_unavailable', [4, 8]),
                ('binding change first', [['receiver_binding_changed', 'transport_unavailable']],
                 'conversation_access_needs_requalification', []),
                ('binding change at 4 s', [down, ['ready', 'receiver_binding_changed']],
                 'conversation_access_needs_requalification', [4]),
                ('unreadable at 4 s', [down, CompletedProcess(target['command'], 2, '', '')],
                 'observation_unreadable', [4])):
            side_effect = [r if isinstance(r, CompletedProcess) else result(r) for r in reads]
            with self.subTest(name), patch('service_monitor.subprocess.run',
                                           side_effect=side_effect + [result(ready)]) as run, patch(
                    'service_monitor.time.sleep') as sleep:
                self.assertEqual(probe(target), expected)
                self.assertEqual(run.call_count, len(reads))
                self.assertEqual([call.args[0] for call in sleep.call_args_list], sleeps)
                last = reads[-1]
                if isinstance(last, list):
                    self.assertEqual(target['_conversation_receivers'],
                                     [{'id': 'first', 'state': last[0]}, {'id': 'second', 'state': last[1]}])

    def test_each_body_unit_is_selectable_within_a_bound(self):
        def unit(i):
            return dict(id=f'body-{i}', resource_ref='fictional-host', kind='unit',
                        unit=f'fictional-body-{i}.service', scope='user')
        with tempfile.TemporaryDirectory() as directory:
            cfg = configuration(Path(directory))
            others = [dict(id=f'web-{i}', resource_ref='fictional-host', kind='http_health',
                           base_url='http://127.0.0.1:10086') for i in range(4)]
            Monitor.validate(dict(cfg, targets=others + [unit(i) for i in range(36)]))
            with self.assertRaises(ValueError):
                Monitor.validate(dict(cfg, targets=others + [unit(i) for i in range(37)]))
            with self.assertRaises(ValueError):
                Monitor.validate(dict(cfg, targets=[dict(t, id=f'web-{i}') for i, t in
                                                    enumerate(others * 5)]))

    def test_scheduled_jobs_have_bounded_room_of_their_own(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = configuration(Path(directory))
            job = lambda i: dict(id=f'job-{i}', resource_ref='host', kind='scheduled_job', scope='user', timer='job.timer',
                                 unit='job.service', max_age_seconds=7200, max_run_seconds=300)
            unit = lambda i: dict(id=f'unit-{i}', resource_ref='host', kind='unit', unit='body.service')
            Monitor.validate(dict(cfg, targets=[unit(i) for i in range(40)] + [job(i) for i in range(12)]))
            for units, jobs in ((40, 13), (41, 12)):
                with self.subTest(units=units, jobs=jobs), self.assertRaises(ValueError):
                    Monitor.validate(dict(cfg, targets=[unit(i) for i in range(units)] + [job(i) for i in range(jobs)]))

    def test_a_refused_selection_says_why(self):
        units=[dict(id=f'u{i}',resource_ref=f'u{i}',kind='unit',unit=f'u{i}.service') for i in range(42)]
        base=dict(producer_id='p',observer_id='o',receiving_scope='s')
        Monitor.validate(dict(base,targets=units[:40]))
        for targets,why in ((units[:41],'41 targets selected; from 1 to 40 fit'),
                            (units[:2]+units[:1],'identifier is repeated'),
                            ([dict(units[0],scope='private-value')],'explicit user/system unit scope required'),
                            ([dict(units[0],id='private value')],'opaque identifier required'),
                            ('private-value','unexpected failure')):
            with self.subTest(why=why),tempfile.TemporaryDirectory() as directory:
                config=Path(directory)/'config.json'
                config.write_text(json.dumps(dict(base,targets=targets)));config.chmod(0o600)
                ran=subprocess.run([sys.executable,str(Path(__file__).resolve().parents[1]/'scripts/service_monitor.py'),'--config',str(config)],
                                   capture_output=True,text=True)
                self.assertEqual(ran.returncode,2)
                self.assertIn(why,json.loads(ran.stdout)['detail'])
                self.assertNotIn('private',ran.stdout+ran.stderr)
        ran=subprocess.run([sys.executable,str(Path(__file__).resolve().parents[1]/'scripts/service_monitor.py'),
                            '--config','/nowhere/private.json'],capture_output=True,text=True)
        self.assertEqual(json.loads(ran.stdout)['detail'],'unexpected failure')
        self.assertNotIn('private',ran.stdout+ran.stderr)

    def test_explicit_https_group_is_bounded_and_credential_free(self):
        target=dict(id='deployment',resource_ref='fictional-host',kind='https_health_group',
                    endpoints=[dict(id='one',url='https://one.example/interaction/health'),
                               dict(id='two',url='https://two.example/interaction/health')])
        with tempfile.TemporaryDirectory() as directory:
            cfg=configuration(Path(directory));Monitor.validate(dict(cfg,targets=[target]))
            invalid=[None,[],target['endpoints']*3,[dict(id='one',url='http://one.example/health')],
                     [dict(id='one',url='https://user:secret@one.example/health')],
                     [dict(id='one',url='https://one.example/health?token=secret')],
                     [dict(id='one',url='https://one.example/health#fragment')],
                     [dict(id='one',url='https://one.example:invalid/health')],
                     [dict(id='one',url='https://one.example/health',extra=True)],
                     [target['endpoints'][0],target['endpoints'][0]]]
            for entries in invalid:
                with self.subTest(entries=entries),self.assertRaises(ValueError):
                    Monitor.validate(dict(cfg,targets=[dict(target,endpoints=entries)]))
            groups=[dict(target,id=str(i)) for i in range(3)]
            with self.assertRaises(ValueError):Monitor.validate(dict(cfg,targets=groups))

    def test_disabled_group_is_intentional_standby_without_network_access(self):
        with patch('service_monitor.read_json',side_effect=AssertionError('disabled reader')):
            self.assertEqual(probe(dict(kind='https_health_group',enabled=False,endpoints=[])),'standby')
        with tempfile.TemporaryDirectory() as directory:
            cfg=configuration(Path(directory))
            target=dict(id='deployment',resource_ref='fictional-host',kind='https_health_group',
                        enabled=False,endpoints=[dict(id='one',url='https://one.example/health')])
            Monitor.validate(dict(cfg,targets=[target]))
            with self.assertRaises(ValueError):
                Monitor.validate(dict(cfg,targets=[dict(target,enabled='false')]))

    def test_existing_reconciliation_disables_and_restores_only_group(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory);cfg=configuration(path)
            group=dict(id='deployment',resource_ref='fictional-host',kind='https_health_group',
                       endpoints=[dict(id='one',url='https://one.example/health')])
            cfg=dict(cfg,targets=cfg['targets']+[group]);disabled=dict(cfg,targets=cfg['targets'][:-1]+[dict(group,enabled=False)])
            client=Mock();pending=path/'pending';pending.write_bytes(b'keep')
            monitor=Monitor(cfg,client)
            try:
                monitor.relocate(disabled,now=100)
                self.assertEqual(probe(disabled['targets'][-1]),'standby')
                self.assertEqual(monitor.config['targets'][0],cfg['targets'][0])
            finally:monitor.close()
            monitor=Monitor(disabled,client)
            try:monitor.relocate(cfg,now=101)
            finally:monitor.close()
            monitor=Monitor(cfg,client)
            try:self.assertEqual(pending.read_bytes(),b'keep')
            finally:monitor.close()
            client.call.assert_not_called()

    def test_group_needs_every_endpoint_and_retains_no_payload(self):
        target=dict(kind='https_health_group',endpoints=[dict(id=str(i),url=str(i)) for i in range(4)])
        for fault in (None,False,'unavailable','bad-json'):
            def read(url):
                if url=='2' and fault=='unavailable':raise OSError('private network detail')
                if url=='2' and fault=='bad-json':raise ValueError('private response')
                return {'ok':False if url=='2' and fault is False else True,'private':'not retained'}
            with self.subTest(fault=fault),patch('service_monitor.read_json',side_effect=read) as calls:
                self.assertEqual(probe(target),'healthy' if fault is None else 'health_unavailable')
                self.assertEqual(calls.call_count,4)

    def test_scheduled_dependency_needs_actual_timer_and_ordered_pull_in(self):
        target=dict(id='packages',resource_ref='host',kind='scheduled_job',scope='system',
                    timer='daily.timer',trigger_unit='daily.service',unit='packages.service',
                    max_age_seconds=93600,max_run_seconds=900)
        with tempfile.TemporaryDirectory() as directory:
            cfg=configuration(Path(directory));Monitor.validate(dict(cfg,targets=[target]))
            for bad in [dict(target,trigger_unit=None),dict(target,trigger_unit='other.service'),
                        dict(target,trigger_unit='daily.timer'),dict(target,timer='unrelated.timer')]:
                with self.subTest(target=bad),self.assertRaises(ValueError):
                    Monitor.validate(dict(cfg,targets=[bad]))
        timer='LoadState=loaded\nActiveState=active\nUnitFileState=enabled\nTriggers=daily.service\n'
        job='LoadState=loaded\nActiveState=inactive\nResult=success\nExecMainStatus=0\nExecMainExitTimestampMonotonic=9000000000\n'
        trigger='LoadState=loaded\nWants=network.service packages.service\nAfter=packages.service network.service\n'
        cases=[(timer,job,trigger,'healthy'),
               (timer,job,trigger.replace('Wants=network.service packages.service','Wants=network.service'),'unit_inactive'),
               (timer,job,trigger.replace('After=packages.service network.service','After=network.service'),'unit_inactive'),
               (timer.replace('Triggers=daily.service','Triggers=other.service'),job,trigger,'unit_inactive'),
               (timer,job,trigger.replace('LoadState=loaded','LoadState=not-found'),'unit_inactive'),
               (timer,job.replace('Result=success','Result=exit-code').replace('Status=0','Status=1'),trigger,'scheduled_check_failed'),
               (timer,job.replace('9000000000','1000000000'),trigger,'health_unavailable'),
               (timer,job,trigger.replace('Wants=','Requires='),'healthy')]
        for t,j,s,expected in cases:
            with self.subTest(expected=expected,t=t,j=j,s=s),patch('service_monitor.subprocess.run',
                    side_effect=[Mock(returncode=0,stdout=t),Mock(returncode=0,stdout=j),Mock(returncode=0,stdout=s)]),\
                 patch('service_monitor.Path.read_text',return_value='100000 0'):
                self.assertEqual(probe(target),expected)

    def test_scheduled_job_distinguishes_disabled_failed_stale_and_running(self):
        target = dict(kind='scheduled_job', scope='user', timer='cleanup.timer',
                      unit='cleanup.service', max_age_seconds=7200, max_run_seconds=300)
        timer = 'LoadState=loaded\nActiveState=active\nUnitFileState=enabled\n'
        job = 'LoadState=loaded\nActiveState=inactive\nResult=success\nExecMainStatus=0\nExecMainExitTimestampMonotonic=9000000000\n'
        cases = [(timer, job, 'healthy'),
                 (timer.replace('enabled','disabled'), job, 'unit_inactive'),
                 (timer.replace('active','inactive'), job, 'unit_inactive'),
                 (timer, job.replace('success','exit-code').replace('Status=0','Status=1'), 'scheduled_check_failed'),
                 (timer, job.replace('9000000000','1000000000'), 'health_unavailable'),
                 (timer, job.replace('9000000000','0'), 'health_unavailable'),
                 (timer, job.replace('9000000000','11000000000'), 'health_unavailable'),
                 (timer, 'LoadState=loaded\nActiveState=activating\nExecMainStartTimestampMonotonic=9900000000\n', 'healthy'),
                 (timer, 'LoadState=loaded\nActiveState=activating\nExecMainStartTimestampMonotonic=9000000000\n', 'health_unavailable')]
        for t,j,expected in cases:
            with self.subTest(expected=expected,t=t,j=j), patch('service_monitor.subprocess.run',
                    side_effect=[Mock(returncode=0,stdout=t),Mock(returncode=0,stdout=j)]), patch(
                    'service_monitor.Path.read_text', return_value='10000 0'):
                self.assertEqual(probe(target), expected)

    def test_daily_cadence_grace_never_hides_failed_or_missed_runs(self):
        target = dict(kind='scheduled_job', scope='system', timer='daily.timer',
                      unit='daily.service', max_age_seconds=93600, max_run_seconds=900)
        timer = 'LoadState=loaded\nActiveState=active\nUnitFileState=enabled\n'
        job = ('LoadState=loaded\nActiveState=inactive\nResult=success\n'
               'ExecMainStatus=0\nExecMainExitTimestampMonotonic=5000000000\n')
        cases = [(job, 'healthy'),
                 (job.replace('5000000000', '1000000'), 'health_unavailable'),
                 (job.replace('success', 'exit-code').replace('Status=0', 'Status=2'),
                  'scheduled_check_failed'),
                 ('LoadState=loaded\nActiveState=activating\n'
                  'ExecMainStartTimestampMonotonic=94000000000\n', 'health_unavailable')]
        for actual, expected in cases:
            with self.subTest(expected=expected), patch('service_monitor.subprocess.run',
                    side_effect=[Mock(returncode=0,stdout=timer),Mock(returncode=0,stdout=actual)]), patch(
                    'service_monitor.Path.read_text', return_value='95000 0'):
                self.assertEqual(probe(target), expected)

    def test_scheduled_job_age_is_bounded_with_daily_grace(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = configuration(Path(directory))
            target = dict(id='daily',resource_ref='host',kind='scheduled_job',scope='system',
                          timer='daily.timer',unit='daily.service',max_run_seconds=900)
            for age in (60, 86400, 93600, 172800):
                Monitor.validate(dict(cfg,targets=[dict(target,max_age_seconds=age)]))
            for age in (59, 172801, True, '93600'):
                with self.subTest(age=age), self.assertRaises(ValueError):
                    Monitor.validate(dict(cfg,targets=[dict(target,max_age_seconds=age)]))

    def test_matrix_process_is_not_receiving_readiness(self):
        target = dict(kind='matrix_receiving', command=['/fictional/adapter'])
        for ready, expected in [(True, 'healthy'), (False, 'matrix_reader_unavailable')]:
            value = dict(schema='dm.monitor.matrix-receiving/v1', ready=ready)
            result = Mock(returncode=0, stdout=json.dumps(value))
            with patch('service_monitor.subprocess.run', return_value=result) as run:
                self.assertEqual(matrix_receiving(target['command']), expected)
                self.assertEqual(run.call_args.kwargs['timeout'], 12)
        for state in ('matrix_local_capability_expiring', 'matrix_listener_unavailable',
                      'matrix_probe_contended', 'matrix_roster_contended',
                      'matrix_gate_not_selected', 'matrix_runtime_binding_changed',
                      'matrix_reader_coverage_incomplete', 'matrix_reader_authority_unavailable',
                      'matrix_roster_invalid', 'matrix_roster_unavailable',
                      'matrix_status_socket_missing', 'matrix_status_socket_refused',
                      'matrix_status_socket_timeout'):
            result = Mock(returncode=0, stdout=json.dumps(dict(schema='dm.monitor.matrix-receiving/v2', state=state)))
            with patch('service_monitor.subprocess.run', return_value=result):
                self.assertEqual(matrix_receiving(target['command']), state)
        for result in [Mock(returncode=1, stdout='private failure'),
                       Mock(returncode=0, stdout='{}'),
                       Mock(returncode=0, stdout='x'*4097)]:
            with patch('service_monitor.subprocess.run', return_value=result):
                self.assertEqual(matrix_receiving(target['command']), 'observation_unreadable')
        with patch('service_monitor.subprocess.run', side_effect=OSError()):
            self.assertEqual(matrix_receiving(target['command']), 'observation_unreadable')

    def test_external_health_requires_actual_bounded_remote_response(self):
        target = dict(kind='http_health', base_url='http://127.0.0.1:12345')
        for value, expected in [({'ok': True}, 'healthy'), ({'ok': False}, 'health_unavailable'),
                                ({'ok': 'true'}, 'health_unavailable'), ({}, 'health_unavailable')]:
            with patch('service_monitor.read_json', return_value=value) as read:
                self.assertEqual(probe(target), expected)
                read.assert_called_once_with('http://127.0.0.1:12345/health')
        for error in (OSError(), ValueError()):
            with patch('service_monitor.read_json', side_effect=error):
                self.assertEqual(probe(target), 'health_unavailable')

    def test_a_home_without_its_list_is_not_healthy(self):
        target = dict(kind='home_catalog', base_url='http://127.0.0.1:12345')
        entry = dict(id='fictional', title='private title')
        for value, expected in [([entry], 'healthy'), ([], 'health_unavailable'),
                                ([entry, {}], 'health_unavailable'), ([{'id': 1}], 'health_unavailable'),
                                ({'schema': 1, 'pins': []}, 'health_unavailable'),
                                (None, 'health_unavailable')]:
            with patch('service_monitor.read_json', return_value=value) as read:
                self.assertEqual(probe(target), expected)
                self.assertEqual(read.call_args.args, ('http://127.0.0.1:12345/catalog.json',))
        for error in (OSError(), ValueError()):
            with patch('service_monitor.read_json', side_effect=error):
                self.assertEqual(probe(target), 'health_unavailable')

    def test_process_up_is_not_connected_or_operational(self):
        for status,expected in [({'running':False,'extension_connected':False},'daemon_unavailable'),
                                ({'running':True,'extension_connected':False},'extension_disconnected'),
                                ({'running':True},'observation_unreadable')]:
            with patch('service_monitor.read_json',return_value=status) as read:
                self.assertEqual(probe(dict(kind='webbridge',base_url='http://127.0.0.1:10086')),expected)
                self.assertEqual(read.call_count,1)
        with patch('service_monitor.read_json',side_effect=[{'running':True,'extension_connected':True},{'ok':False,'error':'private server text'}]):
            self.assertEqual(probe(dict(kind='webbridge',base_url='http://127.0.0.1:10086')),'extension_unresponsive')

    def test_selected_matrix_unit_also_requires_its_reader_gate(self):
        target = dict(kind='unit', unit='fictional.service', scope='system',
                      receiving_command=['/fictional/health'])
        for state, calls in [('active', 1), ('inactive', 0)]:
            result = Mock(returncode=0, stdout=f'LoadState=loaded\nActiveState={state}\n')
            with patch('service_monitor.subprocess.run', return_value=result), patch(
                    'service_monitor.matrix_receiving', return_value='matrix_reader_unavailable') as reader:
                self.assertEqual(probe(target), 'matrix_reader_unavailable' if calls else 'unit_inactive')
                self.assertEqual(reader.call_count, calls)

    def test_system_and_user_unit_observation_use_the_selected_scope(self):
        result=Mock(returncode=0,stdout='LoadState=loaded\nActiveState=active\n')
        for scope in ['user','system']:
            with patch('service_monitor.subprocess.run',return_value=result) as run:
                self.assertEqual(probe(dict(kind='unit',unit='fictional.service',scope=scope)),'healthy')
                self.assertEqual('--user' in run.call_args.args[0],scope=='user')

    def test_on_demand_stop_is_standby_but_failure_is_not(self):
        target = dict(kind='webbridge', base_url='http://127.0.0.1:10086',
                      demand_unit='fictional-browser.service')
        for state, sub, expected in [('inactive', 'dead', 'standby'),
                                     ('failed', 'failed', 'unit_inactive'),
                                     ('activating', 'start', 'observation_unreadable')]:
            result = Mock(returncode=0, stdout=f'LoadState=loaded\nActiveState={state}\nSubState={sub}\n')
            with patch('service_monitor.subprocess.run', return_value=result), patch('service_monitor.read_json') as read:
                self.assertEqual(probe(target), expected)
                read.assert_not_called()
        result = Mock(returncode=0, stdout='LoadState=loaded\nActiveState=active\nSubState=running\n')
        with patch('service_monitor.subprocess.run', return_value=result), patch('service_monitor.read_json', side_effect=OSError()):
            self.assertEqual(probe(target), 'daemon_unavailable')

    def test_roundtrip_discards_page_urls(self):
        private='https://example.org/?private-token=fictional'
        with patch('service_monitor.read_json',side_effect=[{'running':True,'extension_connected':True},{'ok':True,'data':{'success':True,'tabs':[{'url':private}]}}]) as read:
            self.assertEqual(probe(dict(kind='webbridge',base_url='http://127.0.0.1:10086')),'healthy')
            self.assertEqual(read.call_args.args[1]['action'],'list_tabs')


class Durable(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.directory=Path(self.tmp.name);self.sent=[];self.client=Mock()
        def call(method,path,value):
            if '/incidents/' in path:
                self.sent.append(dict(value))
                return {k:value[k] for k in ('producer_id','incident_id','revision')}
            return {}
        self.client.call.side_effect=call
        self.config=configuration(self.directory)

    def test_conversation_tick_hands_off_per_receiver_failure_and_clears_on_ready(self):
        from subprocess import CompletedProcess
        origins = ['https://first.dmn.homes', 'https://second.dmn.homes']
        target = dict(id='conversation-access', resource_ref='host', kind='conversation_access',
                      command=['/usr/bin/python3', '/selected/access_probe.py', *origins])
        def result(states, code):
            return CompletedProcess(target['command'], code, json.dumps(dict(
                schema='daimonapp.conversation-access-observation/v1', scope='anonymous_public_entry',
                receivers=[dict(origin=origin, state=state, private='not projected')
                           for origin, state in zip(origins, states)])), '')

        monitor = Monitor(dict(self.config, targets=[target]), self.client)
        try:
            mixed = ['receiver_binding_changed', 'transport_unavailable']
            with patch('service_monitor.subprocess.run', return_value=result(mixed, 1)):
                observation = monitor.tick(now=10)['targets'][0]
            self.assertEqual(observation['receivers'], [
                {'id':'first', 'state':mixed[0]}, {'id':'second', 'state':mixed[1]},
            ])
            self.assertEqual(self.sent[-1]['summary'], 'Conversation access unavailable on first, second.')
            with patch('service_monitor.subprocess.run', return_value=result(['ready'], 0)):
                self.assertNotIn('receivers', monitor.tick(now=11)['targets'][0])
            self.assertEqual(len(self.sent), 1)
            self.assertEqual(self.sent[-1]['processing_state'], 'open')
            with patch('service_monitor.subprocess.run', return_value=result(['ready', 'ready'], 0)):
                self.assertEqual(monitor.tick(now=12)['targets'][0]['state'], 'healthy')
            self.assertEqual(self.sent[-1]['processing_state'], 'resolved')
            self.assertEqual(self.sent[-1]['summary'], 'Conversation access restored on first, second.')
            self.assertEqual(self.sent[0]['incident_id'], self.sent[-1]['incident_id'])
            self.assertEqual(self.sent[-1]['revision'], 2)
        finally:
            monitor.close()

    def test_reader_refresh_preserves_incident_pending_version_and_lost_reply(self):
        target=dict(id='matrix',resource_ref='body',kind='unit',unit='matrix.service',
                    receiving_command=['/old-reader'])
        cfg=dict(self.config,targets=[target]);new=dict(cfg,targets=[dict(target,receiving_command=['/new-reader'])])
        monitor=Monitor(cfg,self.client)
        try:
            monitor.transition(target,'matrix_reader_unavailable',10)
            before=monitor.db.execute('SELECT content FROM incidents').fetchone()[0]
            pending=monitor.db.execute('SELECT content FROM outbox').fetchall()
        finally:monitor.close()
        with patch('service_monitor.probe',return_value='healthy'):
            self.assertFalse(relocate_monitor(cfg,new,self.client,reader_only=True)['incidents_changed'])
        self.client.call.assert_not_called()
        self.assertTrue(relocate_monitor(cfg,new,self.client,reader_only=True)['already_relocated'])
        monitor=Monitor(new,self.client)
        try:
            self.assertEqual(monitor.db.execute('SELECT content FROM incidents').fetchone()[0],before)
            self.assertEqual(monitor.db.execute('SELECT content FROM outbox').fetchall(),pending)
            monitor.tick(lambda _:'healthy',now=11)
            self.assertEqual(self.sent[-1]['incident_id'],json.loads(before)['incident_id'])
            self.assertEqual(self.sent[-1]['processing_state'],'resolved')
            self.assertGreater(self.sent[-1]['revision'],json.loads(before)['revision'])
        finally:monitor.close()

    def test_reader_refresh_refuses_changed_meaning_and_failed_new_reader(self):
        target=dict(id='matrix',resource_ref='body',kind='unit',unit='matrix.service',
                    receiving_command=['/old-reader'])
        cfg=dict(self.config,targets=[target]);monitor=Monitor(cfg,self.client)
        try:
            with patch('service_monitor.probe',return_value='matrix_reader_unavailable'):
                with self.assertRaises(ValueError):
                    monitor.relocate(dict(cfg,targets=[dict(target,receiving_command=['/new-reader'])]),reader_only=True)
            for field,value in [('resource_ref','different'),('unit','different.service')]:
                changed=dict(target,receiving_command=['/new-reader']);changed[field]=value
                with self.assertRaises(ValueError):monitor.relocate(dict(cfg,targets=[changed]),reader_only=True)
            self.assertEqual(monitor.db.execute('SELECT value FROM binding').fetchone()[0],binding_digest(cfg))
        finally:monitor.close()

    def test_heartbeat_report_preserves_incident_and_higher_revision_resolution(self):
        monitor=Monitor(self.config,self.client)
        try:
            monitor.tick(lambda _:'extension_disconnected',now=10)
            opened=monitor.heartbeat_report()
            self.assertEqual(opened['incidents'][0]['acceptance'],'accepted')
            self.assertEqual(opened['incidents'][0]['processing_state'],'open')
            incident=opened['incidents'][0]['incident_id']
            monitor.tick(lambda _:'healthy',now=11)
            resolved=monitor.heartbeat_report()
            self.assertEqual(resolved['incidents'][0]['incident_id'],incident)
            self.assertGreater(resolved['incidents'][0]['revision'],opened['incidents'][0]['revision'])
            self.assertEqual(resolved['incidents'][0]['processing_state'],'resolved')
            path=Path(self.config['state_dir'])/'heartbeat'/'heartbeat-report.json'
            self.assertEqual(json.loads(path.read_text()),resolved)
            self.assertEqual(path.stat().st_mode&0o777,0o600)
            self.assertFalse(path.with_suffix('.json.pending').exists())
            self.assertNotIn(self.config['token_file'],path.read_text())
            self.assertNotIn('base_url',path.read_text())
            self.assertEqual(len(self.sent),2) # Reporting emits no network call.
        finally:monitor.close()

    def test_matrix_restart_window_preserves_open_incident_until_authenticated(self):
        reader = dict(id='matrix', resource_ref='host', kind='unit',
                      unit='matrix.service', receiving_command=['/selected-reader'])

        def starting(target):
            target['_matrix_restart_pending'] = True
            return 'matrix_status_socket_missing'

        monitor = Monitor(dict(self.config, targets=[reader]), self.client)
        try:
            pending = monitor.tick(starting, now=10)
            self.assertEqual(pending['targets'], [dict(id='matrix', state='recovery_pending')])
            self.assertEqual(monitor.heartbeat_report()['incidents'], [])
            monitor.tick(lambda _: 'matrix_status_socket_missing', now=85)
            opened, = monitor.heartbeat_report()['incidents']
            self.assertEqual(opened['processing_state'], 'open')
            monitor.tick(starting, now=86)
            self.assertEqual(monitor.heartbeat_report()['incidents'], [opened])
            monitor.tick(lambda _: 'healthy', now=87)
            closed, = monitor.heartbeat_report()['incidents']
            self.assertEqual(closed['incident_id'], opened['incident_id'])
            self.assertEqual(closed['resolution_evidence']['authenticated_reader'], 'verified')
        finally:
            monitor.close()

    def test_heartbeat_report_distinguishes_authenticated_resolution_from_standby(self):
        reader = dict(id='matrix', resource_ref='host', kind='unit',
                      unit='matrix.service', receiving_command=['/selected-reader'])
        other = dict(id='ordinary', resource_ref='host', kind='unit', unit='ordinary.service')
        monitor = Monitor(dict(self.config, targets=[reader, other]), self.client)
        try:
            monitor.tick(lambda _: 'matrix_status_socket_missing', now=10)
            monitor.tick(lambda t: 'healthy' if t['id'] == 'matrix' else 'standby', now=11)
            incidents = {i['operation_id']: i for i in monitor.heartbeat_report()['incidents']}
            self.assertEqual(incidents['service-matrix']['resolution_evidence'], {
                'authenticated_reader': 'verified',
                'observed_at': 11,
                'scope': 'selected_unit_receiving_probe',
                'opening_observation': 'matrix_status_socket_missing',
                'owner_repair': 'no_matching_owner_repair_recorded',
            })
            with monitor.db:
                monitor.db.execute('CREATE TABLE owner_repairs(target TEXT PRIMARY KEY, content TEXT)')
            monitor.tick(lambda _: 'unit_inactive', now=12)
            incident = next(i['incident_id'] for i in monitor.heartbeat_report()['incidents']
                            if i['operation_id'] == 'service-matrix')
            with monitor.db:
                monitor.db.execute('INSERT INTO owner_repairs VALUES(?,?)', ('matrix', json.dumps({
                    'incident_id': incident, 'state': 'claimed',
                })))
            monitor.tick(lambda t: 'healthy' if t['id'] == 'matrix' else 'standby', now=13)
            closure = monitor.db.execute(
                'SELECT opening_reason, authenticated_at, repair_state '
                'FROM reader_incident_observations WHERE incident=?', (incident,),
            ).fetchone()
            self.assertEqual(closure, ('unit_inactive', 13, 'claimed_outcome_unconfirmed'))
            monitor.tick(lambda _: 'observation_unreadable', now=14)
            monitor.tick(lambda _: 'standby', now=15)
            self.assertTrue(all('resolution_evidence' not in i
                                for i in monitor.heartbeat_report()['incidents']))
        finally:
            monitor.close()

    def test_heartbeat_report_keeps_pending_acceptance_and_restarts_without_replay(self):
        monitor=Monitor(self.config,self.client)
        try:
            monitor.transition(self.config['targets'][0],'extension_disconnected',10)
            before=monitor.db.execute('SELECT content FROM outbox').fetchone()[0]
            report=monitor.heartbeat_report()
            self.assertEqual(report['incidents'][0]['acceptance'],'pending')
            self.assertEqual(report['service_state'],'unobserved')
            self.assertEqual(monitor.db.execute('SELECT content FROM outbox').fetchone()[0],before)
        finally:monitor.close()
        monitor=Monitor(self.config,self.client)
        try:
            self.assertEqual(monitor.heartbeat_report(),report)
            self.client.call.assert_not_called()
            monitor.flush()
            self.assertEqual(monitor.heartbeat_report()['incidents'][0]['acceptance'],'accepted')
        finally:monitor.close()

    def test_matrix_review_trigger_ignores_unrelated_incidents_and_list_truncation(self):
        reader = dict(id='matrix', resource_ref='body', kind='unit',
                      unit='matrix.service', receiving_command=['/selected-reader'])
        browser = self.config['targets'][0]
        monitor = Monitor(dict(self.config, targets=[reader, browser]), self.client)
        try:
            monitor.tick(lambda target: 'unit_inactive' if target['id'] == 'matrix'
                         else 'healthy', now=10)
            first = monitor.heartbeat_report()
            self.assertEqual(first['matrix_review']['matrix']['processing_state'], 'open')
            monitor.tick(lambda target: 'healthy' if target['id'] == 'matrix'
                         else 'extension_disconnected', now=11)
            recovered = monitor.heartbeat_report()
            self.assertEqual(recovered['matrix_review']['matrix']['processing_state'], 'resolved')
            self.assertEqual(recovered['matrix_review']['matrix']['revision'], 2)
            for index in range(40):
                monitor.transition(dict(browser, id='other'+str(index)),
                                   'extension_disconnected', 20+index)
            crowded = monitor.heartbeat_report()
            self.assertTrue(crowded['more_incidents'])
            self.assertNotIn('service-matrix', [row['operation_id'] for row in crowded['incidents']])
            self.assertEqual(crowded['matrix_review'], recovered['matrix_review'])
        finally:
            monitor.close()

    def test_heartbeat_report_bounds_output_and_refuses_pending_file_alias(self):
        monitor=Monitor(self.config,self.client)
        try:
            for index in range(40):
                monitor.transition(dict(self.config['targets'][0],id='service'+str(index)),
                                   'extension_disconnected',10+index)
            report=monitor.heartbeat_report()
            self.assertTrue(report['more_incidents'])
            self.assertEqual(len(report['incidents']),32)
            directory=Path(self.config['state_dir'])/'heartbeat'
            self.assertLess((directory/'heartbeat-report.json').stat().st_size,65536)
            foreign=self.directory/'preserved';foreign.write_bytes(b'untouched')
            (directory/'heartbeat-report.json.pending').symlink_to(foreign)
            with self.assertRaises(OSError):monitor.heartbeat_report()
            self.assertEqual(foreign.read_bytes(),b'untouched')
        finally:monitor.close()

    def test_failure_resolution_recurrence_and_unknown_are_distinct(self):
        monitor=Monitor(self.config,self.client)
        try:
            monitor.tick(lambda _:'extension_disconnected',now=10)
            monitor.tick(lambda _:'extension_disconnected',now=11)
            self.assertEqual(len(self.sent),1)
            first=self.sent[0]['incident_id']
            monitor.tick(lambda _:'observation_unreadable',now=12)
            self.assertEqual(self.sent[-1]['processing_state'],'open')
            monitor.tick(lambda _:'healthy',now=13)
            self.assertEqual(self.sent[-1]['incident_id'],first)
            self.assertEqual(self.sent[-1]['revision'],3)
            self.assertEqual(self.sent[-1]['processing_state'],'resolved')
            monitor.tick(lambda _:'extension_disconnected',now=14)
            self.assertNotEqual(self.sent[-1]['incident_id'],first)
        finally:monitor.close()

    def test_current_open_observation_renews_without_reopening(self):
        monitor=Monitor(self.config,self.client)
        try:
            monitor.tick(lambda _:'extension_disconnected',now=10)
            monitor.tick(lambda _:'extension_disconnected',now=69)
            self.assertEqual(len(self.sent),1)
            monitor.tick(lambda _:'extension_disconnected',now=70)
            first,current=self.sent
            self.assertEqual(current['incident_id'],first['incident_id'])
            self.assertEqual(current['revision'],first['revision']+1)
            self.assertEqual(current['source_at'],first['source_at'])
            self.assertEqual(current['updated_at'],70)
            self.assertEqual(current['processing_state'],'open')
            monitor.tick(lambda _:'healthy',now=71)
            self.assertEqual(self.sent[-1]['incident_id'],first['incident_id'])
            self.assertEqual(self.sent[-1]['processing_state'],'resolved')
        finally:
            monitor.close()

    def test_lost_acceptance_freezes_exact_revision_across_restart(self):
        self.client.call.side_effect=Unavailable()
        monitor=Monitor(self.config,self.client)
        monitor.tick(lambda _:'extension_disconnected',now=10)
        pending=monitor.db.execute('select content from outbox').fetchone()[0];monitor.close()
        monitor=Monitor(self.config,self.client)
        try:
            monitor.tick(lambda _:'healthy',now=11)
            self.assertEqual(monitor.db.execute('select content from outbox').fetchone()[0],pending)
            self.assertEqual(monitor.db.execute('select count(*) from outbox').fetchone()[0],1)
            sent=[]
            def accept(method,path,value):
                if '/incidents/' in path:
                    sent.append(dict(value));return {k:value[k] for k in ('producer_id','incident_id','revision')}
                return {}
            self.client.call.side_effect=accept
            monitor.tick(lambda _:'healthy',now=12)
            self.assertEqual(sent[0],json.loads(pending))
            self.assertEqual(sent[-1]['processing_state'],'resolved')
        finally:monitor.close()

    def test_demand_policy_preserves_journal_and_resolves_as_standby(self):
        monitor = Monitor(self.config, self.client)
        monitor.tick(lambda _: 'extension_disconnected', now=10)
        first = self.sent[-1]['incident_id']
        monitor.close()
        changed = dict(self.config, demand_units={'browser': 'fictional-browser.service'})
        monitor = Monitor(changed, self.client)
        try:
            seen = []
            monitor.tick(lambda target: seen.append(target) or 'standby', now=11)
            self.assertEqual(seen[0]['demand_unit'], 'fictional-browser.service')
            self.assertEqual(self.sent[-1]['incident_id'], first)
            self.assertEqual(self.sent[-1]['processing_state'], 'resolved')
            self.assertIn('standby', self.sent[-1]['summary'])
            monitor.tick(lambda _: 'extension_disconnected', now=12)
            self.assertEqual(self.sent[-1]['processing_state'], 'open')
        finally:
            monitor.close()
        with self.assertRaises(ValueError):
            Monitor(dict(self.config, demand_units={'unknown': 'wrong.service'}), self.client)

    def test_binding_changes_and_nonlocal_targets_refused(self):
        monitor=Monitor(self.config,self.client);monitor.close()
        changed={**self.config,'targets':[dict(self.config['targets'][0],base_url='https://example.com')]}
        with self.assertRaises(ValueError):Monitor(changed,self.client)
        changed={**self.config,'producer_id':'another-producer'}
        with self.assertRaises(ValueError):Monitor(changed,self.client)

    def test_relocation_preserves_incident_history_and_restarts_only_changed_baselines(self):
        memory = dict(id='memory', resource_ref='old-body', kind='cgroup_memory',
                      cgroup_root='/old-cgroup', full_avg60_percent=5)
        cfg = dict(self.config, targets=[memory, *self.config['targets']])
        monitor = Monitor(cfg,self.client)
        monitor.tick(lambda _: 'observation_unreadable',now=10)
        first = {v['resource_ref']:v['incident_id'] for v in self.sent}
        with monitor.db:
            for key in ('memory','browser'):
                monitor.db.execute('INSERT INTO runtime_counters VALUES(?,?)',(key,'{"oom_kill":7}'))
        monitor.close()
        new = dict(cfg, targets=[dict(memory,resource_ref='receiving-vm',cgroup_root='/new-cgroup'),cfg['targets'][1]])
        result = relocate_monitor(cfg,new,self.client,now=11)
        self.assertEqual(result['relocated_targets'],['memory'])
        self.assertFalse(result['receiving_health_verified'])
        retired = self.sent[-1]
        self.assertEqual((retired['incident_id'],retired['resource_ref'],retired['processing_state']),
                         (first['old-body'],'old-body','resolved'))
        monitor = Monitor(new,self.client)
        try:
            self.assertEqual(monitor.db.execute('SELECT id FROM runtime_counters').fetchall(),[('browser',)])
            retained=json.loads(monitor.db.execute('SELECT content FROM relocations').fetchone()[0])
            self.assertEqual(retained['previous_counters']['memory']['oom_kill'],7)
            monitor.tick(lambda _: 'observation_unreadable',now=12)
            fresh = next(v for v in reversed(self.sent) if v['resource_ref']=='receiving-vm')
            self.assertNotEqual(fresh['incident_id'],first['old-body'])
        finally:monitor.close()
        count=len(self.sent)
        self.assertTrue(relocate_monitor(cfg,new,self.client)['already_relocated'])
        self.assertEqual(len(self.sent),count)

    def test_retirement_closes_only_the_removed_check_and_its_retry_sends_nothing(self):
        cfg = configuration(self.directory)
        gone = dict(id='old-review', resource_ref='kit', kind='scheduled_job', scope='user', timer='old.timer',
                    unit='old.service', max_age_seconds=7200, max_run_seconds=300)
        cfg = dict(cfg, targets=cfg['targets']+[gone]); kept = [t for t in cfg['targets'] if t is not gone]
        monitor = Monitor(cfg, self.client)
        monitor.tick(lambda _: 'service_unavailable', now=10)
        others = monitor.db.execute("SELECT id,content FROM incidents WHERE id!='old-review'").fetchall()
        incident = json.loads(monitor.db.execute("SELECT content FROM incidents WHERE id='old-review'").fetchone()[0])
        self.assertEqual(incident['processing_state'], 'open'); self.assertTrue(others)
        with monitor.db:
            monitor.db.execute("INSERT INTO lifecycle_errors VALUES('old-review','x',10)")
        monitor.close()
        new = dict(cfg, targets=kept)
        for wrong in (cfg, dict(cfg, targets=kept[1:]+[dict(gone, id='another')]),
                      dict(cfg, targets=[dict(kept[0], resource_ref='changed'), *kept[1:]]), dict(new, producer_id='another')):
            with self.assertRaises(ValueError): relocate_monitor(cfg, wrong, self.client, now=11, retire=True)
        with self.assertRaises(ValueError): relocate_monitor(cfg, new, self.client, now=11)
        count = len(self.sent)
        self.assertEqual(relocate_monitor(cfg, new, self.client, now=11, retire=True)['retired_targets'], ['old-review'])
        self.assertEqual(len(self.sent), count+1)
        closed = self.sent[-1]
        self.assertEqual((closed['incident_id'], closed['processing_state'], closed['revision']),
                         (incident['incident_id'], 'resolved', incident['revision']+1))
        self.assertTrue(relocate_monitor(cfg, new, self.client, retire=True)['already_relocated'])
        self.assertEqual(len(self.sent), count+1)
        monitor = Monitor(new, self.client)
        try:
            self.assertEqual(monitor.db.execute("SELECT id,content FROM incidents WHERE id!='old-review'").fetchall(), others)
            self.assertEqual(monitor.db.execute('SELECT count(*) FROM lifecycle_errors').fetchone()[0], 0)
            status = monitor.tick(lambda _: 'service_unavailable', now=12)
            self.assertNotIn('old-review', [t['id'] for t in status['targets']])
        finally: monitor.close()

    def test_code_refresh_moves_adapter_scripts_and_keeps_every_observation(self):
        old_root, new_root = self.directory/'release-a', self.directory/'release-b'
        for root in (old_root, new_root):
            root.mkdir()
            (root/'profile_renewal_probe.py').write_text('# adapter\n')
        renewal = dict(id='renewal', resource_ref='body', kind='profile_renewal',
                       command=['/usr/bin/python3', '-B', str(old_root/'profile_renewal_probe.py'), '--body', 'one'])
        cfg = dict(self.config, targets=[renewal, *self.config['targets']])
        monitor = Monitor(cfg, self.client)
        monitor.tick(lambda _: 'renewal_failing', now=10)
        with monitor.db:
            monitor.db.execute('INSERT INTO runtime_counters VALUES(?,?)', ('renewal', '{"n":3}'))
        before = {t: monitor.db.execute('SELECT * FROM '+t+' ORDER BY 1').fetchall()
                  for t in ('incidents', 'runtime_counters')}
        monitor.close()
        sent = len(self.sent)
        moved = dict(renewal, command=[*renewal['command'][:2], str(new_root/'profile_renewal_probe.py'), '--body', 'one'])
        new = dict(cfg, targets=[moved, cfg['targets'][1]])
        result = refresh_code_monitor(cfg, new, self.client)
        self.assertEqual(result, dict(refreshed_code=['renewal'], receiving_health_verified=False, incidents_changed=False))
        self.assertEqual(len(self.sent), sent, 'no publication on a code refresh')
        monitor = Monitor(new, self.client)
        try:
            self.assertEqual({t: monitor.db.execute('SELECT * FROM '+t+' ORDER BY 1').fetchall()
                              for t in ('incidents', 'runtime_counters')}, before)
            monitor.tick(lambda _: 'renewal_failing', now=20)
            self.assertEqual(len({v['incident_id'] for v in self.sent if v['resource_ref'] == 'body'}), 1,
                             'same incident continues')
        finally:
            monitor.close()
        self.assertTrue(refresh_code_monitor(cfg, new, self.client)['already_refreshed'])

    def test_code_refresh_refuses_anything_but_installed_adapter_paths(self):
        root = self.directory/'release'
        root.mkdir(); (root/'probe.py').write_text('# adapter\n')
        renewal = dict(id='renewal', resource_ref='body', kind='profile_renewal',
                       command=['/usr/bin/python3', str(root/'probe.py'), '--body', 'one'])
        cfg = dict(self.config, targets=[renewal])
        Monitor(cfg, self.client).close()
        for command in (['/usr/bin/python3', str(root/'probe.py'), '--body', 'two'],
                        ['/usr/bin/python3', str(root/'missing.py'), '--body', 'one'],
                        ['/usr/bin/python3', str(self.directory/'absent'/'probe.py'), '--body', 'one'],
                        ['/usr/bin/python3', 'probe.py', '--body', 'one'],
                        ['/usr/bin/python3', str(root/'probe.py'), '--body']):
            with self.subTest(command=command), self.assertRaises(ValueError):
                refresh_code_monitor(cfg, dict(cfg, targets=[dict(renewal, command=command)]), self.client)
        with self.assertRaises(ValueError):
            refresh_code_monitor(cfg, dict(cfg, targets=[dict(renewal, resource_ref='other')]), self.client)
        with self.assertRaises(ValueError):
            refresh_code_monitor(cfg, dict(cfg, producer_id='other'), self.client)
        monitor = Monitor(cfg, self.client)
        self.assertEqual(monitor.db.execute('SELECT value FROM binding').fetchone()[0], binding_digest(cfg))
        monitor.close()

    def test_relocation_replays_exact_uncertain_resolution_before_binding_switch(self):
        monitor=Monitor(self.config,self.client)
        monitor.tick(lambda _: 'extension_disconnected',now=10);monitor.close()
        new=dict(self.config,targets=[dict(self.config['targets'][0],resource_ref='receiving-browser')])
        self.client.call.side_effect=Unavailable()
        with self.assertRaises(Unavailable):relocate_monitor(self.config,new,self.client,now=11)
        monitor=Monitor(self.config,self.client)
        queued=monitor.db.execute('SELECT content FROM outbox').fetchone()[0];monitor.close()
        self.assertEqual(json.loads(queued)['processing_state'],'resolved')
        calls=[]
        def accept(method,path,value):
            calls.append(value);return {k:value[k] for k in ('producer_id','incident_id','revision')}
        self.client.call.side_effect=accept
        relocate_monitor(self.config,new,self.client,now=12)
        self.assertEqual(calls,[json.loads(queued)])

    def test_relocation_rejects_authority_journal_or_probe_identity_changes(self):
        monitor=Monitor(self.config,self.client);monitor.close()
        for patch_value in (dict(producer_id='other'),dict(token_file='/other'),
                            dict(state_dir=str(self.directory/'other-state')),
                            dict(targets=[dict(self.config['targets'][0],id='new-id')]),
                            dict(targets=[dict(id='browser',resource_ref='x',kind='unit',unit='x.service')])):
            with self.assertRaises(ValueError):relocate_monitor(self.config,dict(self.config,**patch_value),self.client)
        monitor=Monitor(self.config,self.client)
        self.assertEqual(monitor.db.execute('SELECT value FROM binding').fetchone()[0],binding_digest(self.config))
        monitor.close()

    def test_relocation_pending_original_blocks_retirement_and_local_history_is_bounded(self):
        self.client.call.side_effect=Unavailable()
        monitor=Monitor(self.config,self.client)
        monitor.tick(lambda _: 'extension_disconnected',now=10)
        original=monitor.db.execute('SELECT content FROM outbox').fetchone()[0]
        new=dict(self.config,targets=[dict(self.config['targets'][0],resource_ref='receiving-browser')])
        with self.assertRaises(Unavailable):monitor.relocate(new,now=11)
        self.assertEqual(monitor.db.execute('SELECT content FROM outbox').fetchall(),[(original,)])
        self.assertEqual(monitor.db.execute('SELECT value FROM binding').fetchone()[0],binding_digest(self.config))
        def accept(method,path,value):
            return {k:value[k] for k in ('producer_id','incident_id','revision')}
        self.client.call.side_effect=accept
        try:
            for index in range(34):
                new=dict(self.config,targets=[dict(self.config['targets'][0],resource_ref='receiver-'+str(index))])
                monitor.relocate(new,now=12+index)
            self.assertEqual(monitor.db.execute('SELECT count(*) FROM relocations').fetchone()[0],32)
            self.assertEqual(monitor.db.execute('SELECT count(*) FROM incidents').fetchone()[0],1)
        finally:monitor.close()


class Service:
    """The service's client: it accepts everything, or it is down."""
    down = False

    def __init__(self):
        self.taken = []

    def call(self, _method, _route, value=None):
        if self.down:
            raise Unavailable()
        if 'incident_id' in (value or {}):
            self.taken.append(value)
        return dict(value or {})


class Calm(unittest.TestCase):
    """Slow states are read rarely, and what is not read is never shown as new."""

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.cfg = configuration(Path(self.temporary.name))
        self.cfg['targets'] = [
            dict(id=kind.replace('_', '-'), resource_ref='body', kind=kind, command=['/fictional/probe'])
            for kind in ('dmk_lifecycle', 'profile_renewal', 'provider_auth')
        ] + [dict(id='attention', resource_ref='body', kind='attention_heartbeat', command=['/fictional/probe'])]
        self.client = Service()
        self.monitor = Monitor(self.cfg, self.client)
        self.addCleanup(lambda: self.monitor.close())
        self.states = {}
        self.reads = []

    def check(self, target):
        self.reads.append(target['id'])
        return self.states.get(target['id'], 'healthy')

    def passes(self, start, end, step=30):
        """How many times each target was read by the passes of [start, end)."""
        self.reads = []
        for now in range(start, end, step):
            self.result = self.monitor.tick(self.check, now=now)
        return {t['id']: self.reads.count(t['id']) for t in self.cfg['targets']}

    def open(self, target):
        row = self.monitor.db.execute('SELECT content FROM incidents WHERE id=?', (target,)).fetchone()
        return bool(row) and json.loads(row[0])['processing_state'] == 'open'

    def test_healthy_states_are_read_every_five_minutes(self):
        self.passes(0, 600)
        self.assertEqual(self.passes(600, 4200), {
            'dmk-lifecycle': 12, 'profile-renewal': 12, 'provider-auth': 12, 'attention': 120})

    def test_a_lasting_failure_stays_fresh_and_ends_as_the_same_incident(self):
        # A warning, an error and an unreadable state, with passes that come late.
        self.states.update({'dmk-lifecycle': 'dmk_review_cycle_limited', 'provider-auth': 'provider_unavailable',
                            'profile-renewal': 'observation_unreadable'})
        self.passes(0, 7200, step=37)
        for target in ('dmk-lifecycle', 'provider-auth', 'profile-renewal'):
            told = [v for v in self.client.taken if v['operation_id'] == 'service-' + target]
            times = [v['updated_at'] for v in told]
            self.assertLess(max(b - a for a, b in zip(times, times[1:])), 120)
            self.assertGreater(times[-1], 7000)
            self.states[target] = 'healthy'
        self.passes(7200, 7320)
        for target in ('dmk-lifecycle', 'provider-auth', 'profile-renewal'):
            told = [v for v in self.client.taken if v['operation_id'] == 'service-' + target]
            self.assertEqual(len({v['incident_id'] for v in told}), 1)
            self.assertEqual(told[-1]['processing_state'], 'resolved')

    def test_a_change_is_told_within_five_minutes_and_then_followed_closely(self):
        self.passes(0, 1200)
        self.states['provider-auth'] = 'provider_login_required'
        self.passes(1200, 1530)
        self.assertTrue(self.open('provider-auth'))
        # The recovery that follows is seen by the very next pass.
        self.states['provider-auth'] = 'healthy'
        self.assertEqual(self.passes(1530, 1560)['provider-auth'], 1)
        self.assertFalse(self.open('provider-auth'))

    def test_a_kept_state_says_when_it_was_read_and_renews_nothing(self):
        self.states['dmk-lifecycle'] = 'dmk_review_unconfirmed'
        self.passes(0, 630)
        before = self.monitor.db.execute('SELECT content FROM incidents').fetchall()
        read = {row['id']: row for row in self.result['targets']}['dmk-lifecycle']['read_at']
        self.assertEqual(self.passes(read + 30, read + 60)['dmk-lifecycle'], 0)
        row = {row['id']: row for row in self.result['targets']}['dmk-lifecycle']
        self.assertEqual(row, {'id': 'dmk-lifecycle', 'state': 'dmk_review_unconfirmed', 'read_at': read})
        self.assertEqual(self.monitor.db.execute('SELECT content FROM incidents').fetchall(), before)
        self.assertEqual(self.passes(read + 60, read + 90)['dmk-lifecycle'], 1)

    def test_a_read_that_could_not_be_told_is_made_again(self):
        self.passes(0, 1200)
        # Another notice waits for the service, so nothing new is written down.
        self.client.down = True
        self.states['attention'] = 'attention_stopped'
        self.passes(1200, 1230)
        self.states['profile-renewal'] = 'renewal_failing'
        self.assertGreater(self.passes(1230, 1620)['profile-renewal'], 1)
        self.assertFalse(self.open('profile-renewal'))
        self.client.down = False
        self.assertEqual(self.passes(1620, 1650)['profile-renewal'], 1)
        self.assertTrue(self.open('profile-renewal'))

    def test_a_clock_that_goes_back_does_not_silence_a_target(self):
        self.passes(10000, 11200)
        # Long settled at 10700, but its last read is later than that.
        self.assertEqual(self.passes(10700, 10730)['provider-auth'], 1)

    def test_a_changed_probe_is_read_at_once(self):
        self.passes(0, 1200)
        self.assertIsNotNone(self.monitor.calm_read(self.cfg['targets'][0], 1200))
        other = dict(self.cfg['targets'][0], command=['/fictional/other'])
        self.assertIsNone(self.monitor.calm_read(other, 1200))


class Extension(unittest.TestCase):
    def test_addition_preserves_history_and_lost_reply_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory); cfg = configuration(p)
            client = Mock()
            client.call.side_effect = lambda method,path,value: {k:value[k] for k in ('producer_id','incident_id','revision') if k in value}
            m = Monitor(cfg, client)
            m.tick(lambda _: 'extension_disconnected', now=100)
            history = m.db.execute('SELECT content FROM incidents').fetchall()
            m.close()
            extra = dict(id='cleanup',resource_ref='host',kind='scheduled_job',scope='user',
                         timer='cleanup.timer',unit='cleanup.service',max_age_seconds=7200,max_run_seconds=300)
            new = dict(cfg,targets=cfg['targets']+[extra])
            self.assertEqual(extend_monitor(cfg,new,client)['added_targets'], ['cleanup'])
            self.assertTrue(extend_monitor(cfg,new,client)['already_extended'])
            m = Monitor(new,client)
            self.assertEqual(m.db.execute('SELECT content FROM incidents').fetchall(), history)
            with self.assertRaises(ValueError): m.extend(dict(new,targets=[extra]))
            m.close()
            for change in [dict(extra,max_age_seconds=0),dict(extra,timer='other.timer'),dict(extra,scope='unknown')]:
                with self.assertRaises(ValueError): Monitor.validate(dict(cfg,targets=[change]))


import http_contract


class HTTP(unittest.TestCase):
    setUp=http_contract.Contract.setUp
    start=http_contract.Contract.start
    tearDown=http_contract.Contract.tearDown
    call=http_contract.Contract.call

    def test_a_source_gap_is_delivered_once_although_a_slow_notice_was_open(self):
        self.process.terminate();self.process.communicate()
        self.config['actors'][0]['grants'].append('observe')
        self.config['actors'][0]['producers'] += ['fictional-services','fictional-observer']
        self.path.write_text(json.dumps(self.config));self.start()
        token=self.directory/'token';token.write_text(self.tokens['producer']);token.chmod(0o600)
        cfg=configuration(self.directory);cfg['base_url']=self.base
        cfg['targets']=[dict(id='review',resource_ref='fictional-memory',kind='dmk_lifecycle',
                             command=['/configured/dmk-lifecycle'])]
        monitor=Monitor(cfg)
        def delivered():
            database=sqlite3.connect(self.config['database'])
            try:
                rows=[json.loads(row[0]) for row in database.execute('SELECT projection FROM deliveries ORDER BY seq')]
            finally:
                database.close()
            return [(row['severity'],row['processing_state']) for row in rows],rows
        try:
            now=int(time.time())-900
            monitor.tick(lambda _:'dmk_review_cycle_limited',now=now-120)
            # Cut while the gap is prepared, then another start with a later clock.
            with patch('service_monitor.secrets.token_hex',side_effect=InterruptedError):
                with self.assertRaises(InterruptedError):
                    monitor.tick(lambda _:'dmk_review_nothing_new',now=now-60)
            monitor.close();monitor=Monitor(cfg)
            for step,reason in enumerate(('dmk_review_nothing_new',
                                          'dmk_review_source_moved','dmk_review_unconfirmed',
                                          'dmk_review_nothing_new')):
                monitor.tick(lambda _,reason=reason:reason,now=now+step*61)
            seen,rows=delivered()
            self.assertEqual(monitor.db.execute('SELECT count(*) FROM outbox').fetchone()[0],0)
            # Each error once, each before the closing of the notice it replaces.
            self.assertEqual(seen,[('warning','open')]+[('error','open'),('info','resolved')]*3)
            for row,text in zip(rows[1::2],('nothing new was captured','now runs on a native thread','could not be verified')):
                self.assertIn(text,row['summary'])
            for opened,closed in zip([rows[0]]+rows[1:5:2],rows[2::2]):
                self.assertEqual(opened['incident_id'],closed['incident_id'])
                self.assertIn('has not recovered',closed['summary'])
            monitor.tick(lambda _:'healthy',now=now+400)
            seen,rows=delivered()
            self.assertEqual(seen[7:],[('info','resolved')])
            self.assertEqual(rows[7]['incident_id'],rows[5]['incident_id'])
        finally:monitor.close()

    def test_actual_core_accepts_scoped_failure_and_verified_recovery(self):
        self.process.terminate();self.process.communicate()
        self.config['actors'][0]['grants'].append('observe')
        self.config['actors'][0]['producers'] += ['fictional-services','fictional-observer']
        self.path.write_text(json.dumps(self.config));self.start()
        token=self.directory/'token';token.write_text(self.tokens['producer']);token.chmod(0o600)
        cfg=configuration(self.directory);cfg['base_url']=self.base
        monitor=Monitor(cfg)
        try:
            now=int(time.time())
            self.assertEqual(monitor.tick(lambda _:'extension_disconnected',now=now-61)['service_state'],'available')
            value=json.loads(monitor.db.execute('select content from incidents').fetchone()[0])
            route='/v1/incidents/fictional-services/'+value['incident_id']
            snapshot=self.call('GET',route)[1]
            self.assertEqual(snapshot['projection']['processing_state'],'open')
            monitor.tick(lambda _:'extension_disconnected',now=now)
            renewed=self.call('GET',route)[1]
            self.assertEqual(renewed['projection']['revision'],2)
            self.assertEqual(renewed['deliveries'],snapshot['deliveries'])
            monitor.tick(lambda _:'healthy')
            result=self.call('GET',route)[1]['projection']
            self.assertEqual(result['processing_state'],'resolved')
            self.assertEqual(result['revision'],3)
            relocated=dict(cfg,targets=[dict(cfg['targets'][0],resource_ref='receiving-browser')])
            monitor.close()
            monitor=None
            relocate_monitor(cfg,relocated)
            monitor=Monitor(relocated)
            monitor.tick(lambda _:'extension_disconnected')
            value=json.loads(monitor.db.execute('select content from incidents').fetchone()[0])
            actual=self.call('GET','/v1/incidents/fictional-services/'+value['incident_id'])[1]['projection']
            self.assertEqual(actual['resource_ref'],'receiving-browser')
            self.assertNotEqual(actual['incident_id'],result['incident_id'])
        finally:
            if monitor:monitor.close()


if __name__=='__main__':unittest.main()
