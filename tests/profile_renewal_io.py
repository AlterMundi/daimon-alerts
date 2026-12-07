"""Operator-profile renewal health: closed probe states and durable incidents."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).parents[1]/'scripts'))
from profile_renewal_probe import CHECK, main as probe_main
from service_monitor import Monitor, probe

DAY = 86_400_000
SCHEMA = 'dm.monitor.profile-renewal/v1'


def descriptor(now, *, lifetime_days, remaining_days, status='active'):
    after = now + int(remaining_days * DAY)
    return dict(descriptor=dict(status=status, not_before_ms=after - lifetime_days * DAY,
                                not_after_ms=after))


def exit_line(reason):
    return json.dumps(dict(schema='cluster-onboarding-runtime-exit/v1', stage='parent-supervision',
                           reason=reason, child_returncode=-9, requested_stop=False))


class Check(unittest.TestCase):
    def run_check(self, capabilities, *, state=None, journal='', scope='system', journal_error=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'runtime.json').write_text(json.dumps(dict(schema='dm.runtime.bundle/v8',
                                                             capabilities=capabilities)))
            if state is not None:
                (root/'profile-renewal.json').write_text(json.dumps(state) if isinstance(state, dict) else state)
            calls = []
            def run(argv, **kwargs):
                calls.append(argv)
                if journal_error:
                    import subprocess
                    raise subprocess.CalledProcessError(1, argv)
                return Mock(stdout=journal)
            output = StringIO()
            argv = ['-', str(root/'runtime.json'), str(root/'profile-renewal.json'),
                    'body.service', scope]
            with patch('sys.argv', argv), patch('subprocess.run', side_effect=run), redirect_stdout(output):
                exec(CHECK, {})
            value = json.loads(output.getvalue())
            self.assertEqual(set(value), {'schema', 'state'})
            self.assertEqual(value['schema'], SCHEMA)
            return value['state'], calls

    def test_states(self):
        now = time.time_ns() // 1_000_000
        fresh = [descriptor(now, lifetime_days=30, remaining_days=20)]
        due = [descriptor(now, lifetime_days=30, remaining_days=6.5)]
        overdue = [descriptor(now, lifetime_days=30, remaining_days=5)]
        expired = [descriptor(now, lifetime_days=30, remaining_days=20),
                   descriptor(now, lifetime_days=30, remaining_days=-0.1)]
        failing = dict(schema='cluster-profile-renewal-state/v1', failures=2, next_attempt_ms=now)
        cases = [
            (dict(capabilities=fresh), 'healthy'),
            (dict(capabilities=fresh, state=failing), 'healthy'),  # stale failures before the window
            (dict(capabilities=due), 'healthy'),
            (dict(capabilities=due, state=failing), 'renewal_failing'),
            (dict(capabilities=overdue), 'renewal_overdue'),
            (dict(capabilities=overdue, state=failing), 'renewal_failing'),
            (dict(capabilities=expired, state=failing), 'profiles_expired'),
            (dict(capabilities=[descriptor(now, lifetime_days=30, remaining_days=-1, status='superseded')] + fresh),
             'healthy'),
            (dict(capabilities=fresh, journal=exit_line('admission-renew-failed')), 'admission_renew_exhausted'),
            (dict(capabilities=fresh, journal='prefix: ' + exit_line('lease-hard-deadline') + '\n'
                  + exit_line('admission-renew-deadline')), 'admission_renew_repeated'),
            (dict(capabilities=fresh, journal=exit_line('graceful-shutdown')), 'healthy'),
            (dict(capabilities=overdue, journal=exit_line('admission-renew-failed')), 'renewal_overdue'),
            (dict(capabilities=[]), 'observation_unreadable'),
            (dict(capabilities=fresh, state='not json'), 'observation_unreadable'),
            (dict(capabilities=fresh, state=dict(schema='other', failures=0)), 'observation_unreadable'),
            (dict(capabilities=fresh, journal_error=True), 'observation_unreadable'),
        ]
        for options, expected in cases:
            with self.subTest(expected=expected, options=sorted(options)):
                self.assertEqual(self.run_check(**options)[0], expected)

    def test_journal_scope_selection(self):
        now = time.time_ns() // 1_000_000
        fresh = [descriptor(now, lifetime_days=30, remaining_days=20)]
        _, calls = self.run_check(fresh, scope='none')
        self.assertEqual(calls, [])
        _, calls = self.run_check(fresh, scope='user')
        self.assertIn('--user-unit', calls[0])
        self.assertIn('--since=-60min', calls[0])
        _, calls = self.run_check(fresh, scope='system')
        self.assertEqual(calls[0][1:3], ['-u', 'body.service'])


class Wrapper(unittest.TestCase):
    def test_transport_output_is_closed_and_bounded(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'preventive_sysops.py').write_text(
                'def validate(config):\n    pass\n'
                'def target_command(target, argv):\n    return target["transport"]["prefix"] + argv\n')
            (root/'inventory.json').write_text(json.dumps(dict(targets=[dict(id='body', transport=dict(prefix=[]))])))
            args = ['--transport-module', str(root), '--inventory', str(root/'inventory.json'),
                    '--target', 'body', '--runtime', '/body/runtime.json', '--state', '/body/state.json',
                    '--unit', 'body.service', '--scope', 'system']
            for stdout, expected in [
                (json.dumps(dict(schema=SCHEMA, state='renewal_failing')), 'renewal_failing'),
                (json.dumps(dict(schema=SCHEMA, state='renewal_failing', error='private')), 'observation_unreadable'),
                (json.dumps(dict(schema=SCHEMA, state='unknown')), 'observation_unreadable'),
                ('x' * 5000, 'observation_unreadable'),
            ]:
                with self.subTest(expected=expected):
                    output = StringIO()
                    with patch('profile_renewal_probe.subprocess.run', return_value=Mock(stdout=stdout)) as run, \
                            redirect_stdout(output):
                        probe_main(args)
                    self.assertEqual(json.loads(output.getvalue()), dict(schema=SCHEMA, state=expected))
                    self.assertEqual(run.call_args.args[0][-4:],
                                     ['/body/runtime.json', '/body/state.json', 'body.service', 'system'])
            output = StringIO()
            with redirect_stdout(output):
                probe_main([*args[:9], 'relative/runtime.json', *args[10:]])
            self.assertEqual(json.loads(output.getvalue())['state'], 'observation_unreadable')


def configuration(path, targets):
    return dict(producer_id='fictional-services', observer_id='fictional-observer',
                receiving_scope='fictional-human', base_url='http://127.0.0.1:9',
                token_file=str(path/'token'), state_dir=str(path/'state'), targets=targets)


def renewal_target(name):
    return dict(id='profile-renewal-' + name, resource_ref='fictional-body', kind='profile_renewal',
                command=['/configured/profile-renewal', name])


class Incidents(unittest.TestCase):
    def test_probe_requires_closed_state(self):
        target = renewal_target('a')
        with patch('service_monitor.subprocess.run') as run:
            run.return_value.stdout = json.dumps(dict(schema=SCHEMA, state='renewal_overdue'))
            self.assertEqual(probe(target), 'renewal_overdue')
            run.return_value.stdout = json.dumps(dict(schema=SCHEMA, state='renewal_overdue', path='/x'))
            self.assertEqual(probe(target), 'observation_unreadable')
            run.return_value.stdout = json.dumps(dict(schema='other/v1', state='healthy'))
            self.assertEqual(probe(target), 'observation_unreadable')

    def test_selection_is_bounded(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            Monitor.validate(configuration(path, [renewal_target(str(n)) for n in range(16)]))
            with self.assertRaises(ValueError):
                Monitor.validate(configuration(path, [renewal_target(str(n)) for n in range(17)]))
            with self.assertRaises(ValueError):
                Monitor.validate(configuration(path, [dict(renewal_target('a'), command=['relative'])]))

    def test_incident_lifecycle_and_severity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory); sent = []
            client = Mock()
            def call(method, url, value):
                if '/incidents/' in url:
                    sent.append(dict(value))
                    return {k: value[k] for k in ('producer_id', 'incident_id', 'revision')}
                return {}
            client.call.side_effect = call
            target = renewal_target('a')
            monitor = Monitor(configuration(path, [target]), client)
            try:
                monitor.tick(lambda _: 'admission_renew_exhausted', now=10)
                self.assertEqual(sent[-1]['severity'], 'warning')
                self.assertIn('admission renewal ran out of retries', sent[-1]['summary'])
                self.assertIn("body's own signed maintenance", sent[-1]['action'])
                self.assertIn('never replay messages', sent[-1]['action'])
                incident = sent[-1]['incident_id']
                monitor.tick(lambda _: 'renewal_failing', now=100)
                self.assertEqual(sent[-1]['incident_id'], incident)
                self.assertEqual(sent[-1]['severity'], 'error')
                self.assertIn('renewal is failing', sent[-1]['summary'])
                monitor.tick(lambda _: 'healthy', now=200)
                self.assertEqual(sent[-1]['incident_id'], incident)
                self.assertEqual(sent[-1]['processing_state'], 'resolved')
                self.assertEqual(sent[-1]['summary'], 'profile-renewal-a: operator profiles are current.')
                count = len(sent)
                monitor.tick(lambda _: 'healthy', now=300)
                self.assertEqual(len(sent), count)
            finally:
                monitor.close()


if __name__ == '__main__':
    unittest.main()
