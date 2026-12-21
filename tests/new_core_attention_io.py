"""new_core_attention_probe: closed states from a new-core entry's /v1/health
(DaimonApp #1823 P5), read over real loopback HTTP, and the monitor's
durable incidents for them."""
import http.server
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts' / 'new_core_attention_probe.py'
sys.path.insert(0, str(ROOT / 'scripts'))
spec = importlib.util.spec_from_file_location('core_probe', SCRIPT)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
from service_monitor import Monitor, NEW_CORE_ATTENTION_STATES, closed_probe  # noqa: E402

LIVE = 'daimon.attention-liveness/v1'


def health(*violations, state='healthy', liveness=True):
    attention = {'state': state, 'reasons': ['free text never projected'],
                 'sources': {'incidents': {'path': '/private/report.json'}}}
    if liveness:
        attention['liveness'] = {'schema': LIVE, 'checked_at': 1, 'violations': [
            {'invariant': inv, 'subject': subject, 'since': 100, 'detail': 'private detail'}
            for inv, subject in violations]}
    return {'status': 'ok', 'attention': attention}


class Entry:
    """A loopback HTTP server standing in for daimon-entry's status port."""

    def __init__(self):
        self.reply = (200, health())
        self.headers = []
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                owner.headers.append(self.headers.get('Authorization'))
                code, body = owner.reply
                raw = body if isinstance(body, bytes) else json.dumps(body).encode()
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *_):
                pass

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f'http://127.0.0.1:{self.server.server_address[1]}/v1/health'

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.log = self.dir / 'diag.jsonl'
        self.entry = Entry()
        self.addCleanup(self.entry.close)

    def run_probe(self, *args, url=None):
        env = dict(os.environ, DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG=str(self.log))
        out = subprocess.run([sys.executable, str(SCRIPT), url or self.entry.url, *args],
                             capture_output=True, text=True, env=env, timeout=30)
        value = json.loads(out.stdout)
        self.assertEqual(set(value), {'schema', 'state'})
        self.assertEqual(value['schema'], probe.SCHEMA)
        self.assertIn(value['state'], NEW_CORE_ATTENTION_STATES)
        return value['state']

    def rows(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []


class States(Base):
    def test_each_invariant_is_its_own_state_most_urgent_first(self):
        self.assertEqual(self.run_probe(), 'healthy')
        for invariant in probe.PRIORITY:
            self.entry.reply = (200, health((invariant, 'incidents')))
            self.assertEqual(self.run_probe(), invariant)
        self.entry.reply = (200, health(('backlog_waiting', 'a'), ('source_failing', 'a'),
                                        ('producer_stale', 'tick')))
        self.assertEqual(self.run_probe(), 'producer_stale')
        self.entry.reply = (200, health(('source_failing', 'a'), ('owner_mismatch', None), state='off'))
        self.assertEqual(self.run_probe(), 'owner_mismatch')
        # An invariant this probe does not know yet is still a problem.
        self.entry.reply = (200, health(('answering_owner', 'tribe')))
        self.assertEqual(self.run_probe(), 'attention_degraded')

    def test_only_keeps_one_invariant_group_per_target(self):
        self.entry.reply = (200, health(('source_failing', 'a'), ('producer_stale', 'tick')))
        self.assertEqual(self.run_probe('--only', 'source_failing,backlog_waiting'), 'source_failing')
        self.assertEqual(self.run_probe('--only', 'backlog_waiting'), 'healthy')
        # A misconfigured target is not transient: unreadable at once.
        self.assertEqual(self.run_probe('--only', 'no_such_invariant'), 'observation_unreadable')

    def test_paused_missing_and_unauthorized(self):
        self.entry.reply = (200, health(state='paused'))
        self.assertEqual(self.run_probe(), 'attention_paused')
        self.entry.reply = (200, {'status': 'ok'})
        self.assertEqual(self.run_probe(), 'attention_missing')
        self.entry.reply = (401, {'error': 'unauthorized'})
        self.assertEqual(self.run_probe(), 'health_unauthorized')
        self.entry.reply = (403, {'error': 'forbidden'})
        self.assertEqual(self.run_probe(), 'health_unauthorized')

    def test_a_token_file_is_sent_as_a_bearer(self):
        token = self.dir / 'token'
        token.write_text('fictional-secret\n')
        self.assertEqual(self.run_probe('--token-file', str(token)), 'healthy')
        self.assertEqual(self.entry.headers[-1], 'Bearer fictional-secret')
        self.assertNotIn('fictional-secret', self.log.read_text() if self.log.exists() else '')

    def test_only_closed_fields_are_written(self):
        self.entry.reply = (200, health(('source_failing', 'incidents')))
        self.assertEqual(self.run_probe(), 'source_failing')
        [row] = self.rows()
        self.assertEqual(row['branch'], 'violation')
        self.assertEqual(row['violations'], [{'invariant': 'source_failing', 'subject': 'incidents', 'since': 100}])
        text = self.log.read_text()
        for private in ('free text', '/private', 'private detail'):
            self.assertNotIn(private, text)
        self.assertEqual(oct(self.log.stat().st_mode & 0o777), '0o600')


class Unreadable(Base):
    """Process loss and malformed health: confirmed across two runs."""

    def test_a_lost_process_is_reported_on_the_second_unreadable_run(self):
        url = self.entry.url
        self.entry.close()
        self.addCleanup(lambda: None)
        states = [self.run_probe(url=url) for _ in range(3)]
        self.assertEqual(states, ['healthy', 'observation_unreadable', 'observation_unreadable'])
        rows = self.rows()
        self.assertEqual([r['branch'] for r in rows], ['unreachable'] * 3)
        self.assertEqual([(r['attempts'], r['confirmed']) for r in rows],
                         [(2, False), (2, True), (2, True)])

    def test_malformed_health_is_unreadable_and_a_readable_run_clears_it(self):
        for body in (b'not json', health(liveness=False),
                     {'attention': {'liveness': {'schema': 'other/v9', 'violations': []}}},
                     {'attention': {'liveness': {'schema': LIVE, 'violations': [{'subject': 'x'}]}}},
                     {'attention': 'off'}):
            self.entry.reply = (200, body)
            self.assertEqual(self.run_probe(), 'healthy', body)
            self.assertEqual(self.run_probe(), 'observation_unreadable', body)
            self.entry.reply = (200, health())
            self.assertEqual(self.run_probe(), 'healthy')
        self.entry.reply = (500, {'error': 'x'})
        self.assertEqual(self.run_probe(), 'healthy')
        self.assertEqual(self.run_probe(), 'observation_unreadable')
        self.assertEqual(self.rows()[-1]['branch'], 'http_status')
        # A readable state after it is immediate and clears the marker.
        self.entry.reply = (200, health(('producer_stale', 'tick')))
        self.assertEqual(self.run_probe(), 'producer_stale')
        self.entry.reply = (500, {'error': 'x'})
        self.assertEqual(self.run_probe(), 'healthy')

    def test_only_a_loopback_health_url_is_read(self):
        for url in ('http://example.org/v1/health', 'https://127.0.0.1:1/v1/health',
                    'http://127.0.0.1:1/v1/other', 'http://u:p@127.0.0.1:1/v1/health'):
            with self.assertRaises(ValueError):
                probe.parse_args([url])
        with self.assertRaises(ValueError):
            probe.parse_args([self.entry.url, '--token-file', 'relative'])
        self.assertEqual(probe.parse_args(['http://localhost:9/v1/health'])['url'], 'http://localhost:9/v1/health')

    def test_marker_expires_and_an_unwritable_marker_reports_at_once(self):
        os.environ['DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG'] = str(self.log)
        try:
            argv = ['http://127.0.0.1:9/v1/health']
            self.assertFalse(probe.confirm_unreadable(argv, 1_000_000))
            self.assertTrue(probe.confirm_unreadable(argv, 1_060_000))
            self.assertFalse(probe.confirm_unreadable(argv, 1_060_000 + probe.PENDING_MAX_AGE_MS + 1))
            os.environ['DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG'] = '/proc/no-such-dir/diag.jsonl'
            self.assertTrue(probe.confirm_unreadable(argv, 2_000_000))
        finally:
            os.environ.pop('DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG', None)

    def test_both_attempts_fit_the_monitor_probe_bound(self):
        self.assertLess(2 * probe.HTTP_TIMEOUT_S + probe.RETRY_PAUSE_S, 10)


class Monitored(Base):
    """The service monitor runs the probe and keeps one durable incident per
    target, opened, updated and resolved at a higher revision."""

    def setUp(self):
        super().setUp()
        self.sent = []
        self.client = Mock()

        def call(method, path, value):
            if '/incidents/' in path:
                self.sent.append(dict(value))
                return {k: value[k] for k in ('producer_id', 'incident_id', 'revision')}
            return {}
        self.client.call.side_effect = call
        self.target = dict(id='core-attention-t', resource_ref='fictional-entry', kind='new_core_attention',
                           command=[sys.executable, str(SCRIPT), self.entry.url])
        self.config = dict(producer_id='fictional-services', observer_id='fictional-observer',
                           receiving_scope='fictional-human', base_url='http://127.0.0.1:9',
                           token_file=str(self.dir / 'token'), state_dir=str(self.dir / 'state'),
                           targets=[self.target])
        os.environ['DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG'] = str(self.log)
        self.addCleanup(os.environ.pop, 'DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG', None)

    def test_the_probe_is_a_closed_monitor_check(self):
        self.entry.reply = (200, health(('source_failing', 'incidents')))
        self.assertEqual(closed_probe(self.target['command'], probe.SCHEMA, NEW_CORE_ATTENTION_STATES),
                         'source_failing')
        self.assertEqual(closed_probe(['/bin/false'], probe.SCHEMA, NEW_CORE_ATTENTION_STATES),
                         'observation_unreadable')

    def test_incidents_open_update_and_resolve(self):
        monitor = Monitor(self.config, self.client)
        try:
            self.entry.reply = (200, health(('producer_stale', 'tick')))
            self.assertEqual(monitor.tick(now=10)['targets'][0]['state'], 'producer_stale')
            opened = self.sent[-1]
            self.assertEqual((opened['processing_state'], opened['severity'], opened['problem_code']),
                             ('open', 'error', 'service_unavailable'))
            self.assertIn('three read intervals', opened['summary'])
            self.entry.reply = (200, health(('backlog_waiting', 'incidents')))
            monitor.tick(now=100)
            changed = self.sent[-1]
            self.assertEqual((changed['incident_id'], changed['severity']), (opened['incident_id'], 'warning'))
            self.assertGreater(changed['revision'], opened['revision'])
            self.entry.reply = (200, health())
            monitor.tick(now=200)
            resolved = self.sent[-1]
            self.assertEqual((resolved['incident_id'], resolved['processing_state']),
                             (opened['incident_id'], 'resolved'))
            self.assertNotIn('private', json.dumps(self.sent))
        finally:
            monitor.close()

    def test_target_selection_is_validated_and_bounded(self):
        Monitor.validate(self.config)
        many = [dict(self.target, id=f'core-{i}') for i in range(9)]
        with self.assertRaises(ValueError):
            Monitor.validate(dict(self.config, targets=many))
        Monitor.validate(dict(self.config, targets=many[:8]))
        for bad in (dict(self.target, command=['relative/probe']), dict(self.target, extra=1)):
            with self.assertRaises(ValueError):
                Monitor.validate(dict(self.config, targets=[bad]))


if __name__ == '__main__':
    unittest.main()
