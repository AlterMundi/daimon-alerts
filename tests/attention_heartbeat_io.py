"""attention_heartbeat_probe: closed states from Gateway heartbeat status."""
import importlib.util
import json
import os
import subprocess
import sys
import time
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
spec = importlib.util.spec_from_file_location('probe', ROOT / 'scripts' / 'attention_heartbeat_probe.py')
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
spec2 = importlib.util.spec_from_file_location('service_monitor', ROOT / 'scripts' / 'service_monitor.py')
monitor = importlib.util.module_from_spec(spec2)
spec2.loader.exec_module(monitor)


class AttentionProbeTests(unittest.TestCase):
    def test_classify(self):
        now = 10_000_000
        self.assertEqual(probe.classify({'producer': {'stopped_reason': 'batch_metadata_capacity'}}, now),
                         'attention_stopped')
        self.assertEqual(probe.classify({'producer': {'mode': 'continuous', 'last_success_at_unix_ms': now - 200_000}}, now),
                         'attention_stale')
        self.assertEqual(probe.classify({'producer': {'mode': 'continuous', 'last_success_at_unix_ms': now - 30_000}}, now),
                         'healthy')
        self.assertEqual(probe.classify({'producer': {'mode': 'finite'}}, now), 'healthy')

    def test_owned_execution_within_its_deadline_is_not_stale(self):
        # 2026-12-18 12:29 UTC: a heartbeat turn ran 3.5 min; the Gateway held
        # checks until it ended and the probe reported attention_stale.
        now = 10_000_000
        waiting = {'mode': 'continuous', 'last_success_at_unix_ms': now - 181_000}
        def status(phase, deadline, producer=waiting):
            return {'producer': producer, 'executions': [
                {'phase': 'terminal', 'inference_allowance': {'deadline_unix_ms': now + 60_000}},
                {'phase': phase, 'inference_allowance': {'deadline_unix_ms': deadline}}]}
        self.assertEqual(probe.classify(status('owned', now + 400_000), now), 'healthy')
        self.assertEqual(probe.classify(status('stopping', now + 1), now), 'healthy')
        # Past its deadline, finished, or without a deadline the wait is stale again.
        self.assertEqual(probe.classify(status('owned', now - 1), now), 'attention_stale')
        self.assertEqual(probe.classify(status('terminal', now + 400_000), now), 'attention_stale')
        self.assertEqual(probe.classify(status('owned', None), now), 'attention_stale')
        self.assertEqual(probe.classify({'producer': waiting, 'executions': 'x'}, now), 'attention_stale')
        # A wait longer than BUSY_MAX_MS is stale even with a live execution.
        long_wait = {'mode': 'continuous', 'last_success_at_unix_ms': now - probe.BUSY_MAX_MS - 1}
        self.assertEqual(probe.classify(status('owned', now + 400_000, long_wait), now), 'attention_stale')
        # A stop reason still wins.
        stopped = {'stopped_reason': 'x', 'mode': 'continuous', 'last_success_at_unix_ms': now}
        self.assertEqual(probe.classify(status('owned', now + 400_000, stopped), now), 'attention_stopped')

    def test_probe_and_monitor_read_a_fake_gateway_control(self):
        with tempfile.TemporaryDirectory() as directory:
            fake = Path(directory) / 'gateway'
            status = {'ok': True, 'result': {'producer': {'stopped_reason': 'x'}}}
            fake.write_text('#!/bin/sh\ncat <<EOF\n' + json.dumps(status) + '\nEOF\n')
            fake.chmod(0o755)
            command = [sys.executable, str(ROOT / 'scripts' / 'attention_heartbeat_probe.py'), str(fake)]
            self.assertEqual(monitor.attention_heartbeat(command), 'attention_stopped')
            self.assertEqual(monitor.attention_heartbeat(['/bin/false']), 'observation_unreadable')


class MailboxBacklogProbeTests(unittest.TestCase):
    def test_backlog_states(self):
        import sqlite3
        spec3 = importlib.util.spec_from_file_location('mprobe', ROOT / 'scripts' / 'mailbox_backlog_probe.py')
        mprobe = importlib.util.module_from_spec(spec3)
        spec3.loader.exec_module(mprobe)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'mailbox.sqlite'
            with sqlite3.connect(path) as db:
                db.execute('CREATE TABLE mail (seq INTEGER PRIMARY KEY, received_ms INTEGER, taken_ms INTEGER)')
                db.execute('INSERT INTO mail (received_ms, taken_ms) VALUES (?, ?)', (1_000, 2_000))
            self.assertEqual(mprobe.classify(path, 10_000_000), 'healthy')
            with sqlite3.connect(path) as db:
                db.execute('INSERT INTO mail (received_ms, taken_ms) VALUES (?, NULL)', (1_000,))
            self.assertEqual(mprobe.classify(path, 10_000_000), 'mail_not_taken')
            self.assertEqual(mprobe.classify(path, 200_000), 'healthy')
            command = [sys.executable, str(ROOT / 'scripts' / 'mailbox_backlog_probe.py'), str(path)]
            self.assertEqual(monitor.closed_probe(command, mprobe.SCHEMA, monitor.MAILBOX_STATES), 'mail_not_taken')


class AttentionProbeDiagnosticsTests(unittest.TestCase):
    """Each non-healthy read names its branch in a private bounded file."""

    def run_probe(self, script, directory, confirm=True):
        fake = Path(directory) / 'gateway'
        fake.write_text('#!/bin/sh\n' + script)
        fake.chmod(0o755)
        log = Path(directory) / 'diag.jsonl'
        command = [sys.executable, str(ROOT / 'scripts' / 'attention_heartbeat_probe.py'), str(fake)]
        env = dict(os.environ, DAIMON_ALERTS_ATTENTION_PROBE_LOG=str(log))
        out = subprocess.run(command, capture_output=True, text=True, env=env, timeout=30)
        if confirm and json.loads(out.stdout)['state'] == 'healthy' and log.exists():
            out = subprocess.run(command, capture_output=True, text=True, env=env, timeout=30)
        rows = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return json.loads(out.stdout), rows

    def test_stale_read_records_its_timing_without_control_output(self):
        now = int(time.time() * 1000)
        status = {'ok': True, 'result': {'heartbeat_health': {'state': 'healthy'}, 'producer': {
            'mode': 'continuous', 'last_success_at_unix_ms': now - 240_000, 'pending': False,
            'contract': {'secret': 'never-written'}, 'next_check_ms': now - 5_000,
            'last_check': {'activation': {'lane': 'reports'}, 'outcome': 'succeeded', 'error': None,
                           'started_at_unix_ms': now - 240_100, 'completed_at_unix_ms': now - 240_000}}}}
        with tempfile.TemporaryDirectory() as directory:
            printed, rows = self.run_probe('cat <<EOF\n' + json.dumps(status) + '\nEOF\n', directory)
            self.assertEqual(printed, {'schema': probe.SCHEMA, 'state': 'attention_stale'})
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['branch'], 'stale')
            self.assertGreaterEqual(rows[0]['producer']['success_age_ms'], 240_000)
            self.assertEqual(rows[0]['producer']['last_check']['lane'], 'reports')
            self.assertLessEqual(rows[0]['producer']['next_check_in_ms'], -5_000)
            self.assertNotIn('never-written', json.dumps(rows))

    def test_control_failures_name_their_branch(self):
        with tempfile.TemporaryDirectory() as directory:
            printed, rows = self.run_probe('echo token=secret; exit 3\n', directory)
            self.assertEqual(printed['state'], 'observation_unreadable')
            self.assertEqual((rows[-1]['branch'], rows[-1]['exit_code']), ('control_exit', 3))
            self.assertEqual([(r['attempts'], r['confirmed']) for r in rows], [(2, False), (2, True)])
            self.assertNotIn('secret', json.dumps(rows))
        with tempfile.TemporaryDirectory() as directory:
            original = probe.CONTROL_TIMEOUT_S
            probe.CONTROL_TIMEOUT_S = 1
            try:
                fake = Path(directory) / 'gateway'
                fake.write_text('#!/bin/sh\nsleep 5\n')
                fake.chmod(0o755)
                state, detail = probe.observe([str(fake)])
            finally:
                probe.CONTROL_TIMEOUT_S = original
            self.assertEqual((state, detail['branch']), ('observation_unreadable', 'control_timeout'))
        with tempfile.TemporaryDirectory() as directory:
            printed, rows = self.run_probe('echo not-json\n', directory)
            self.assertEqual(rows[-1]['branch'], 'control_reply_unparsable')

    def test_unreadable_needs_two_runs_and_readable_states_stay_immediate(self):
        now = int(time.time() * 1000)
        stopped = {'ok': True, 'result': {'producer': {'stopped_reason': 'x'}}}
        healthy = {'ok': True, 'result': {'producer': {'mode': 'continuous', 'last_success_at_unix_ms': now}}}
        with tempfile.TemporaryDirectory() as directory:
            flaky = Path(directory) / 'count'
            # First attempt fails, the in-run retry reads healthy: nothing is reported.
            script = ('if [ ! -e %s ]; then touch %s; exit 1; fi\ncat <<EOF\n%s\nEOF\n'
                      % (flaky, flaky, json.dumps(healthy)))
            printed, rows = self.run_probe(script, directory, confirm=False)
            self.assertEqual(printed['state'], 'healthy')
            self.assertEqual(rows, [])
            # One unreadable run is held back; the next unreadable run reports it, and so does every later one.
            states = [self.run_probe('exit 1\n', directory, confirm=False)[0]['state'] for _ in range(3)]
            self.assertEqual(states, ['healthy', 'observation_unreadable', 'observation_unreadable'])
            # A readable result clears the pending marker.
            self.run_probe('cat <<EOF\n' + json.dumps(healthy) + '\nEOF\n', directory, confirm=False)
            self.assertEqual(self.run_probe('exit 1\n', directory, confirm=False)[0]['state'], 'healthy')
            # Stopped attention is reported on the first read, with no pending state involved.
            printed, _ = self.run_probe('cat <<EOF\n' + json.dumps(stopped) + '\nEOF\n', directory, confirm=False)
            self.assertEqual(printed['state'], 'attention_stopped')

    def test_pending_marker_expires_and_unwritable_marker_reports_at_once(self):
        with tempfile.TemporaryDirectory() as directory:
            control = ['/nonexistent-gateway']
            os.environ['DAIMON_ALERTS_ATTENTION_PROBE_LOG'] = str(Path(directory) / 'diag.jsonl')
            try:
                self.assertFalse(probe.confirm_unreadable(control, 1_000_000))
                self.assertTrue(probe.confirm_unreadable(control, 1_030_000))
                self.assertFalse(probe.confirm_unreadable(control, 1_030_000 + probe.PENDING_MAX_AGE_MS + 1))
                os.environ['DAIMON_ALERTS_ATTENTION_PROBE_LOG'] = '/proc/no-such-dir/diag.jsonl'
                self.assertTrue(probe.confirm_unreadable(control, 2_000_000))
            finally:
                os.environ.pop('DAIMON_ALERTS_ATTENTION_PROBE_LOG', None)

    def test_stale_right_after_a_running_execution_is_the_catch_up(self):
        now = int(time.time() * 1000)
        waiting = {'mode': 'continuous', 'last_success_at_unix_ms': now - 181_000}
        busy = {'ok': True, 'result': {'producer': waiting, 'executions': [
            {'phase': 'owned', 'inference_allowance': {'deadline_unix_ms': now + 400_000}}]}}
        ended = {'ok': True, 'result': {'producer': waiting, 'executions': [
            {'phase': 'terminal', 'inference_allowance': {'deadline_unix_ms': now + 400_000}}]}}
        reply = lambda v: 'cat <<EOF\n' + json.dumps(v) + '\nEOF\n'
        with tempfile.TemporaryDirectory() as directory:
            # No running execution seen before: a stall is reported on the first read.
            self.assertEqual(self.run_probe(reply(ended), directory, confirm=False)[0]['state'], 'attention_stale')
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(self.run_probe(reply(busy), directory, confirm=False)[0]['state'], 'healthy')
            printed, rows = self.run_probe(reply(ended), directory, confirm=False)
            self.assertEqual(printed['state'], 'healthy')
            self.assertTrue(rows[-1]['after_execution'])
            log = Path(directory) / 'diag.jsonl'
            marker = next(Path(directory).glob('attention-heartbeat-probe.busy-*'))
            marker.write_text(str(now - probe.BUSY_GRACE_MS - 5_000))
            self.assertEqual(self.run_probe(reply(ended), directory, confirm=False)[0]['state'], 'attention_stale')

    def test_both_attempts_fit_the_monitor_probe_bound(self):
        self.assertLess(2 * probe.CONTROL_TIMEOUT_S + probe.RETRY_PAUSE_S, 10)

    def test_healthy_read_writes_nothing_and_the_file_stays_bounded(self):
        now = int(time.time() * 1000)
        healthy = {'ok': True, 'result': {'producer': {'mode': 'continuous', 'last_success_at_unix_ms': now}}}
        with tempfile.TemporaryDirectory() as directory:
            _, rows = self.run_probe('cat <<EOF\n' + json.dumps(healthy) + '\nEOF\n', directory)
            self.assertEqual(rows, [])
            log = Path(directory) / 'diag.jsonl'
            log.write_text(''.join(json.dumps({'n': i}) + '\n' for i in range(probe.DIAGNOSTICS_KEEP + 20)))
            _, rows = self.run_probe('exit 1\n', directory)
            self.assertEqual(len(rows), probe.DIAGNOSTICS_KEEP)
            self.assertEqual(rows[-1]['branch'], 'control_exit')
            self.assertEqual(oct(log.stat().st_mode & 0o777), '0o600')


if __name__ == '__main__':
    unittest.main()
