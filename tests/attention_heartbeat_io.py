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

    def run_probe(self, script, directory):
        fake = Path(directory) / 'gateway'
        fake.write_text('#!/bin/sh\n' + script)
        fake.chmod(0o755)
        log = Path(directory) / 'diag.jsonl'
        command = [sys.executable, str(ROOT / 'scripts' / 'attention_heartbeat_probe.py'), str(fake)]
        env = dict(os.environ, DAIMON_ALERTS_ATTENTION_PROBE_LOG=str(log))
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
            self.assertEqual((rows[0]['branch'], rows[0]['exit_code']), ('control_exit', 3))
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
            self.assertEqual(rows[0]['branch'], 'control_reply_unparsable')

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
