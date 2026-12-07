"""Gateway silence supervision observed independently of the Gateway.

Acceptance for the 2026-12-07 stability plan, P0 "detect silence and cut
storms": a storm of 176 failures every two seconds yields one open incident
that survives an observer restart, a hung or stopped Gateway is detected from
its stale projection, and an unreachable body opens an incident on its first
observation, inside the observer's 30-second cadence.
"""
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).parents[1]/'scripts'))
from gateway_supervision_probe import classify, main as probe_main
from service_monitor import Monitor, probe

SCHEMA = 'dm.monitor.gateway-supervision/v1'


def projection(path, observed, circuits=(), silent=0, mode=0o600):
    path.write_text(json.dumps(dict(schema='telecodex.gateway-supervision/v1', observed_at=observed,
                                    open_circuits=list(circuits), silent_originals=silent,
                                    oldest_silent_seconds=None)))
    os.chmod(path, mode)


def configuration(path, targets):
    return dict(producer_id='fictional-services', observer_id='fictional-observer',
                receiving_scope='fictional-human', base_url='http://127.0.0.1:9',
                token_file=str(path/'token'), state_dir=str(path/'state'), targets=targets)


def gateway_target():
    return dict(id='gateway-supervision', resource_ref='fictional-gateway', kind='gateway_supervision',
                command=['/configured/gateway-supervision-probe'])


def recording_client(sent):
    client = Mock()
    def call(method, url, value):
        if '/incidents/' in url:
            sent.append(dict(value))
            return {k: value[k] for k in ('producer_id', 'incident_id', 'revision')}
        return {}
    client.call.side_effect = call
    return client


class Probe(unittest.TestCase):
    def test_closed_states(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'gateway-supervision.json'
            now = 1_000_000
            self.assertEqual(classify(path, 30, now), 'gateway_supervision_stale')
            projection(path, now - 2)
            self.assertEqual(classify(path, 30, now), 'healthy')
            projection(path, now - 31)
            self.assertEqual(classify(path, 30, now), 'gateway_supervision_stale')
            projection(path, now, circuits=[dict(incident='x', topic=7, failures=176)])
            self.assertEqual(classify(path, 30, now), 'turn_circuit_open')
            projection(path, now, silent=2)
            self.assertEqual(classify(path, 30, now), 'original_silent')
            projection(path, now, mode=0o644)
            self.assertEqual(classify(path, 30, now), 'observation_unreadable')
            path.write_text('{"schema":"other/v1"}'); os.chmod(path, 0o600)
            self.assertEqual(classify(path, 30, now), 'observation_unreadable')

    def test_output_is_closed(self):
        from contextlib import redirect_stdout
        from io import StringIO
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'gateway-supervision.json'
            projection(path, int(time.time()), circuits=[dict(incident='x')])
            output = StringIO()
            with redirect_stdout(output):
                probe_main(['--projection', str(path)])
            self.assertEqual(json.loads(output.getvalue()), dict(schema=SCHEMA, state='turn_circuit_open'))
            output = StringIO()
            with redirect_stdout(output):
                probe_main(['--projection', 'relative.json'])
            self.assertEqual(json.loads(output.getvalue())['state'], 'observation_unreadable')

    def test_monitor_probe_requires_closed_state(self):
        with patch('service_monitor.subprocess.run') as run:
            run.return_value.stdout = json.dumps(dict(schema=SCHEMA, state='turn_circuit_open'))
            self.assertEqual(probe(gateway_target()), 'turn_circuit_open')
            run.return_value.stdout = json.dumps(dict(schema=SCHEMA, state='turn_circuit_open', topic=7))
            self.assertEqual(probe(gateway_target()), 'observation_unreadable')


class Incidents(unittest.TestCase):
    def test_storm_of_176_failures_is_one_incident_across_observer_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory); sent = []
            config = configuration(path, [gateway_target()])
            Monitor.validate(config)
            monitor = Monitor(config, recording_client(sent))
            try:
                for n in range(1, 91):
                    # The Gateway reports the open circuit from the third failure on.
                    monitor.tick(lambda _: 'healthy' if n < 3 else 'turn_circuit_open', now=2 * n)
            finally:
                monitor.close()
            monitor = Monitor(config, recording_client(sent))
            try:
                for n in range(91, 177):
                    monitor.tick(lambda _: 'turn_circuit_open', now=2 * n)
                opened = [s for s in sent if s['processing_state'] == 'open']
                self.assertEqual(len({s['incident_id'] for s in sent}), 1, 'single incident')
                self.assertEqual(len(opened), 1, 'no repeated publication while unchanged')
                self.assertEqual(opened[0]['source_at'], 6, 'opened at the third failure')
                self.assertIn('failed repeatedly for the same cause', opened[0]['summary'])
                self.assertIn('Never replay messages', opened[0]['action'])
                monitor.tick(lambda _: 'healthy', now=400)
                self.assertEqual(sent[-1]['processing_state'], 'resolved')
                self.assertEqual(sent[-1]['incident_id'], opened[0]['incident_id'])
            finally:
                monitor.close()

    def test_stale_gateway_projection_opens_an_incident(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory); sent = []
            monitor = Monitor(configuration(path, [gateway_target()]), recording_client(sent))
            try:
                monitor.tick(lambda _: 'gateway_supervision_stale', now=10)
                self.assertEqual(sent[-1]['processing_state'], 'open')
                self.assertIn('stopped reporting', sent[-1]['summary'])
            finally:
                monitor.close()

    def test_unreachable_body_is_detected_on_first_observation(self):
        listener = socket.socket(); listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]; listener.close()
        target = dict(id='fictional-body', resource_ref='fictional-host', kind='http_health',
                      base_url=f'http://127.0.0.1:{port}')
        started = time.monotonic()
        self.assertEqual(probe(target), 'health_unavailable')
        self.assertLess(time.monotonic() - started, 5)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory); sent = []
            monitor = Monitor(configuration(path, [target]), recording_client(sent))
            try:
                monitor.tick(now=100)
                # One observation suffices; the observer timer runs every 30 s,
                # so a body that becomes unreachable is reported within a minute.
                self.assertEqual(sent[-1]['processing_state'], 'open')
                self.assertEqual(sent[-1]['source_at'], 100)
            finally:
                monitor.close()

    def test_selection_bound(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            targets = [dict(gateway_target(), id=f'gateway-{n}') for n in range(5)]
            with self.assertRaises(ValueError):
                Monitor.validate(configuration(path, targets))
            with self.assertRaises(ValueError):
                Monitor.validate(configuration(path, [dict(gateway_target(), command=['relative'])]))


if __name__ == '__main__':
    unittest.main()
