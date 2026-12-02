"""attention_heartbeat_probe: closed states from Gateway heartbeat status."""
import importlib.util
import json
import sys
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


if __name__ == '__main__':
    unittest.main()
