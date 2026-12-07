import copy
import importlib.util
from pathlib import Path
import sys
import types
import unittest

spec = importlib.util.spec_from_file_location('matrix_receiving_health', Path(__file__).parents[1]/'scripts/matrix_receiving_health.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)



class MailboxHealthTests(unittest.TestCase):
    def setUp(self):
        # readiness_problem imports Matrix identity helpers lazily; the mailbox
        # branch never uses them. Install a stand-in only when the SDK is absent.
        if 'daimon_matrix.identity' not in sys.modules:
            try:
                import daimon_matrix.identity  # noqa: F401
            except ImportError:
                identity = types.ModuleType('daimon_matrix.identity')
                identity.validity_contains = identity.validate_validity = None
                package = types.ModuleType('daimon_matrix')
                self.addCleanup(sys.modules.pop, 'daimon_matrix', None)
                self.addCleanup(sys.modules.pop, 'daimon_matrix.identity', None)
                sys.modules.update({'daimon_matrix': package, 'daimon_matrix.identity': identity})
        self.server = {'embodiment_id': 'body'}
        self.required = [('being', 'body')]
        self.status = dict(
            schema='dm.runtime.receiving-status/v1', inspection='current-receiving',
            manifest_hash='manifest',
            authority_epoch=dict(accepted_manifest_hashes=['old', 'manifest']),
            identity=dict(body=dict(state='running', embodiment_id='body')),
            loaded_runtime=dict(local_origin=self.server, process_id=12, qualified_startup=dict(
                reader=dict(contract=dict(
                    wire_read=['dm.tribe.conversation/v1', 'dm.tribe.direct-conversation/v1'],
                    capabilities=['membership-group/v1', 'membership-direct/v1'])))),
            loaded_application=dict(reader_gates=None, authorities=None, tribe=dict(channel_id='tribe')))

    def test_v4_mailbox_body_without_reader_gate_is_ready(self):
        self.assertTrue(m.mailbox_application(self.status))
        self.assertTrue(m.ready(self.status, self.server, self.required, 10))

    def test_mailbox_readiness_still_refuses(self):
        changes = [
            ('matrix_runtime_binding_changed', lambda s: s['loaded_runtime'].update(local_origin={})),
            ('matrix_reader_authority_unavailable', lambda s: s['identity']['body'].update(state='stopped')),
            ('matrix_reader_authority_unavailable', lambda s: s['identity']['body'].update(embodiment_id='other')),
            ('matrix_reader_authority_unavailable', lambda s: s['authority_epoch'].update(accepted_manifest_hashes=['old'])),
            ('matrix_reader_authority_unavailable', lambda s: s['loaded_runtime']['qualified_startup']['reader']['contract'].update(wire_read=[])),
            ('matrix_reader_authority_unavailable', lambda s: s['loaded_runtime']['qualified_startup']['reader']['contract'].update(capabilities=[])),
        ]
        for reason, change in changes:
            with self.subTest(reason=reason):
                status = copy.deepcopy(self.status)
                change(status)
                self.assertEqual(m.readiness_problem(status, self.server, self.required, 10), reason)

    def test_only_the_exact_v4_shape_skips_the_legacy_gate(self):
        for change in (
                lambda s: s['loaded_application'].update(reader_gates={}),
                lambda s: s['loaded_application'].update(authorities={}),
                lambda s: s['loaded_application'].pop('reader_gates'),
                lambda s: s['loaded_application'].update(tribe=None),
                lambda s: s.update(inspection='full'),
                lambda s: s.update(schema='dm.runtime.status/v1')):
            status = copy.deepcopy(self.status)
            change(status)
            self.assertFalse(m.mailbox_application(status))
            with self.assertRaises(KeyError):
                m.readiness_problem(status, self.server, self.required, 10)


if __name__ == '__main__':
    unittest.main()
