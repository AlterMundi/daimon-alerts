import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).parents[1]/'scripts'))
import alerts_release


def run(*args):
    return alerts_release.main([str(a) for a in args])


class Releases(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.repo, self.releases = root/'repo', root/'releases'
        (self.repo/'scripts').mkdir(parents=True)
        git = lambda *a: subprocess.run(['git', '-C', str(self.repo), *a], check=True, capture_output=True)
        self.git = git
        git('init', '-q', '-b', 'main')
        git('config', 'user.name', 'Fictional'); git('config', 'user.email', 'fictional@example.invalid')
        for n in (1, 2, 3):
            (self.repo/'scripts'/'service_monitor.py').write_text(f'VERSION = {n}\n')
            git('add', '-A'); git('commit', '-q', '-m', f'v{n}'); git('tag', f'alerts-2026.12.07.{n}')
        git('checkout', '-q', '-b', 'side')
        (self.repo/'scripts'/'service_monitor.py').write_text('VERSION = "side"\n')
        git('commit', '-q', '-am', 'side'); git('tag', 'alerts-2026.12.07.9')
        git('checkout', '-q', 'main')

    def tearDown(self):
        for p in self.releases.rglob('*'):
            if not p.is_symlink():
                p.chmod(0o700)
        self.tmp.cleanup()

    def build(self, n):
        run('--releases', self.releases, 'build', f'alerts-2026.12.07.{n}', '--repo', self.repo, '--branch', 'main')

    def current(self):
        return (self.releases/'current'/'scripts'/'service_monitor.py').read_text()

    def test_build_select_rollback_and_gc_keep_current_and_previous(self):
        for n in (1, 2, 3):
            self.build(n)
            run('--releases', self.releases, 'select', f'alerts-2026.12.07.{n}')
        self.assertEqual(self.current(), 'VERSION = 3\n')
        self.assertEqual((self.releases/'previous').resolve().name, 'alerts-2026.12.07.2')
        meta = json.loads((self.releases/'current'/'release.json').read_text())
        self.assertEqual(meta['commit'], self.git('rev-parse', 'alerts-2026.12.07.3').stdout.decode().strip())
        run('--releases', self.releases, 'gc')
        self.assertFalse((self.releases/'alerts-2026.12.07.1').exists())
        self.assertTrue((self.releases/'retired'/'alerts-2026.12.07.1.release.json').exists())
        run('--releases', self.releases, 'rollback')
        self.assertEqual(self.current(), 'VERSION = 2\n')
        self.assertEqual((self.releases/'previous').resolve().name, 'alerts-2026.12.07.3')

    def test_only_main_tags_and_immutable_releases(self):
        with self.assertRaises(SystemExit):
            self.build(9)
        with self.assertRaises(SystemExit):
            run('--releases', self.releases, 'build', 'v1', '--repo', self.repo)
        self.build(1)
        with self.assertRaises(SystemExit):
            self.build(1)
        target = self.releases/'alerts-2026.12.07.1'/'scripts'/'service_monitor.py'
        target.chmod(0o600); target.write_text('edited\n')
        with self.assertRaises(SystemExit):
            run('--releases', self.releases, 'select', 'alerts-2026.12.07.1')
        self.assertFalse((self.releases/'current').exists())

    def test_failed_unit_check_restores_the_previous_release(self):
        self.build(1); self.build(2)
        run('--releases', self.releases, 'select', 'alerts-2026.12.07.1')
        calls = []
        def unit(name, timeout):
            calls.append(self.current())
            return (self.current() == 'VERSION = 1\n'), {'Result': 'exit-code'}
        with patch('alerts_release.unit_run', side_effect=unit):
            with self.assertRaises(SystemExit):
                run('--releases', self.releases, 'select', 'alerts-2026.12.07.2', '--check-unit', 'monitor.service')
        self.assertEqual(self.current(), 'VERSION = 1\n')
        self.assertEqual(calls, ['VERSION = 2\n', 'VERSION = 1\n'])
        last = json.loads((self.releases/'history.jsonl').read_text().splitlines()[-1])
        self.assertEqual(last['outcome'], 'rolled_back')
        self.assertEqual([e['outcome'] for e in self.log()[-4:]], ['started', 'failed', 'started', 'rolled_back'])

    def test_core_from_reuses_a_verified_core_only_when_core_inputs_are_unchanged(self):
        self.build(1)
        core = self.releases/'alerts-2026.12.07.1'/'daimon-alerts'
        source = self.releases/'alerts-2026.12.07.1'
        meta = json.loads((source/'release.json').read_text())
        source.chmod(0o700); (source/'release.json').chmod(0o600)
        core.write_bytes(b'fictional core\n'); core.chmod(0o500)
        meta['files']['daimon-alerts'] = alerts_release.digest(core)
        (source/'release.json').write_text(json.dumps(meta))
        source.chmod(0o500)
        run('--releases', self.releases, 'build', 'alerts-2026.12.07.2', '--repo', self.repo,
            '--branch', 'main', '--core-from', 'alerts-2026.12.07.1')
        built = self.releases/'alerts-2026.12.07.2'
        self.assertEqual((built/'daimon-alerts').read_bytes(), b'fictional core\n')
        reused = json.loads((built/'release.json').read_text())
        self.assertEqual(reused['core_from']['tag'], 'alerts-2026.12.07.1')
        self.assertEqual(reused['files']['daimon-alerts'], meta['files']['daimon-alerts'])
        run('--releases', self.releases, 'select', 'alerts-2026.12.07.2')
        # A changed core input refuses reuse.
        (self.repo/'src').mkdir()
        (self.repo/'src'/'main.rs').write_text('fn main() {}\n')
        self.git('add', '-A'); self.git('commit', '-q', '-m', 'core'); self.git('tag', 'alerts-2026.12.07.4')
        with self.assertRaises(SystemExit):
            run('--releases', self.releases, 'build', 'alerts-2026.12.07.4', '--repo', self.repo,
                '--branch', 'main', '--core-from', 'alerts-2026.12.07.1')
        self.assertFalse((self.releases/'alerts-2026.12.07.4').exists())
        # A tampered source core refuses reuse.
        core.chmod(0o700); core.write_bytes(b'tampered\n')
        with self.assertRaises(SystemExit):
            run('--releases', self.releases, 'build', 'alerts-2026.12.07.3', '--repo', self.repo,
                '--branch', 'main', '--core-from', 'alerts-2026.12.07.1')
        self.assertFalse((self.releases/'alerts-2026.12.07.3').exists())

    def log(self):
        return [json.loads(line) for line in (self.releases/'history.jsonl').read_text().splitlines()]

    def shape(self, n, core=True, version=None):
        """Build release n and give it a fictional core and a database version."""
        self.build(n)
        root = self.releases/f'alerts-2026.12.07.{n}'
        root.chmod(0o700); (root/'release.json').chmod(0o600)
        meta = json.loads((root/'release.json').read_text())
        meta.pop('database_version')
        if version:
            meta['database_version'] = version
        if core:
            (root/'daimon-alerts').write_bytes(b'fictional core\n')
            meta['files']['daimon-alerts'] = alerts_release.digest(root/'daimon-alerts')
        (root/'release.json').write_text(json.dumps(meta))

    def go(self, *action, unit=lambda *_: (True, {}), fails=True):
        """Run a switch with one check; return what it said and its last record."""
        with patch('alerts_release.unit_run', side_effect=unit):
            if not fails:
                return run('--releases', self.releases, *action, '--check-unit', 'core.service')
            with self.assertRaises(SystemExit) as end:
                run('--releases', self.releases, *action, '--check-unit', 'core.service')
        try:
            return str(end.exception), self.log()[-1]
        except (OSError, ValueError):
            return str(end.exception), None

    def pick(self, n, **kw):
        return self.go('select', f'alerts-2026.12.07.{n}', **kw)

    def test_a_failed_release_with_a_newer_database_is_kept_and_checked_once(self):
        self.shape(1); self.shape(2, version=2)
        self.pick(1, fails=False)
        seen = []
        said, last = self.pick(2, unit=lambda *_: (seen.append(self.current()), (False, {}))[1])
        self.assertIn('repair forward', said)
        self.assertEqual((last['outcome'], self.current(), seen), ('kept_forward', 'VERSION = 2\n', ['VERSION = 2\n']))

    def test_no_road_leads_below_the_highest_database_version_selected(self):
        self.shape(1); self.shape(2, version=2); self.shape(3, core=False, version=2)
        self.pick(1, fails=False); self.pick(2, fails=False)
        before = self.log()
        for action in (('rollback',), ('select', 'alerts-2026.12.07.1')):
            said, _ = self.go(*action)
            self.assertIn('repair forward', said)
        # Nor through a release without a core, or once the current one is damaged or gone.
        self.assertIn('--core-from', self.pick(3)[0])
        root = self.releases/'alerts-2026.12.07.2'
        (root/'release.json').write_text('{')
        self.assertIn('repair forward', self.pick(1)[0])
        root.rename(self.releases/'gone')
        self.assertIn('repair forward', self.pick(1)[0])
        self.assertIn('--core-from', self.pick(3)[0])
        self.assertEqual(self.log(), before)
        # A selection cut short counts too.
        with open(self.releases/'history.jsonl', 'a') as f:
            f.write('{"action": "sel')
        self.assertIn('cannot be read', self.pick(1)[0])

    def test_an_unknown_current_release_is_not_a_first_installation(self):
        self.shape(1); self.shape(2, version=2)
        self.pick(2, fails=False)
        (self.releases/'history.jsonl').unlink()
        self.assertIn('repair forward', self.pick(1)[0])
        (self.releases/'alerts-2026.12.07.2'/'release.json').write_text('{')
        self.assertIn('not known', self.pick(1)[0])

    def test_an_interrupted_switch_leaves_its_record(self):
        self.shape(1); self.shape(2, version=2)
        self.pick(1, fails=False)
        def cut(*_):
            raise KeyboardInterrupt
        with patch('alerts_release.unit_run', side_effect=cut), self.assertRaises(KeyboardInterrupt):
            run('--releases', self.releases, 'select', 'alerts-2026.12.07.2', '--check-unit', 'core.service')
        self.assertEqual([(e['outcome'], e['database_version']) for e in self.log()[-2:]],
                         [('started', 2), ('interrupted', 2)])

    def test_a_way_back_that_fails_is_never_announced_as_serving(self):
        self.shape(1); self.shape(2)
        self.pick(1, fails=False)
        said, last = self.pick(2, unit=lambda *_: (False, {}))
        self.assertIn('failed there too', said)
        self.assertEqual((last['outcome'], self.current()), ('failed', 'VERSION = 1\n'))
        self.pick(2, fails=False)
        said, last = self.go('rollback', unit=lambda *_: (False, {}))
        self.assertEqual((last['action'], last['outcome']), ('rollback', 'failed'))

    def systemctl(self, body):
        """Answer unit_run from a fictional systemctl with a state directory."""
        d = Path(self.tmp.name)/'bin'
        d.mkdir(exist_ok=True)
        (d/'id').write_text('old\n'); (d/'n').write_text('0\n')
        (d/'systemctl').write_text('#!/bin/bash\nd=$(dirname "$0"); shift\n' + body)
        (d/'systemctl').chmod(0o700)
        with patch.dict(os.environ, PATH=f'{d}:{os.environ["PATH"]}'), patch('alerts_release.time.sleep'), \
                patch('alerts_release.time.monotonic', side_effect=iter(range(0, 1000, 7))):
            return alerts_release.unit_run('fictional.service', 1)

    def test_only_a_run_that_began_here_counts(self):
        show = 'if [ $1 = show ]; then echo Type={}; echo ActiveState=active; echo Result=success; ' \
               'echo ExecMainStatus=0; echo InvocationID=$(cat $d/id); exit; fi\n'
        finite, service = show.format('oneshot'), show.format('simple')
        fresh = 'n=$(($(cat $d/n)+1)); echo $n >$d/n; echo run$n >$d/id\n'
        self.assertTrue(self.systemctl(finite + fresh)[0])
        self.assertTrue(self.systemctl(service + fresh)[0])
        # A failed start, or one that ran nothing, with the success an earlier run left.
        for body in (finite + 'exit 1\n', finite + fresh + 'exit 1\n', finite, service + 'exit 1\n'):
            ok, props = self.systemctl(body)
            self.assertFalse(ok); self.assertIn('error', props)
        # The first start only joined a run already going; the second is its own.
        self.assertTrue(self.systemctl(finite + 'if [ ! -e $d/joined ]; then touch $d/joined; exit; fi\n' + fresh)[0])
        # The service was started again by itself between two looks.
        self.assertFalse(self.systemctl(fresh + service)[0])
        self.assertEqual(self.systemctl('exec sleep 5\n'), (False, {'error': 'TimeoutExpired'}))
        self.assertEqual(self.systemctl('exit 1\n'), (False, {'error': 'CalledProcessError'}))

    def test_a_release_carries_the_newest_database_version_of_its_tag(self):
        (self.repo/'schemas').mkdir()
        for n in ('001.sql', '012.sql', 'contract-v99.json'):
            (self.repo/'schemas'/n).write_text('x')
        self.git('add', '-A'); self.git('commit', '-q', '-m', 'db'); self.git('tag', 'alerts-2026.12.07.5')
        self.build(1); self.build(5)
        numbers = [json.loads((self.releases/f'alerts-2026.12.07.{n}'/'release.json').read_text())['database_version']
                   for n in (1, 5)]
        self.assertEqual(numbers, [1, 12])


if __name__ == '__main__':
    unittest.main()
