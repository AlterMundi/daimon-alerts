import contextlib
import json
from pathlib import Path
import sqlite3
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

    def cores(self, old=None, new=2):
        """Two releases with a fictional core; the first one is current."""
        self.build(1); self.build(2)
        for n, reads in ((1, old), (2, new)):
            root = self.releases/f'alerts-2026.12.07.{n}'
            root.chmod(0o700); (root/'release.json').chmod(0o600)
            (root/'daimon-alerts').write_bytes(b'fictional core\n')
            meta = json.loads((root/'release.json').read_text())
            meta['files']['daimon-alerts'] = alerts_release.digest(root/'daimon-alerts')
            if reads:
                meta['database_version'] = reads
            (root/'release.json').write_text(json.dumps(meta))
        run('--releases', self.releases, 'select', 'alerts-2026.12.07.1')
        self.database = Path(self.tmp.name)/'state #1.sqlite'
        self.version(1)
        self.config = Path(self.tmp.name)/'service.json'
        self.config.write_text(json.dumps(dict(database=str(self.database))))

    def version(self, to=None):
        with contextlib.closing(sqlite3.connect(self.database)) as con:
            if to:
                con.execute(f'PRAGMA user_version={to}')
            return con.execute('PRAGMA user_version').fetchone()[0]

    def switch(self, action, unit, config=True):
        """Run a switch that must fail; return what it said and the last record."""
        args = ['--releases', self.releases, *action, '--check-unit', 'core.service']
        with patch('alerts_release.unit_run', side_effect=unit), self.assertRaises(SystemExit) as end:
            run(*args, *(('--service-config', self.config) if config else ()))
        return str(end.exception), json.loads((self.releases/'history.jsonl').read_text().splitlines()[-1])

    select_2 = ('select', 'alerts-2026.12.07.2')

    def test_a_core_that_migrated_before_failing_is_never_replaced_by_an_older_one(self):
        self.cores()
        def unit(name, timeout):
            self.assertEqual(self.current(), 'VERSION = 2\n')
            self.version(2)
            return False, {}
        said, last = self.switch(self.select_2, unit)
        self.assertIn('repair forward', said)
        self.assertEqual((last['outcome'], self.current(), self.version()), ('kept_forward', 'VERSION = 2\n', 2))

    def test_a_migration_seen_only_after_going_back_returns_to_the_newer_core(self):
        self.cores()
        seen = []
        def unit(name, timeout):
            seen.append(self.current())
            if len(seen) == 2:
                self.version(2)
            return False, {}
        _, last = self.switch(self.select_2, unit)
        self.assertEqual(seen, ['VERSION = 2\n', 'VERSION = 1\n', 'VERSION = 2\n'])
        self.assertEqual((last['outcome'], self.current()), ('kept_forward', 'VERSION = 2\n'))

    def test_going_back_is_reported_only_when_the_older_core_serves(self):
        self.cores()
        said, last = self.switch(self.select_2, lambda *_: (self.current() == 'VERSION = 1\n', {}))
        self.assertEqual((last['outcome'], self.current()), ('rolled_back', 'VERSION = 1\n'))
        said, last = self.switch(self.select_2, lambda *_: (False, {}))
        self.assertIn('failed there too', said)
        self.assertEqual(last['outcome'], 'rollback_failed')

    def test_rollback_refuses_an_older_core_and_never_announces_a_failed_one(self):
        self.cores()
        ok = lambda *_: (True, {})
        with patch('alerts_release.unit_run', side_effect=ok):
            run('--releases', self.releases, *self.select_2, '--service-config', self.config)
        self.version(2)
        said, last = self.switch(('rollback',), ok)
        self.assertIn('nothing was changed', said)
        self.assertEqual((last['action'], self.current()), ('select', 'VERSION = 2\n'))
        said, _ = self.switch(('rollback',), ok, config=False)
        self.assertIn('--service-config', said)
        self.version(1)
        said, last = self.switch(('rollback',), lambda *_: (False, {}))
        self.assertEqual((last['outcome'], self.current()), ('failed', 'VERSION = 1\n'))

    def test_a_switch_between_database_versions_needs_the_service(self):
        self.cores()
        said, last = self.switch(self.select_2, lambda *_: (True, {}), config=False)
        self.assertIn('--service-config', said)
        self.assertEqual(self.current(), 'VERSION = 1\n')
        self.database.unlink()
        said, _ = self.switch(self.select_2, lambda *_: (True, {}))
        self.assertIn('cannot read', said)
        self.assertEqual(self.current(), 'VERSION = 1\n')

    def test_a_release_records_the_newest_database_version_of_its_tag(self):
        (self.repo/'schemas').mkdir()
        for n in ('001.sql', '012.sql', 'contract-v99.json'):
            (self.repo/'schemas'/n).write_text('x')
        (self.repo/'Cargo.toml').write_text('')
        self.git('add', '-A'); self.git('commit', '-q', '-m', 'db'); self.git('tag', 'alerts-2026.12.07.5')
        real = subprocess.run
        def cargo(cmd, **kw):
            if cmd[0] != 'cargo':
                return real(cmd, **kw)
            out = Path(kw['env']['CARGO_TARGET_DIR'])/'release'
            out.mkdir(parents=True); (out/'daimon-alerts').write_bytes(b'core')
        with patch('alerts_release.subprocess.run', side_effect=cargo):
            run('--releases', self.releases, 'build', 'alerts-2026.12.07.5', '--repo', self.repo,
                '--branch', 'main', '--cargo')
        meta = json.loads((self.releases/'alerts-2026.12.07.5'/'release.json').read_text())
        self.assertEqual(meta['database_version'], 12)


if __name__ == '__main__':
    unittest.main()
