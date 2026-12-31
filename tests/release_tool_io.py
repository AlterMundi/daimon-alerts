import json
import os
from pathlib import Path
import signal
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

    def test_build_select_and_gc_keep_current_and_previous(self):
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

    def test_a_failed_release_stays_and_the_rest_is_not_run(self):
        self.shape(1); self.shape(2); self.shape(3)
        self.pick(1, fails=False)
        seen = []
        said, last = self.pick(2, unit=lambda *_: (seen.append(self.current()), (False, {}))[1])
        self.assertIn('repair forward', said)
        self.assertEqual((last['outcome'], self.current(), seen), ('failed', 'VERSION = 2\n', ['VERSION = 2\n']))
        self.pick(3, fails=False)
        self.assertEqual([e['outcome'] for e in self.log()[-4:]], ['started', 'failed', 'started', 'serving'])

    def test_selection_never_goes_back(self):
        self.shape(1); self.shape(2, version=2); self.shape(3, version=2)
        self.pick(2, fails=False)
        before = self.log()
        self.assertIn('is older', self.pick(1)[0])
        with self.assertRaises(SystemExit):
            run('--releases', self.releases, 'rollback')
        # Nor once the current release is damaged or gone.
        root = self.releases/'alerts-2026.12.07.2'
        (root/'release.json').write_text('{')
        self.assertIn('is older', self.pick(1)[0])
        root.rename(self.releases/'gone')
        self.assertIn('is older', self.pick(1)[0])
        self.assertEqual(self.log(), before)
        self.pick(3, fails=False)
        with open(self.releases/'history.jsonl', 'a') as f:
            f.write('{"action": "sel')
        self.assertIn('cannot be read', self.pick(1)[0])

    def test_a_newer_tag_with_an_older_database_or_no_core_is_refused(self):
        self.shape(1, version=2); self.shape(2); self.shape(3, core=False, version=2)
        self.pick(1, fails=False)
        self.assertIn('database version', self.pick(2)[0])
        self.assertIn('--core-from', self.pick(3)[0])
        self.assertEqual(self.current(), 'VERSION = 1\n')

    def test_tags_are_ordered_by_number(self):
        self.assertLess(alerts_release.order('alerts-2026.12.07.9'), alerts_release.order('alerts-2026.12.07.10'))

    def test_an_unknown_current_release_is_not_a_first_installation(self):
        self.shape(1); self.shape(2)
        self.pick(2, fails=False)
        (self.releases/'history.jsonl').unlink()
        self.assertIn('is older', self.pick(1)[0])
        (self.releases/'alerts-2026.12.07.2'/'release.json').write_text('{')
        self.assertIn('not known', self.pick(1)[0])

    def test_an_interrupted_switch_leaves_its_record(self):
        self.shape(1); self.shape(2, version=2)
        self.pick(1, fails=False)
        def cut(*_):
            raise KeyboardInterrupt
        for where in ('unit_run', 'link'):
            with patch(f'alerts_release.{where}', side_effect=cut), self.assertRaises(KeyboardInterrupt):
                run('--releases', self.releases, 'select', 'alerts-2026.12.07.2', '--check-unit', 'core.service')
            self.assertEqual([(e['outcome'], e['database_version']) for e in self.log()[-2:]],
                             [('started', 2), ('interrupted', 2)])
            alerts_release.link(self.releases, 'current', self.releases/'alerts-2026.12.07.1')

    def test_an_ordinary_termination_leaves_its_record_and_runs_no_more(self):
        self.shape(1); self.shape(2)
        self.pick(1, fails=False)
        for number in alerts_release.Termination.signals:
            handler, seen = signal.getsignal(number), []
            def unit(name, timeout):
                seen.append(name)
                os.kill(os.getpid(), number)
                return True, {}
            with patch('alerts_release.unit_run', side_effect=unit), self.assertRaises(SystemExit) as end:
                run('--releases', self.releases, 'select', 'alerts-2026.12.07.2',
                    '--check-unit', 'one.service', '--check-unit', 'two.service')
            self.assertEqual((end.exception.code, seen), (128 + number, ['one.service']))
            self.assertEqual([e['outcome'] for e in self.log()[-2:]], ['started', 'interrupted'])
            self.assertEqual(signal.getsignal(number), handler)
            alerts_release.link(self.releases, 'current', self.releases/'alerts-2026.12.07.1')

    def test_a_termination_at_any_line_leaves_an_ending_and_never_success(self):
        """A real signal before each line of the tool that runs once the switch began."""
        self.shape(1); self.shape(2)
        self.pick(1, fails=False)
        source = alerts_release.__file__
        base = (self.releases/'history.jsonl').read_text()
        for good, number in ((True, signal.SIGTERM), (False, signal.SIGHUP), (True, signal.SIGINT)):
            line, sent = 0, True
            while sent:
                line, sent, count, begun = line + 1, False, 0, False
                (self.releases/'history.jsonl').write_text(base)
                alerts_release.link(self.releases, 'current', self.releases/'alerts-2026.12.07.1')
                def trace(frame, event, arg):
                    nonlocal count, sent, begun
                    if frame.f_code.co_filename != source:
                        return None
                    if event == 'line' and not sent:
                        begun = begun or frame.f_code.co_name == 'history'
                        count += begun
                        # Once the handlers are given back the record is closed.
                        if count == line and getattr(signal.getsignal(number), '__name__', '') == 'arrive':
                            sent = True
                            os.kill(os.getpid(), number)
                    return trace
                with patch('alerts_release.subprocess.run', side_effect=AssertionError), \
                        patch('alerts_release.verify', side_effect=alerts_release.described), \
                        patch('alerts_release.unit_run', side_effect=lambda *_: (good, {})):
                    sys.settrace(trace)
                    try:
                        code = run('--releases', self.releases, 'select', 'alerts-2026.12.07.2', '--check-unit', 'x.service')
                    except SystemExit as end:
                        code = end.code
                    finally:
                        sys.settrace(None)
                if sent:
                    outcomes = [e['outcome'] for e in self.log()[len(base.splitlines()):]]
                    self.assertEqual(code, 128 + number, line)
                    self.assertEqual((len(outcomes), outcomes[0]), (2, 'started'), line)
                    self.assertIn(outcomes[1], ('interrupted', 'serving' if good else 'failed'), line)
            self.assertGreater(line, 25)

    def unit(self, kind, shows, code=0):
        """Give unit_run these states of a unit, one per look; the last one stays.

        Each is (InvocationID, ActiveState[, Result, ExecMainCode, ExecMainStatus]).
        Returns the verdict, its properties and the orders given.
        """
        left, orders, clock = list(shows), [], iter(range(0, 10**6))
        def systemctl(cmd, **kw):
            if cmd[2] != 'show':
                orders.append(cmd[2])
                return subprocess.CompletedProcess(cmd, code, '', '')
            state = left.pop(0) if len(left) > 1 else left[0]
            run_id, active, result, main, status = state + ('success', '1', '0')[len(state) - 2:]
            return subprocess.CompletedProcess(cmd, 0, f'Type={kind}\nActiveState={active}\nResult={result}\n'
                                               f'ExecMainCode={main}\nExecMainStatus={status}\nInvocationID={run_id}\n')
        with patch('alerts_release.subprocess.run', side_effect=systemctl), patch('alerts_release.time.sleep'), \
                patch('alerts_release.time.monotonic', side_effect=lambda: next(clock)):
            return (*alerts_release.unit_run('fictional.service', 30), orders)

    def test_a_finite_unit_counts_only_when_a_new_run_ended_well(self):
        old, going = ('a', 'inactive'), ('b', 'activating', 'success', '0', '0')
        ok, _, orders = self.unit('oneshot', [old, ('b', 'inactive')])
        self.assertEqual((ok, orders), (True, ['start']))
        # Joined a run already going, then its own.
        ok, _, orders = self.unit('oneshot', [('a', 'activating', 'success', '0', '0'), old, ('b', 'inactive')])
        self.assertEqual((ok, orders), (True, ['start', 'start']))
        # Joined a run, and a timer began another one: it is followed to its end, never started again.
        for end, verdict in ((('b', 'inactive'), True), (('b', 'failed', 'exit-code', '1', '1'), False)):
            ok, props, orders = self.unit('oneshot', [('a', 'activating', 'success', '0', '0'), going, going, end])
            self.assertEqual((ok, props['ActiveState'], orders), (verdict, end[1], ['start']))
        # The run that is followed is lost or replaced: another one never answers for it.
        joined, lost, other = ('a', 'activating', 'success', '0', '0'), ('', 'inactive'), ('c', 'inactive')
        for shows in ([old, lost, other], [joined, going, lost, other], [joined, going, other], [joined, lost, other],
                      [joined, ('a', 'failed', 'exit-code', '1', '1'), other], [old], [old, going], [old, lost], [('a', ''), old, other],
                      [old, ('b', 'inactive', 'success', '2', '0')], [old, ('b', 'inactive', 'success', '0', '0')]):
            ok, _, orders = self.unit('oneshot', shows)
            self.assertEqual((ok, orders), (False, ['start']), shows)
        self.assertFalse(self.unit('oneshot', [old, ('b', 'inactive')], code=1)[0])

    def test_a_service_counts_only_when_it_was_restarted_and_stays(self):
        old, new = ('a', 'active', 'success', '0', '0'), ('b', 'active', 'success', '0', '0')
        self.assertEqual(self.unit('simple', [old, new])[::2], (True, ['restart']))
        for shows in ([old], [old, ('', 'active')], [old, ('b', 'activating')], [old, new, ('c', 'active')],
                      [old, new, ('b', 'failed')]):
            self.assertFalse(self.unit('simple', shows)[0], shows)
        self.assertFalse(self.unit('simple', [old, new], code=1)[0])

    def test_a_systemctl_that_hangs_or_fails_is_a_failed_check(self):
        for error in (subprocess.TimeoutExpired('systemctl', 1), subprocess.CalledProcessError(1, 'systemctl')):
            with patch('alerts_release.subprocess.run', side_effect=error):
                self.assertEqual(alerts_release.unit_run('fictional.service', 1), (False, {'error': type(error).__name__}))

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
