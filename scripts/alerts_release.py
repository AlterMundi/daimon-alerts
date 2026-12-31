#!/usr/bin/env python3
"""Build and select immutable daimon-alerts releases from main tags.

A release is `<releases>/<tag>/` with the tag's `scripts/` (and optionally the
core executable built from the same tag), plus `release.json` naming the tag,
commit and the SHA256 of every file. `current` and `previous` are symlinks.
Observers and units name paths under `current/`, so selecting a release never
changes an observer binding. Release directories are never edited in place:
a fix is a new tag on main, built and selected with this tool.

Selection only goes forward: no release is selected after a newer tag, nor
below the highest database version already selected, because a core migrates its
database on start and an older one cannot read it. A fault is repaired with a
new release. These rules compare written values and never read the live database.
"""

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

TAG = re.compile(r'alerts-\d{4}\.\d{2}\.\d{2}\.\d{1,3}')
SCHEMA = 'daimon-alerts.release/v1'
MIN_FREE = 15 * 2**30
# Paths that never enter the core executable. A tag whose changes since a
# built release stay within them may reuse that release's verified core.
NON_CORE = ('scripts/', 'tests/', 'docs/', 'deploy/', '.github/', 'README.md', '.gitignore')


def git(repo, *args):
    return subprocess.run(['git', '-C', str(repo), *args], check=True,
                          capture_output=True, text=True).stdout.strip()


def digest(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def inventory(root):
    return {str(p.relative_to(root)): digest(p) for p in sorted(root.rglob('*'))
            if p.is_file() and p.name != 'release.json' and '__pycache__' not in p.parts}


@contextlib.contextmanager
def locked(releases):
    releases.mkdir(parents=True, exist_ok=True, mode=0o700)
    with open(releases / '.deploy.lock', 'a+b') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('another daimon-alerts release action holds the lock')
        yield


def history(releases, **entry):
    with open(releases / 'history.jsonl', 'a') as f:
        f.write(json.dumps(dict(at=int(time.time()), **entry), sort_keys=True) + '\n')


def release_dir(releases, tag):
    if not TAG.fullmatch(tag):
        raise SystemExit('release tags are named alerts-YYYY.MM.DD.N')
    return releases / tag


def number(meta):
    """Database version of a release; those built before it was recorded are 1."""
    return meta.get('database_version', 1)


def order(tag):
    return [int(part) for part in re.findall(r'\d+', tag)]


def described(target):
    """The release.json of a directory, or None when it cannot be read."""
    try:
        meta = json.loads((target / 'release.json').read_text())
        return meta if meta['tag'] and meta['files'] is not None else None
    except (OSError, ValueError, KeyError, TypeError):
        return None


def refusal(releases, meta):
    """Why this release may not be selected after those already selected, or None."""
    log, current = releases / 'history.jsonl', releases / 'current'
    try:
        entries = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    except ValueError:
        return f'{log} has a line that cannot be read, so the highest database version selected is not known'
    chosen = [e for e in entries if e['action'] in ('select', 'rollback')]
    serving = described(current) if current.is_symlink() else None
    if current.is_symlink() and not serving and not chosen:
        return 'the current release cannot be read and no selection is recorded, so its database version is not known'
    newest = max([m['tag'] for m in chosen + ([serving] if serving else [])], key=order, default=meta['tag'])
    if order(meta['tag']) < order(newest):
        return f'{newest} was already selected and {meta["tag"]} is older; repair forward with a new release'
    highest = max([number(m) for m in chosen + ([serving] if serving else [])], default=0)
    if number(meta) < highest:
        return (f'{meta["tag"]} has database version {number(meta)} and version {highest} was already selected; '
                'repair forward with a new release')
    if 'daimon-alerts' not in meta['files'] and (
            (current / 'daimon-alerts').exists() or any(e.get('core') for e in chosen)):
        return f'{meta["tag"]} has no core executable and would replace one that serves; build it with --core-from'
    return None


def build(args):
    target = release_dir(args.releases, args.tag)
    commit = git(args.repo, 'rev-parse', '--verify', args.tag + '^{commit}')
    try:
        git(args.repo, 'merge-base', '--is-ancestor', commit, args.branch)
    except subprocess.CalledProcessError:
        raise SystemExit(f'{args.tag} is not on {args.branch}; releases come only from the default branch')
    if target.exists():
        raise SystemExit(f'{target} exists; releases are immutable')
    core = None
    if args.core_from:
        if args.cargo:
            raise SystemExit('--core-from and --cargo are exclusive')
        source = release_dir(args.releases, args.core_from)
        prior = verify(source)
        if 'daimon-alerts' not in prior['files']:
            raise SystemExit(f'{args.core_from} carries no core executable')
        changed = git(args.repo, 'diff', '--name-only', prior['commit'], commit).splitlines()
        if any(not path.startswith(NON_CORE) for path in changed):
            raise SystemExit(f'core inputs changed since {args.core_from}; build the core with --cargo')
        core = dict(tag=args.core_from, commit=prior['commit'], sha256=prior['files']['daimon-alerts'])
    free = shutil.disk_usage(args.releases.parent if not args.releases.exists() else args.releases).free
    if free < MIN_FREE:
        raise SystemExit('free space below the build floor; free space first')
    with locked(args.releases):
        staging = Path(tempfile.mkdtemp(prefix='.' + args.tag + '.', dir=args.releases))
        try:
            archive = subprocess.run(['git', '-C', str(args.repo), 'archive', commit, 'scripts'],
                                     check=True, capture_output=True).stdout
            subprocess.run(['tar', '-x', '-C', str(staging)], input=archive, check=True)
            if args.cargo:
                tree = Path(tempfile.mkdtemp(prefix='.src-', dir=args.releases))
                try:
                    subprocess.run(['git', '-C', str(args.repo), 'archive', commit], check=True,
                                   stdout=open(tree / 'src.tar', 'wb'))
                    subprocess.run(['tar', '-x', '-f', 'src.tar'], cwd=tree, check=True)
                    env = dict(os.environ, CARGO_TARGET_DIR=str(args.releases / '.cargo-target'))
                    subprocess.run(['cargo', 'build', '--release', '--locked'], cwd=tree, env=env, check=True)
                    shutil.copy2(args.releases / '.cargo-target' / 'release' / 'daimon-alerts', staging / 'daimon-alerts')
                finally:
                    shutil.rmtree(tree)
            if core:
                shutil.copy2(args.releases / core['tag'] / 'daimon-alerts', staging / 'daimon-alerts')
                if digest(staging / 'daimon-alerts') != core['sha256']:
                    raise SystemExit(f'{core["tag"]} core differs from its release.json')
            for p in staging.rglob('*.py'):
                compile(p.read_bytes(), str(p), 'exec')
            meta = dict(schema=SCHEMA, component='daimon-alerts', tag=args.tag, commit=commit,
                        branch=args.branch, built_at=int(time.time()), files=inventory(staging))
            schemas = git(args.repo, 'ls-tree', '--name-only', commit, 'schemas/').splitlines()
            meta['database_version'] = max(
                (int(m[1]) for m in (re.fullmatch(r'schemas/(\d{3})\.sql', n) for n in schemas) if m), default=1)
            if core:
                meta['core_from'] = core
            (staging / 'release.json').write_text(json.dumps(meta, indent=1, sort_keys=True) + '\n')
            for p in sorted(staging.rglob('*'), reverse=True):
                p.chmod(0o500 if p.is_dir() or os.access(p, os.X_OK) else 0o400)
            staging.chmod(0o500)
            staging.rename(target)
        except BaseException:
            for p in staging.rglob('*'):
                with contextlib.suppress(OSError):
                    p.chmod(0o700)
            staging.chmod(0o700)
            shutil.rmtree(staging, ignore_errors=True)
            raise
        history(args.releases, action='build', tag=args.tag, commit=commit)
    print(json.dumps(dict(built=args.tag, commit=commit, files=len(meta['files']))))


def verify(target):
    meta = json.loads((target / 'release.json').read_text())
    if meta.get('schema') != SCHEMA or meta.get('tag') != target.name:
        raise SystemExit(f'{target.name}: release.json does not describe this release')
    if inventory(target) != meta['files']:
        raise SystemExit(f'{target.name}: files differ from release.json; release dirs are never edited')
    return meta


def link(releases, name, target):
    tmp = releases / ('.' + name + '.tmp')
    with contextlib.suppress(FileNotFoundError):
        tmp.unlink()
    tmp.symlink_to(target)
    tmp.replace(releases / name)


def unit_run(unit, timeout):
    """Run one finite unit, or restart a long-running one, and say if it is well.

    Called after the switch. Only a run that began after this call counts: it
    has an invocation id other than the one seen first, and a finite unit must
    also have ended, by its own exit with status 0.
    """
    def systemctl(*args, **kw):
        return subprocess.run(['systemctl', '--user', *args], capture_output=True, text=True, timeout=timeout, **kw)

    def show():
        out = systemctl('show', unit, '-p', 'Type', '-p', 'ActiveState', '-p', 'Result', '-p', 'ExecMainCode',
                        '-p', 'ExecMainStatus', '-p', 'InvocationID', check=True).stdout
        return dict(line.split('=', 1) for line in out.splitlines() if '=' in line)

    def fresh(props):
        return props.get('InvocationID') and props['InvocationID'] != before.get('InvocationID')

    def well(props):
        # ExecMainCode 1 is CLD_EXITED: the process ended by itself.
        return (props.get('ActiveState'), props.get('Result'), props.get('ExecMainCode'),
                props.get('ExecMainStatus')) == ('inactive', 'success', '1', '0')

    try:
        before = props = show()
        if before.get('Type') == 'oneshot':
            old, ended = before.get('InvocationID'), ('inactive', 'failed')
            # A start may only join a run that was already going: that one began
            # before the switch, so once it is seen to end well one more follows.
            joined = bool(old) and before.get('ActiveState') in ('activating', 'active', 'deactivating')
            following, deadline = None, time.monotonic() + timeout
            start = True
            while time.monotonic() < deadline:
                if start:
                    start = False
                    code = systemctl('start', unit).returncode
                    props = show()
                    if code:
                        return False, dict(props, error=f'systemctl start exit {code}')
                else:
                    time.sleep(1)
                    props = show()
                if not following and fresh(props):
                    following = props['InvocationID']
                if following:
                    if props.get('InvocationID') != following:
                        return False, dict(props, error=f'the end of run {following} was not seen')
                    if props.get('ActiveState') in ended:
                        return well(props), props
                elif not joined or props.get('InvocationID') != old:
                    return False, dict(props, error='the unit did not run')
                elif props.get('ActiveState') in ended:
                    if not well(props):
                        return False, dict(props, error='the run already going failed')
                    joined, start = False, True
            return False, dict(props, error='the unit did not end in time')
        code = systemctl('restart', unit).returncode
        props = show()
        if code:
            return False, dict(props, error=f'systemctl restart exit {code}')
        if not fresh(props):
            return False, dict(props, error='the unit was not restarted')
        started, deadline = props['InvocationID'], time.monotonic() + 20
        while props.get('ActiveState') == 'active' and props.get('InvocationID') == started:
            if time.monotonic() >= deadline:
                return True, props
            time.sleep(2)
            props = show()
        return False, props
    except (subprocess.SubprocessError, OSError) as error:
        return False, dict(error=type(error).__name__)


class Termination:
    """Hold SIGINT, SIGTERM and SIGHUP while a switch and its record are written.

    Only a running check is cut by them. At any other moment the signal waits,
    so it never falls between a change and the line that tells it, and the
    process ends with it, never with success, once that line is closed.
    """
    signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)

    def __enter__(self):
        self.code, self.checking = None, False
        self.before = [signal.signal(each, self.arrive) for each in self.signals]
        return self

    def arrive(self, number, frame):
        self.code = self.code or 128 + number
        if self.checking:
            self.checking = False
            raise SystemExit(self.code)

    def check(self, *args):
        try:
            self.checking = True
            if self.code:
                raise SystemExit(self.code)
            return unit_run(*args)
        finally:
            self.checking = False

    def __exit__(self, *error):
        for each, handler in zip(self.signals, self.before):
            signal.signal(each, handler)
        if self.code:
            raise SystemExit(self.code)


def select(args):
    target = release_dir(args.releases, args.tag)
    with locked(args.releases), Termination() as termination:
        meta = verify(target)
        current = args.releases / 'current'
        prior = current.resolve() if current.is_symlink() else None
        if prior == target.resolve():
            raise SystemExit(f'{args.tag} is already current')
        if why := refusal(args.releases, meta):
            raise SystemExit(f'{why}; nothing was changed')
        if prior and not described(prior):
            prior = None
        entry = dict(action='select', tag=args.tag, commit=meta['commit'], database_version=number(meta),
                     core='daimon-alerts' in meta['files'], previous=prior.name if prior else None)
        # Recorded first, so an interruption never hides what may have run.
        history(args.releases, outcome='started', **entry)
        outcome, checks = 'interrupted', {}
        try:
            link(args.releases, 'current', target)
            if prior:
                link(args.releases, 'previous', prior)
            for unit in args.check_unit:
                ok, checks[unit] = termination.check(unit, args.timeout)
                if not ok:
                    outcome = 'failed'
                    raise SystemExit(f'{unit} failed on {args.tag}; current stays on {args.tag}: '
                                     'repair forward with a new release')
            outcome = 'serving'
        finally:
            history(args.releases, outcome=outcome, checks=checks, **entry)
    print(json.dumps(dict(serving=args.tag, previous=entry['previous'], checks=checks)))


def gc(args):
    with locked(args.releases):
        keep = {(args.releases / n).resolve() for n in ('current', 'previous') if (args.releases / n).is_symlink()}
        retired = args.releases / 'retired'
        removed = []
        for d in sorted(args.releases.iterdir()):
            if d.is_dir() and TAG.fullmatch(d.name) and d.resolve() not in keep:
                retired.mkdir(mode=0o700, exist_ok=True)
                shutil.copy2(d / 'release.json', retired / (d.name + '.release.json'))
                for p in d.rglob('*'):
                    p.chmod(0o700)
                d.chmod(0o700)
                shutil.rmtree(d)
                removed.append(d.name)
        history(args.releases, action='gc', removed=removed)
    print(json.dumps(dict(removed=removed)))


def status(args):
    out = {}
    for name in ('current', 'previous'):
        p = args.releases / name
        if p.is_symlink():
            meta = json.loads((p / 'release.json').read_text())
            out[name] = dict(tag=meta['tag'], commit=meta['commit'],
                             intact=inventory(p.resolve()) == meta['files'])
    out['releases'] = sorted(d.name for d in args.releases.iterdir() if d.is_dir() and TAG.fullmatch(d.name)) \
        if args.releases.exists() else []
    print(json.dumps(out, indent=1))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--releases', type=Path, required=True)
    sub = parser.add_subparsers(dest='action', required=True)
    b = sub.add_parser('build')
    b.add_argument('tag')
    b.add_argument('--repo', type=Path, required=True)
    b.add_argument('--branch', default='origin/main')
    b.add_argument('--cargo', action='store_true', help='also build the core executable from the tag')
    b.add_argument('--core-from', metavar='TAG',
                   help='reuse the verified core executable of a built release when no core input '
                        '(anything outside scripts/, tests/, docs/, deploy/, .github/) changed since its commit')
    s = sub.add_parser('select')
    s.add_argument('tag')
    s.add_argument('--check-unit', action='append', default=[],
                   help='user unit run (oneshot) or restarted after the switch; if it fails the new release stays '
                        'selected, to be repaired with a newer one')
    s.add_argument('--timeout', type=int, default=120)
    sub.add_parser('gc')
    sub.add_parser('status')
    args = parser.parse_args(argv)
    os.umask(0o077)
    args.releases = args.releases.absolute()
    {'build': build, 'select': select, 'gc': gc, 'status': status}[args.action](args)
    return 0


if __name__ == '__main__':
    sys.exit(main())
