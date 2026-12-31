#!/usr/bin/env python3
"""Build, select and roll back immutable daimon-alerts releases from main tags.

A release is `<releases>/<tag>/` with the tag's `scripts/` (and optionally the
core executable built from the same tag), plus `release.json` naming the tag,
commit and the SHA256 of every file. `current` and `previous` are symlinks.
Observers and units name paths under `current/`, so selecting a release never
changes an observer binding. Release directories are never edited in place:
a fix is a new tag on main, built and selected with this tool.

A core migrates its database on start and an older core refuses a newer one.
Each release records the database version its core reads, and no switch goes
back to a core that cannot read the live database: that database is never
replaced by an older copy, which would allow notices to be sent again.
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
import sqlite3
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


def core_reads(meta):
    """Newest database version the core of a release reads; None without a core."""
    # Releases built before this field was recorded read version 1.
    return meta.get('database_version', 1) if 'daimon-alerts' in meta['files'] else None


def live_version(config):
    """Version of the service's database, read without changing it."""
    database = Path(json.loads(config.read_text())['database']).absolute()
    try:
        with contextlib.closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True, timeout=5)) as con:
            return con.execute('PRAGMA user_version').fetchone()[0]
    except sqlite3.Error as error:
        raise SystemExit(f'cannot read the version of the live database: {error}')


def refusal(meta, args):
    """Why the core of this release cannot serve the live database, or None."""
    reads = core_reads(meta)
    if reads is None or args.service_config is None:
        return None
    version = live_version(args.service_config)
    if version > reads:
        return f'the core of {meta["tag"]} reads database version {reads} and the live database is version {version}'
    return None


def need_config(args, *metas):
    """Between cores of different database versions the live one must be known."""
    if args.service_config is None and len({core_reads(m) for m in metas} - {None}) > 1:
        raise SystemExit('these releases read different database versions; name the service with --service-config')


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
            if core:
                meta['core_from'] = core
            if 'daimon-alerts' in meta['files']:
                names = git(args.repo, 'ls-tree', '--name-only', commit, 'schemas/').splitlines()
                meta['database_version'] = max(
                    (int(m[1]) for m in (re.fullmatch(r'schemas/(\d{3})\.sql', n) for n in names) if m), default=1)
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
    """Run one finite unit (or check a long-running one) and return its result."""
    show = lambda: dict(line.split('=', 1) for line in subprocess.run(
        ['systemctl', '--user', 'show', unit, '-p', 'Type', '-p', 'ActiveState', '-p', 'Result',
         '-p', 'ExecMainStatus'], capture_output=True, text=True, check=True).stdout.splitlines() if '=' in line)
    if show().get('Type') == 'oneshot':
        subprocess.run(['systemctl', '--user', 'start', unit], check=False, timeout=timeout)
        props = show()
        return props.get('Result') == 'success' and props.get('ExecMainStatus') == '0', props
    subprocess.run(['systemctl', '--user', 'restart', unit], check=False, timeout=timeout)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        time.sleep(2)
        props = show()
        if props.get('ActiveState') != 'active':
            return False, props
    return True, props


def run_checks(args):
    """Run every check unit; return their properties and the ones that failed."""
    checks, failed = {}, []
    for unit in args.check_unit:
        ok, checks[unit] = unit_run(unit, args.timeout)
        if not ok:
            failed.append(unit)
    return checks, failed


def restore(args, target, prior, meta):
    """After a failed check: go back only to a core that reads the live database.

    Returns the outcome and a sentence saying what serves now.
    """
    why = refusal(meta, args)
    if not why:
        link(args.releases, 'current', prior)
        _, failed = run_checks(args)
        # The failed core may have migrated the database until it was replaced.
        why = refusal(meta, args)
        if not why:
            if failed:
                return 'rollback_failed', f'current restored to {prior.name}, but {", ".join(failed)} failed there too'
            return 'rolled_back', f'current restored to {prior.name}'
        link(args.releases, 'current', target)
    run_checks(args)
    return 'kept_forward', (f'{why}; current stays on {target.name} with its database as it is: '
                            'repair forward with a new release')


def select(args):
    target = release_dir(args.releases, args.tag)
    with locked(args.releases):
        meta = verify(target)
        current = args.releases / 'current'
        prior = current.resolve() if current.is_symlink() else None
        if prior == target.resolve():
            raise SystemExit(f'{args.tag} is already current')
        # A damaged current release never blocks the switch that repairs it.
        if prior and not (prior / 'release.json').is_file():
            prior = None
        before = json.loads((prior / 'release.json').read_text()) if prior else None
        if before:
            need_config(args, meta, before)
        if why := refusal(meta, args):
            raise SystemExit(f'{why}; nothing was changed')
        link(args.releases, 'current', target)
        if prior:
            link(args.releases, 'previous', prior)
        checks = {}
        for unit in args.check_unit:
            ok, props = unit_run(unit, args.timeout)
            checks[unit] = props
            if not ok:
                outcome, said = restore(args, target, prior, before) if prior else \
                    ('failed', f'there was no earlier release; current stays on {args.tag}')
                history(args.releases, action='select', tag=args.tag, outcome=outcome, failed=unit, checks=checks)
                raise SystemExit(f'{unit} failed on {args.tag}; {said}')
        history(args.releases, action='select', tag=args.tag, commit=meta['commit'], outcome='serving',
                previous=prior.name if prior else None, checks=checks)
    print(json.dumps(dict(serving=args.tag, previous=prior.name if prior else None, checks=checks)))


def rollback(args):
    with locked(args.releases):
        current, previous = args.releases / 'current', args.releases / 'previous'
        if not previous.is_symlink():
            raise SystemExit('no previous release to roll back to')
        now, before = current.resolve(), previous.resolve()
        meta = verify(before)
        need_config(args, meta, json.loads((now / 'release.json').read_text()))
        if why := refusal(meta, args):
            raise SystemExit(f'{why}; nothing was changed: repair forward with a new release')
        link(args.releases, 'current', before)
        link(args.releases, 'previous', now)
        checks, failed = run_checks(args)
        history(args.releases, action='rollback', tag=before.name, previous=now.name, checks=checks,
                outcome='failed' if failed else 'serving')
        if failed:
            raise SystemExit(f'current is {before.name}, but {", ".join(failed)} failed there')
    print(json.dumps(dict(serving=before.name, previous=now.name)))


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
    for name in ('select', 'rollback'):
        s = sub.add_parser(name)
        if name == 'select':
            s.add_argument('tag')
        s.add_argument('--check-unit', action='append', default=[],
                       help='user unit run (oneshot) or restarted after the switch; a failure restores the previous release '
                            'if its core reads the live database')
        s.add_argument('--service-config', type=Path, metavar='FILE',
                       help='private service JSON; needed between cores that read different database versions')
        s.add_argument('--timeout', type=int, default=120)
    sub.add_parser('gc')
    sub.add_parser('status')
    args = parser.parse_args(argv)
    os.umask(0o077)
    args.releases = args.releases.absolute()
    {'build': build, 'select': select, 'rollback': rollback, 'gc': gc, 'status': status}[args.action](args)
    return 0


if __name__ == '__main__':
    sys.exit(main())
