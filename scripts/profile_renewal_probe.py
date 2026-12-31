#!/usr/bin/env python3
"""Read one body's operator-profile renewal health through the fleet transport.

Operator profiles are renewed by the body itself: its supervising parent runs
the signed renewal while the runtime is stopped (cluster profile_renewal).
This probe only reads, on the observed body, the public signed bundle's profile
schedule, the renewal backoff state and, when a unit is selected, that unit's
journal for the last hour. It prints only
{"schema": "dm.monitor.profile-renewal/v1", "state": ...}. It reads no
custody, sends nothing and never starts a renewal or a restart.
"""
import argparse
import json
from pathlib import Path
import subprocess
import sys

SCHEMA = 'dm.monitor.profile-renewal/v1'
STATES = {
    'healthy', 'observation_unreadable', 'renewal_failing', 'renewal_overdue',
    'profiles_expired', 'admission_renew_exhausted', 'admission_renew_repeated',
}

CHECK = r"""
import json
import subprocess
import sys
import time
from pathlib import Path

DAY_MS = 86400000
WINDOW_MS = 7 * DAY_MS
OVERDUE_MS = DAY_MS
EXHAUSTED = {'admission-renew-failed', 'admission-renew-deadline', 'lease-hard-deadline'}


def read(path, limit):
    with Path(path).open('rb') as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('file too large')
    return json.loads(raw)


def window(row):
    # Same rule as the body's renewal: min(7 days, 25% of the lifetime).
    return min(WINDOW_MS, max(0, int(row['not_after_ms']) - int(row['not_before_ms'])) // 4)


def renewal_failures(path):
    try:
        state = read(path, 65536)
    except FileNotFoundError:
        # No state file means the body never recorded a failed renewal.
        return 0
    if (not isinstance(state, dict) or state.get('schema') != 'cluster-profile-renewal-state/v1'
            or type(state.get('failures')) is not int or state['failures'] < 0):
        raise ValueError('unexpected renewal state')
    return state['failures']


def admission_exits(unit, scope):
    if scope == 'none':
        return 0
    selector = ['--user-unit', unit] if scope == 'user' else ['-u', unit]
    result = subprocess.run(
        ['journalctl', *selector, '--since=-60min', '-n', '4000', '-o', 'cat',
         '--no-pager', '-q'], capture_output=True, text=True, timeout=5, check=True)
    exits = 0
    for line in result.stdout.splitlines():
        if 'cluster-onboarding-runtime-exit/v1' not in line:
            continue
        try:
            value = json.loads(line[line.index('{'):])
        except ValueError:
            continue
        if (isinstance(value, dict) and value.get('schema') == 'cluster-onboarding-runtime-exit/v1'
                and value.get('reason') in EXHAUSTED):
            exits += 1
    return exits


def classify(runtime, state_path, unit, scope):
    now = time.time_ns() // 1_000_000
    bundle = read(runtime, 4 * 1024 * 1024)
    active = [row['descriptor'] for row in bundle['capabilities']
              if isinstance(row.get('descriptor'), dict) and row['descriptor'].get('status') == 'active']
    if not active:
        raise ValueError('no active operator profile')
    due = [row for row in active if int(row['not_after_ms']) - now <= window(row)]
    failures = renewal_failures(state_path)
    exits = admission_exits(unit, scope)
    if any(int(row['not_after_ms']) <= now for row in active):
        return 'profiles_expired'
    if due and failures:
        return 'renewal_failing'
    if any(int(row['not_after_ms']) - window(row) + OVERDUE_MS < now for row in due):
        return 'renewal_overdue'
    if exits > 1:
        return 'admission_renew_repeated'
    if exits:
        return 'admission_renew_exhausted'
    return 'healthy'


try:
    state = classify(*sys.argv[1:5])
except (KeyError, IndexError, TypeError, ValueError, OSError, subprocess.SubprocessError):
    state = 'observation_unreadable'
print(json.dumps({'schema': 'dm.monitor.profile-renewal/v1', 'state': state}))
"""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--transport-module', type=Path, required=True)
    parser.add_argument('--inventory', type=Path, required=True)
    parser.add_argument('--target', required=True)
    parser.add_argument('--runtime', required=True)
    parser.add_argument('--state', required=True)
    parser.add_argument('--unit', required=True)
    parser.add_argument('--scope', choices=('system', 'user', 'none'), required=True)
    args = parser.parse_args(argv)
    state = 'observation_unreadable'
    try:
        if not (args.runtime.startswith('/') and args.state.startswith('/')):
            raise ValueError('absolute body paths required')
        # The observer reuses the installed SysOps transport and inventory.
        sys.path.insert(0, str(args.transport_module))
        from preventive_sysops import target_command, validate
        from shared_ssh import shared

        config = json.loads(args.inventory.read_text())
        validate(config)
        target, = [t for t in config['targets'] if t['id'] == args.target]
        process = subprocess.run(
            shared(target_command(target, ['/usr/bin/python3', '-I', '-B', '-', args.runtime,
                                    args.state, args.unit, args.scope])),
            input=CHECK, capture_output=True, text=True, timeout=8, check=True,
        )
        value = json.loads(process.stdout) if len(process.stdout) <= 4096 else None
        if (isinstance(value, dict) and set(value) == {'schema', 'state'}
                and value['schema'] == SCHEMA and value['state'] in STATES):
            state = value['state']
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        pass
    print(json.dumps({'schema': SCHEMA, 'state': state}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
