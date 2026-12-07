#!/usr/bin/env python3
"""Read a Gateway's silence-supervision projection independently of the Gateway.

DaimonGateway writes an owner-only, text-free projection on every supervision
pass (telecodex.gateway-supervision/v1). This probe runs from the Alerts
observer, outside the Gateway process, so a Gateway that is down or hung is
detected by the projection going stale, and a human message left without a
visible status is reported. Failure storms are reported by the Gateway's own
topic turn-failure incident; an open topic circuit alone raises nothing here,
so a storm is never reported twice. It prints only
{"schema": "dm.monitor.gateway-supervision/v1", "state": ...}. It sends
nothing, starts nothing and never touches messages, turns or circuits.
"""
import argparse
import json
import os
from pathlib import Path
import stat
import sys
import time

SCHEMA = 'dm.monitor.gateway-supervision/v1'
SOURCE = 'telecodex.gateway-supervision/v1'
LIMIT = 65536


def read(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or info.st_size > LIMIT):
            raise ValueError('owner-private bounded projection required')
        raw = os.read(fd, LIMIT + 1)
    finally:
        os.close(fd)
    if len(raw) > LIMIT:
        raise ValueError('bounded projection required')
    return json.loads(raw)


def classify(path, max_age, now):
    try:
        value = read(path)
        observed = value['observed_at']
        circuits = value['open_circuits']
        silent = value['silent_originals']
        if (value.get('schema') != SOURCE or type(observed) is not int
                or not isinstance(circuits, list) or type(silent) is not int or silent < 0):
            return 'observation_unreadable'
    except FileNotFoundError:
        return 'gateway_supervision_stale'
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return 'observation_unreadable'
    if now - observed > max_age:
        return 'gateway_supervision_stale'
    if silent:
        return 'original_silent'
    return 'healthy'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--projection', type=Path, required=True)
    parser.add_argument('--max-age-seconds', type=int, default=30)
    args = parser.parse_args(argv)
    if not args.projection.is_absolute() or not 5 <= args.max_age_seconds <= 3600:
        state = 'observation_unreadable'
    else:
        state = classify(args.projection, args.max_age_seconds, int(time.time()))
    sys.stdout.write(json.dumps(dict(schema=SCHEMA, state=state)) + '\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
