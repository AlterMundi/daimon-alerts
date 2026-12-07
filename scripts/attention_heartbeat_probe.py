#!/usr/bin/env python3
"""Closed-state probe of a Gateway's automatic attention (heartbeat) loop.

Reads `heartbeat status` once through the Gateway's existing owner control and
prints only {"schema": "dm.monitor.attention-heartbeat/v1", "state": ...}:
healthy, attention_stopped (a stop reason is set), attention_stale (continuous
mode without a successful check for STALE_MS) or observation_unreadable.
No control action, model request or message is ever sent.
"""
from __future__ import annotations

import json
import subprocess
import sys
import time

SCHEMA = 'dm.monitor.attention-heartbeat/v1'
STALE_MS = 180_000


def classify(status: dict, now_ms: int) -> str:
    producer = status['producer']
    if producer.get('stopped_reason'):
        return 'attention_stopped'
    last = producer.get('last_success_at_unix_ms')
    if producer.get('mode') == 'continuous' and (not isinstance(last, int) or now_ms - last > STALE_MS):
        return 'attention_stale'
    return 'healthy'


def main(argv: list[str]) -> int:
    control = argv[1:]
    state = 'observation_unreadable'
    try:
        if not control:
            raise ValueError('gateway control argv required')
        result = subprocess.run([*control, 'heartbeat', 'status'], capture_output=True,
                                text=True, timeout=8, check=True)
        value = json.loads(result.stdout)
        if value.get('ok') is True and isinstance(value.get('result'), dict):
            state = classify(value['result'], time.time_ns() // 1_000_000)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        pass
    print(json.dumps({'schema': SCHEMA, 'state': state}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
