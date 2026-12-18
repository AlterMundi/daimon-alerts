#!/usr/bin/env python3
"""Closed-state probe of a Gateway's automatic attention (heartbeat) loop.

Reads `heartbeat status` once through the Gateway's existing owner control and
prints only {"schema": "dm.monitor.attention-heartbeat/v1", "state": ...}:
healthy, attention_stopped (a stop reason is set), attention_stale (continuous
mode without a successful check for STALE_MS) or observation_unreadable.
No control action, model request or message is ever sent.

Every state other than healthy also appends one bounded JSON line naming the
branch that produced it (control timeout, exit, unreadable reply, stop reason,
stale age with the producer's last check timing) to a private diagnostics
file, so a transient failure keeps its cause after the next healthy read.
Only producer timing and closed reasons are written: no control output,
contract, sources or secrets. A write failure never changes the state.

attention_stopped and attention_stale are reported on the first read. A control
timeout or unreadable reply is retried once after a short pause inside the run
(both attempts fit the monitor's 10 s probe bound), and observation_unreadable
is reported only when the previous run also ended unreadable: a single dropped
read opened and closed gateway-attention-itaca twelve times in seven hours
(2026-12-17) while the Gateway kept running. The first unreadable run reports
healthy and leaves a private pending marker, keyed by the control argv; any
readable result clears it. If the marker cannot be written, the probe reports
observation_unreadable immediately.

The Gateway holds checks while an attention execution it delivered is owned or
stopping. Such a wait within the execution's inference deadline (and at most
30 min since the last success) is healthy, and so is a stale read within 90 s
of a read that saw it running (the catch-up check). Any other stale read is
reported at once.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

SCHEMA = 'dm.monitor.attention-heartbeat/v1'
STALE_MS = 180_000
# The Gateway skips checks while an attention execution it delivered is still
# owned or stopping (executions::unresolved_on); that wait is not staleness.
# Each execution carries its own inference deadline; a wait past it, or past
# BUSY_MAX_MS since the last successful check, is reported as stale.
BUSY_PHASES = {'owned', 'stopping'}
BUSY_MAX_MS = 1_800_000
# After that execution ends the Gateway checks on its next 30 s backend tick.
# A stale read within this grace of a read that saw the execution running is
# that catch-up, not a stall; a stall with no preceding execution stays immediate.
BUSY_GRACE_MS = 90_000
CONTROL_TIMEOUT_S = 4
RETRY_PAUSE_S = 0.5
# Runs are 30 s apart; an older marker belongs to an earlier, already-ended episode.
PENDING_MAX_AGE_MS = 120_000
DIAGNOSTICS_ENV = 'DAIMON_ALERTS_ATTENTION_PROBE_LOG'
DIAGNOSTICS_KEEP = 500


def diagnostics_path() -> Path:
    configured = os.environ.get(DIAGNOSTICS_ENV)
    if configured:
        return Path(configured)
    state = os.environ.get('XDG_STATE_HOME') or str(Path.home() / '.local' / 'state')
    return Path(state) / 'daimon-alerts' / 'attention-heartbeat-probe.jsonl'


def classify(status: dict, now_ms: int) -> str:
    producer = status['producer']
    if producer.get('stopped_reason'):
        return 'attention_stopped'
    last = producer.get('last_success_at_unix_ms')
    if producer.get('mode') == 'continuous' and (not isinstance(last, int) or now_ms - last > STALE_MS):
        if isinstance(last, int) and now_ms - last <= BUSY_MAX_MS and executing(status, now_ms):
            return 'healthy'
        return 'attention_stale'
    return 'healthy'


def executing(status: dict, now_ms: int) -> bool:
    """An owned attention execution is still within its inference deadline."""
    executions = status.get('executions')
    if not isinstance(executions, list):
        return False
    for execution in executions:
        if not isinstance(execution, dict) or execution.get('phase') not in BUSY_PHASES:
            continue
        allowance = execution.get('inference_allowance')
        deadline = allowance.get('deadline_unix_ms') if isinstance(allowance, dict) else None
        if isinstance(deadline, int) and not isinstance(deadline, bool) and now_ms <= deadline:
            return True
    return False


def _int(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def producer_evidence(status: dict, now_ms: int) -> dict:
    """Closed timing fields of the producer: what made a read stopped or stale."""
    producer = status['producer']
    last = _int(producer.get('last_success_at_unix_ms'))
    check = producer.get('last_check') if isinstance(producer.get('last_check'), dict) else {}
    activation = check.get('activation') if isinstance(check.get('activation'), dict) else {}
    health = status.get('heartbeat_health') if isinstance(status.get('heartbeat_health'), dict) else {}
    lanes = producer.get('lane_health') if isinstance(producer.get('lane_health'), dict) else {}
    text = lambda value: value[:120] if isinstance(value, str) else None
    started, completed, next_check = (_int(check.get('started_at_unix_ms')),
                                      _int(check.get('completed_at_unix_ms')), _int(producer.get('next_check_ms')))
    return {
        'mode': text(producer.get('mode')),
        'stopped_reason': text(producer.get('stopped_reason')),
        'success_age_ms': None if last is None else now_ms - last,
        'pending': producer.get('pending') if isinstance(producer.get('pending'), bool) else None,
        'last_check': {
            'lane': text(activation.get('lane')),
            'outcome': text(check.get('outcome')),
            'error': text(check.get('error')),
            'started_age_ms': None if started is None else now_ms - started,
            'completed_age_ms': None if completed is None else now_ms - completed,
        },
        'next_check_in_ms': None if next_check is None else next_check - now_ms,
        'health': text(health.get('state')),
        'executing': executing(status, now_ms),
        'broken_lanes': {name: text(lane.get('reason')) for name, lane in sorted(lanes.items())
                         if isinstance(lane, dict) and lane.get('invariant') == 'broken'},
    }


def record(entry: dict) -> None:
    try:
        path = diagnostics_path()
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        line = json.dumps(entry, sort_keys=True) + '\n'
        try:
            kept = path.read_text().splitlines(keepends=True)[-(DIAGNOSTICS_KEEP - 1):]
        except FileNotFoundError:
            kept = []
        temporary = path.with_name(path.name + '.tmp')
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w') as handle:
            handle.writelines(kept + [line])
        os.replace(temporary, path)
    except (OSError, ValueError):
        pass


def observe(control: list[str]) -> tuple[str, dict]:
    if not control:
        return 'observation_unreadable', {'branch': 'control_argv_missing'}
    started = time.monotonic()
    elapsed = lambda: int((time.monotonic() - started) * 1000)
    try:
        result = subprocess.run([*control, 'heartbeat', 'status'], capture_output=True,
                                text=True, timeout=CONTROL_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return 'observation_unreadable', {'branch': 'control_timeout', 'elapsed_ms': elapsed(),
                                          'timeout_s': CONTROL_TIMEOUT_S}
    except OSError as error:
        return 'observation_unreadable', {'branch': 'control_unavailable', 'elapsed_ms': elapsed(),
                                          'error': type(error).__name__}
    if result.returncode != 0:
        return 'observation_unreadable', {'branch': 'control_exit', 'elapsed_ms': elapsed(),
                                          'exit_code': result.returncode}
    try:
        value = json.loads(result.stdout)
    except ValueError:
        return 'observation_unreadable', {'branch': 'control_reply_unparsable', 'elapsed_ms': elapsed(),
                                          'reply_bytes': len(result.stdout)}
    if not isinstance(value, dict) or value.get('ok') is not True or not isinstance(value.get('result'), dict):
        kind = value.get('error', {}).get('kind') if isinstance(value, dict) and isinstance(value.get('error'), dict) else None
        return 'observation_unreadable', {'branch': 'control_not_ok', 'elapsed_ms': elapsed(),
                                          'error_kind': kind[:120] if isinstance(kind, str) else None}
    now = time.time_ns() // 1_000_000
    try:
        state = classify(value['result'], now)
        evidence = producer_evidence(value['result'], now)
    except (KeyError, TypeError, AttributeError):
        return 'observation_unreadable', {'branch': 'status_shape', 'elapsed_ms': elapsed()}
    branch = {'attention_stopped': 'stopped_reason', 'attention_stale': 'stale'}.get(state, 'healthy')
    return state, {'branch': branch, 'elapsed_ms': elapsed(), 'producer': evidence}


def pending_path(control: list[str]) -> Path:
    key = hashlib.sha256(json.dumps(control).encode()).hexdigest()[:16]
    return diagnostics_path().with_name(f'attention-heartbeat-probe.pending-{key}')


def confirm_unreadable(control: list[str], now_ms: int) -> bool:
    """True when the previous run was also unreadable. Every unreadable run
    refreshes the marker so a long outage stays reported on every run."""
    path = pending_path(control)
    confirmed = False
    try:
        confirmed = 0 <= now_ms - int(path.read_text()) <= PENDING_MAX_AGE_MS
    except (OSError, ValueError):
        pass
    try:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        temporary = path.with_name(path.name + '.tmp')
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w') as handle:
            handle.write(str(now_ms))
        os.replace(temporary, path)
    except OSError:
        return True
    return confirmed


def clear_pending(control: list[str]) -> None:
    try:
        pending_path(control).unlink()
    except OSError:
        pass


def busy_path(control: list[str]) -> Path:
    return pending_path(control).with_name(pending_path(control).name.replace('.pending-', '.busy-'))


def note_busy(control: list[str], now_ms: int) -> None:
    try:
        path = busy_path(control)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        temporary = path.with_name(path.name + '.tmp')
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w') as handle:
            handle.write(str(now_ms))
        os.replace(temporary, path)
    except OSError:
        pass


def recently_busy(control: list[str], now_ms: int) -> bool:
    try:
        return 0 <= now_ms - int(busy_path(control).read_text()) <= BUSY_GRACE_MS
    except (OSError, ValueError):
        return False


def main(argv: list[str]) -> int:
    control = argv[1:]
    state, detail = observe(control)
    attempts = 1
    if state == 'observation_unreadable' and control:
        time.sleep(RETRY_PAUSE_S)
        state, detail = observe(control)
        attempts = 2
    detail['attempts'] = attempts
    now = time.time_ns() // 1_000_000
    if control and (detail.get('producer') or {}).get('executing'):
        note_busy(control, now)
    if state == 'attention_stale' and control and recently_busy(control, now):
        detail['after_execution'] = True
        record({'at_unix_ms': now, 'state': state, **detail})
        state, detail = 'healthy', None
    if state == 'observation_unreadable' and control:
        detail['confirmed'] = confirm_unreadable(control, now)
        if not detail['confirmed']:
            record({'at_unix_ms': now, 'state': state, **detail})
            state, detail = 'healthy', None
    else:
        clear_pending(control)
    if detail is not None and state != 'healthy':
        record({'at_unix_ms': time.time_ns() // 1_000_000, 'state': state, **detail})
    print(json.dumps({'schema': SCHEMA, 'state': state}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
