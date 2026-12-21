#!/usr/bin/env python3
"""Closed-state probe of attention in a new-core entry (DaimonApp #1823 P5).

Reads `GET /v1/health` of one `daimon-entry` on loopback once, takes its
`attention` member and prints only
{"schema": "dm.monitor.new-core-attention/v1", "state": ...}.

The entry computes `attention.liveness` (schema
`daimon.attention-liveness/v1`) from its committed record when health is read,
not from its tick thread, so a stalled loop cannot hide its own failure. This
probe runs outside that loop, so the alarm does not depend on what it judges.

States, the most urgent violation first:
  owner_mismatch, binding_mismatch, attention_off   (from the entry's proof)
  producer_stale, admitted_without_progress, attention_unsettled,
  source_failing, backlog_waiting                   (design §9.5 invariants)
  attention_degraded   an invariant this probe does not know yet
  attention_paused     no violation, but paused by its operator
  attention_missing    health answers without an attention member
  health_unauthorized  the entry refuses the probe (401/403)
  observation_unreadable  unreachable, timed out, or malformed health
  healthy

Invocation (a service monitor `new_core_attention` target command):
  new_core_attention_probe.py URL [--token-file PATH] [--only INV,INV...]
URL is the entry's loopback status address ending in /v1/health. A token file
sends `Authorization: Bearer ...` for an entry that requires one. `--only`
restricts the violations considered, so one target per invariant group can
keep separate incidents.

Readable states are reported on the first read. Unreachable or malformed
health is retried once inside the run and reported only when the previous run
was unreadable too (a single dropped read is not an outage); every
non-healthy state appends one bounded line naming its branch to a private
diagnostics file. Nothing of the response but closed fields is written: no
reasons text, sources, paths or secrets. No control action is ever sent.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SCHEMA = 'dm.monitor.new-core-attention/v1'
LIVENESS_SCHEMA = 'daimon.attention-liveness/v1'
# Most urgent first: who owns the conversation, then whether the loop runs,
# then whether work moves, then what it reads.
PRIORITY = ('owner_mismatch', 'binding_mismatch', 'attention_off', 'producer_stale',
            'admitted_without_progress', 'attention_unsettled', 'source_failing', 'backlog_waiting')
STATES = {'healthy', 'observation_unreadable', 'health_unauthorized', 'attention_missing',
          'attention_paused', 'attention_degraded', *PRIORITY}
HTTP_TIMEOUT_S = 4
RETRY_PAUSE_S = 0.5
MAX_BYTES = 1 << 20
# Service monitor runs are about a minute apart; an older marker belongs to an
# already-ended episode.
PENDING_MAX_AGE_MS = 300_000
DIAGNOSTICS_ENV = 'DAIMON_ALERTS_NEW_CORE_ATTENTION_LOG'
DIAGNOSTICS_KEEP = 500


class Unreadable(Exception):
    def __init__(self, branch: str, **detail):
        super().__init__(branch)
        self.detail = {'branch': branch, **detail}


def diagnostics_path() -> Path:
    configured = os.environ.get(DIAGNOSTICS_ENV)
    if configured:
        return Path(configured)
    state = os.environ.get('XDG_STATE_HOME') or str(Path.home() / '.local' / 'state')
    return Path(state) / 'daimon-alerts' / 'new-core-attention-probe.jsonl'


def parse_args(argv: list[str]) -> dict:
    """The URL and options, or ValueError (a misconfigured target)."""
    if not argv:
        raise ValueError('health URL required')
    url, rest = argv[0], argv[1:]
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ''
    try:
        loopback = host == 'localhost' or ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = False
    if (parts.scheme != 'http' or not loopback or parts.username or parts.password
            or parts.query or parts.fragment or parts.path != '/v1/health'):
        raise ValueError('loopback http://HOST:PORT/v1/health required')
    options = {'url': url, 'token_file': None, 'only': None}
    while rest:
        flag = rest.pop(0)
        if flag == '--token-file' and rest:
            path = rest.pop(0)
            if not Path(path).is_absolute():
                raise ValueError('absolute token file required')
            options['token_file'] = path
        elif flag == '--only' and rest:
            only = set(rest.pop(0).split(','))
            if not only or not only <= set(PRIORITY):
                raise ValueError('--only names known invariants')
            options['only'] = only
        else:
            raise ValueError('unknown argument')
    return options


def fetch(options: dict) -> dict:
    """The parsed health document, or Unreadable / PermissionError."""
    request = urllib.request.Request(options['url'], headers={'Accept': 'application/json'})
    if options['token_file']:
        try:
            token = Path(options['token_file']).read_text().strip()
        except OSError as error:
            raise Unreadable('token_unreadable', error=type(error).__name__) from None
        request.add_header('Authorization', 'Bearer ' + token)
    # No proxy and no redirect: the loopback entry itself answers, or nothing.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    try:
        with opener.open(request, timeout=HTTP_TIMEOUT_S) as response:
            body = response.read(MAX_BYTES + 1)
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            raise PermissionError(error.code) from None
        raise Unreadable('http_status', status=error.code) from None
    except (urllib.error.URLError, OSError) as error:
        reason = getattr(error, 'reason', error)
        raise Unreadable('unreachable', error=type(reason).__name__) from None
    if len(body) > MAX_BYTES:
        raise Unreadable('oversized')
    try:
        value = json.loads(body)
    except ValueError:
        raise Unreadable('unparsable', reply_bytes=len(body)) from None
    if not isinstance(value, dict):
        raise Unreadable('health_shape')
    return value


def classify(health: dict, only: set | None = None) -> tuple[str, dict]:
    """The closed state of a health document, and closed evidence."""
    attention = health.get('attention')
    if attention is None:
        return 'attention_missing', {'branch': 'no_attention_member'}
    if not isinstance(attention, dict):
        raise Unreadable('attention_shape')
    liveness = attention.get('liveness')
    if (not isinstance(liveness, dict) or liveness.get('schema') != LIVENESS_SCHEMA
            or not isinstance(liveness.get('violations'), list)):
        raise Unreadable('liveness_shape')
    found = []
    for violation in liveness['violations']:
        if not isinstance(violation, dict) or not isinstance(violation.get('invariant'), str):
            raise Unreadable('violation_shape')
        invariant = violation['invariant']
        if only is not None and invariant not in only:
            continue
        subject = violation.get('subject')
        since = violation.get('since')
        found.append({
            'invariant': invariant[:64],
            'subject': subject[:64] if isinstance(subject, str) else None,
            'since': since if isinstance(since, int) and not isinstance(since, bool) else None,
        })
    evidence = {'attention_state': str(attention.get('state'))[:32], 'violations': found[:16]}
    known = [v for v in found if v['invariant'] in PRIORITY]
    if known:
        state = min(known, key=lambda v: PRIORITY.index(v['invariant']))['invariant']
        return state, {'branch': 'violation', **evidence}
    if found and only is None:
        return 'attention_degraded', {'branch': 'unknown_invariant', **evidence}
    if attention.get('state') == 'paused' and only is None:
        return 'attention_paused', {'branch': 'paused', **evidence}
    return 'healthy', {'branch': 'healthy', **evidence}


def observe(options: dict) -> tuple[str, dict]:
    started = time.monotonic()
    try:
        state, detail = classify(fetch(options), options['only'])
    except PermissionError as error:
        state, detail = 'health_unauthorized', {'branch': 'refused', 'status': error.args[0]}
    except Unreadable as error:
        state, detail = 'observation_unreadable', error.detail
    detail['elapsed_ms'] = int((time.monotonic() - started) * 1000)
    return state, detail


def record(entry: dict) -> None:
    try:
        path = diagnostics_path()
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            kept = path.read_text().splitlines(keepends=True)[-(DIAGNOSTICS_KEEP - 1):]
        except FileNotFoundError:
            kept = []
        temporary = path.with_name(path.name + '.tmp')
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, 'w') as handle:
            handle.writelines(kept + [json.dumps(entry, sort_keys=True) + '\n'])
        os.replace(temporary, path)
    except (OSError, ValueError):
        pass


def pending_path(argv: list[str]) -> Path:
    key = hashlib.sha256(json.dumps(argv).encode()).hexdigest()[:16]
    return diagnostics_path().with_name(f'new-core-attention-probe.pending-{key}')


def confirm_unreadable(argv: list[str], now_ms: int) -> bool:
    """True when the previous run was unreadable too (or the marker cannot be
    kept). Every unreadable run refreshes the marker."""
    path = pending_path(argv)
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


def clear_pending(argv: list[str]) -> None:
    try:
        pending_path(argv).unlink()
    except OSError:
        pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def main(argv: list[str]) -> int:
    args = argv[1:]
    try:
        options = parse_args(list(args))
    except ValueError:
        options = None
    if options is None:
        state, detail = 'observation_unreadable', {'branch': 'arguments'}
        attempts = 0
    else:
        state, detail = observe(options)
        attempts = 1
        if state == 'observation_unreadable':
            time.sleep(RETRY_PAUSE_S)
            state, detail = observe(options)
            attempts = 2
    detail['attempts'] = attempts
    now = time.time_ns() // 1_000_000
    if state == 'observation_unreadable' and options is not None:
        detail['confirmed'] = confirm_unreadable(args, now)
        if not detail['confirmed']:
            record({'at_unix_ms': now, 'state': state, **detail})
            state = 'healthy'
            detail = None
    else:
        clear_pending(args)
    if detail is not None and state != 'healthy':
        record({'at_unix_ms': now, 'state': state, **detail})
    print(json.dumps({'schema': SCHEMA, 'state': state}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
