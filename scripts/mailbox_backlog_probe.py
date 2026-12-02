#!/usr/bin/env python3
"""Closed-state probe: mail delivered to a daimon@host mailbox but not taken.

Opens the mailbox store read-only once and prints only
{"schema": "dm.monitor.mailbox-backlog/v1", "state": ...}: healthy,
mail_not_taken (mail older than AGE_MS was never read by the host integrator)
or observation_unreadable. It never reads payloads or sends anything.
"""
from __future__ import annotations

import json
import sqlite3
import sys
import time
from pathlib import Path

SCHEMA = 'dm.monitor.mailbox-backlog/v1'
AGE_MS = 300_000


def classify(path: Path, now_ms: int) -> str:
    uri = 'file:' + str(path) + '?mode=ro'
    with sqlite3.connect(uri, uri=True, timeout=5) as db:
        (count,) = db.execute(
            'SELECT count(*) FROM mail WHERE taken_ms IS NULL'
            ' AND received_ms IS NOT NULL AND received_ms < ?',
            (now_ms - AGE_MS,),
        ).fetchone()
    return 'mail_not_taken' if count else 'healthy'


def main(argv: list[str]) -> int:
    state = 'observation_unreadable'
    try:
        if len(argv) != 2 or not Path(argv[1]).is_absolute():
            raise ValueError('absolute mailbox store path required')
        state = classify(Path(argv[1]), time.time_ns() // 1_000_000)
    except (OSError, ValueError, sqlite3.Error):
        pass
    print(json.dumps({'schema': SCHEMA, 'state': state}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
