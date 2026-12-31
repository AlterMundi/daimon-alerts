"""One ssh login for all the reads that a pass makes on one host.

The first read opens a connection that the others use, and it closes itself soon
after the last. It is only a saving, with a second to spend: when the connection
is not there by then, the read logs in by itself as before, with its own time
whole. Hosts never wait for each other.
"""
import fcntl
import hashlib
import os
from pathlib import Path
import subprocess
import time

SSH = '/usr/bin/ssh'
# Longer than the gap between two reads of one pass, shorter than a pass.
IDLE_SECONDS = 15
# The monitor gives a probe 10 s and the read takes up to 8.
PREPARE_SECONDS = 1


def shared(command, directory=None):
    """The same command, over the open connection to its host if there is one."""
    if command[0] != SSH:
        return command
    deadline = time.monotonic() + PREPARE_SECONDS
    try:
        directory = Path(directory or f'/run/user/{os.getuid()}/daimon-alerts-ssh')
        directory.mkdir(mode=0o700, exist_ok=True)
        info = directory.lstat()
        if directory.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
            return command
        # The last word is the remote command; what is before it names the host.
        options, remote = command[1:-1], command[-1]
        via = [SSH, f'-oControlPath={directory}/%C']

        def run(*words):
            return subprocess.run([*via, *words, *options], timeout=max(0.01, deadline - time.monotonic()),
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL).returncode == 0

        # Reads of one host start together: only one of them opens the connection.
        host = hashlib.sha256('\0'.join(options).encode()).hexdigest()[:16]
        with (directory / (host + '.lock')).open('a+b') as lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        return command
                    time.sleep(0.02)
            if run('-Ocheck') or run('-oControlMaster=auto', f'-oControlPersist={IDLE_SECONDS}', '-fN'):
                return [*via, *options, remote]
    except (OSError, subprocess.SubprocessError):
        pass
    return command
