"""One ssh login for all the reads that a pass makes on one host.

The first read opens a connection that the others use, and it closes itself soon
after the last. It is only a saving: when it cannot be opened, the read logs in
by itself as before.
"""
import fcntl
import os
from pathlib import Path
import subprocess

SSH = '/usr/bin/ssh'
# Longer than the gap between two reads of one pass, shorter than a pass.
IDLE_SECONDS = 15


def shared(command, directory=None):
    """The same command, over the open connection to its host if there is one."""
    if command[0] != SSH:
        return command
    try:
        directory = Path(directory or f'/run/user/{os.getuid()}/daimon-alerts-ssh')
        directory.mkdir(mode=0o700, exist_ok=True)
        info = directory.lstat()
        if directory.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
            return command
        # The last word is the remote command; what is before it names the host.
        options, remote = command[1:-1], command[-1]
        via = [SSH, f'-oControlPath={directory}/%C']
        # Reads start together: only one of them opens the connection.
        with (directory / 'open.lock').open('a+b') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            quiet = dict(stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if subprocess.run([*via, '-Ocheck', *options], timeout=2, **quiet).returncode:
                subprocess.run([*via, '-oControlMaster=auto', f'-oControlPersist={IDLE_SECONDS}', '-fN', *options],
                               timeout=4, check=True, **quiet)
        return [*via, *options, remote]
    except (OSError, subprocess.SubprocessError):
        return command
