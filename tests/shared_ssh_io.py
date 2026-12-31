"""One login per host and pass, and never a read lost to the saving."""
import concurrent.futures
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).parents[1] / 'scripts'))
import shared_ssh

FAKE = '''#!/bin/sh
echo "$*" >> {root}/calls
case "$*" in
  *-Ocheck*) test -e {root}/open ;;
  *-fN*) test ! -e {root}/refused && sleep 0.1 && touch {root}/open ;;
esac
'''


class Shared(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        ssh = self.root / 'ssh'
        ssh.write_text(FAKE.format(root=self.root))
        ssh.chmod(0o700)
        changed = patch.object(shared_ssh, 'SSH', str(ssh))
        changed.start()
        self.addCleanup(changed.stop)
        self.command = [str(ssh), '-T', '-oBatchMode=yes', 'user@host', 'sudo -n read']

    def calls(self, word):
        return sum(word in line for line in (self.root / 'calls').read_text().splitlines())

    def test_reads_that_start_together_open_one_connection(self):
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda _: shared_ssh.shared(self.command, self.root / 'run'), range(8)))
        self.assertEqual(self.calls('-fN'), 1)
        for result in results:
            self.assertEqual(result, [self.command[0], f'-oControlPath={self.root}/run/%C', *self.command[1:]])
        # The remote command is not run to open the connection.
        self.assertEqual(self.calls('sudo'), 0)

    def test_without_a_connection_the_read_logs_in_by_itself(self):
        (self.root / 'refused').touch()
        self.assertEqual(shared_ssh.shared(self.command, self.root / 'run'), self.command)

    def test_a_directory_open_to_others_is_not_used(self):
        (self.root / 'run').mkdir()
        (self.root / 'run').chmod(0o755)
        self.assertEqual(shared_ssh.shared(self.command, self.root / 'run'), self.command)
        self.assertFalse((self.root / 'calls').exists())

    def test_a_local_read_is_left_alone(self):
        local = ['/usr/bin/sudo', '-n', '/usr/bin/incus', 'exec', 'dm-x', '--', 'read']
        self.assertIs(shared_ssh.shared(local, self.root / 'run'), local)


if __name__ == '__main__':
    unittest.main()
