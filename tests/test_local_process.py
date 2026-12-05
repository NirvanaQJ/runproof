import os
import signal
import subprocess
import sys
import unittest
from uuid import uuid4

from runproof.local_process import capture_process, stop_process


@unittest.skipUnless(
    hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"), "Linux pidfds are required",
)
class LocalProcessTests(unittest.TestCase):
    def test_pid_with_wrong_marker_is_not_signalled(self):
        with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"]) as process:
            try:
                identity = capture_process(process.pid)
                self.assertEqual(stop_process(identity, uuid4()), "UNVERIFIED")
                self.assertIsNone(process.poll())
            finally:
                process.kill()

    def test_different_namespace_is_unverified(self):
        identity = {**capture_process(os.getpid()), "pid_namespace": "unknown"}
        self.assertEqual(stop_process(identity, uuid4()), "UNVERIFIED")
