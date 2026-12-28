#!/usr/bin/env python3
"""Unit checks for the synthetic broken candidate used by the updater proof.

These cover the Direct Sync preflight the upgrade runs when the home holds
`direct-r2-home.json`. They do not start a service or touch a real home.
"""
import tempfile
import unittest
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from node_updater_host import (  # noqa: E402
    BROKEN_C,
    BROKEN_SUPPORT_FLAGS,
    broken_source_answers_support_flags,
    compile_broken_binary,
)


class BrokenCandidateSupportFlags(unittest.TestCase):
    def test_source_lists_every_support_flag(self):
        self.assertTrue(broken_source_answers_support_flags(BROKEN_C))
        for flag in BROKEN_SUPPORT_FLAGS:
            self.assertIn(flag, BROKEN_C)

    def test_source_without_flags_fails_the_helper(self):
        stripped = BROKEN_C
        for flag in BROKEN_SUPPORT_FLAGS:
            stripped = stripped.replace(flag, "--not-a-support-flag")
        self.assertFalse(broken_source_answers_support_flags(stripped))

    def test_compiled_stub_answers_support_flags_and_still_breaks(self):
        with tempfile.TemporaryDirectory(prefix="lu-broken-") as raw:
            folder = Path(raw)
            binary = compile_broken_binary(
                folder, name="lastdbd", version="0.0.0-proofbroken.test",
                home_format=33, handoff=1)
            for flag in BROKEN_SUPPORT_FLAGS:
                done = subprocess.run([str(binary), flag], capture_output=True, text=True,
                                      timeout=30, check=False)
                self.assertEqual(done.returncode, 0, f"{flag}: {done.stderr}")
            accepted = subprocess.run(
                [str(binary), "--accepted-home-format"],
                capture_output=True, text=True, timeout=30, check=False)
            self.assertEqual(accepted.returncode, 0)
            self.assertEqual(accepted.stdout, "format=33\n")
            broken = subprocess.run([str(binary)], capture_output=True, text=True,
                                    timeout=30, check=False)
            self.assertEqual(broken.returncode, 1)
            self.assertIn("deliberately broken candidate", broken.stderr)


if __name__ == "__main__":
    unittest.main()
