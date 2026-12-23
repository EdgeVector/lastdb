#!/usr/bin/env python3
"""Focused checks for historical stable formula reconciliation."""

import base64
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import stable_formula
from stable_publish import formula_text as current_formula_text
from stable_qualification import exact_formula

SOURCE = "79b19138f69b7442ff345743bd5d11821e6097d9"
PLAN = {"tag": "v0.24.3", "version": "0.24.3", "source": SOURCE}
MAC_HASH = "ba6d519bcf6f85d4e3a905e4353a5fc1c4f0f44cc36e266eef8cc7a8f7093992"
URL = "https://github.com/EdgeVector/homebrew-lastdb/releases/download/v0.24.3/lastdb-aarch64-apple-darwin.tar.gz"
OLD_PUBLISH = '''
FORMULA_BODY = """  desc "@DESC@"
  homepage "https://lastdb.com"
  # Apple Silicon macOS only (historical comment): the release pipeline builds
  url "@URL@"
  version "@VERSION@"
  sha256 "@SHA@"
"""

FORMULAS = {
    "lastdb": ("Lastdb", "LastDB Mini local-first database daemon", "folddb",
               "# frozen_string_literal: true\\n\\n# Homebrew formula for the LastDB release artifacts.\\n"),
    "folddb": ("Folddb", "LastDB Mini local-first database daemon (renamed to lastdb)", "lastdb",
               "# Back-compat alias of the `lastdb` formula.\\n"),
}


def formula_text(name, version, url, sha):
    klass, desc, other, head = FORMULAS[name]
    body = (FORMULA_BODY.replace("@DESC@", desc).replace("@VERSION@", version).replace("@URL@", url)
            .replace("@SHA@", sha).replace("@OTHER@", other).replace("@NAME@", name))
    return head + "class " + klass + " < Formula\\n" + body
'''


def _contents(text):
    raw = text.encode("utf-8")
    return {"type": "file", "encoding": "base64", "size": len(raw),
            "content": base64.b64encode(raw).decode("ascii")}


def _old_formula_text(name, version, url, sha):
    namespace = {}
    exec(OLD_PUBLISH, namespace)
    return namespace["formula_text"](name, version, url, sha)


class ExactFormulaSourceTests(unittest.TestCase):
    def setUp(self):
        stable_formula._CACHE.clear()
        self.publisher = OLD_PUBLISH
        self.formulas = {
            name: _old_formula_text(name, PLAN["version"], URL, MAC_HASH)
            for name in ("lastdb", "folddb")
        }
        self.fetches = []

    def api(self, path, method="GET", payload=None):
        self.fetches.append(path)
        if path == f"repos/EdgeVector/lastdb/contents/scripts/release/stable_publish.py?ref={SOURCE}":
            return _contents(self.publisher)
        prefix = "repos/EdgeVector/homebrew-lastdb/contents/Formula/"
        if path.startswith(prefix) and path.endswith(".rb?ref=abc123"):
            name = path[len(prefix):-len(".rb?ref=abc123")]
            return _contents(self.formulas[name])
        raise AssertionError("unexpected API path: " + path)

    def test_historical_source_template_matches_even_when_main_differs(self):
        for name in ("lastdb", "folddb"):
            self.assertNotEqual(self.formulas[name], current_formula_text(name, PLAN["version"], URL, MAC_HASH))
        with patch("stable_formula.api", self.api), patch("stable_qualification.api", self.api):
            exact_formula(PLAN, MAC_HASH, "abc123")
        self.assertIn(
            f"repos/EdgeVector/lastdb/contents/scripts/release/stable_publish.py?ref={SOURCE}",
            self.fetches)
        self.assertFalse(any(path.endswith("?ref=main") and "stable_publish.py" in path for path in self.fetches))

    def test_tampered_formula_still_raises(self):
        self.formulas["lastdb"] = self.formulas["lastdb"].replace(MAC_HASH, "0" * 64)
        with patch("stable_formula.api", self.api), patch("stable_qualification.api", self.api):
            with self.assertRaises(ValueError) as raised:
                exact_formula(PLAN, MAC_HASH, "abc123")
        self.assertEqual(str(raised.exception),
                         "The qualification formula differs from the exact qualified publication")

    def test_missing_or_short_source_does_not_fall_back_to_main(self):
        with patch("stable_formula.api", self.api), patch("stable_qualification.api", self.api):
            with self.assertRaises(ValueError):
                exact_formula({"tag": PLAN["tag"], "version": PLAN["version"]}, MAC_HASH, "abc123")
            with self.assertRaises(ValueError):
                exact_formula({**PLAN, "source": SOURCE[:9]}, MAC_HASH, "abc123")
        self.assertEqual(self.fetches, [])

    def test_unavailable_source_publisher_does_not_fall_back_to_main(self):
        def missing(path, method="GET", payload=None):
            self.fetches.append(path)
            if "stable_publish.py" in path:
                raise ValueError("The release source formula publisher is unavailable")
            return self.api(path, method, payload)

        matching_main = {
            name: current_formula_text(name, PLAN["version"], URL, MAC_HASH)
            for name in ("lastdb", "folddb")
        }
        self.formulas = matching_main
        with patch("stable_formula.api", missing), patch("stable_qualification.api", missing):
            with self.assertRaises(ValueError):
                exact_formula(PLAN, MAC_HASH, "abc123")
        self.assertTrue(any("stable_publish.py?ref=" + SOURCE in path for path in self.fetches))
        self.assertFalse(any(path.startswith("repos/EdgeVector/homebrew-lastdb/") for path in self.fetches))


if __name__ == "__main__":
    unittest.main()
