#!/usr/bin/env python3
"""Interactive `lastdb setup` asks for two words of the recovery phrase, in a real terminal.

Runs the CI-built `lastdb setup` (no --non-interactive) on fresh synthetic homes, inside a
pseudo-terminal:

  1. first install: setup prints the 24 words and asks for two by position. A wrong word makes it
     ask again; the right two words end setup with exit 0, and the home is ready and reusable.
  2. first install again, on a new home: Ctrl-C at the prompt ends setup, and the home that is left
     is complete: `lastdb setup --non-interactive --json` reuses the service and `status` works.

The phrase is secret even in a CI home, so no transcript is printed unless a step fails, and then
every phrase word is masked.
"""
import argparse
import json
import os
from pathlib import Path
import pty
import re
import select
import signal
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from node_updater_host import Fail, Host, require, say  # noqa: E402

PROMPT = r"Word (\d+): "


class Terminal:
    def __init__(self, binary, env):
        self.buffer, self.all, self.words = "", "", []
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.execve(str(binary), [str(binary), "setup"], env)
        self.status = None

    def expect(self, pattern, timeout=900):
        end = time.monotonic() + timeout
        while True:
            found = re.search(pattern, self.buffer)
            if found:
                self.buffer = self.buffer[found.end():]
                return found
            left = end - time.monotonic()
            require(left > 0, f"no output matching {pattern!r} within {timeout}s{self.dump()}")
            if select.select([self.fd], [], [], min(left, 5))[0]:
                try:
                    data = os.read(self.fd, 4096)
                except OSError:
                    data = b""
                require(data, f"setup ended before {pattern!r}{self.dump()}")
                self.buffer += data.decode(errors="replace")
                self.all += data.decode(errors="replace")

    def numbered_words(self):
        pairs = re.findall(r"^\s*(\d+)\. ([a-z]+)\s*$", self.all, re.M)
        self.words = [w for _, w in sorted(pairs, key=lambda p: int(p[0]))]
        require(len(self.words) == 24, f"setup did not print 24 numbered words (got {len(self.words)})")

    def send(self, text):
        os.write(self.fd, text.encode())

    def wait(self, timeout=120):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            done, status = os.waitpid(self.pid, os.WNOHANG)
            if done:
                self.status = status
                return status
            time.sleep(0.2)
        os.kill(self.pid, signal.SIGKILL)
        os.waitpid(self.pid, 0)
        raise Fail("setup did not end in time")

    def dump(self):
        text = self.all
        for word in set(self.words):
            text = re.sub(rf"\b{re.escape(word)}\b", "***", text)
        return "\n---- masked terminal output ----\n" + text[-1500:]

    def close(self):
        try:
            os.close(self.fd)
        except OSError:
            pass


def new_host():
    host = Host()
    host.apps = host.root / "apps"
    host.env["LASTDB_APPS_ROOT"] = str(host.apps)
    return host


def home_is_complete(host, base):
    done = host.lastdb(base, "setup", "--non-interactive", "--json")
    result = json.loads(done.stdout) if done.stdout.strip() else {}
    require(done.returncode == 0 and result.get("ready") and result["database"]["action"] == "reused",
            "the home left by interactive setup was not ready and reusable")
    require(host.lastdb(base, "status", "--json").returncode == 0, "lastdb status failed on the home")


def step_confirm(base):
    say("1. interactive setup: a wrong word asks again, the right words finish setup")
    host = new_host()
    term = None
    try:
        host.prepare()
        term = Terminal(base / "lastdb", host.env)
        first = term.expect(PROMPT)
        term.numbered_words()
        words, a = term.words, int(first[1])
        term.send("notaword\n")
        b = int(term.expect(PROMPT)[1])
        require(a != b, "setup asked for the same position twice")
        term.send(words[b - 1] + "\n")
        term.expect(r"do not match")
        require(int(term.expect(PROMPT)[1]) == a, "setup did not ask for the same word again")
        term.send(words[a - 1] + "\n")
        require(int(term.expect(PROMPT)[1]) == b, "setup did not ask for the second word")
        term.send(words[b - 1] + "\n")
        term.expect(r"Confirmed")
        status = term.wait()
        require(os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f"setup exit status {status}{term.dump()}")
        home_is_complete(host, base)
    finally:
        if term:
            term.close()
        host.cleanup()
    return "1 wrong word asked again, two right words ended setup with exit 0, home ready: ok"


def step_interrupt(base):
    say("2. interactive setup interrupted with Ctrl-C at the prompt")
    host = new_host()
    term = None
    try:
        host.prepare()
        term = Terminal(base / "lastdb", host.env)
        term.expect(PROMPT)
        term.numbered_words()
        term.send("\x03")
        status = term.wait()
        require(os.WIFSIGNALED(status) or os.WEXITSTATUS(status) != 0, "setup ended with success after Ctrl-C")
        home_is_complete(host, base)
    finally:
        if term:
            term.close()
        host.cleanup()
    return "2 Ctrl-C at the prompt ended setup and left a ready home that setup reuses: ok"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True, help="folder with the lastdb and lastdbd under test")
    args = parser.parse_args()
    require(os.environ.get("GITHUB_ACTIONS") == "true", "run this product exercise in CI")
    results = []
    try:
        results.append(step_confirm(args.base))
        results.append(step_interrupt(args.base))
    except Fail as error:
        print(f"setup_phrase_proof: FAILED: {error}", file=sys.stderr)
        sys.exit(1)
    for line in results:
        say(line)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as out:
            out.write("### Setup recovery phrase prompt: passed\n\n" + "\n".join(f"- {r}" for r in results) + "\n")
    say("passed")


if __name__ == "__main__":
    main()
