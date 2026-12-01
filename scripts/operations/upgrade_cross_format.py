#!/usr/bin/env python3
"""Cross-format upgrade refusal proof: a previous-format home refuses a new-format build."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

_OPS = Path(__file__).resolve().parent
_RELEASE = _OPS.parent / "release"
for _entry in (str(_OPS), str(_RELEASE)):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

from node_updater_host import Host, read_record, require, running_build, say, seed_and_write  # noqa: E402
from upgrade_format_proof import snapshot_tree  # noqa: E402


def accepted_format(daemon: Path) -> bytes:
    """Return the exact `--accepted-home-format` stdout bytes for `daemon`."""
    done = subprocess.run([str(daemon), "--accepted-home-format"], capture_output=True, timeout=30, check=False)
    require(done.returncode == 0, f"{daemon} --accepted-home-format exited {done.returncode}")
    return done.stdout


def _version_of(folder: Path) -> str:
    done = subprocess.run([str(folder / "lastdbd"), "--version"], capture_output=True, text=True, timeout=30, check=False)
    require(done.returncode == 0, f"{folder}/lastdbd --version failed: {done.stderr}")
    return done.stdout.split()[-1]


def _stage_ad_hoc_pair(daemon: Path, cli: Path, dest: Path) -> Path:
    dest.mkdir(mode=0o700, parents=True)
    for src, name in ((daemon, "lastdbd"), (cli, "lastdb")):
        target = dest / name
        shutil.copy2(src, target)
        target.chmod(0o755)
        if sys.platform == "darwin":
            subprocess.run(["codesign", "--force", "--sign", "-", str(target)], check=True, timeout=60)
    return dest


def _diff_summary(before: dict[str, tuple[str, str]], after: dict[str, tuple[str, str]]) -> str:
    added = sorted(set(after) - set(before))
    removed = sorted(set(before) - set(after))
    changed = sorted(k for k in set(before) & set(after) if before[k] != after[k])
    return f"added={added[:10]} removed={removed[:10]} changed={changed[:10]}"


def prove_cross_format(_relay, previous, args, summary):
    """Install `previous`, write a record, and prove `upgrade --pair` refuses the new format."""
    require(sys.platform == "darwin", "cross-format upgrade proof runs on macOS")
    host = Host()
    host.env["LASTDB_APPS_ROOT"] = str(host.root / "apps")
    prev_pair = Path(previous["daemon"]).parent
    prev_version = _version_of(prev_pair)
    new_pair = _stage_ad_hoc_pair(Path(args.daemon), Path(args.cli), host.root / "new-pair")
    try:
        host.prepare()
        say(f"1. install previous build ({prev_version}) as a service and write a known record")
        done = host.lastdb(prev_pair, "service", "install", "--json")
        require(done.returncode == 0, f"service install of {prev_version} exited {done.returncode}")
        # The previous build may be from before the one folder shape, whose socket is in `data/`.
        host.sock = host.home / "folddb.sock" if (host.home / "folddb.sock").exists() else host.home / "data" / "folddb.sock"
        host.set_soak(5)
        note = f"cross-format-{os.urandom(6).hex()}"
        seed_and_write(host.sock, note)
        require(read_record(host.sock)["note"] == note, "known record did not read back")
        require(running_build(host.sock) == prev_version, "previous build is not running")

        before = snapshot_tree(host.home)
        before_link = host.link("current")
        say("2. lastdb upgrade --pair to build under test refuses different home format")
        done = host.lastdb(prev_pair, "upgrade", "--pair", str(new_pair), "--json")
        require(done.returncode == 2, f"upgrade --pair exited {done.returncode}, not 2 (refused)")
        last = host.history()[-1]
        require(
            last["result"] == "refused"
            and last["step"] == "download"
            and "different home format" in last["detail"],
            f"history says {last!r}",
        )
        require(host.link("current") == before_link, f"current changed to {host.link('current')}")
        require(running_build(host.sock) == prev_version, "previous build stopped running after refusal")
        require(read_record(host.sock)["note"] == note, "known record changed after refusal")
        after = snapshot_tree(host.home)
        require(after == before, f"upgrade --pair mutated the home: {_diff_summary(before, after)}")
        print(
            f"Cross-format refusal passed: {previous['tag']} refused {args.revision[:9]} at download "
            "(exit 2) and kept serving with zero home mutation",
            flush=True,
        )
        summary.append(
            f"The previous build (`{previous['tag']}`, `{prev_version}`) and the build under test "
            f"(`{args.revision[:9]}`) accept different home formats; `lastdb upgrade` refused at step "
            f"`download` (exit 2), left `{prev_version}` running and serving records, and changed nothing in the home."
        )
    except BaseException:
        host.diagnostics()
        raise
    finally:
        host.cleanup()
