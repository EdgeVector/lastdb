"""Same-program disk comparison for the optional hosted writer investigation."""

import copy
import json
import os
from pathlib import Path
import re
import shutil
from statistics import median
import subprocess
import tempfile

from node import save


def disk(path):
    device = path.stat().st_dev
    block = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}")
    if not block.exists():
        return None
    block = block.resolve(strict=True)
    return block.parent.name if (block / "partition").exists() else block.name


def compare_volumes(args, program, measure):
    # Invoked only by write_gate after its hosted runner and output checks.
    scratch = Path("/mnt")
    root_disk = disk(Path("/tmp"))
    other_disk = disk(scratch) if scratch.is_mount() and not scratch.is_symlink() else None
    out = args.output / "volume-control"
    out.mkdir()
    result = {"program": program, "tmp_disk": root_disk, "mnt_disk": other_disk,
              "pairs": 3, "homes": [], "complete": False}
    path = out / "volumes.json"
    if not root_disk or not other_disk or root_disk == other_disk:
        result["unavailable"] = "No separate mounted block disk at /mnt"
    elif shutil.disk_usage(scratch).free < 2 * 1024**3:
        result["unavailable"] = "Less than 2 GiB free on /mnt"
    save(path, result)
    if "unavailable" in result:
        return

    # A hosted VM can mount its scratch disk root-owned. Only create and
    # remove one private, empty parent there. All daemons run as the runner.
    privileged = not os.access(scratch, os.W_OK)
    if privileged:
        parent = Path(subprocess.check_output(
            ["/usr/bin/sudo", "-n", "/usr/bin/mktemp", "-d", "/mnt/ldb.XXXXXXXX"], text=True).strip())
        if not re.fullmatch(r"/mnt/ldb\.[a-zA-Z0-9]{8}", str(parent)):
            raise ValueError("Unexpected scratch directory")
    else:
        parent = Path(tempfile.mkdtemp(prefix="ldb.", dir=scratch))
    try:
        if privileged:
            subprocess.run(["/usr/bin/sudo", "-n", "/usr/bin/chown", str(os.getuid()), str(parent)], check=True)
        if parent.is_symlink() or parent.stat().st_uid != os.getuid() or disk(parent) != other_disk:
            raise ValueError("Scratch owner or device changed")
        control = copy.copy(args)
        control.output = out
        for name in ("tmp", "mnt"):
            setattr(control, name, args.candidate)
            setattr(control, name + "_revision", args.candidate_revision)
        for pair in range(result["pairs"]):
            for name in (("tmp", "mnt") if pair % 2 == 0 else ("mnt", "tmp")):
                home = measure(control, name, pair, temporary_directory=parent if name == "mnt" else None)
                result["homes"].append(home)
                save(path, result)
    finally:
        if privileged:
            subprocess.run(["/usr/bin/sudo", "-n", "/usr/bin/rmdir", str(parent)], check=True)
        else:
            parent.rmdir()
    result["complete"] = True
    save(path, result)


def volume_summary(output):
    root = output / "volume-control"
    if not root.exists():
        return []
    data = json.loads((root / "volumes.json").read_text())
    lines = ["", "## Storage comparison with the same candidate binary", ""]
    if "unavailable" in data:
        return lines + [data["unavailable"] + ". No storage comparison was made."]
    if not data["complete"] or len(data["homes"]) != 6:
        raise ValueError("Incomplete storage comparison")
    lines.extend(["Medians of three ordinary cases per disk. Both use the same ordered sync.",
                  "Different virtual disks can still share underlying storage.", "",
                  "| Disk | p95 ms | p99 ms | Writes/s |", "|---|---:|---:|---:|"])
    for label in ("tmp", "mnt"):
        rows = []
        for home in data["homes"]:
            if home["label"] != label:
                continue
            cleanup = json.loads((root / home["directory"] / "cleanup.json").read_text())
            if not cleanup["daemon_stopped"] or not cleanup["removed"] or not home["complete"]:
                raise ValueError("Storage comparison lacks cleanup")
            rows.extend(c["metrics"] for c in home["cases"] if c["name"] == "ordinary-16")
        if len(rows) != 3:
            raise ValueError("Storage comparison lacks three ordinary cases")
        values = [median(row[k] for row in rows) for k in ("p95_ms", "p99_ms", "records_per_second")]
        lines.append(f"| /{label} ({data[label + '_disk']}) | " + " | ".join(f"{v:.3f}" for v in values) + " |")
    return lines
