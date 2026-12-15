"""Step 4b of home_move_proof.py: point apps at the new database ids with `strict_move.py apps --id-map`.

A synthetic apps folder holds old ids where apps keep them (LastDB's per-database app data folders, an app settings
file, a file inside a per-database folder) and the personal database holds an app record naming an old id. The step
renames the folders and lists the files and the record; the synthetic app rewrites its own file and record from the id
map; the step run again finds no old id, and each place names the new id. Synthetic data only.
"""
import json
import os
from pathlib import Path
import subprocess
import sys

from personal_proof_nodes import require
import v1_records as v1

ONE_TIME = Path(__file__).resolve().parents[1] / "one-time"


def apps_step(new, work, id_map, *extra):
    command = [sys.executable, str(ONE_TIME / "strict_move.py"), "apps", "--apps-root", str(work / "apps"),
               "--id-map", str(id_map), "--target-socket", str(new.node.socket), "--report", str(work / "apps.json"), *extra]
    done = subprocess.run(command, capture_output=True, text=True, timeout=3000)
    print(f"$ strict_move.py apps {' '.join(extra)} -> exit {done.returncode}\n{done.stdout}{done.stderr}", flush=True)
    require(done.returncode == 0, f"the apps step failed: {done.stdout[-600:]}")
    return json.loads((work / "apps.json").read_text())["repoint"], done.stdout


def repoint_apps(new, work, id_map, old_ids, new_ids, APP, EXTRA, SHARED):
    """Step 4b: a synthetic apps folder and an app record hold old ids; after the apps step and the app's own rewrite,
    each names the new id."""
    data = work / "apps" / APP / "data"
    scopes = data / "databases"
    for path in (scopes / old_ids[EXTRA], scopes / new_ids[EXTRA] / "tmp", scopes / old_ids[SHARED], work / "apps" / "other" / "data"):
        path.mkdir(mode=0o700, parents=True)
    (scopes / old_ids[EXTRA] / "canvas.json").write_text(json.dumps({"name": EXTRA}))
    (scopes / old_ids[SHARED] / "invite.json").write_text(json.dumps({"databaseId": old_ids[SHARED]}))
    (data / "settings.json").write_text(json.dumps({"database_id": old_ids["(default)"]}))
    (work / "apps" / "other" / "data" / "notes.txt").write_text("no database id here")
    planned, _ = apps_step(new, work, id_map, "--check")
    require(sorted(r["database"] for r in planned["moved_folders"]) == sorted([EXTRA, SHARED])
            and not any(r.get("done") for r in planned["moved_folders"]) and (scopes / old_ids[EXTRA]).is_dir(),
            f"--check: {planned['moved_folders']!r}")
    records = [(r["schema"], r["field"], r["names_old_id_of"], r["count"]) for r in planned["records"]]
    require(records == [(f"{APP}/Link", "database_id", EXTRA, 1)], f"--check found records {records!r}")
    found = sorted((Path(f["path"]).name, f["old_id"]) for f in planned["files"])
    require(found == sorted([("settings.json", old_ids["(default)"]), ("invite.json", old_ids[SHARED])]),
            f"--check found files {found!r}")
    done, _ = apps_step(new, work, id_map)
    require(all(r.get("done") for r in done["moved_folders"]) and len(done["moved_folders"]) == 2, f"{done['moved_folders']!r}")
    require(not (scopes / old_ids[EXTRA]).exists() and not (scopes / old_ids[SHARED]).exists()
            and json.loads((scopes / new_ids[EXTRA] / "canvas.json").read_text()) == {"name": EXTRA},
            f"the per-database folders were not renamed: {sorted(os.listdir(scopes))}")
    # The synthetic app's own one-time step: it rewrites its file and its record from the id map.
    mapped = {e["old_id"]: e["new_id"] for e in json.loads(id_map.read_text())["databases"]}
    for path in (data / "settings.json", scopes / new_ids[SHARED] / "invite.json"):
        path.write_text(json.dumps({k: mapped.get(v, v) for k, v in json.loads(path.read_text()).items()}))
    held = v1.read_items(new.node, [v1.point(f"{APP}/Link", {"hash": "link"})])[0]["records"][0]["record"]
    v1.commit(new.node, [v1.replace_item(f"{APP}/Link", {"hash": "link"}, {**held, "database_id": mapped[held["database_id"]]})])
    left, stdout = apps_step(new, work, id_map, "--check")
    require(not left["moved_folders"] and not left["files"] and not left["records"] and "nothing left to point" in stdout,
            f"after the apps step and the app's rewrite an old id is left: {left!r}")
    now = {
        "settings.json": json.loads((data / "settings.json").read_text())["database_id"] == new_ids["(default)"],
        "invite.json": json.loads((scopes / new_ids[SHARED] / "invite.json").read_text())["databaseId"] == new_ids[SHARED],
        f"{APP}/Link": v1.read_items(new.node, [v1.point(f"{APP}/Link", {"hash": "link"})])[0]["records"][0]["record"]
        ["database_id"] == new_ids[EXTRA],
        f"databases/{EXTRA}": (scopes / new_ids[EXTRA] / "canvas.json").is_file(),
        f"databases/{SHARED}": (scopes / new_ids[SHARED] / "invite.json").is_file(),
    }
    require(all(now.values()), f"a place does not name the new id: {now!r}")
    print(f"4b. apps pointed at the new ids: 2 per-database app folders renamed; the apps step listed 2 files and 1 "
          f"record holding old ids; after the app's own rewrite it read {left['records_read']} records and 0 files or "
          f"records hold an old id; each place names the new id: {sorted(now)}", flush=True)
    return {"folders_moved": 2, "listed_files": 2, "listed_records": 1, "records_read": left["records_read"],
            "names_new_id": sorted(now)}
