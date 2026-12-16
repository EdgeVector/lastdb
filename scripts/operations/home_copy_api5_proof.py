#!/usr/bin/env python3
"""Copy a published API 5 home into a fresh build-under-test home in CI."""
import argparse
from pathlib import Path
import tempfile

import home_copy_proof as proof
from benchmarks.node import Node
from previous_build import old_list_form, PreviousBuildNode
from record_runs import require
import v1_records as v1
import upgrade_proof

TAG = "nightly-20261215-a31034580"
SOURCE = "a31034580bcbdcbfff66170c2c928f4c81124091"
VERSION = "0.24.0-nightly.20261215.ga31034580"

class Api5Node(PreviousBuildNode):
    """Seed the pinned API 5 daemon with its list-form schema declaration."""

    def call(self, path, body=None, **options):
        if path.endswith("/apps/declare-schema") and body is not None:
            schema = body["schema"]
            if isinstance(schema["fields"], dict):
                schema = old_list_form(schema)
            # The pinned contract names only the primary key in record_keys.
            schema = {**schema, "record_keys": {"primary": schema["record_keys"]["primary"]}}
            body = {**body, "schema": schema}
        return super().call(path, body, **options)



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("daemon", "cli", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="home-copy-api5-") as folder:
        work = Path(folder)
        previous = upgrade_proof.fetch_release(work, TAG)
        require(previous["source_git_oid"] == SOURCE and previous["version"] == VERSION,
                "the API 5 release differs from the pin")
        for name in ("source", "target"):
            (args.output / name).mkdir()
        source = Api5Node(previous["daemon"], SOURCE, args.output / "source", version_marker=VERSION)
        target = Node(Path(args.daemon), args.revision, args.output / "target")
        files, media = work / "files", work / "media"
        files.mkdir(mode=0o700)
        media.mkdir(mode=0o700)
        try:
            source.start()
            require(source.app_api_version == 5 and source.api_version == 72,
                    f"source advertises app API {source.app_api_version}, owner API {source.api_version}")
            count = proof.seed(source, media, small=1, per_small=3, big=2, nfiles=1)
            count += proof.seed_extra(source, media)
            inline = media / "inline.bin"
            inline.write_bytes(b"API 5 inline file")
            item = v1.create_item("copyfile/Doc", {"hash": "inline"}, {"id": "inline", "tag": "i"})
            item["inline_file"] = {"path": str(inline), "name": "inline.bin", "media_type": "application/octet-stream"}
            v1.write_items(source, [item])
            count += 1
            target.start()
            copied = proof.copy(args.cli, source, target, "copy", files, work / "copy.json")
            require(copied["records_copied"] == count and not copied.get("problems"),
                    f"copy did not move all {count} records: {copied}")
            checked = proof.copy(args.cli, source, target, "verify", files, work / "verify.json")
            require(not checked.get("problems"), f"verify reported {checked.get('problems')}")
            proof.check_extra(source, target)
            old = v1.read_items(source, [v1.point("copyfile/Doc", {"hash": "inline"})])[0]["records"][0]["inline_file"]
            new = v1.read_items(target, [v1.point("copyfile/Doc", {"hash": "inline"})])[0]["records"][0]["inline_file"]
            require(old["sha256"] == new["blob_id"] and old["data"] == new["data"], "inline file changed")
            again = proof.copy(args.cli, source, target, "copy", files, work / "again.json")
            require(again["records_copied"] == 0 and not again.get("problems"), "second copy changed the target")
            target.stop()
            target.start()
            checked = proof.copy(args.cli, source, target, "verify", files, work / "restart.json")
            require(not checked.get("problems"), "verify after restart reported differences")
            print(f"API 5 {TAG}: copied {count} records, verified files and owned database, repeated and restarted", flush=True)
        finally:
            try:
                target.close()
            finally:
                source.close()


if __name__ == "__main__":
    main()
