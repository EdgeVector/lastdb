#!/usr/bin/env python3
"""Every label of LastDB is in one table, once, in the form `area.name`.

contracts/labels.toml lists each label: the bytes a signature, an id hash or a key derivation
covers. This check fails when:

- two labels have one value;
- a label is not the value of the constant the table names (or, for a row with
  `hash = "base64url-sha256"`, the constant does not hold base64url(SHA-256(label)) without
  padding: the label is a hash input and the code keeps only its precomputed hash);
- a label-shaped constant of a contract crate, of `lastdb_node/src` or of `fold_db` is not in
  the table (a name that ends in `_LABEL`, `_DOMAIN`, `_INFO`, `_SALT`, `_TAG` or `_VALUE`,
  signed document kinds in `lastdb_cloud_api` and all string constants in
  `mutation_log::labels` and `unified_crypto`); outside the contract crates a private or
  `pub(crate)` constant counts too;
- a label is not `area.name` (lowercase, one dot, no version and no product word) and the table
  does not mark it `frozen` with a reason;
- a row still has the retired `legacy` key;
- a row marked `unused` (no code writes or checks the label any more) names a constant that is
  still there. An unused row stays so that its value is never given to another label.

    python3 scripts/lints/label_table.py
"""
from pathlib import Path
import base64
import hashlib
import re
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
TABLE = ROOT / "contracts" / "labels.toml"
CONST = re.compile(r'^\s*pub const ([A-Z0-9_]+): &(?:str|\[u8\]) = b?"((?:[^"\\]|\\.)*)";', re.M)
# Outside the contract crates a label constant is often private to its module.
ANY_CONST = re.compile(
    r'^\s*(?:pub(?:\([a-z]+\))? )?const ([A-Z0-9_]+): &(?:\'static )?(?:str|\[u8\]) = '
    r'b?"((?:[^"\\]|\\.)*)";', re.M)
SHAPED = re.compile(r"_(?:LABEL|DOMAIN|INFO|SALT|TAG|VALUE)$")
SOURCES = ("lastdb_node/src", "fold_db")
HASHES = ("base64url-sha256",)
# Constants whose names look like labels but that no signature, id hash or key derivation
# covers.
NOT_LABELS = {
    ("contracts/disk_format/src/versions.rs", "KEY_FORMAT_VALUE"): "a stored format marker",
    ("lastdb_node/src/bin/lastdb/upgrade/state.rs", "DEFAULT_LABEL"): "the launchd job label",
}
ALL_CONSTS = ("contracts/mutation_log/src/labels.rs", "contracts/unified_crypto/src/lib.rs")
CLOUD = "contracts/lastdb_cloud_api/src/"
FORM = re.compile(r"^[a-z]+\.[a-z][a-z-]*$")
PRODUCT = ("lastdb", "fold", "folddb")


def consts():
    """Find string and byte-string constants: public ones of the contract crates, and every
    one of the node and engine sources (the tracked `.rs` files, never a build tree)."""
    for file in sorted((ROOT / "contracts").glob("*/src/**/*.rs")):
        rel = str(file.relative_to(ROOT))
        for match in CONST.finditer(file.read_text(encoding="utf-8")):
            yield rel, match.group(1), match.group(2)
    tracked = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--", *SOURCES],
                             check=True, capture_output=True, text=True).stdout
    for rel in sorted(name for name in tracked.split("\0") if name.endswith(".rs")):
        for match in ANY_CONST.finditer((ROOT / rel).read_text(encoding="utf-8")):
            yield rel, match.group(1), match.group(2)


def hashed(value, rule):
    """The precomputed hash that the constant of a `hash` row holds."""
    raw = value.encode("utf-8").decode("unicode_escape").encode("latin-1")
    digest = hashlib.sha256(raw).digest()
    if rule == "base64url-sha256":
        return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    raise ValueError(rule)


def main():
    with TABLE.open("rb") as handle:
        rows = tomllib.load(handle)["label"]
    problems = []
    seen = {}
    for row in rows:
        value = row["value"]
        if value in seen:
            problems.append(f"`{value}` is the value of both {seen[value]} and {row['const']}")
        seen[value] = row["const"]
        if row["use"] not in ("sign", "id", "key"):
            problems.append(f"{row['const']}: use `{row['use']}` is not sign, id or key")
        shaped = FORM.match(value) and not any(word in value.split(".") for word in PRODUCT)
        if "legacy" in row:
            problems.append(f"{row['const']}: `legacy` is retired; a label is `area.name` or `frozen`")
        if not shaped and not row.get("frozen"):
            problems.append(f"{row['const']}: `{value}` is not `area.name` and is not `frozen` with a reason")
        if shaped and row.get("frozen"):
            problems.append(f"{row['const']}: `{value}` has the form `area.name`; drop its frozen reason")
        if "hash" in row and row["hash"] not in HASHES:
            problems.append(f"{row['const']}: hash `{row['hash']}` is not one of {', '.join(HASHES)}")
        if "unused" in row and not row["unused"]:
            problems.append(f"{row['const']}: `unused` needs a reason")
    known = {}
    for row in rows:
        expected = hashed(row["value"], row["hash"]) if row.get("hash") in HASHES else row["value"]
        known[(row["at"], row["const"])] = expected
    unused = {(row["at"], row["const"]) for row in rows if "unused" in row}
    found = set()
    for rel, name, value in consts():
        signed_kind = rel.startswith(CLOUD) and name.endswith("_KIND")
        if (rel, name) in unused:
            problems.append(f"{rel} {name} is still there; drop `unused` from its row")
        elif (rel, name) in known:
            found.add((rel, name))
            if known[(rel, name)] != value:
                problems.append(f"{rel} {name} is `{value}`, the table says `{known[(rel, name)]}`")
        elif (rel, name) in NOT_LABELS:
            continue
        elif signed_kind or SHAPED.search(name) or rel in ALL_CONSTS:
            problems.append(f"{rel} {name} = `{value}` is a label missing from contracts/labels.toml")
    for at, name in sorted(set(known) - found - unused):
        problems.append(f"contracts/labels.toml names {at} {name}, which is not there")
    if problems:
        print(f"label table: {len(problems)} problem(s)")
        for problem in problems:
            print(f"  {problem}")
        return 1
    frozen = sum(1 for row in rows if row.get("frozen"))
    print(f"label table: OK ({len(rows)} labels, {frozen} frozen, {len(unused)} unused)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
