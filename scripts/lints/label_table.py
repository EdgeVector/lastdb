#!/usr/bin/env python3
"""Every label of LastDB is in one table, once, in the form `area.name`.

contracts/labels.toml lists each label: the bytes a signature, an id hash or a key derivation
covers. This check fails when:

- two labels have one value;
- a label is not the value of the constant the table names;
- a label-shaped constant of a contract crate is not in the table (a name that ends in
  `_LABEL`, `_DOMAIN`, `_INFO`, `_SALT` or `_TAG`, and every constant of
  `mutation_log::labels` and `unified_crypto`);
- a label is not `area.name` (lowercase, one dot, no version and no product word) and the table
  does not mark it `frozen` with a reason;
- a row still has the retired `legacy` key.

    python3 scripts/lints/label_table.py
"""
from pathlib import Path
import re
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
TABLE = ROOT / "contracts" / "labels.toml"
CONST = re.compile(r'^\s*pub const ([A-Z0-9_]+): &(?:str|\[u8\]) = b?"((?:[^"\\]|\\.)*)";', re.M)
SHAPED = re.compile(r"_(?:LABEL|DOMAIN|INFO|SALT|TAG)$")
ALL_CONSTS = ("contracts/mutation_log/src/labels.rs", "contracts/unified_crypto/src/lib.rs")
SCANNED = ALL_CONSTS + (
    "contracts/relay_protocol/src/lib.rs",
    "contracts/lastdb_cloud_api/src/auth/register.rs",
    "contracts/disk_format/src/crypto.rs",
    "contracts/encrypted_mailbox/src/",
)
FORM = re.compile(r"^[a-z]+\.[a-z][a-z-]*$")
PRODUCT = ("lastdb", "fold", "folddb")


def consts(path):
    """(name, value) for each string constant of `path`."""
    files = sorted((ROOT / path).glob("*.rs")) if path.endswith("/") else [ROOT / path]
    for file in files:
        rel = str(file.relative_to(ROOT))
        for match in CONST.finditer(file.read_text(encoding="utf-8")):
            yield rel, match.group(1), match.group(2)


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
    known = {(row["at"], row["const"]): row["value"] for row in rows}
    found = set()
    for path in SCANNED:
        for rel, name, value in consts(path):
            if (rel, name) in known:
                found.add((rel, name))
                if known[(rel, name)] != value:
                    problems.append(f"{rel} {name} is `{value}`, the table says `{known[(rel, name)]}`")
            elif SHAPED.search(name) or rel in ALL_CONSTS:
                problems.append(f"{rel} {name} = `{value}` is a label missing from contracts/labels.toml")
    for at, name in sorted(set(known) - found):
        problems.append(f"contracts/labels.toml names {at} {name}, which is not there")
    if problems:
        print(f"label table: {len(problems)} problem(s)")
        for problem in problems:
            print(f"  {problem}")
        return 1
    frozen = sum(1 for row in rows if row.get("frozen"))
    print(f"label table: OK ({len(rows)} labels, {frozen} frozen)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
