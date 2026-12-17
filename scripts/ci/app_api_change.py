#!/usr/bin/env python3
"""Summarize interface changes from the two source trees for CI."""

import argparse

from route_versions import VERSION_RS, constant, read


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="Base commit to compare with the working tree")
    args = parser.parse_args()
    print("### LastDB API versions\n")
    head = read(VERSION_RS)
    base = read(VERSION_RS, args.base) if args.base else None
    if not head or not base:
        print("Comparison unavailable. CI needs both revisions of the version file.")
        return
    for name in ("API_VERSION", "APP_API_VERSION"):
        old, new = constant(base, name), constant(head, name)
        if old is None or new is None:
            print(f"* Could not compare `{name}`.")
        elif old == new:
            print(f"* `{name}` stays at {new}.")
        elif name == "API_VERSION":
            print(f"* Owner API changed from {old} to {new}. This leaves app listings in place.")
        else:
            print(f"* App API changed from {old} to {new}. Check the App Registry for apps "
                  f"that need to republish for version {new}.")


if __name__ == "__main__":
    main()
