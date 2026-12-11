#!/usr/bin/env python3
"""Sample app builder and installer for the LastDB upgrade proof.

The upgrade_apps_proof installs a sample app: one schema with one field marked as an alternate
key, a shell launcher and a probe. The app is written and signed by `publish_sample_app`, then
installed with real `lastdb app install` through a signed local registry folder. No registry
app is installed and no registry is read (Tom, 2026-12-07: LastDB CI installs no apps).
"""
import json
from pathlib import Path
import subprocess

from v1_records import contract


def sample_manifest(app, version, origin, schema, key):
    """One schema with one field marked as an alternate key, a launcher and a probe. No dependency."""
    schema_path, launcher = f"{app}/{schema}", f"bin/{app}"
    manifest = {
        "app_id": app,
        "version": version,
        "app_api_version": contract.APP_API_VERSION,
        "source": origin,
        "audience": "public",
        "metadata": {"display_name": app, "description": "Sample app of the LastDB upgrade proof."},
        "access": {"read": [schema_path], "write": [schema_path], "extensions": []},
        "schemas": [{
            "name": schema,
            "purpose_statement": "An item of the sample app that the LastDB upgrade proof installs.",
            "schema_type": "Hash",
            "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
            "fields": ["item_id", key],
            "field_types": {"item_id": "String", key: "String"},
            "field_descriptions": {"item_id": "Stable opaque identifier of this item.",
                                   key: "Label that finds the items that carry it."},
            "field_keys": {key: {"alternate_key": True}},
        }],
        "install": {
            "links": [{"source": launcher, "command": app}],
            "probe": [{"argv": [f"./{launcher}", "--version"], "timeout_s": 10}],
        },
    }
    return contract.validate("AppManifest", manifest)


def git(host, directory, *args):
    done = subprocess.run(["git", "-C", str(directory), *args], env=host.env, capture_output=True, text=True,
                          timeout=120, check=False)
    from node_updater_host import require  # noqa: E402
    require(done.returncode == 0, f"git {args[0]} exited {done.returncode}: {done.stderr.strip()[-300:]}")
    return done.stdout.strip()


def publish_sample_app(host, folder, app, version, origin, schema, key):
    """Commit the sample app and sign its listing into a local registry folder of this home.

    The listing is the one the build in `folder` makes with `lastdb app publish --dry-run`, so
    its access, API version and build come from the product. A publisher key and a registry key
    made here sign it. `host.env` gives the CLI the public half of the registry key as the DEV
    registry key at run time, so the install checks the signed list against a pinned key and the
    builds under test are not rebuilt with a CI key. Returns the registry folder.
    """
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # noqa: E402
    import sys
    from node_updater_host import require  # noqa: E402
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
    from dev_session_quickstart import encode, sign_entry, write_catalog  # noqa: E402

    source = host.root / "source" / app
    launcher = source / "bin" / app
    launcher.parent.mkdir(parents=True)
    launcher.write_text(f"#!/bin/sh\necho '{app} {version}'\n")
    launcher.chmod(0o755)
    (source / "lastdb-app.json").write_text(json.dumps(sample_manifest(app, version, origin, schema, key),
                                                        indent=2) + "\n")
    # Git of this home reads one configuration file that the run owns, inside the owned root.
    host.env.update(GIT_CONFIG_GLOBAL=str(host.root / "gitconfig"), GIT_CONFIG_NOSYSTEM="1",
                    GIT_TERMINAL_PROMPT="0")
    git(host, source, "init", "-q")
    git(host, source, "remote", "add", "origin", origin)
    git(host, source, "add", ".")
    git(host, source, "-c", "user.name=LastDB CI", "-c", "user.email=lastdb-ci@example.invalid",
        "commit", "-qm", f"Release {version}")
    revision = git(host, source, "rev-parse", "HEAD")
    done = host.lastdb(folder, "app", "publish", "--manifest", str(source / "lastdb-app.json"),
                       "--channel", "next", "--dry-run", "--json")
    require(done.returncode == 0, f"lastdb app publish --dry-run exited {done.returncode}")
    report = json.loads(done.stdout)
    listing = report.get("listing", {})
    require(report.get("ok") is True and listing.get("app_id") == app and listing.get("sha") == revision
            and listing.get("source") == origin and listing.get("app_version") == version
            and listing.get("dependencies") == {} and listing.get("access", {}).get("read"),
            f"the dry run did not list the sample app at its commit: {done.stdout[:300]}")
    # The dry run needs the public origin. The install reads the same address from this checkout.
    git(host, source, "config", "--global", f"url.{source.as_uri()}.insteadOf", origin)
    registry, publisher = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    entry = sign_entry(listing, publisher)
    index = host.root / "index"
    write_catalog(index, registry, entry["api_version"], 1, [entry], [entry])
    host.env["LASTDB_DEV_ENVIRONMENTS_JSON"] = json.dumps(
        {"registry_list_key": encode(registry.public_key().public_bytes_raw())})
    return index


def install_command(app, index, *flags):
    return ("app", "install", app, "--env", "dev", "--channel", "next", "--index", str(index), *flags, "--json")
