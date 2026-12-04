"""Capture schema metadata through real installed app grants for manual CI review.

Reuses the installed-apps workflow's generated node, signed app installations,
transport and cleanup. No app/grant/database is fabricated or changed here.
HTTP replies are retained as JSON with their actual status; no expected result
table decides whether visibility or classifications are correct.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path

from harness import append_step_summary, send_unix_request


def installed_context(home, app):
    current = home.apps / app / "current"
    receipt = json.loads((current / "lastdb-app-install.json").read_text())
    manifest = json.loads((current / "source" / "lastdb-app.json").read_text())
    access = receipt["listing"]["access"]
    if (manifest.get("app_id") != app or not access.get("read") or access["read"] == "*"
            or "*" in access["read"]
            or "databases" in access.get("extensions", [])):
        raise RuntimeError(f"{app} does not have the required installed limited schema-read grant")
    return {"app": app, "source_sha": receipt["sha"], "version": receipt["version"],
            "access": access, "manifest_access": manifest.get("access")}


def binding(home, app, database):
    """Ask the native launcher's existing endpoint for its registered binding.

    Brain has already launched on this database in the calling operation. The
    returned socket/data paths are used only in memory, never written to artifacts.
    """
    try:
        status, raw, *_ = send_unix_request(
            home.node.socket, "POST", "/api/apps/bind", {"app": app, "database": database},
            {"Content-Type": "application/json"}, timeout=30,
        )
    except Exception:
        raise RuntimeError("existing native app binding could not be read") from None
    if status != 200:
        raise RuntimeError(f"existing {app} database binding returned HTTP {status}")
    path = Path(json.loads(raw)["socket"])
    if not path.is_socket():
        raise RuntimeError("native app binding did not return a live socket")
    return path, status


def project_metadata(body):
    """Keep missing fields visibly absent, rather than manufacturing zero/empty metadata."""
    if not isinstance(body, dict):
        return {"body_type": type(body).__name__}
    keys = ("ok", "count", "full_included", "counts_included", "identity_algo_version",
            "newer_identity_algo_count", "newer_identity_algo_schemas", "error")
    projected = {key: body[key] for key in keys if key in body}
    schemas = body.get("schemas")
    if isinstance(schemas, list):
        projected["schema_metadata"] = [
            {key: schema[key] for key in ("name", "field_classifications") if key in schema}
            for schema in schemas if isinstance(schema, dict)
        ]
    return projected


def record_call(output, label, socket, request, app=None):
    """Use the existing transport, retaining response bytes and actual HTTP status separately."""
    headers = {"Content-Type": "application/json", "X-LastDB-Client": "installed-schema-metadata-capture"}
    if app is not None:
        headers["X-LastDB-App"] = app
    prefix = output / label
    try:
        status, raw, _, elapsed_ms, _ = send_unix_request(
            socket, "POST", "/v1/x/databases", request, headers, timeout=30,
            max_bytes=8 * 1024 * 1024,
        )
        prefix.with_suffix(".response.json").write_bytes(raw)
        transport = {"http_status": status, "elapsed_ms": elapsed_ms,
                     "request": request, "app": app}
        prefix.with_suffix(".http.json").write_text(json.dumps(transport, indent=2) + "\n")
        if len(raw) > 8 * 1024 * 1024:
            raise RuntimeError("schema metadata exceeded the bounded capture size")
        projected = project_metadata(json.loads(raw))
        print(f"Captured {label}: HTTP {status}", flush=True)
        return {"capture": label, **transport, "response_metadata": projected}
    except Exception as error:
        # No socket locator, binding reply, app record, credential or environment dump.
        prefix.with_suffix(".stderr").write_text(f"{type(error).__name__}: metadata capture failed\n")
        raise RuntimeError(f"{label}: metadata transport/capture failed") from None


def capture(home, app, database=None):
    """Capture default/full metadata and a nonmutating denied list under the installed grant."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("installed schema metadata capture runs only in CI")
    context = installed_context(home, app)
    scope = "bound" if database is not None else "personal"
    label = f"schema-metadata-{app}-{scope}"
    app_socket = Path(home.node.socket).with_name("apps.sock")
    if database is not None:
        app_socket, status = binding(home, app, database)
        context.update(database=database, bound_app_socket=True, binding_http_status=status)
    else:
        context["bound_app_socket"] = False
    context.update(
        build_revision=home.node.revision, version_marker=home.node.version_marker,
        workflow_source=os.environ.get("GITHUB_SHA"), run_id=os.environ.get("GITHUB_RUN_ID"),
        run_attempt=os.environ.get("GITHUB_RUN_ATTEMPT"),
        review="Manual review required; HTTP completion alone does not qualify metadata visibility.",
    )
    (home.output / f"{label}.context.json").write_text(json.dumps(context, indent=2) + "\n")
    calls = []
    for full in (False, True):
        suffix = "full" if full else "default"
        request = {"action": "schemas", **({"include_full": True} if full else {})}
        owner_request = {**request, **({"database": database} if database is not None else {})}
        calls.extend([
            (f"{label}-owner-{suffix}", home.node.socket, owner_request, None),
            (f"{label}-app-{suffix}", app_socket, request, app),
        ])
    calls.append((f"{label}-app-list", app_socket, {"action": "list"}, app))
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda call: record_call(home.output, *call), calls))
    (home.output / f"{label}.summary.json").write_text(json.dumps(results, indent=2) + "\n")
    lines = [f"### Installed {app} schema metadata capture ({scope})", "",
             f"Build `{home.node.revision}`; installed source `{context['source_sha']}`.",
             "Read and extension grants, response bodies, actual HTTP statuses, field classifications "
             "and identity aggregates are retained in the installed-apps artifact.",
             "Binding locators are not retained. No database create/delete action was attempted.",
             ""]
    lines += [f"- `{result['capture']}`: HTTP {result['http_status']}" for result in results]
    lines.append("Manual review is required; this capture adds no expected-output assertion suite.\n")
    append_step_summary("\n".join(lines))
