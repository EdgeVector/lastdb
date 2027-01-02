"""App contract case for attached-file transfer progress (POST /app/transfers)."""
import json
from pathlib import Path

from harness import send_unix_request
from app_contract_cases import case, require


def _features(sock: Path, app_id: str):
    headers = {"Content-Type": "application/json", "X-LastDB-Client": "app-contract-progress"}
    headers["X-LastDB-App"] = app_id
    status, raw, *_ = send_unix_request(sock, "GET", "/app/features", None, headers, timeout=60)
    return status, json.loads(raw)


@case("file-transfer-progress")
def file_transfer_progress(app, tag, kept=False):
    feature_status, features = _features(app.sock, app.app_id)
    require(feature_status == 200 and "transfersProgress" in (features.get("operations") or []),
            f"features must list transfersProgress: {feature_status} {features!r}")
    status, reply = app.post("/app/transfers", {})
    require(status == 200 and reply.get("transfers") == [],
            f"idle transfer progress must be an empty list: {status} {reply!r}")
    status, filtered = app.post(
        "/app/transfers",
        {"sha": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
    )
    require(status == 200 and filtered.get("transfers") == [],
            f"unknown sha must return an empty list: {status} {filtered!r}")
    app.refused("/app/transfers", {"sha": "not-a-sha"}, 400, "invalid_request")
    app.refused("/app/transfers", {"extra": True}, 400, "unknown_fields", unchecked=True)
