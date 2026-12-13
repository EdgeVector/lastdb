"""Check the typed Cloud route decoder and its production callers."""
import re
from pathlib import Path

CLOUD_DECODE_OK = "lastdb_node/src/bin/lastdb/cloud_cmds/account.rs"
CLOUD_DECODE_HELPER = "contracts/lastdb_cloud_api/src/decode.rs"


def check_cloud_status_decode() -> bool:
    """Cloud JSON replies use exact route-declared statuses and body schemas."""
    helper = Path(CLOUD_DECODE_HELPER).read_text(encoding="utf-8")
    cli = Path(CLOUD_DECODE_OK).read_text(encoding="utf-8")
    ok = True
    ready = all(
        text in helper
        for text in (
            "pub fn decode_json_reply<R: Route>",
            "ResponseBody::Json(schema)",
            "schema == R::INFO.reply",
            "ResponseBody::Error",
            "decode_refusal(status, bytes)",
        )
    ) and re.search(r"R::INFO\s*\.responses", helper) and "200..300" in helper
    if not ready:
        print(f"::error::{CLOUD_DECODE_HELPER} must decode exact status and body schemas from a typed route")
        ok = False
    decode_ok = re.search(
        r"pub\(super\) fn decode_ok[\s\S]*?\n\}\n\npub\(super\) fn clean_str",
        cli,
    )
    if decode_ok is None:
        print(f"::error::{CLOUD_DECODE_OK}: could not locate decode_ok")
        return False
    body = decode_ok.group(0)
    if "decode_ok<R: Route>" not in body or "decode_json_reply::<R>" not in body:
        print(f"::error::{CLOUD_DECODE_OK}: decode_ok must preserve the typed route marker")
        ok = False
    if re.search(r"\bapi_error\s*\(", body) or "CloudApiError" in body or "200..300" in body:
        print(f"::error::{CLOUD_DECODE_OK}: decode_ok must not classify or probe response bodies")
        ok = False

    callers = [
        ("lastdb_node/src/cloud/enrollment.rs", ("decode_json_reply::<", "CliRegisterRoute")),
        ("lastdb_node/src/bin/lastdb/cloud_cmds/setup.rs", ("decode_json_reply::<", "PaymentsStatusRoute")),
        ("lastdb_node/src/bin/lastdb/cloud_cmds/dev_keys.rs", ("decode_json_reply::<DeveloperKeysCreateRoute>", "decode_ok::<DeveloperKeysListRoute>", "decode_ok::<DeveloperKeysRevokeRoute>")),
        ("lastdb_node/src/bin/lastdb/app_cmds/publish_credentials.rs", ("decode_json_reply::<R>", "pub(super) async fn read_registry_json<R: Route>")),
        ("lastdb_node/src/mailbox/transfer.rs", ("decode_json_reply::<", "MailboxVoucherRoute")),
        ("lastdb_node/src/mailbox/transfer.rs", ("decode_json_reply::<", "MailboxUploadRoute")),
        ("lastdb_node/src/mailbox/transfer.rs", ("decode_json_reply::<", "MailboxInviteUploadRoute")),
        ("lastdb_node/src/mailbox/http.rs", ("decode_json_reply::<R>", "classify_api<R:")),
    ]
    for path, needles in callers:
        source = Path(path).read_text(encoding="utf-8")
        if any(needle not in source for needle in needles):
            print(f"::error::{path} must decode Cloud JSON through its declared route marker")
            ok = False
    # Mailbox and the developer-key paid-account special case must use the same typed decoder.
    for path in (
        "lastdb_node/src/mailbox/http.rs",
        "lastdb_node/src/bin/lastdb/cloud_cmds/dev_keys.rs",
    ):
        source = Path(path).read_text(encoding="utf-8")
        if "decode_refusal" in source:
            print(f"::error::{path} must not call the loose refusal decoder")
            ok = False
    transfer = Path("lastdb_node/src/mailbox/transfer.rs").read_text(encoding="utf-8")
    if "serde_json::from_slice" in transfer:
        print("::error::mailbox Cloud replies must not bypass typed route decoding")
        ok = False
    if "decode_json_reply(status" in helper or re.search(r"decode_json_reply\(status", cli):
        print("::error::Cloud JSON decoder call is missing its route type")
        ok = False
    if ok:
        print("cloud status decode: route markers enforce declared status and body schema")
    return ok
