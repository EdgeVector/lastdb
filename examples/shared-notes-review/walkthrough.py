"""Run the shared-notes developer walkthrough on a disposable CI runner."""
import json
import os
from pathlib import Path
import subprocess
import time

CLI = os.environ["REVIEW_CLI"]
REG = str((Path(__file__).parent / "register.py").resolve())
APP = str(Path("notes.mjs").resolve())
ROLES = ["owner", "writer", "contributor", "reader"]
RECORDED = []
APP_LAUNCH = """app_socket="$(dirname "$LASTDB_SOCKET_PATH")/apps.sock"
export LASTDB_SOCKET_PATH="$app_socket" LASTDB_APP=sharednotes
export LASTDB_APP_DATA="$LASTDB_APPS_ROOT/sharednotes/data"
exec node "$@" """

def record(label, result):
    print(f"{label}: {result}", flush=True)
    RECORDED.append((label, str(result).replace("|", "/").replace("\n", " ")[:240]))

def dev(*args, check=True):
    p = subprocess.run([CLI, "dev", *args], text=True, capture_output=True, timeout=180)
    if p.returncode and check:
        raise RuntimeError(f"{args[:2]}: {p.stderr[-1200:]}")
    return p

def app(actor, *args, scoped=False):
    cmd = ["sh", "-c", APP_LAUNCH, "sharednotes"] if scoped else ["node"]
    p = dev("exec", actor, "--", *cmd, APP, *args, check=False)
    if p.returncode:
        try:
            e = json.loads(p.stderr.strip().splitlines()[-1])
        except (IndexError, ValueError):
            raise RuntimeError(p.stderr[-500:])
        return {"error": e.get("code"), "status": e.get("status"), "message": e.get("message")}
    return json.loads(p.stdout)

def wait(label, f, expected, timeout=100):
    start = time.monotonic()
    while True:
        v = f()
        if v == expected:
            record(label, f"{v} ({time.monotonic() - start:.1f}s)")
            return v
        if time.monotonic() - start > timeout:
            raise RuntimeError(f"{label}: expected {expected!r}, last result {v!r}")
        time.sleep(0.6)

def summarize(value):
    if isinstance(value, dict):
        return {k: v for k,v in value.items() if k in ("status","error","message","written")}
    return value

def walkthrough():
    start = time.monotonic()
    response = dev("up", "--preset", "org", check=False)
    record("Clean Org startup", f"exit {response.returncode}, {time.monotonic()-start:.1f}s")
    if response.returncode:
        raise RuntimeError(response.stderr[-1200:])
    before = json.loads(dev("status", "--json").stdout)
    record("Nodes", [(n["name"], n["role"], n["running"]) for n in before["nodes"]])
    checkout = next(Path(before["directory"]).glob("people-*/client/index.mjs"))
    code = """
const {peopleClient} = await import(process.argv[1]);
try {
  const options = {dataDir: process.env.LASTDB_HOME};
  if (process.argv[2]) options.peoplePath = process.argv[2];
  const circles = await peopleClient(options).listCircles();
  console.log('Listed circles: ' + circles.length);
} catch(e) { console.log((e.code||e.name) + ': ' + e.message); }
"""
    js = ["node","--input-type=module","-e",code,checkout.as_uri()]
    record("People client with its default command",dev("exec","owner","--",*js).stdout.strip())
    people = str(checkout.parents[1] / "src/people")
    proxy = 'export LASTDB_SOCKET_PATH="$(dirname "$LASTDB_SOCKET_PATH")/apps.sock" LASTDB_APP=people LASTDB_APP_DATA="$LASTDB_APPS_ROOT/people/data"; exec "$@"'
    record("People client with explicit preset executable",dev("exec","owner","--","sh","-c",proxy,"people",*js,people).stdout.strip())
    identity = dev("exec", "writer", "--", "sh", "-c", 'basename "$LASTDB_SOCKET_PATH"; echo "${LASTDB_APP:-unset}"')
    record("Default exec socket and app identity", identity.stdout.strip().splitlines())
    record("Restricted app before registration", summarize(app("reader","show","offline",scoped=True)))
    for actor in ROLES:
        dev("exec", actor, "--", "python3", REG)
    init = app("owner","init",scoped=True)
    record("Declare schema through registered app", summarize(init))
    if init != "ready":
        record("Declare through normal dev exec", summarize(app("owner","init")))
    wait("Registered writer sees the shared schema",lambda:app("writer","show","offline",scoped=True),None)
    wait("Registered reader sees the shared schema",lambda:app("reader","show","offline",scoped=True),None)
    record("Selected SDK client, read with database omitted",summarize(app("reader","show-default","offline",scoped=True)))
    record("Reader attempts to create",summarize(app("reader","write","reader-attempt","read only",scoped=True)))
    dev("stop","owner")
    record("Exec against stopped owner",dev("exec","owner","--","true",check=False).stderr.strip())
    p=app("writer","write","offline","Writer note",scoped=True)
    record("Writer creates while owner is offline",summarize(p))
    if not isinstance(p,dict) or p.get("status")!="pending":
        raise RuntimeError("Could not exercise the offline writer through the registered app")
    record("Offline write status",app("writer","status",p["mutation_id"],scoped=True))
    record("Reader before owner resumes",app("reader","show","offline",scoped=True))
    dev("start","owner")
    wait("After owner resumes",lambda:app("writer","status",p["mutation_id"],scoped=True),"published")
    wait("Reader sees writer's note",lambda:app("reader","show","offline",scoped=True),"Writer note")
    wait("Contributor sees writer's note",lambda:app("contributor","show","offline",scoped=True),"Writer note")
    record("Contributor edits writer's note",summarize(app("contributor","edit","offline","changed",scoped=True)))
    c=app("contributor","write","mine","Contributor note",scoped=True)
    record("Contributor creates its own note",summarize(c))
    if isinstance(c,dict) and c.get("status")=="pending":
        wait("Reader sees contributor's note",lambda:app("reader","show","mine",scoped=True),"Contributor note")
        wait("Contributor sees its own note",lambda:app("contributor","show","mine",scoped=True),"Contributor note")
        own=app("contributor","edit","mine","Edited",scoped=True)
        record("Contributor edits its own note",summarize(own))
        wait("Reader sees contributor's edit",lambda:app("reader","show","mine",scoped=True),"Edited")
    record("Default exec reads same record",summarize(app("reader","show","offline")))
    record("Registered app reads same record without database field",summarize(app("reader","show-default","offline",scoped=True)))
    dev("down")
    start=time.monotonic()
    dev("up")
    fresh=json.loads(dev("status","--json").stdout)
    record("Resume",f"{time.monotonic()-start:.1f}s, same database={before['database']==fresh['database']}")
    record("Reader after full restart",summarize(app("reader","show","offline",scoped=True)))
    record("Unknown member",dev("exec","reviewer","--","true",check=False).stderr.strip())
    record("Available commands",dev("--help").stdout.splitlines()[0])

try:
    walkthrough()
finally:
    p=dev("down",check=False)
    if p.returncode==0:
        stopped=json.loads(dev("status","--json").stdout)
        record("Teardown",f"relay={stopped['relay']}, running nodes={sum(n['running'] for n in stopped['nodes'])}")
    with open(os.environ["GITHUB_STEP_SUMMARY"],"a") as out:
        print("## Shared notes walkthrough\n\n| Operation | Observation |\n|---|---|",file=out)
        for name, result in RECORDED:
            print(f"| {name} | {result} |",file=out)
