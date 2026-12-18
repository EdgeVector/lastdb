"""A one-shot check of the checkout's install declaration on an isolated node."""

from contextlib import contextmanager
import pwd
import uuid


CHECK_ERRORS = (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyboardInterrupt)


def terminate_check_process(child):
    """Reap the command and stop descendants in its separately owned process group."""
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        child.wait()
        return
    try:
        child.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    child.wait()


@contextmanager
def check_process(argv, env, *, directory=None, stdout=None, stderr=None):
    child = subprocess.Popen(argv, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                             stdout=stdout, stderr=stderr, start_new_session=True)
    try:
        yield child
    finally:
        terminate_check_process(child)


def await_check_process(child, ready, label):
    deadline = time.monotonic() + 60
    while child.poll() is None and time.monotonic() < deadline:
        if ready():
            return
        time.sleep(0.1)
    raise RuntimeError(f"{label} exited or did not become ready; see stderr")


def check_install(cli, directory, home, env, phase):
    argv = [str(cli), "--data-dir", str(home), "app", "dev-install", str(directory), "--check-phase", phase]
    with check_process(argv, env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        payload, errors = child.communicate(timeout=90)
        diagnostics = errors.decode(errors="replace").strip()
        if diagnostics:
            print(diagnostics, file=sys.stderr)
        if child.returncode:
            detail = diagnostics.splitlines()[-1] if diagnostics else f"exit {child.returncode}"
            raise RuntimeError(f"app dev-install failed: {detail}")
    return json.loads(payload)


@contextmanager
def create_probe_home():
    probe_home = Path("/tmp") / f"lastdb-probe-{uuid.uuid4().hex}"
    os.mkdir(probe_home, 0o700)
    try:
        info = os.lstat(probe_home)
        if os.path.islink(probe_home) or not os.path.isdir(probe_home) or (info.st_mode & 0o077):
            raise RuntimeError(f"unsafe probe home {probe_home}")
        yield probe_home
    finally:
        shutil.rmtree(probe_home, ignore_errors=True)


def sbpl_quote(path, *, resolve=True):
    real = os.path.realpath(path) if resolve else str(path)
    if not real or any(ch in real for ch in ("\0", "\n", "\r")):
        raise ValueError(f"invalid sandbox path: {path}")
    escaped = real.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


SANDBOX_WRITE_DENY_REL = (
    ".zshenv", ".zshrc", ".zprofile", ".zlogin", ".zlogout",
    ".bashrc", ".bash_profile", ".profile", ".gitconfig", ".git-credentials",
    ".ssh", ".gnupg", ".aws", ".netrc",
    ".bun/bin", ".cargo/bin", ".local/bin", ".config/lastdb",
    "Library/LaunchAgents", "Library/LaunchDaemons",
    "Library/Application Support", "Library/Preferences", "Library/Cron",
    ".local/state/lastdb-app-registry",
)
SANDBOX_READ_DENY_REL = (
    ".config/lastdb", ".ssh", ".aws", ".gnupg", "Library/Keychains",
    ".local/state/lastdb-app-registry",
)
SANDBOX_UNLINK_PARENTS_REL = (".config", ".local", ".local/state", ".bun", ".cargo", "Library")
SANDBOX_SYSTEM_WRITE_DENY = (
    "/opt/homebrew/bin", "/opt/homebrew/sbin", "/usr/local/bin", "/usr/local/sbin",
    "/Library/LaunchAgents", "/Library/LaunchDaemons",
)
SANDBOX_PRIVATE_APP_FILES = (
    "private-lists.json", "private-lists.lock", "dependency-transaction.json",
)


def push_path_views(out, path):
    for view in (str(path), os.path.realpath(path)):
        if view and view not in out:
            out.append(view)


def sandbox_user_homes(env):
    candidates = [Path.home()]
    if env.get("HOME"):
        candidates.append(Path(env["HOME"]))
    try:
        pw_home = pwd.getpwuid(os.geteuid()).pw_dir
        if pw_home:
            candidates.append(Path(pw_home))
    except KeyError:
        pass
    homes = []
    for candidate in candidates:
        for view in (candidate, Path(os.path.realpath(candidate))):
            if view.is_absolute() and view not in homes:
                homes.append(view)
    return homes


def can_use_macos_sandbox():
    if sys.platform != "darwin":
        return False
    if os.environ.get("LASTDB_DISABLE_APP_SANDBOX") == "1":
        print("warning: LASTDB_DISABLE_APP_SANDBOX=1 set; skipping sandbox-exec in lastdb dev check",
              file=sys.stderr)
        return False
    sandbox_exec = Path("/usr/bin/sandbox-exec")
    if not sandbox_exec.is_file():
        print("warning: /usr/bin/sandbox-exec unavailable; running lastdb dev check without Seatbelt",
              file=sys.stderr)
        return False
    probe = subprocess.run(
        [str(sandbox_exec), "-p", "(version 1)(allow default)", "/usr/bin/true"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
    )
    if probe.returncode != 0:
        print(
            "warning: outer macOS Seatbelt sandbox is active; skipping nested sandbox-exec in lastdb dev check",
            file=sys.stderr,
        )
        return False
    return True


def append_sandbox_persistence_rules(rules, user_homes, env):
    unlink_parents, write_denied, read_denied = [], [], []
    for user_home in user_homes:
        push_path_views(unlink_parents, user_home)
        for rel in SANDBOX_UNLINK_PARENTS_REL:
            push_path_views(unlink_parents, user_home / rel)
        for rel in SANDBOX_WRITE_DENY_REL:
            push_path_views(write_denied, user_home / rel)
        for rel in SANDBOX_READ_DENY_REL:
            push_path_views(read_denied, user_home / rel)
    for var, child in (("XDG_CONFIG_HOME", "lastdb"), ("XDG_STATE_HOME", "lastdb-app-registry")):
        for raw in (os.environ.get(var), env.get(var)):
            if raw:
                base = Path(os.path.realpath(raw))
                push_path_views(unlink_parents, base)
                push_path_views(write_denied, base / child)
                push_path_views(read_denied, base / child)
    for sys_path in SANDBOX_SYSTEM_WRITE_DENY:
        push_path_views(write_denied, sys_path)
    for parent in unlink_parents:
        rules.append(f"(deny file-write-unlink (literal {sbpl_quote(parent, resolve=False)}))")
    for target in write_denied:
        rules.append(f"(deny file-write* (subpath {sbpl_quote(target, resolve=False)}))")
    for target in read_denied:
        rules.append(f"(deny file-read* (subpath {sbpl_quote(target, resolve=False)}))")


def macos_sandbox_profile(home, apps_root, data, directory, env, *, writable_source, bound_socket=None):
    rules = ["(version 1)", "(allow default)", "(deny job-creation)"]
    user_homes = sandbox_user_homes(env)
    real_dir = os.path.realpath(directory)
    real_data = os.path.realpath(data)
    denied_homes = []
    push_path_views(denied_homes, home)
    for user_home in user_homes:
        push_path_views(denied_homes, user_home / ".lastdb")
    for target in denied_homes:
        if real_dir == target or real_dir.startswith(target + "/") or real_data.startswith(target + "/"):
            continue
        q_home = sbpl_quote(target, resolve=False)
        q_cur = sbpl_quote(Path(target) / "current", resolve=False)
        q_prog = sbpl_quote(Path(target) / "programs", resolve=False)
        rules.append(f"(deny file-read* file-write* (subpath {q_home}))")
        rules.append(f"(deny network-outbound (remote unix-socket (subpath {q_home})))")
        rules.append(f"(allow file-read-metadata (literal {q_home}))")
        rules.append(f"(allow file-read* (literal {q_cur}))")
        rules.append(f"(allow file-read* (subpath {q_prog}))")
    append_sandbox_persistence_rules(rules, user_homes, env)
    tmp_re = "(/[pP][rR][iI][vV][aA][tT][eE])?/[tT][mM][pP]"
    for prefix in (
        "[lL][aA][sS][tT][dD][bB]-[aA][pP][pP]-",
        "[lL][aA][sS][tT][dD][bB]-[lL][aA][uU][nN][cC][hH][eE][dD]-",
    ):
        rules.append(f'(deny file-read* file-write* (regex #"^{tmp_re}/{prefix}"))')
        rules.append(f'(deny network-outbound (remote unix-socket (regex #"^{tmp_re}/{prefix}")))')
    q_root = sbpl_quote(apps_root)
    rules.append(f"(deny file-read* file-write* (subpath {q_root}))")
    rules.append(f"(deny file-write-unlink (literal {q_root}))")
    rules.append(f"(allow file-read-metadata (literal {q_root}))")
    if data.parent != apps_root:
        rules.append(f"(allow file-read-metadata (literal {sbpl_quote(data.parent)}))")
    q_dir = sbpl_quote(directory)
    if writable_source:
        rules.append(f"(allow file-read* file-write* (subpath {q_dir}))")
    else:
        rules.append(f"(deny file-write* (subpath {q_dir}))")
        rules.append(f"(allow file-read* (subpath {q_dir}))")
    rules.append(f"(allow file-read* file-write* (subpath {sbpl_quote(data)}))")
    if bound_socket is not None:
        real_sock = Path(os.path.realpath(bound_socket))
        q_sock_dir = sbpl_quote(real_sock.parent, resolve=False)
        q_sock = sbpl_quote(real_sock, resolve=False)
        rules.append(f"(deny file-read* file-write* (subpath {q_sock_dir}))")
        rules.append(f"(deny network-outbound (remote unix-socket (subpath {q_sock_dir})))")
        rules.append(f"(allow file-read-metadata (literal {q_sock_dir}))")
        rules.append(f"(allow file-read* file-write* (literal {q_sock}))")
        rules.append(f"(allow network-outbound (remote unix-socket (path-literal {q_sock})))")
    app_roots = [apps_root, *(uh / ".local/share/lastdb-apps" for uh in user_homes)]
    if os.environ.get("LASTDB_APPS_ROOT"):
        app_roots.append(Path(os.environ["LASTDB_APPS_ROOT"]))
    private_literals = []
    for root_dir in app_roots:
        for fname in SANDBOX_PRIVATE_APP_FILES:
            push_path_views(private_literals, Path(root_dir) / fname)
    for lit in private_literals:
        rules.append(f"(deny file-read* file-write* (literal {sbpl_quote(lit, resolve=False)}))")
    return "\n".join(rules)


def check_hook_env(cli, directory, env, app, data, probe_home):
    """Installer environment with isolated probe home and no owner socket or credentials."""
    hook = {key: env[key] for key in ("HOME", "PATH", "USER", "LOGNAME", "LANG", "LASTDB_APPS_ROOT") if key in env}
    hook["PATH"] = str(cli.parent) + os.pathsep + env.get("PATH", os.defpath)
    # Rustup shims and Cargo keep their toolchains and registries under the real user home.
    for variable, folder in (("RUSTUP_HOME", ".rustup"), ("CARGO_HOME", ".cargo")):
        configured = env.get(variable)
        default = Path.home() / folder
        if configured or default.is_dir():
            hook[variable] = configured or str(default)
    hook.update(LASTDB_APP_ID=app, LASTDB_APP_SOURCE_DIR=str(directory), LASTDB_TELEMETRY="off",
                LASTDB_HOME=str(probe_home), LASTDB_DATA_DIR=str(probe_home),
                LASTDB_APP_DATA=str(data), TMPDIR=str(data / "tmp"),
                LAST_STACK_SETUP_PRESERVE_SERVICES="1")
    # Match managed install steps: prepare scripts may read LASTDB_APP_SHA or
    # `git rev-parse HEAD` for the listed commit.
    head = subprocess.run(
        ["git", "-C", str(directory), "rev-parse", "HEAD"],
        capture_output=True, text=True, check=False,
    )
    sha = head.stdout.strip()
    if head.returncode == 0 and len(sha) == 40:
        hook["LASTDB_APP_SHA"] = sha
    return hook


def check_steps(steps, directory, env, sandbox_profile=None):
    step_env = {**env, "LASTDB_IN_APP_SANDBOX": "1"} if sandbox_profile else env
    for index, step in enumerate(steps, 1):
        raw_argv = step["argv"]
        argv = ["/usr/bin/sandbox-exec", "-p", sandbox_profile, *raw_argv] if sandbox_profile else raw_argv
        with check_process(argv, step_env, directory=directory, stdout=sys.stderr) as child:
            try:
                code = child.wait(timeout=step["timeout_ms"] / 1000)
            except subprocess.TimeoutExpired:
                raise RuntimeError(f"step {index} ({raw_argv[0]}) timed out after {step['timeout_ms']} ms") from None
            if code not in step["accept_exit"]:
                raise RuntimeError(f"step {index} ({raw_argv[0]}) exited {code}; expected {step['accept_exit']}")


class CheckResult:
    def __init__(self):
        self.app = None
        self.checks = []

    @contextmanager
    def stage(self, name):
        try:
            yield
        except CHECK_ERRORS as error:
            self.checks.append({"stage": name, "status": "failed", "error": str(error) or "interrupted"})
            raise
        self.checks.append({"stage": name, "status": "passed"})

    def report(self):
        return {"ok": all(row["status"] == "passed" for row in self.checks),
                "app": self.app, "checks": self.checks}


def check_app(cli, directory, home, env, result):
    apps_root = Path(env["LASTDB_APPS_ROOT"])
    use_sandbox = can_use_macos_sandbox()
    with create_probe_home() as probe_home:
        with result.stage("prepare"):
            plan = check_install(cli, directory, home, env, "prepare")
            result.app = plan["app"]
            data = apps_root / result.app / "data"
            (data / "tmp").mkdir(parents=True)
            hook_env = check_hook_env(cli, directory, env, result.app, data, probe_home)
            prep_profile = (
                macos_sandbox_profile(home, apps_root, data, directory, env, writable_source=True)
                if use_sandbox else None
            )
            check_steps(plan["install"]["prepare"], directory, hook_env, prep_profile)
        with result.stage("install"):
            installed = check_install(cli, directory, home, env, "install")
            if installed["app"] != result.app:
                raise RuntimeError("the app id changed during prepare")
        with result.stage("post_install"):
            bound = subprocess.run([str(cli), "--data-dir", str(home), "dev", "__bind", result.app],
                                   env=env, stdout=subprocess.PIPE, text=True, timeout=12, check=True)
            bound_socket = Path(bound.stdout)
            if not bound_socket.is_socket():
                raise RuntimeError("the local node's bound app capability socket is missing")
            (probe_home / "owner.sock").symlink_to(bound_socket)
            probe_env = {**hook_env, "LASTDB_SOCKET_PATH": str(bound_socket), "LASTDB_APP": result.app}
            probe_profile = (
                macos_sandbox_profile(
                    home, apps_root, data, directory, env, writable_source=False, bound_socket=bound_socket
                )
                if use_sandbox else None
            )
            check_steps(plan["install"].get("post_install", ()), directory, probe_env, probe_profile)
        with result.stage("probe"):
            check_steps(plan["install"]["probe"], directory, probe_env, probe_profile)


def check_run(cli, directory, root, result):
    # A check does not need sharing or a relay. The new daemon serves local Unix sockets.
    home = private_dir(root / "node")
    env = node_environment(home, "")
    user_home = private_dir(root / "user")
    for rel in (".config", ".local/bin", ".local/state"):
        (user_home / rel).mkdir(mode=0o700, parents=True, exist_ok=True)
    env["HOME"] = str(user_home)
    daemon = cli.with_name("lastdbd")
    with check_process([str(daemon), "--data-dir", str(home)], env,
                       stdout=sys.stderr, stderr=sys.stderr) as child:
        with result.stage("node"):
            await_check_process(child, lambda: ready_node(cli, home), "lastdbd")
        check_app(cli, directory, home, env, result)


def dev_check(cli, as_json):
    result = CheckResult()
    temporary = None
    previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        with result.stage("checkout"):
            directory = Path.cwd()
            if not (directory / "lastdb-app.json").is_file():
                raise ValueError("run lastdb dev check from a directory containing lastdb-app.json")
        # Keep Unix socket names short even when TMPDIR is deeply nested.
        temporary = tempfile.TemporaryDirectory(prefix="lastdb-check-", dir="/tmp")
        check_run(cli, directory, Path(temporary.name).resolve(), result)
    except CHECK_ERRORS as error:
        if not result.checks or result.checks[-1]["status"] != "failed":
            result.checks.append({"stage": "node", "status": "failed", "error": str(error) or "interrupted"})
    finally:
        signal.signal(signal.SIGTERM, previous)
        if temporary is not None:
            try:
                with result.stage("cleanup"):
                    temporary.cleanup()
            except OSError:
                pass
    report = result.report()
    failed = next((row["stage"] for row in result.checks if row["status"] == "failed"), None)
    areas = {"prepare": "manifest", "install": "schemas", "post_install": "schemas", "probe": "probe"}
    if report["ok"]:
        emit_usage(cli, "dev_check_ok")
    else:
        emit_usage(cli, "dev_check_failed", area=areas.get(failed, "other"))
    if as_json:
        print(json.dumps(report))
    else:
        for row in result.checks:
            print(f"{row['stage']}: {row.get('error', row['status'])}")
    return 0 if report["ok"] else 1
