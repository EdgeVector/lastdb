"""A one-shot check of the checkout's install declaration on an isolated node."""

from contextlib import contextmanager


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


def check_hook_env(cli, directory, env, app, data):
    """Installer environment with no owner socket or owner credentials."""
    hook = {key: env[key] for key in ("HOME", "PATH", "USER", "LOGNAME", "LANG", "LASTDB_APPS_ROOT") if key in env}
    hook["PATH"] = str(cli.parent) + os.pathsep + env.get("PATH", os.defpath)
    # Rustup shims and Cargo keep their toolchains and registries under the real user home.
    for variable, folder in (("RUSTUP_HOME", ".rustup"), ("CARGO_HOME", ".cargo")):
        configured = env.get(variable)
        default = Path.home() / folder
        if configured or default.is_dir():
            hook[variable] = configured or str(default)
    hook.update(LASTDB_APP_ID=app, LASTDB_APP_SOURCE_DIR=str(directory),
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


def check_steps(steps, directory, env):
    for index, step in enumerate(steps, 1):
        argv = step["argv"]
        with check_process(argv, env, directory=directory, stdout=sys.stderr) as child:
            try:
                code = child.wait(timeout=step["timeout_s"])
            except subprocess.TimeoutExpired:
                raise RuntimeError(f"step {index} ({argv[0]}) timed out after {step['timeout_s']} seconds") from None
            if code not in step["accept_exit"]:
                raise RuntimeError(f"step {index} ({argv[0]}) exited {code}; expected {step['accept_exit']}")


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
    with result.stage("prepare"):
        plan = check_install(cli, directory, home, env, "prepare")
        result.app = plan["app"]
        data = Path(env["LASTDB_APPS_ROOT"]) / result.app / "data"
        (data / "tmp").mkdir(parents=True)
        hook_env = check_hook_env(cli, directory, env, result.app, data)
        check_steps(plan["install"]["prepare"], directory, hook_env)
    with result.stage("install"):
        installed = check_install(cli, directory, home, env, "install")
        if installed["app"] != result.app:
            raise RuntimeError("the app id changed during prepare")
    with result.stage("probe"):
        app_socket = home / "apps.sock"
        if not app_socket.is_socket():
            raise RuntimeError("the local node's app socket is missing")
        hook_env.update(LASTDB_SOCKET_PATH=str(app_socket), LASTDB_APP=result.app)
        check_steps(plan["install"]["probe"], directory, hook_env)


def check_run(cli, directory, root, result):
    # A check does not need sharing or a relay. The new daemon serves local Unix sockets.
    home = private_dir(root / "node")
    env = node_environment(home, "")
    env["HOME"] = str(private_dir(root / "user"))
    daemon = cli.with_name("lastdbd")
    with check_process([str(daemon), "--data-dir", str(home)], env,
                       stdout=sys.stderr, stderr=sys.stderr) as child:
        with result.stage("node"):
            await_check_process(child, lambda: ready_node(home), "lastdbd")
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
    if as_json:
        print(json.dumps(report))
    else:
        for row in result.checks:
            print(f"{row['stage']}: {row.get('error', row['status'])}")
    return 0 if report["ok"] else 1
