"""lastdb dev command grammar, lifecycle and foreground app execution."""


def main():
    original_umask = os.umask(0o077)
    cli = Path(sys.argv[1]).resolve(strict=True)
    parser = argparse.ArgumentParser(prog="lastdb dev")
    parser.add_argument("--session", default="default", help="session name within this working directory")
    actions = parser.add_subparsers(dest="action", required=True)
    init = actions.add_parser("init", help="create a TypeScript app using the LastDB SDK")
    init.add_argument("app_id")
    actions.add_parser("check", help="prepare, install and probe this app on an ephemeral local node").add_argument(
        "--json", action="store_true", help="print one result as JSON")
    up = actions.add_parser("up", help="create or resume a session")
    up.add_argument("--preset", choices=("single", "org"))
    up.add_argument("--people-source", type=Path, help="People checkout or installed source for Org")
    up.add_argument("--channel", choices=("stable", "next"), default="stable",
                    help="registry channel to take People from when no People source is installed (default stable)")
    up.add_argument("--env", choices=("dev", "prod"), help="dev: sync through the LastDB Cloud DEV relay with a fresh DEV account for each node")
    up.add_argument("--json", action="store_true", help="print the session facts as JSON")
    actions.add_parser("status", help="show node roles, readiness and database ID").add_argument("--json", action="store_true")
    for verb in ("start", "stop"):
        actions.add_parser(verb).add_argument("node")
    install = actions.add_parser("install", help="install an app from a checkout on a node")
    install.add_argument("node")
    install.add_argument("directory", type=Path, help="a directory that holds lastdb-app.json")
    run = actions.add_parser("exec", help="run a command on the selected node")
    run.add_argument("--as-app", metavar="APP", help="run as this installed app: its app socket, id and folder")
    run.add_argument("node")
    run.add_argument("command", nargs=argparse.REMAINDER)
    down = actions.add_parser("down", help="stop the session; keep its data unless --delete")
    down.add_argument("--delete", action="store_true", help="also remove the session directory (homes, relay, apps)")
    args = parser.parse_args(sys.argv[2:])
    if args.action == "init":
        os.umask(original_umask)
        init_app(args.app_id)
        emit_usage(cli, "dev_init", template="starter")
        return
    if args.action == "check":
        sys.exit(dev_check(cli, args.json))
    session = Session(cli, args.session)
    with (session.root / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # Reload after taking the lock, since another command can have completed setup.
        session = Session(cli, args.session)
        created = not session.state
        if args.action == "down" and created:
            # Nothing to stop. A cleanup step in a workflow can always call this.
            print("No session here.")
            if args.delete:
                session.delete()
            return
        if args.action == "up":
            source = Path(session.state.get("people", session.root))
            if args.preset == "org" and not session.state:
                source = people_source(session.root, args.people_source, cli, args.channel)
            if args.env == "prod":
                raise ValueError("a dev session never uses the prod relay; use --env dev")
            session.configure(args.preset, source, args.env)
            session.start_relay()
            for name in session.state["nodes"]:
                session.start_node(name)
            if session.state["preset"] == "org":
                session.org()
            nodes = len(session.state["nodes"])
            emit_usage(cli, "dev_up", nodes="1" if nodes < 2 else "2" if nodes == 2 else "3+",
                       preset="org" if session.state["preset"] == "org" else "none")
        elif not session.state:
            raise ValueError("no session here; use lastdb dev up")
        elif args.action == "down":
            if args.delete:
                dev_relay = session.state.get("env")
                session.delete()
                print(f"Deleted session {session.name} ({session.root})")
                if dev_relay:
                    print("The node keys are gone with the homes. LastDB Cloud DEV has no account deletion: the accounts "
                          "and their relay data expire on the relay's own retention.")
            else:
                session.stop_all()
            return
        elif args.action == "stop":
            stop_process(session.home(args.node))
            return
        elif args.action == "start":
            session.home(args.node)
            session.start_relay()
            session.start_node(args.node)
            return
        elif args.action == "install":
            if not owned_process(session.home(args.node)) or not ready_node(cli, session.home(args.node)):
                raise ValueError(f"{args.node} is offline")
            session.install_app(args.node, args.directory)
            emit_usage(cli, "dev_install")
            return
        elif args.action == "exec":
            home = session.home(args.node)
            if not owned_process(home) or not ready_node(cli, home):
                raise ValueError(f"{args.node} is offline")
            command = args.command
            if command[:1] == ["--"]:
                command = command[1:]
            if not command:
                raise ValueError("exec needs a command")
            env = session.app_env(args.node, args.as_app) if args.as_app else session.env(args.node)
            env["PATH"] = str(cli.parent) + os.pathsep + env.get("PATH", os.defpath)
        if args.action != "exec":
            status = session.status()
            if args.action == "up":
                status["action"] = "created" if created else "resumed"
            if getattr(args, "json", False):
                print(json.dumps(status))
            else:
                if args.action == "up":
                    print(("Created" if created else "Resumed") + " session " + session.name)
                print(f"Session {session.name} in {session.root}")
                print("Relay", status["relay"]["kind"], "running" if status["relay"]["running"] else "stopped")
                if status["database"]:
                    print("Database", status["database"])
                for row in status["nodes"]:
                    print(row["name"], row["role"], "ready" if row["ready"] else "running" if row["running"] else "stopped",
                          row["socket"], sep="\t")
            return
    os.umask(original_umask)
    os.execvpe(command[0], command, env)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f"lastdb dev: {error}")
