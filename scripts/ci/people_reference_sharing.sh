#!/usr/bin/env bash
# Run the existing People checks with no network interface beyond loopback.
set -euo pipefail

lastdb_source="$PWD"
people_source="$1"
cargo build --locked --release -p lastdb_node --bin lastdbd --bin lastdb
cargo build --locked --release -p reference_relay --bin reference_relay

sudo unshare --net -- bash -euc '
    ip link set lo up
    exec runuser -u "$SUDO_USER" -- "$@"
' bash env -i PATH="$PATH" HOME="$HOME" GITHUB_ACTIONS=true \
    GITHUB_RUN_ID="$GITHUB_RUN_ID" GITHUB_RUN_ATTEMPT="$GITHUB_RUN_ATTEMPT" \
    GITHUB_STEP_SUMMARY="$GITHUB_STEP_SUMMARY" RUNNER_TEMP="$RUNNER_TEMP" \
    LASTDB_SOURCE="$lastdb_source" LASTDB_SOURCE_COMMIT="$(git rev-parse HEAD)" \
    bash -s -- "$people_source" <<'LOOPBACK'
set -euo pipefail
people_source="$1"
bin="$LASTDB_SOURCE/target/release"
work="$(mktemp -d "$RUNNER_TEMP/people-relay.XXXXXXXX")"

"$bin/reference_relay" --listen 127.0.0.1:0 --data-dir "$work/data" > "$work/addr" &
relay_pid=$!
trap 'kill "$relay_pid" 2>/dev/null || true; wait "$relay_pid" 2>/dev/null || true; rm -rf -- "$work"' EXIT
for _ in {1..100}; do
    [[ -s "$work/addr" ]] && break
    kill -0 "$relay_pid"
    sleep 0.1
done
read -r addr < "$work/addr"
[[ "$addr" =~ ^127\.0\.0\.1:[1-9][0-9]{0,4}$ ]]
export RELAY_URL="http://$addr" LASTDB_RELAY_URL="http://$addr"
export PYTHONPATH="$people_source/ci/lib" PYTHONPYCACHEPREFIX="$work/pycache"
version="$("$bin/lastdb" --version)"
printf 'People direct sharing on reference_relay (loopback only)\n' >> "$GITHUB_STEP_SUMMARY"
python3 "$people_source/ci/people_direct.py" --reference-relay --bin-dir "$bin" --version "${version#lastdb }"
LOOPBACK
