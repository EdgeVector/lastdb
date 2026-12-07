"""Exercise runtime DEV trust configuration through the native backup command, offline.

Only the existing isolated CI record-home operation calls this. The synthetic
credentials home has no daemon and the existing-account path makes no network request.
"""

import json
import os
from pathlib import Path
import subprocess

from record_runs import require


def exercise(node, cli):
    prod = json.loads((Path(__file__).resolve().parents[2] / "lastdb_node" / "environments.json").read_text())["environments"]["prod"]
    home = node.root / "dev-config-home"
    env = {key: value for key, value in os.environ.items() if not key.startswith("LASTDB")}
    made = subprocess.run([str(cli), "admin", "backup", "init", "--into", str(home),
        "--recovery-phrase-out", str(home / "recovery-phrase.txt"), "--env", "dev", "--json"],
        env=env, capture_output=True, text=True, timeout=30, check=False)
    require(made.returncode == 0, "could not prepare synthetic configuration home: " + made.stderr[-500:])
    base = {"cloud_api": "https://runtime-dev-config.invalid",
        "registry_list_key": prod["registry_list_key"]}
    cases = [
        (base, "registry_list_key equals_prod_key", False),
        ({**base, "registry_list_key_shared_with_prod": True,
            "node_release_keys": [prod["node_release_keys"][0]]}, "node_release_keys[0] equals_prod_key", False),
        ({**base, "registry_list_key_shared_with_prod": True,
            "registry_list_key": prod["node_release_keys"][0]}, "registry_list_key equals_prod_key", False),
        ({**base, "registry_list_key_shared_with_prod": True,
            "cloud_api": prod["cloud_api"]}, "cloud_api equals_prod_url", False),
        ({**base, "registry_list_key_shared_with_prod": True}, "", True),
        ({"exemem_api": base["cloud_api"], "registry_list_key": prod["registry_list_key"],
            "registry_list_key_shared_with_prod": True}, "", True),
        ({**base, "registry_list_key_shared_with_prod": True,
            "exemem_api": base["cloud_api"]}, "", True),
        ({**base, "registry_list_key_shared_with_prod": True,
            "exemem_api": "https://other-runtime-dev-config.invalid"}, "cloud_api conflicting_legacy_alias", False),
        ({"exemem_api": prod["cloud_api"], "registry_list_key": prod["registry_list_key"],
            "registry_list_key_shared_with_prod": True}, "cloud_api equals_prod_url", False),
    ]
    for config, reason, allowed in cases:
        result = subprocess.run([str(cli), "--data-dir", str(home), "backup", "connect",
            "--existing", "--env", "dev", "--api-key-stdin", "--json"],
            input="synthetic-ci-only-not-a-cloud-key\n", env={**env, "LASTDB_DEV_ENVIRONMENTS_JSON": json.dumps(config)},
            capture_output=True, text=True, timeout=30, check=False)
        require((result.returncode == 0) == allowed, "runtime DEV trust configuration decision differed")
        if not allowed:
            require(reason in result.stderr, "runtime DEV configuration omitted its specific rejection reason")
        else:
            reply = json.loads(result.stdout)
            require(reply["registration_attempted"] is False, "configuration proof attempted cloud registration")
    print("DEV configuration: legacy endpoint alias and matching pairs work; conflicting aliases, PROD URLs and node keys remain refused", flush=True)
