"""Exercise runtime DEV trust configuration through the native backup command, offline.

Only the existing isolated CI record-home operation calls this. The synthetic
credentials home has no daemon, and its reserved .invalid endpoint cannot reach a
cloud provider.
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
        "registry_list_keys": [prod["registry_list_keys"][0]]}
    cases = [
        (base, "registry_list_keys[0] equals_prod_key"),
        ({**base, "registry_list_key_shared_with_prod": True,
            "node_release_keys": [prod["node_release_keys"][0]]}, "node_release_keys[0] equals_prod_key"),
        ({**base, "registry_list_key_shared_with_prod": True,
            "registry_list_keys": [prod["node_release_keys"][0]]}, "registry_list_keys[0] equals_prod_key"),
        ({**base, "registry_list_key_shared_with_prod": True,
            "cloud_api": prod["cloud_api"]}, "cloud_api equals_prod_url"),
        ({**base, "registry_list_key_shared_with_prod": True}, "cloud API request failed"),
    ]
    for config, reason in cases:
        result = subprocess.run([str(cli), "--data-dir", str(home), "cloud", "connect",
            "--existing", "--env", "dev", "--api-key-stdin", "--json"],
            input="synthetic-ci-only-not-a-cloud-key\n", env={**env, "LASTDB_DEV_ENVIRONMENTS_JSON": json.dumps(config)},
            capture_output=True, text=True, timeout=30, check=False)
        require(result.returncode != 0, "runtime DEV trust configuration decision differed")
        require(reason in result.stderr, "runtime DEV configuration omitted its specific rejection reason")
    print("DEV configuration: matching pairs reach mandatory offline account verification; conflicting aliases, PROD URLs and node keys remain refused", flush=True)
