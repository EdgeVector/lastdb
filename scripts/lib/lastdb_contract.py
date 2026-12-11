"""The strict LastDB API contract for scripts, generated on demand from the OpenAPI snapshots.

`import lastdb_contract` gives the module scripts/ci/python_contract.py generates
(scripts/lib/lastdb_contract_generated.py, not committed). This loader writes it first when
it is missing or older than the snapshots or the generator, then puts it in this module's
place, so `lastdb_contract.X` is the generated `X` and nothing here can drift from it.
"""

import importlib
import importlib.util
import sys
from pathlib import Path

# Load the generator by path so scripts/ci does not join sys.path.
_SPEC = importlib.util.spec_from_file_location(
    "_lastdb_python_contract", Path(__file__).resolve().parents[1] / "ci" / "python_contract.py")
python_contract = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(python_contract)


def _stale(module):
    if not module.is_file():
        return True
    built = module.stat().st_mtime_ns
    return any(source.stat().st_mtime_ns > built for source in python_contract.inputs())


_MODULE = python_contract.ROOT / python_contract.OUT
if str(_MODULE.parent) not in sys.path:
    sys.path.insert(0, str(_MODULE.parent))
if _stale(_MODULE):
    python_contract.write()
    importlib.invalidate_caches()

sys.modules[__name__] = importlib.import_module(_MODULE.stem)
