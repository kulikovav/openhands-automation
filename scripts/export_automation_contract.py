#!/usr/bin/env python3
"""Write the shared automation contract from its one owner.

``openhands/automation/targets.py`` owns the kind vocabulary and the target
entry keys; ``plugin_specs.py`` owns the plugin-source keys. This writes them
as one JSON file that the other repositories read without importing Python.

Run after changing any of those values:

    uv run python scripts/export_automation_contract.py

``tests/test_automation_contract.py`` fails while the file is stale.
"""

from __future__ import annotations

import json
from pathlib import Path

from openhands.automation.targets import automation_contract


CONTRACT_PATH = (
    Path(__file__).resolve().parents[1] / "contracts" / "automation-contract.json"
)


def main() -> None:
    CONTRACT_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONTRACT_PATH.write_text(
        json.dumps(automation_contract(), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(f"wrote {CONTRACT_PATH}")


if __name__ == "__main__":
    main()
