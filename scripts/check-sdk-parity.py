#!/usr/bin/env python3
"""Verify the shared contract catalog is fully covered by every SDK suite.

The catalog (``sdk-contracts/scenarios.json``) is the source of truth. The
Python suite lists its scenario IDs explicitly, so this script compares that
list to the catalog exactly (order included). The TypeScript and Go suites read
the catalog at runtime and build one test/subtest per scenario; this script
checks that wiring so a new catalog scenario cannot silently slip through.

Exit status: 0 when parity holds, 1 when a check fails.
"""

from __future__ import annotations

import ast
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG_PATH = ROOT / "sdk-contracts" / "scenarios.json"
PYTHON_TEST = ROOT / "sdk/python/tests/contract/test_contract.py"
TYPESCRIPT_TEST = ROOT / "sdk/typescript/tests/contract/contract.test.ts"
GO_TEST = ROOT / "sdk/go/tests/contract/contract_test.go"

PROBLEMS: list[str] = []


def fail(message: str) -> None:
    PROBLEMS.append(message)


def load_catalog_ids() -> list[str]:
    try:
        data = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        fail(f"cannot read catalog {CATALOG_PATH.relative_to(ROOT)}: {exc}")
        return []
    scenarios = data.get("scenarios")
    if not isinstance(scenarios, list) or not scenarios:
        fail("catalog has no scenarios")
        return []
    ids = [scenario.get("id") for scenario in scenarios]
    if not all(isinstance(scenario_id, str) and scenario_id for scenario_id in ids):
        fail("catalog contains a scenario without a non-empty string id")
        return []
    duplicates = sorted({scenario_id for scenario_id in ids if ids.count(scenario_id) > 1})
    if duplicates:
        fail(f"catalog has duplicate scenario ids: {duplicates}")
    return ids


def python_ids() -> list[str] | None:
    try:
        tree = ast.parse(PYTHON_TEST.read_text(encoding="utf-8"))
    except (OSError, SyntaxError) as exc:
        fail(f"cannot parse {PYTHON_TEST.relative_to(ROOT)}: {exc}")
        return None
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(target, ast.Name) and target.id == "SCENARIO_IDS"
            for target in node.targets
        ):
            continue
        if not isinstance(node.value, ast.List):
            fail("SCENARIO_IDS is not a list")
            return None
        ids = [
            element.value
            for element in node.value.elts
            if isinstance(element, ast.Constant) and isinstance(element.value, str)
        ]
        if len(ids) != len(node.value.elts):
            fail("SCENARIO_IDS contains a non-string entry")
            return None
        return ids
    fail(f"{PYTHON_TEST.relative_to(ROOT)} does not define SCENARIO_IDS")
    return None


def check_typescript(ids: list[str]) -> None:
    try:
        text = TYPESCRIPT_TEST.read_text(encoding="utf-8")
    except OSError as exc:
        fail(f"cannot read {TYPESCRIPT_TEST.relative_to(ROOT)}: {exc}")
        return
    if "sdk-contracts/scenarios.json" not in text:
        fail("TypeScript suite does not read the shared catalog")
    if not re.search(r"for \(const scenario of catalog\.scenarios\)", text):
        fail("TypeScript suite does not iterate catalog.scenarios")
    if "contract: ${scenario.id}" not in text:
        fail("TypeScript suite does not build one test per catalog scenario id")
    print(f"typescript: catalog-driven suite ({len(ids)} scenarios via loop)")


def check_go(ids: list[str]) -> None:
    try:
        text = GO_TEST.read_text(encoding="utf-8")
    except OSError as exc:
        fail(f"cannot read {GO_TEST.relative_to(ROOT)}: {exc}")
        return
    if "sdk-contracts/scenarios.json" not in text:
        fail("Go suite does not read the shared catalog")
    if not re.search(r"for _, sc := range cat\.Scenarios", text):
        fail("Go suite does not iterate cat.Scenarios")
    if "t.Run(sc.ID" not in text:
        fail("Go suite does not build one subtest per catalog scenario id")
    print(f"go: catalog-driven suite ({len(ids)} scenarios via loop)")


def main() -> int:
    ids = load_catalog_ids()
    if not ids:
        print("FAIL: catalog unavailable or empty", file=sys.stderr)
        return 1

    print(f"catalog: {len(ids)} scenarios")

    py_ids = python_ids()
    if py_ids is not None:
        if py_ids == ids:
            print(f"python: {len(py_ids)}/{len(ids)} ids match catalog (order included)")
        else:
            missing = [scenario_id for scenario_id in ids if scenario_id not in py_ids]
            extra = [scenario_id for scenario_id in py_ids if scenario_id not in ids]
            fail(
                "Python SCENARIO_IDS does not match the catalog"
                + (f"; missing={missing}" if missing else "")
                + (f"; extra={extra}" if extra else "")
            )

    check_typescript(ids)
    check_go(ids)

    if PROBLEMS:
        for problem in PROBLEMS:
            print(f"FAIL: {problem}", file=sys.stderr)
        return 1

    print("OK: SDK contract parity holds")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())