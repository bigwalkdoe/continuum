"""Contract tests for the Python SDK against the shared scenario catalog.

The catalog (``sdk-contracts/scenarios.json``) is the source of truth. Each
scenario runs against a real admin API with a fresh organization/workspace, so
state cannot leak between scenarios. SDK call steps use :class:`ContinuumClient`;
raw steps send literal HTTP requests for 401/403/404/400 probes. Raw steps may
name a catalog token or a literal bearer value (``__NONE__`` sends no header);
``{{vars}}`` resolve from earlier step responses, inserting strings verbatim and
JSON-encoding non-strings.

Run against the stack:

    scripts/sdk-contract-stack.sh up
    eval "$(scripts/sdk-contract-stack.sh env)"
    python -m pytest tests/contract -q
    scripts/sdk-contract-stack.sh down

The suite skips when the stack environment is absent.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

# Allow running the test straight from a checkout without installing the package.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from continuum_sdk import ApiError, ContinuumClient  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[4]
CATALOG_PATH = REPO_ROOT / "sdk-contracts" / "scenarios.json"

# Explicit list (in catalog order) so the parity check can verify every
# scenario ID appears here, and a missing scenario fails loudly.
SCENARIO_IDS = [
    "ingest-idempotent",
    "duplicate-create",
    "lifecycle-happy",
    "advanced-lifecycle",
    "merge",
    "invalid-transition",
    "relations",
    "session-checkpoint",
    "context",
    "sync",
    "not-found",
    "auth-missing-token",
    "insufficient-scope",
    "malformed-request",
]

_REQUIRED_ENV = (
    "SDK_API_BASE",
    "SDK_API_TOKEN",
    "SDK_API_READ_TOKEN",
    "SDK_API_SCOPED_TOKEN",
)

pytestmark = pytest.mark.skipif(
    any(not os.environ.get(name) for name in _REQUIRED_ENV),
    reason="SDK_API_BASE/SDK_API_TOKEN(_READ/_SCOPED) unset; start the contract stack first",
)

_VAR_RE = re.compile(r"\{\{([^}]+)\}\}")


def _literal(value: Any) -> str:
    """Render a variable value for JSON/template substitution.

    Strings are inserted verbatim (they are already JSON string values when
    placed inside a JSON document); non-strings are JSON-encoded so numbers,
    booleans, and nulls keep their types.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "null"
    return json.dumps(value, separators=(",", ":"))

_CREATED_METHODS = {"start_session", "create_checkpoint"}
_NO_CONTENT_METHODS = {"delete_relation"}


def _load_catalog() -> dict[str, Any]:
    return json.loads(CATALOG_PATH.read_text(encoding="utf-8"))


def _lookup(path: str, variables: dict[str, Any]) -> Any:
    current: Any = variables
    for part in path.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            raise AssertionError(f"unresolved template variable {{{{{path}}}}}")
    return current


def _resolve(value: Any, variables: dict[str, Any]) -> Any:
    """Recursively resolve {{dotted.path}} templates in a JSON value."""
    if isinstance(value, str):
        def replace(match: re.Match[str]) -> str:
            return _literal(_lookup(match.group(1).strip(), variables))
        return _VAR_RE.sub(replace, value)
    if isinstance(value, dict):
        return {key: _resolve(item, variables) for key, item in value.items()}
    if isinstance(value, list):
        return [_resolve(item, variables) for item in value]
    return value


def _substitute_expression(expression: str, variables: dict[str, Any]) -> str:
    def replace(match: re.Match[str]) -> str:
        return _literal(_lookup(match.group(1).strip(), variables))
    return _VAR_RE.sub(replace, expression)


def _normalize(method: str, result: Any) -> Any:
    """Normalize SDK results to their API JSON shape for jq assertions."""
    if result is None:
        return None
    if isinstance(result, list):
        return [_normalize(method, item) for item in result]
    if dataclasses.is_dataclass(result) and not isinstance(result, type):
        return dataclasses.asdict(result)
    return result


def _success_status(method: str) -> int:
    if method in _NO_CONTENT_METHODS:
        return 204
    if method in _CREATED_METHODS:
        return 201
    return 200


def _jq(expression: str, body: Any, label: str) -> None:
    proc = subprocess.run(
        ["jq", "-e", expression],
        input=json.dumps(body, separators=(",", ":")),
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise AssertionError(
            f"{label}: jq expression failed: {expression}\n"
            f"stderr: {proc.stderr.strip()}\n"
            f"body: {json.dumps(body, indent=2, sort_keys=True)}"
        )


class ContractRunner:
    def __init__(self, catalog: dict[str, Any], scenario_id: str) -> None:
        self.catalog = catalog
        self.scenario = next(
            (item for item in catalog["scenarios"] if item["id"] == scenario_id),
            None,
        )
        if self.scenario is None:
            raise AssertionError(f"scenario {scenario_id!r} not found in catalog")
        self.base_url = os.environ["SDK_API_BASE"].rstrip("/")
        self.token_envs = {
            name: spec["env"] for name, spec in catalog["tokens"].items()
        }
        self._http: dict[str, httpx.Client] = {}
        self._sdk: dict[str, ContinuumClient] = {}
        self.variables: dict[str, Any] = {}

    def _token(self, name: str) -> str:
        if name == "__NONE__":
            raise AssertionError("__NONE__ must not be used as an authenticated token")
        try:
            env_name = self.token_envs[name]
        except KeyError:
            # Unknown token names are literal bearer values (used for the
            # invalid-token 401 probe); catalog token names resolve via env.
            return name
        value = os.environ.get(env_name)
        if not value:
            raise AssertionError(f"environment variable {env_name} is not set")
        return value

    def _http_client(self, token_name: str) -> httpx.Client:
        if token_name not in self._http:
            headers: dict[str, str] = {}
            if token_name != "__NONE__":
                headers["Authorization"] = f"Bearer {self._token(token_name)}"
            self._http[token_name] = httpx.Client(
                base_url=self.base_url + "/",
                headers=headers,
                timeout=30.0,
            )
        return self._http[token_name]

    def _sdk_client(self, token_name: str) -> ContinuumClient:
        if token_name not in self._sdk:
            self._sdk[token_name] = ContinuumClient(
                self.base_url,
                token=self._token(token_name),
                timeout=30.0,
            )
        return self._sdk[token_name]

    def _bootstrap(self) -> None:
        """Create a fresh organization/workspace for scenario isolation."""
        http = self._http_client("full")
        org_response = http.post(
            "/organizations",
            json={"name": f"contract-{self.scenario['id']}"},
        )
        org_response.raise_for_status()
        org = org_response.json()

        workspace_response = http.post(
            "/workspaces",
            json={
                "name": f"contract-ws-{self.scenario['id']}",
                "organization_id": org["id"],
            },
        )
        workspace_response.raise_for_status()
        workspace = workspace_response.json()

        self.variables = {"org": org, "workspace": workspace}

    def _run_call(self, step: dict[str, Any], label: str) -> tuple[int, Any]:
        call = step["call"]
        method = call["method"]
        token_name = step.get("token", "full")
        args = _resolve(call.get("args", {}), self.variables)
        client = self._sdk_client(token_name)
        try:
            result = getattr(client, method)(**args)
        except ApiError as exc:
            # The API error body is normalized to its documented {"error": ...}
            # shape so catalog expressions can assert on the message.
            return exc.status, {"error": exc.message}
        return _success_status(method), _normalize(method, result)

    def _run_raw(self, step: dict[str, Any], label: str) -> tuple[int, Any]:
        raw = step["raw"]
        method = raw["method"]
        path = _resolve(raw["path"], self.variables)
        token_name = raw.get("token") or step.get("token") or "full"
        headers = {"content-type": "application/json"}
        if "raw_body" in raw:
            # Literal bytes for syntactically invalid JSON; not templated.
            data: str | None = raw["raw_body"]
        elif "body" in raw:
            data = json.dumps(_resolve(raw["body"], self.variables))
        else:
            data = None
        response = self._http_client(token_name).request(
            method, path, headers=headers, data=data
        )
        try:
            body = response.json()
        except ValueError:
            body = {"error": response.text}
        return response.status_code, body

    def _assert(
        self,
        step: dict[str, Any],
        status: int,
        body: Any,
        label: str,
    ) -> None:
        expected = step.get("expect", {})
        if "status_any" in expected:
            assert status in expected["status_any"], (
                f"{label}: expected status in {expected['status_any']}, got {status}; "
                f"body: {json.dumps(body, indent=2, sort_keys=True)}"
            )
        else:
            assert status == expected.get("status"), (
                f"{label}: expected status {expected.get('status')}, got {status}; "
                f"body: {json.dumps(body, indent=2, sort_keys=True)}"
            )

        for expression in expected.get("json", []):
            resolved = _substitute_expression(expression, self.variables)
            _jq(resolved, body, label)

        if "error_contains" in expected:
            assert expected["error_contains"] in str(body.get("error", "")), (
                f"{label}: expected error to contain {expected['error_contains']!r}; "
                f"body: {json.dumps(body, indent=2, sort_keys=True)}"
            )

    def run(self) -> str:
        self._bootstrap()
        label_prefix = self.scenario["id"]
        for index, step in enumerate(self.scenario["steps"], start=1):
            label = f"{label_prefix} step {index} ({step.get('id', '<unnamed>')})"
            if "call" in step:
                status, body = self._run_call(step, label)
            elif "raw" in step:
                status, body = self._run_raw(step, label)
            else:
                raise AssertionError(f"{label}: step needs 'call' or 'raw'")
            self._assert(step, status, body, label)
            if "as" in step:
                self.variables[step["as"]] = body
        return self.scenario["id"]


@pytest.mark.parametrize("scenario_id", SCENARIO_IDS)
def test_contract_scenario(scenario_id: str) -> None:
    catalog = _load_catalog()
    runner = ContractRunner(catalog, scenario_id)
    runner.run()


def test_catalog_ids_match_parametrization() -> None:
    catalog = _load_catalog()
    catalog_ids = [item["id"] for item in catalog["scenarios"]]
    assert catalog_ids == SCENARIO_IDS, (
        "SCENARIO_IDS must match the catalog order/content; "
        "update both when adding a scenario"
    )