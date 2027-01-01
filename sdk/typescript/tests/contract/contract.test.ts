import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";

import { ApiError, ContinuumClient } from "../../src/index.js";

interface Catalog {
  scenarios: Array<{
    id: string;
    steps: Array<{
      id?: string;
      token?: string;
      as?: string;
      call?: {
        method: string;
        args?: Record<string, unknown>;
      };
      raw?: {
        method: string;
        path: string;
        token?: string;
        body?: unknown;
        raw_body?: string;
      };
      expect: {
        status?: number;
        status_any?: number[];
        json?: string[];
        error_contains?: string;
      };
    }>;
  }>;
}

const CATALOG_URL = new URL(
  "../../../../sdk-contracts/scenarios.json",
  import.meta.url,
);
const catalog = JSON.parse(readFileSync(CATALOG_URL, "utf8")) as Catalog;

const TOKEN_ENVS: Record<string, string> = {
  full: "SDK_API_TOKEN",
  read: "SDK_API_READ_TOKEN",
  scoped: "SDK_API_SCOPED_TOKEN",
};

const REQUIRED_ENV = [
  "SDK_API_BASE",
  "SDK_API_TOKEN",
  "SDK_API_READ_TOKEN",
  "SDK_API_SCOPED_TOKEN",
] as const;

const envReady = REQUIRED_ENV.every((name) => Boolean(process.env[name]));

const CREATED_METHODS = new Set(["startSession", "createCheckpoint"]);
const NO_CONTENT_METHODS = new Set(["deleteRelation"]);

const ID_METHODS = new Set(["getMemory", "acceptMemory", "activateMemory"]);

function lookup(path: string, variables: Record<string, unknown>): unknown {
  let current: unknown = variables;
  for (const part of path.split(".")) {
    if (typeof current !== "object" || current === null) {
      throw new Error(`unresolved template variable {{${path}}}`);
    }
    current = (current as Record<string, unknown>)[part];
  }
  return current;
}

function literal(value: unknown): string {
  if (typeof value === "string") return value;
  if (typeof value === "boolean") return value ? "true" : "false";
  if (value === null) return "null";
  return JSON.stringify(value);
}

function resolve(value: unknown, variables: Record<string, unknown>): unknown {
  if (typeof value === "string") {
    return value.replace(/\{\{([^}]+)\}\}/g, (_match, path: string) =>
      literal(lookup(path.trim(), variables)),
    );
  }
  if (Array.isArray(value)) return value.map((item) => resolve(item, variables));
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, resolve(item, variables)]),
    );
  }
  return value;
}

function substituteExpression(
  expression: string,
  variables: Record<string, unknown>,
): string {
  return expression.replace(/\{\{([^}]+)\}\}/g, (_match, path: string) =>
    literal(lookup(path.trim(), variables)),
  );
}

function toCamelKey(key: string): string {
  if (key === "superseded_by") return "supersededById";
  const parts = key.split("_");
  return parts
    .map((part, index) =>
      index === 0 ? part : part.charAt(0).toUpperCase() + part.slice(1),
    )
    .join("");
}

function toCamelMethod(method: string): string {
  const pascal = method
    .split("_")
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join("");
  return pascal.charAt(0).toLowerCase() + pascal.slice(1);
}

function camelArgs(
  args: Record<string, unknown>,
  variables: Record<string, unknown>,
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(args).map(([key, value]) => [
      toCamelKey(key),
      resolve(value, variables),
    ]),
  );
}

function normalize(result: unknown): unknown {
  if (result === undefined) return null;
  if (Array.isArray(result)) return result.map(normalize);
  if (result && typeof result === "object") {
    return Object.fromEntries(
      Object.entries(result as Record<string, unknown>).map(([key, value]) => [
        key,
        normalize(value),
      ]),
    );
  }
  return result;
}

function successStatus(method: string): number {
  if (NO_CONTENT_METHODS.has(method)) return 204;
  if (CREATED_METHODS.has(method)) return 201;
  return 200;
}

class ContractRunner {
  private readonly variables: Record<string, unknown> = {};
  private readonly sdkClients = new Map<string, ContinuumClient>();

  constructor(readonly scenario: Catalog["scenarios"][number]) {}

  private baseUrl(): string {
    return (process.env.SDK_API_BASE ?? "").replace(/\/+$/, "");
  }

  private tokenValue(name: string): string | null {
    if (name === "__NONE__") return null;
    const envName = TOKEN_ENVS[name];
    if (envName) return process.env[envName] ?? null;
    // Unknown names are literal bearer values (invalid-token probe).
    return name;
  }

  private headers(tokenName: string): Record<string, string> {
    const headers: Record<string, string> = {
      accept: "application/json",
      "content-type": "application/json",
    };
    const token = this.tokenValue(tokenName);
    if (token !== null) headers.authorization = `Bearer ${token}`;
    return headers;
  }

  private sdk(tokenName: string): ContinuumClient {
    let client = this.sdkClients.get(tokenName);
    if (!client) {
      client = new ContinuumClient({
        baseUrl: this.baseUrl(),
        token: this.tokenValue(tokenName) ?? "",
        timeout: 30_000,
      });
      this.sdkClients.set(tokenName, client);
    }
    return client;
  }

  private async bootstrap(): Promise<void> {
    const headers = this.headers("full");
    const orgResponse = await fetch(`${this.baseUrl()}/organizations`, {
      method: "POST",
      headers,
      body: JSON.stringify({ name: `contract-${this.scenario.id}` }),
    });
    assert.equal(orgResponse.status, 200, "create organization");
    const org = (await orgResponse.json()) as { id: string };

    const workspaceResponse = await fetch(`${this.baseUrl()}/workspaces`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        name: `contract-ws-${this.scenario.id}`,
        organization_id: org.id,
      }),
    });
    assert.equal(workspaceResponse.status, 200, "create workspace");
    const workspace = (await workspaceResponse.json()) as {
      id: string;
    };

    this.variables.org = org;
    this.variables.workspace = workspace;
  }

  private async runCall(
    step: Catalog["scenarios"][number]["steps"][number],
    label: string,
  ): Promise<{ status: number; body: unknown }> {
    const call = step.call!;
    const method = toCamelMethod(call.method);
    const args = camelArgs(call.args ?? {}, this.variables);
    const tokenName = step.token ?? "full";

    try {
      const client = this.sdk(tokenName);
      // Single-ID endpoints take a positional string; everything else takes an
      // input object. The catalog is language-neutral and uses API field names.
      const result = ID_METHODS.has(method)
        ? await (client as unknown as Record<string, unknown>)[
            method
          ](args.memoryId as string)
        : method === "listMemories"
          ? await client.listMemories()
          : await (
              client as unknown as Record<string, (input: unknown) => Promise<unknown>>
            )[method](args);

      return { status: successStatus(method), body: normalize(result) };
    } catch (error) {
      if (error instanceof ApiError) {
        return { status: error.status, body: { error: error.message } };
      }
      throw error;
    }
  }

  private async runRaw(
    step: Catalog["scenarios"][number]["steps"][number],
  ): Promise<{ status: number; body: unknown }> {
    const raw = step.raw!;
    const tokenName = raw.token ?? step.token ?? "full";
    const path = resolve(raw.path, this.variables) as string;

    let body: string | undefined;
    if (raw.raw_body !== undefined) {
      body = raw.raw_body;
    } else if (raw.body !== undefined) {
      body = JSON.stringify(resolve(raw.body, this.variables));
    }

    const response = await fetch(`${this.baseUrl()}${path}`, {
      method: raw.method,
      headers: this.headers(tokenName),
      body,
    });
    const text = await response.text();
    let parsed: unknown = text;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = { error: text };
      }
    } else {
      parsed = { error: text };
    }
    return { status: response.status, body: parsed };
  }

  private assert(
    step: Catalog["scenarios"][number]["steps"][number],
    result: { status: number; body: unknown },
    label: string,
  ): void {
    const expected = step.expect;
    if (expected.status_any) {
      assert.ok(
        expected.status_any.includes(result.status),
        `${label}: expected status in ${expected.status_any}, got ${result.status}; body: ${JSON.stringify(result.body)}`,
      );
    } else {
      assert.equal(
        result.status,
        expected.status,
        `${label}: expected status ${expected.status}, got ${result.status}; body: ${JSON.stringify(result.body)}`,
      );
    }

    for (const expression of expected.json ?? []) {
      const resolved = substituteExpression(expression, this.variables);
      const proc = spawnSync("jq", ["-e", resolved], {
        input: JSON.stringify(result.body),
        encoding: "utf8",
      });
      if (proc.status !== 0) {
        throw new Error(
          `${label}: jq expression failed: ${resolved}\n` +
            `stderr: ${proc.stderr}\n` +
            `body: ${JSON.stringify(result.body, null, 2)}`,
        );
      }
    }

    if (expected.error_contains !== undefined) {
      assert.match(
        String((result.body as { error?: unknown }).error ?? ""),
        expected.error_contains,
        `${label}: expected error to contain ${expected.error_contains}`,
      );
    }
  }

  async run(): Promise<string> {
    await this.bootstrap();
    for (const [index, step] of this.scenario.steps.entries()) {
      const label = `${this.scenario.id} step ${index + 1} (${step.id ?? "<unnamed>"})`;
      const result = step.call
        ? await this.runCall(step, label)
        : await this.runRaw(step);
      this.assert(step, result, label);
      if (step.as) this.variables[step.as] = result.body;
    }
    return this.scenario.id;
  }
}

for (const scenario of catalog.scenarios) {
  test(`contract: ${scenario.id}`, { skip: !envReady }, async (t) => {
    if (!envReady) {
      t.skip(
        "SDK_API_BASE/SDK_API_TOKEN(_READ/_SCOPED) unset; start the contract stack first",
      );
      return;
    }
    const runner = new ContractRunner(scenario);
    await runner.run();
  });
}