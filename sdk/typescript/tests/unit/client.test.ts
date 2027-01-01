import test from "node:test";
import assert from "node:assert/strict";

import {
  ApiError,
  ConfigurationError,
  ContinuumClient,
  TransportError,
} from "../../src/index.js";

function jsonResponse(
  status: number,
  body: unknown,
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function emptyResponse(status: number): Response {
  return new Response(null, { status });
}

function toRequest(
  input: RequestInfo | URL,
  init?: RequestInit,
): Request {
  return input instanceof Request ? input : new Request(input, init);
}

test("configuration requires a base URL and token", () => {
  assert.throws(
    () => new ContinuumClient({ token: "t" }),
    ConfigurationError,
  );
  assert.throws(
    () => new ContinuumClient({ baseUrl: "http://localhost" }),
    ConfigurationError,
  );
  assert.throws(
    () =>
      new ContinuumClient({
        baseUrl: "http://localhost",
        token: "t",
        timeout: 0,
      }),
    ConfigurationError,
  );
});

test("createMemory posts the documented body and returns the memory", async () => {
  let captured: Request | undefined;
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    captured = toRequest(input, init);
    return jsonResponse(200, {
      id: "m1",
      workspace_id: "w1",
      project_id: null,
      memory_type: "note",
      title: "hello",
      content: "world",
      lifecycle_status: "candidate",
      verification_status: "unverified",
      authority: "admin_api",
      critical: false,
      critical_review_at: null,
      critical_expires_at: null,
      created_at: "2027-01-01T00:00:00Z",
    });
  }) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  const memory = await client.createMemory({
    workspaceId: "w1",
    memoryType: "note",
    title: "hello",
    content: "world",
  });

  assert.equal(memory.id, "m1");
  assert.equal(captured?.method, "POST");
  assert.equal(captured?.url, "http://api.test/memories");
  assert.equal(captured?.headers.get("authorization"), "Bearer tok");
  assert.deepEqual(JSON.parse(await captured!.text()), {
    workspace_id: "w1",
    memory_type: "note",
    title: "hello",
    content: "world",
  });
});

test("ingest includes an optional source_ref", async () => {
  let captured: Request | undefined;
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    captured = toRequest(input, init);
    return jsonResponse(200, {
      memory: {
        id: "m1",
        workspace_id: "w1",
        project_id: null,
        memory_type: "note",
        title: "t",
        content: "c",
        lifecycle_status: "candidate",
        verification_status: "unverified",
        authority: "ingest_api",
        critical: false,
        critical_review_at: null,
        critical_expires_at: null,
        created_at: "2027-01-01T00:00:00Z",
      },
      idempotent: false,
      source_event_id: "e1",
    });
  }) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  const result = await client.ingest({
    workspaceId: "w1",
    memoryType: "note",
    title: "t",
    content: "c",
    sourceRef: "src-1",
  });

  assert.equal(result.idempotent, false);
  assert.equal(result.source_event_id, "e1");
  assert.deepEqual(JSON.parse(await captured!.text()), {
    workspace_id: "w1",
    memory_type: "note",
    title: "t",
    content: "c",
    source_ref: "src-1",
  });
});

test("API errors expose status, message, and raw body", async () => {
  const fetchImpl = (async () =>
    jsonResponse(403, {
      error: "insufficient capability: write required",
    })) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  await assert.rejects(
    client.createMemory({
      workspaceId: "w1",
      memoryType: "note",
      title: "t",
      content: "c",
    }),
    (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.status, 403);
      assert.equal(error.message, "insufficient capability: write required");
      assert.match(error.body ?? "", /insufficient capability/);
      return true;
    },
  );
});

test("204 responses resolve to undefined", async () => {
  const fetchImpl = (async () => emptyResponse(204)) as unknown as typeof fetch;
  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  const result = await client.deleteRelation({ relationId: "r1" });
  assert.equal(result, undefined);
});

test("listMemories calls /memories without a workspace filter", async () => {
  let captured: Request | undefined;
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    captured = toRequest(input, init);
    return jsonResponse(200, []);
  }) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test/",
    token: "tok",
    fetch: fetchImpl,
  });
  const memories = await client.listMemories();

  assert.deepEqual(memories, []);
  assert.equal(captured?.url, "http://api.test/memories");
  assert.equal(captured?.method, "GET");
});

test("listRelations includes the workspace filter only when provided", async () => {
  const urls: string[] = [];
  const fetchImpl = (async (input: RequestInfo | URL) => {
    urls.push(typeof input === "string" ? input : input.toString());
    return jsonResponse(200, []);
  }) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  await client.listRelations({ workspaceId: "w1" });
  await client.listRelations({});

  assert.equal(urls[0], "http://api.test/relations?workspace_id=w1");
  assert.equal(urls[1], "http://api.test/relations");
});

test("listSyncOutbox sends after_seq only when provided", async () => {
  const urls: string[] = [];
  const fetchImpl = (async (input: RequestInfo | URL) => {
    urls.push(typeof input === "string" ? input : input.toString());
    return jsonResponse(200, []);
  }) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  await client.listSyncOutbox({ workspaceId: "w1" });
  await client.listSyncOutbox({ workspaceId: "w1", afterSeq: 7 });

  assert.equal(urls[0], "http://api.test/sync/outbox?workspace_id=w1&limit=100");
  assert.equal(urls[1], "http://api.test/sync/outbox?workspace_id=w1&limit=100&after_seq=7");
});

test("transport failures become TransportError", async () => {
  const fetchImpl = (async () => {
    throw new Error("socket closed");
  }) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  await assert.rejects(
    client.listMemories(),
    (error: unknown) => {
      assert.ok(error instanceof TransportError);
      assert.match(error.message, /transport failure/);
      return true;
    },
  );
});

test("non-JSON error bodies are still surfaced", async () => {
  const fetchImpl = (async () =>
    new Response("upstream exploded", {
      status: 502,
      headers: { "content-type": "text/plain" },
    })) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    fetch: fetchImpl,
  });
  await assert.rejects(
    client.listMemories(),
    (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.status, 502);
      assert.equal(error.message, "upstream exploded");
      return true;
    },
  );
});

test("timeouts become TransportError", async () => {
  const fetchImpl = ((_input: RequestInfo | URL, init?: RequestInit) =>
    new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener("abort", () => {
        reject(new DOMException("aborted", "AbortError"));
      });
    })) as unknown as typeof fetch;

  const client = new ContinuumClient({
    baseUrl: "http://api.test",
    token: "tok",
    timeout: 10,
    fetch: fetchImpl,
  });
  await assert.rejects(
    client.listMemories(),
    (error: unknown) => {
      assert.ok(error instanceof TransportError);
      assert.match(error.message, /timed out/);
      return true;
    },
  );
});