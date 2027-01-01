#!/usr/bin/env node
/**
 * Minimal agent loop against a local Continuum stack (TypeScript).
 *
 * Creates a personal workspace, ingests and promotes a memory, links it to a
 * second memory with a relation, records a session checkpoint, compiles a
 * context package, and acknowledges the sync outbox. Exits 0 on success.
 *
 * Configuration: CONTINUUM_API_URL / CONTINUUM_API_TOKEN (or the SDK_API_*
 * variables used by the contract harness). No automatic retries are performed.
 *
 * Run from the SDK root with local sources:
 *   npx tsx examples/agent.ts
 * Or install the package and run it against a deployed API.
 */

import { randomUUID } from "node:crypto";

import {
  ApiError,
  ContinuumClient,
} from "../src/index.js";

function config(): { baseUrl: string; token: string } {
  const baseUrl =
    process.env.CONTINUUM_API_URL ?? process.env.SDK_API_BASE;
  const token = process.env.CONTINUUM_API_TOKEN ?? process.env.SDK_API_TOKEN;
  if (!baseUrl || !token) {
    console.error(
      "Set CONTINUUM_API_URL and CONTINUUM_API_TOKEN " +
        "(or SDK_API_BASE / SDK_API_TOKEN) first.",
    );
    process.exit(2);
  }
  return { baseUrl: baseUrl.replace(/\/+$/, ""), token };
}

async function main(): Promise<void> {
  const { baseUrl, token } = config();
  const nodeId = "00000000-0000-4000-8000-0000000000aa";

  const client = new ContinuumClient({ baseUrl, token });

  const workspace = await client.createWorkspace({
    name: `agent-demo-${randomUUID()}`,
  });
  console.log(`workspace: ${workspace.id}`);

  const first = await client.ingest({
    workspaceId: workspace.id,
    memoryType: "note",
    title: "task output",
    content: "the agent produced this result",
  });
  console.log(
    `ingested: ${first.memory.id} (idempotent=${first.idempotent})`,
  );

  const accepted = await client.acceptMemory(first.memory.id);
  const verified = await client.verifyMemory({
    memoryId: accepted.id,
    verified: true,
    force: true,
  });
  const active = await client.activateMemory(verified.id);
  console.log(`lifecycle: ${active.lifecycle_status}`);

  const second = await client.createMemory({
    workspaceId: workspace.id,
    memoryType: "note",
    title: "supporting context",
    content: "supporting evidence for the result",
  });
  const relation = await client.createRelation({
    workspaceId: workspace.id,
    sourceMemoryId: second.id,
    targetMemoryId: first.memory.id,
    relationType: "SUPPORTS",
    confidence: 0.8,
  });
  console.log(`relation: ${relation.id} (${relation.relation_type})`);

  const session = await client.startSession({
    workspaceId: workspace.id,
    objective: "complete the task",
  });
  await client.createCheckpoint({
    sessionId: session.id,
    summary: "task complete",
    projectState: { step: "final" },
    taskState: { phase: "done" },
    sourceEventCursor: 1,
  });
  const latest = await client.latestCheckpoint({ sessionId: session.id });
  console.log(
    `checkpoint: ${latest.id} ` +
      `(sequence=${latest.sequence_number}, cursor=${latest.source_event_cursor})`,
  );
  await client.endSession({ sessionId: session.id });

  const compiled = await client.compileContext({
    workspaceId: workspace.id,
    taskDescription: "complete the task",
    tokenBudget: 2000,
  });
  console.log(
    `context: ${compiled.package.id} with ${compiled.items.length} items ` +
      `(budget_exceeded=${compiled.budget_exceeded})`,
  );

  const entries = await client.listSyncOutbox({
    workspaceId: workspace.id,
    limit: 100,
  });
  if (entries.length > 0) {
    const cursor = await client.ackSync({
      nodeId,
      workspaceId: workspace.id,
      sequenceNumber: Math.max(...entries.map((entry) => entry.sequence_number)),
    });
    console.log(
      `sync: acked through ${cursor.last_acknowledged_sequence} ` +
        `(${entries.length} outbox entries)`,
    );
  } else {
    console.log("sync: no outbox entries");
  }

  console.log(`packages: ${(await client.listContextPackages({ workspaceId: workspace.id })).length}`);
  console.log(`memories: ${(await client.listMemories()).length}`);
}

void main().catch((error: unknown) => {
  if (error instanceof ApiError) {
    console.error(`API error ${error.status}: ${error.message}`);
    if (error.body) console.error(error.body);
    process.exitCode = 1;
    return;
  }
  console.error(error);
  process.exitCode = 1;
});