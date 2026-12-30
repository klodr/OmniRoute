/**
 * `message/stream` and its A2A 1.0 name `SendStreamingMessage` answer with Server-Sent Events.
 * A2A makes every event a JSON-RPC 2.0 response: it repeats the `id` of the request and carries
 * the update in `result` (0.3 §7.2.1 `SendStreamingMessageResponse`, 1.0 §9.4.2). The route sent
 * `{ jsonrpc, method: "message/stream", params: { task, chunk | metadata } }` instead, with
 * neither `id` nor `result`, so a client that follows the specification rejected the first event
 * (@a2a-js/sdk: "JSON-RPC response ID mismatch in SSE event").
 *
 * `result` is written in the version the caller asked for: the 0.3 objects with their `kind`
 * for `message/stream`, a 1.0 `StreamResponse` for `SendStreamingMessage`.
 */
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { NextRequest } from "next/server";

const TEST_DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), "omniroute-a2a-stream-jsonrpc-"));
process.env.DATA_DIR = TEST_DATA_DIR;
delete process.env.OMNIROUTE_API_KEY;
// The memory recall is not under test; keep it from reaching a memory backend.
process.env.OMNIROUTE_A2A_MEMORY_HITS = "0";

const TWO_ARTIFACTS_SKILL = "test-stream-two-artifacts";
const THROWING_SKILL = "test-stream-throwing";
const RAW_ERROR = "boom /home/u/.omniroute/storage.sqlite\n    at f (/abs/a.ts:1:1)";
const SKILL_METADATA = { routing_explanation: "picked m" };

const core = await import("../../src/lib/db/core.ts");
const settingsDb = await import("../../src/lib/db/settings.ts");
const taskExecution = await import("../../src/lib/a2a/taskExecution.ts");
// The route copies the handler table into a Map when it loads, so register the test skills
// before importing it.
taskExecution.A2A_SKILL_HANDLERS[TWO_ARTIFACTS_SKILL] = async () => ({
  artifacts: [
    { type: "text", content: "first" },
    { type: "text", content: "second" },
  ],
  metadata: SKILL_METADATA,
});
taskExecution.A2A_SKILL_HANDLERS[THROWING_SKILL] = async () => {
  throw new Error(RAW_ERROR);
};
const a2aRoute = await import("../../src/app/a2a/route.ts");
const { getTaskManager } = await import("../../src/lib/a2a/taskManager.ts");

type JsonObject = Record<string, unknown>;

// The fields the stream uses, 0.3 and 1.0 together. All optional: the tests state which exist.
type Part = { kind?: string; text?: string; mediaType?: string };
type Status = {
  state?: string;
  message?: { kind?: string; role?: string; messageId?: string; parts?: Part[] };
};
type Update = {
  kind?: string;
  id?: string;
  taskId?: string;
  contextId?: string;
  status?: Status;
  artifact?: { artifactId?: string; parts?: Part[] };
  final?: boolean;
  metadata?: unknown;
};
/** A 1.0 StreamResponse: exactly one of its payloads is set. */
type StreamResponse = { task?: Update; artifactUpdate?: Update; statusUpdate?: Update };

/** Sends a streaming request and returns the JSON of every SSE `data:` line, in order. */
async function streamEvents(
  method: "message/stream" | "SendStreamingMessage",
  id: string | number,
  params: JsonObject
): Promise<JsonObject[]> {
  const res = await a2aRoute.POST(
    new Request("http://localhost/a2a", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id, method, params }),
    }) as unknown as NextRequest
  );
  assert.match(res.headers.get("content-type") ?? "", /text\/event-stream/);
  const raw = await res.text();
  const events = raw
    .split("\n")
    .filter((line) => line.startsWith("data: "))
    .map((line) => JSON.parse(line.slice("data: ".length)) as JsonObject);
  assert.ok(events.length > 0, `the stream carries events: ${raw}`);
  return events;
}

/** The checks a JSON-RPC client runs on an SSE event before it reads `result`. */
function assertJsonRpcResponses<Result>(events: JsonObject[], id: string | number): Result[] {
  return events.map((event) => {
    const text = JSON.stringify(event);
    assert.equal(event.jsonrpc, "2.0", text);
    assert.strictEqual(event.id, id, `the event repeats the request id: ${text}`);
    assert.equal(event.error, undefined, text);
    assert.ok(event.result && typeof event.result === "object", `the event has a result: ${text}`);
    assert.equal(event.method, undefined, `a response has no method: ${text}`);
    assert.equal(event.params, undefined, `a response has no params: ${text}`);
    return event.result as Result;
  });
}

function assertNonEmptyString(value: unknown, label: string): asserts value is string {
  assert.equal(typeof value, "string", label);
  assert.ok((value as string).length > 0, label);
}

const userMessages = { messages: [{ role: "user", content: "hi" }] };

test.before(async () => {
  await settingsDb.updateSettings({ a2aEnabled: true });
});

test.after(() => {
  delete taskExecution.A2A_SKILL_HANDLERS[TWO_ARTIFACTS_SKILL];
  delete taskExecution.A2A_SKILL_HANDLERS[THROWING_SKILL];
  getTaskManager().destroy();
  core.resetDbInstance();
  fs.rmSync(TEST_DATA_DIR, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
});

for (const method of ["message/stream", "SendStreamingMessage"] as const) {
  for (const id of [7, "req-7"]) {
    test(`${method}: every event is a JSON-RPC response to request ${JSON.stringify(id)}`, async () => {
      const events = await streamEvents(method, id, {
        skill: TWO_ARTIFACTS_SKILL,
        ...userMessages,
      });
      assertJsonRpcResponses(events, id);
    });
  }
}

test("message/stream: the 0.3 stream is a Task, its artifact updates, then a final status update", async () => {
  const events = await streamEvents("message/stream", 1, {
    skill: TWO_ARTIFACTS_SKILL,
    ...userMessages,
  });
  const results = assertJsonRpcResponses<Update>(events, 1);
  assert.deepEqual(
    results.map((r) => r.kind),
    ["task", "artifact-update", "artifact-update", "status-update"]
  );

  const [task, firstArtifact, secondArtifact, last] = results;
  assertNonEmptyString(task.id, "a Task has an id");
  assertNonEmptyString(task.contextId, "a 0.3 Task requires a contextId");
  assert.equal(task.status?.state, "working");

  for (const update of [firstArtifact, secondArtifact]) {
    assert.equal(update.taskId, task.id);
    assert.equal(update.contextId, task.contextId);
    assertNonEmptyString(update.artifact?.artifactId, "an artifact has an id");
  }
  assert.deepEqual(firstArtifact.artifact?.parts, [{ kind: "text", text: "first" }]);
  assert.deepEqual(secondArtifact.artifact?.parts, [{ kind: "text", text: "second" }]);
  assert.notEqual(firstArtifact.artifact?.artifactId, secondArtifact.artifact?.artifactId);

  assert.equal(last.taskId, task.id);
  assert.equal(last.contextId, task.contextId);
  assert.equal(last.status?.state, "completed");
  assert.equal(last.final, true, "the last 0.3 status update is marked final");
  assert.deepEqual(last.metadata, SKILL_METADATA);
});

test("SendStreamingMessage: the 1.0 stream is a StreamResponse per event", async () => {
  const events = await streamEvents("SendStreamingMessage", 1, {
    skill: TWO_ARTIFACTS_SKILL,
    ...userMessages,
  });
  const results = assertJsonRpcResponses<StreamResponse>(events, 1);
  assert.deepEqual(
    results.map((r) => Object.keys(r)),
    [["task"], ["artifactUpdate"], ["artifactUpdate"], ["statusUpdate"]],
    "each StreamResponse carries exactly one payload"
  );

  const task = results[0].task as Update;
  assertNonEmptyString(task.id, "a Task has an id");
  assertNonEmptyString(task.contextId, "a Task has a contextId");
  assert.equal(task.status?.state, "TASK_STATE_WORKING");
  assert.equal(task.kind, undefined, "1.0 objects carry no `kind`");

  const artifacts = results.slice(1, 3).map((r) => r.artifactUpdate as Update);
  for (const update of artifacts) {
    assert.equal(update.taskId, task.id);
    assert.equal(update.contextId, task.contextId);
    assert.equal(update.kind, undefined);
  }
  assert.deepEqual(artifacts[0].artifact?.parts, [{ text: "first", mediaType: "text/plain" }]);
  assert.deepEqual(artifacts[1].artifact?.parts, [{ text: "second", mediaType: "text/plain" }]);
  assert.notEqual(artifacts[0].artifact?.artifactId, artifacts[1].artifact?.artifactId);

  const last = results[3].statusUpdate as Update;
  assert.equal(last.taskId, task.id);
  assert.equal(last.contextId, task.contextId);
  assert.equal(last.status?.state, "TASK_STATE_COMPLETED");
  assert.equal(last.final, undefined, "1.0 has no `final`: the stream closes on a terminal state");
  assert.deepEqual(last.metadata, SKILL_METADATA);
});

test("message/stream: the contextId of the request message is the one of the stream", async () => {
  const events = await streamEvents("message/stream", 1, {
    skill: TWO_ARTIFACTS_SKILL,
    message: { messageId: "m1", role: "user", parts: [{ text: "hi" }], contextId: "ctx-42" },
  });
  const contextIds = assertJsonRpcResponses<Update>(events, 1).map((r) => r.contextId);
  assert.deepEqual([...new Set(contextIds)], ["ctx-42"]);
});

test("SendStreamingMessage: the contextId of the request message is the one of the stream", async () => {
  const events = await streamEvents("SendStreamingMessage", 1, {
    skill: TWO_ARTIFACTS_SKILL,
    message: { messageId: "m1", role: "ROLE_USER", parts: [{ text: "hi" }], contextId: "ctx-42" },
  });
  const contextIds = assertJsonRpcResponses<StreamResponse>(events, 1).map(
    (r) => (r.task ?? r.artifactUpdate ?? r.statusUpdate)?.contextId
  );
  assert.deepEqual([...new Set(contextIds)], ["ctx-42"]);
});

function assertNoLeak(text: unknown) {
  assertNonEmptyString(text, "the failure carries a message");
  assert.ok(!text.includes("/home/"), `the error leaks an absolute path: ${text}`);
  assert.ok(!text.includes("    at "), `the error leaks a stack frame: ${text}`);
}

test("message/stream: a failing skill ends the stream with a final `failed` status update", async () => {
  const events = await streamEvents("message/stream", "f", {
    skill: THROWING_SKILL,
    ...userMessages,
  });
  const results = assertJsonRpcResponses<Update>(events, "f");
  assert.deepEqual(
    results.map((r) => r.kind),
    ["task", "status-update"]
  );
  const last = results[1];
  assert.equal(last.status?.state, "failed");
  assert.equal(last.final, true);
  const message = last.status?.message;
  assert.equal(message?.kind, "message");
  assert.equal(message?.role, "agent");
  assertNonEmptyString(message?.messageId, "a Message has a messageId");
  assert.equal(message?.parts?.length, 1);
  assert.equal(message?.parts?.[0].kind, "text");
  assertNoLeak(message?.parts?.[0].text);
});

test("SendStreamingMessage: a failing skill ends the stream with TASK_STATE_FAILED", async () => {
  const events = await streamEvents("SendStreamingMessage", "f", {
    skill: THROWING_SKILL,
    ...userMessages,
  });
  const results = assertJsonRpcResponses<StreamResponse>(events, "f");
  assert.deepEqual(
    results.map((r) => Object.keys(r)),
    [["task"], ["statusUpdate"]]
  );
  const last = results[1].statusUpdate as Update;
  assert.equal(last.status?.state, "TASK_STATE_FAILED");
  const message = last.status?.message;
  assert.equal(message?.role, "ROLE_AGENT");
  assertNonEmptyString(message?.messageId, "a Message has a messageId");
  assert.equal(message?.parts?.length, 1);
  assertNoLeak(message?.parts?.[0].text);
});

for (const protocol of ["0.3", "1.0"] as const) {
  test(`a request aborted before the skill starts gets the Task, then a failed status (${protocol})`, async () => {
    const { createA2AStream } = await import("../../src/lib/a2a/streaming.ts");
    const tm = getTaskManager();
    const task = tm.createTask({ skill: TWO_ARTIFACTS_SKILL, ...userMessages });
    const aborted = new AbortController();
    aborted.abort();
    let skillRuns = 0;

    const stream = createA2AStream(
      task,
      async () => {
        skillRuns++;
        return { artifacts: [], metadata: {} };
      },
      { requestId: 3, protocol, contextId: "ctx-abort" },
      aborted.signal
    );
    // Reading to the end proves the stream closes once, without an error.
    const raw = await new Response(stream).text();
    const events = raw
      .split("\n")
      .filter((line) => line.startsWith("data: "))
      .map((line) => JSON.parse(line.slice("data: ".length)) as JsonObject);

    assert.equal(skillRuns, 0, "the skill of an aborted request never starts");
    if (protocol === "0.3") {
      const results = assertJsonRpcResponses<Update>(events, 3);
      assert.deepEqual(
        results.map((r) => r.kind),
        ["task", "status-update"]
      );
      assert.equal(results[1].status?.state, "failed");
      assert.equal(results[1].final, true);
      assert.equal(results[1].status?.message?.parts?.[0].text, "Cancelled");
    } else {
      const results = assertJsonRpcResponses<StreamResponse>(events, 3);
      assert.deepEqual(
        results.map((r) => Object.keys(r)),
        [["task"], ["statusUpdate"]]
      );
      assert.equal(results[1].statusUpdate?.status?.state, "TASK_STATE_FAILED");
      assert.equal(results[1].statusUpdate?.status?.message?.parts?.[0].text, "Cancelled");
    }
  });
}
