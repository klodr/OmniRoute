/**
 * A2A names the two sides of a conversation `user` and `agent` (0.3) or `ROLE_USER` and
 * `ROLE_AGENT` (1.0, the proto enum names). The route copied the role of an incoming message as
 * it came, and `smart-routing` hands the messages to /v1/chat/completions, where the roles are
 * `user` and `assistant`. A 1.0 client's `ROLE_USER` message therefore reached the model under a
 * role it does not know and its text was lost; the memory recall, which looks for the last
 * `user` message, never found it either.
 */
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { NextRequest } from "next/server";

const TEST_DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), "omniroute-a2a-role-"));
process.env.DATA_DIR = TEST_DATA_DIR;
delete process.env.OMNIROUTE_API_KEY;
// The memory recall is not under test; keep it from reaching a memory backend.
process.env.OMNIROUTE_A2A_MEMORY_HITS = "0";

const CAPTURING_SKILL = "test-role-capturing";

type ChatMessage = { role: string; content: string };
let seenMessages: ChatMessage[] | undefined;

const core = await import("../../src/lib/db/core.ts");
const settingsDb = await import("../../src/lib/db/settings.ts");
const taskExecution = await import("../../src/lib/a2a/taskExecution.ts");
// The route copies the handler table into a Map when it loads, so register the test skill
// before importing it.
taskExecution.A2A_SKILL_HANDLERS[CAPTURING_SKILL] = async (task) => {
  seenMessages = task.input.messages;
  return { artifacts: [{ type: "text", content: "ok" }], metadata: {} };
};
const a2aRoute = await import("../../src/app/a2a/route.ts");
const { getTaskManager } = await import("../../src/lib/a2a/taskManager.ts");

function post(method: string, params: Record<string, unknown>): Promise<Response> {
  return a2aRoute.POST(
    new Request("http://localhost/a2a", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }) as unknown as NextRequest
  );
}

/** Runs the capturing skill through `method` and returns the messages the skill received. */
async function messagesSeenBySkill(
  method: string,
  params: Record<string, unknown>
): Promise<ChatMessage[]> {
  seenMessages = undefined;
  const res = await post(method, { skill: CAPTURING_SKILL, ...params });
  // Read the whole reply: a stream only runs its skill while it is consumed.
  const text = await res.text();
  assert.ok(seenMessages, `the skill ran: ${text}`);
  return seenMessages;
}

test.before(async () => {
  await settingsDb.updateSettings({ a2aEnabled: true });
});

test.after(() => {
  delete taskExecution.A2A_SKILL_HANDLERS[CAPTURING_SKILL];
  getTaskManager().destroy();
  core.resetDbInstance();
  fs.rmSync(TEST_DATA_DIR, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
});

for (const method of ["SendMessage", "SendStreamingMessage", "message/send", "message/stream"]) {
  test(`${method}: a 1.0 message with role ROLE_USER reaches the skill as a user message`, async () => {
    const messages = await messagesSeenBySkill(method, {
      message: { messageId: "m1", role: "ROLE_USER", parts: [{ text: "What is 2 + 2?" }] },
    });
    assert.deepEqual(messages, [{ role: "user", content: "What is 2 + 2?" }]);
  });
}

test("message/send: a 0.3 message with role agent reaches the skill as an assistant message", async () => {
  const messages = await messagesSeenBySkill("message/send", {
    message: {
      kind: "message",
      messageId: "m1",
      role: "agent",
      parts: [{ kind: "text", text: "4" }],
    },
  });
  assert.deepEqual(messages, [{ role: "assistant", content: "4" }]);
});

test("messages[]: A2A roles are mapped, chat roles are kept", async () => {
  const messages = await messagesSeenBySkill("SendMessage", {
    messages: [
      { role: "system", content: "be brief" },
      { role: "ROLE_USER", content: "What is 2 + 2?" },
      { role: "ROLE_AGENT", content: "4" },
      { role: "user", content: "and 3 + 3?" },
      { role: "agent", content: "6" },
      { role: "assistant", content: "anything else?" },
      // No role, an empty one, a non-string or the proto default: the message is the caller's.
      { content: "no" },
      { role: "   ", content: "blank" },
      { role: 42, content: "number" },
      { role: "ROLE_UNSPECIFIED", content: "unspecified" },
      { role: "tool", content: "kept" },
      // Not an A2A name, and not an Object.prototype member read as a role either.
      { role: "constructor", content: "kept too" },
    ],
  });
  assert.deepEqual(messages, [
    { role: "system", content: "be brief" },
    { role: "user", content: "What is 2 + 2?" },
    { role: "assistant", content: "4" },
    { role: "user", content: "and 3 + 3?" },
    { role: "assistant", content: "6" },
    { role: "assistant", content: "anything else?" },
    { role: "user", content: "no" },
    { role: "user", content: "blank" },
    { role: "user", content: "number" },
    { role: "user", content: "unspecified" },
    { role: "tool", content: "kept" },
    { role: "constructor", content: "kept too" },
  ]);
});

test("smart-routing: a ROLE_USER message is sent to /v1/chat/completions with role user", async () => {
  const originalFetch = globalThis.fetch;
  const sentBodies: Array<{ messages?: ChatMessage[] }> = [];
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    sentBodies.push(JSON.parse(String(init?.body)));
    return Response.json({ choices: [{ message: { content: "4" } }], model: "m", provider: "p" });
  }) as typeof globalThis.fetch;

  try {
    const res = await post("SendMessage", {
      message: { messageId: "m1", role: "ROLE_USER", parts: [{ text: "What is 2 + 2?" }] },
    });
    const body = (await res.json()) as {
      error?: unknown;
      result?: { task?: { status?: { state?: string } } };
    };
    assert.equal(body.error, undefined, JSON.stringify(body));
    assert.equal(body.result?.task?.status?.state, "TASK_STATE_COMPLETED");
  } finally {
    globalThis.fetch = originalFetch;
  }

  assert.equal(sentBodies.length, 1, "smart-routing made one upstream call");
  assert.deepEqual(sentBodies[0].messages, [{ role: "user", content: "What is 2 + 2?" }]);
});
