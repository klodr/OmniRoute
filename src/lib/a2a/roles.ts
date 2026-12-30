/**
 * A2A message roles → chat roles.
 *
 * A2A names the two sides of a conversation `user` and `agent` (0.3) or `ROLE_USER` and
 * `ROLE_AGENT` (1.0, the proto enum names). The skills hand a task's messages to
 * /v1/chat/completions, where the same two sides are `user` and `assistant`: an A2A name passed
 * through as it came is a role the model does not know, and the message is lost.
 */

/**
 * A2A role name → chat role. The role is caller-controlled, so the table is read through a
 * Map: a name such as "constructor" must never resolve to an Object.prototype member.
 */
const A2A_ROLE_TO_CHAT_ROLE: ReadonlyMap<string, string> = new Map(
  Object.entries({
    ROLE_USER: "user",
    ROLE_AGENT: "assistant",
    agent: "assistant",
    // The proto default: the sender did not say. An incoming message is the caller's.
    ROLE_UNSPECIFIED: "user",
  })
);

/**
 * The chat role of an incoming A2A message. A missing, empty or non-string role is the
 * caller's (`user`). A role that is not an A2A name (`system`, `assistant`, `tool`, …) is
 * returned unchanged: `messages[]` also takes chat messages as they are.
 */
export function normalizeA2ARole(role: unknown): string {
  if (typeof role !== "string" || !role.trim()) return "user";
  return A2A_ROLE_TO_CHAT_ROLE.get(role.trim()) ?? role;
}
