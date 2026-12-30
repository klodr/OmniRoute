/**
 * A2A SSE Streaming Support
 *
 * Provides SSE event formatting for A2A `message/stream` (0.3) and `SendStreamingMessage`
 * (1.0) responses. Every event is a JSON-RPC 2.0 response: it repeats the `id` of the request
 * and carries one update in `result`, written in the version the caller asked for.
 * Features: heartbeat (15s), artifact emission, final status event with metadata, cancellation.
 */

import { randomUUID } from "node:crypto";
import type { A2ATask } from "./taskManager";
import { sanitizeErrorMessage } from "@omniroute/open-sse/utils/error.ts";

/** `0.3` for `message/stream`, `1.0` for `SendStreamingMessage`. */
export type A2AStreamProtocol = "0.3" | "1.0";

/** What every event of one stream shares. */
export interface A2AStreamEnvelope {
  /** The JSON-RPC `id` of the request. A client drops an event that does not repeat it. */
  requestId: string | number | null;
  protocol: A2AStreamProtocol;
  /** Required on every Task and update event; the caller's, or one generated for the stream. */
  contextId: string;
}

/** One SSE event: a JSON-RPC success response whose `result` is the stream update. */
export interface SSEStreamEvent {
  jsonrpc: "2.0";
  id: string | number | null;
  result: Record<string, unknown>;
}

type StreamTaskState = "working" | "completed" | "failed";

/**
 * Format an SSE event line.
 */
export function formatSSE(event: SSEStreamEvent): string {
  return `data: ${JSON.stringify(event)}\n\n`;
}

function formatResult(envelope: A2AStreamEnvelope, result: Record<string, unknown>): string {
  return formatSSE({ jsonrpc: "2.0", id: envelope.requestId, result });
}

/** A TaskStatus: 0.3 names the state in lower case, 1.0 by its `TASK_STATE_*` enum name. */
function buildStatus(
  envelope: A2AStreamEnvelope,
  state: StreamTaskState,
  text?: string
): Record<string, unknown> {
  const v1 = envelope.protocol === "1.0";
  const status: Record<string, unknown> = {
    state: v1 ? `TASK_STATE_${state.toUpperCase()}` : state,
    timestamp: new Date().toISOString(),
  };
  if (text) {
    status.message = v1
      ? {
          messageId: randomUUID(),
          role: "ROLE_AGENT",
          parts: [{ text, mediaType: "text/plain" }],
        }
      : {
          kind: "message",
          messageId: randomUUID(),
          role: "agent",
          parts: [{ kind: "text", text }],
        };
  }
  return status;
}

/** A TaskStatusUpdateEvent. 0.3 marks the last one `final`; a 1.0 stream just closes. */
function createStatusEvent(
  envelope: A2AStreamEnvelope,
  taskId: string,
  status: Record<string, unknown>,
  final: boolean,
  metadata?: Record<string, unknown>
): string {
  const update: Record<string, unknown> = { taskId, contextId: envelope.contextId, status };
  if (metadata) update.metadata = metadata;
  if (envelope.protocol === "1.0") return formatResult(envelope, { statusUpdate: update });
  return formatResult(envelope, { kind: "status-update", ...update, final });
}

/**
 * Create the first event of a stream: the Task, in the `working` state.
 */
export function createTaskEvent(envelope: A2AStreamEnvelope, taskId: string): string {
  const task = {
    id: taskId,
    contextId: envelope.contextId,
    status: buildStatus(envelope, "working"),
  };
  if (envelope.protocol === "1.0") return formatResult(envelope, { task });
  return formatResult(envelope, { kind: "task", ...task });
}

/**
 * Create a chunk event for streaming text content: one artifact of the task. `index` is the
 * position of the artifact in the skill result; it makes the artifact id unique in the task.
 */
export function createChunkEvent(
  envelope: A2AStreamEnvelope,
  taskId: string,
  content: string,
  index: number
): string {
  const v1 = envelope.protocol === "1.0";
  const update = {
    taskId,
    contextId: envelope.contextId,
    artifact: {
      artifactId: `artifact-${index}`,
      parts: [v1 ? { text: content, mediaType: "text/plain" } : { kind: "text", text: content }],
    },
    lastChunk: true,
  };
  if (v1) return formatResult(envelope, { artifactUpdate: update });
  return formatResult(envelope, { kind: "artifact-update", ...update });
}

/**
 * Create the final completion event with metadata.
 */
export function createCompletionEvent(
  envelope: A2AStreamEnvelope,
  taskId: string,
  metadata: Record<string, unknown>
): string {
  return createStatusEvent(envelope, taskId, buildStatus(envelope, "completed"), true, metadata);
}

/**
 * Create a heartbeat event to keep the connection alive.
 */
export function createHeartbeat(taskId: string): string {
  return `: heartbeat ${new Date().toISOString()}\n\n`;
}

/**
 * Create a failure event. `error` reaches the client as the status message: pass a sanitized
 * message, never a raw error.
 */
export function createFailureEvent(
  envelope: A2AStreamEnvelope,
  taskId: string,
  error: string
): string {
  return createStatusEvent(envelope, taskId, buildStatus(envelope, "failed", error), true);
}

/**
 * SSE response headers for A2A streaming.
 */
export const SSE_HEADERS = {
  "Content-Type": "text/event-stream",
  "Cache-Control": "no-cache, no-transform",
  Connection: "keep-alive",
  "X-Accel-Buffering": "no",
} as const;

/**
 * Create a streaming SSE handler that wraps a fetch-based LLM call.
 * Returns a ReadableStream suitable for a Response object.
 */
export function createA2AStream(
  task: A2ATask,
  executeSkill: (
    task: A2ATask
  ) => Promise<{ artifacts: Array<{ content: string }>; metadata: Record<string, unknown> }>,
  envelope: A2AStreamEnvelope,
  abortSignal?: AbortSignal,
  lifecycle?: {
    onStart?: () => void;
    onEnd?: () => void;
  }
): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();

  return new ReadableStream({
    async start(controller) {
      lifecycle?.onStart?.();
      // Heartbeat interval
      const heartbeatInterval = setInterval(() => {
        try {
          controller.enqueue(encoder.encode(createHeartbeat(task.id)));
        } catch {
          /* stream closed */
        }
      }, 15_000);

      try {
        // A task stream begins with the Task itself.
        controller.enqueue(encoder.encode(createTaskEvent(envelope, task.id)));

        // Check for cancellation
        if (abortSignal?.aborted) {
          controller.enqueue(encoder.encode(createFailureEvent(envelope, task.id, "Cancelled")));
          return;
        }

        // Execute the skill
        const result = await executeSkill(task);

        // Emit content as chunks (simulated streaming for non-streaming skills)
        for (const [index, artifact] of result.artifacts.entries()) {
          if (abortSignal?.aborted) break;
          controller.enqueue(
            encoder.encode(createChunkEvent(envelope, task.id, artifact.content, index))
          );
        }

        if (abortSignal?.aborted) {
          controller.enqueue(encoder.encode(createFailureEvent(envelope, task.id, "Cancelled")));
          return;
        }

        // Emit completion with metadata
        controller.enqueue(
          encoder.encode(createCompletionEvent(envelope, task.id, result.metadata))
        );
      } catch (err) {
        const msg = sanitizeErrorMessage(err instanceof Error ? err.message : String(err));
        controller.enqueue(encoder.encode(createFailureEvent(envelope, task.id, msg)));
      } finally {
        clearInterval(heartbeatInterval);
        lifecycle?.onEnd?.();
        controller.close();
      }
    },
  });
}
