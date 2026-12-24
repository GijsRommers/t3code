import type { NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2AppThread,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  makeSubagentChildThread,
  makeSubagentConversationArtifacts,
  subagentThreadTitle,
} from "@t3tools/provider-core/server/subagentProjection";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { VIBE_PROVIDER, applyVibeHistoryPatch } from "./appServerSupport.ts";
import {
  entryTime,
  isOpenHistoryEntry,
  settledHistoryEntry,
  vibeEffectSettled,
  vibeHistoryTurnItem,
} from "./historyItems.ts";
import { asRecord, entryText, nonEmpty } from "./record.ts";

interface ChildThread {
  readonly threadId: ThreadId;
  readonly rootNodeId: NodeId;
  readonly parentThreadId: ThreadId;
  readonly startedAt: DateTime.Utc;
  status: OrchestrationV2Subagent["status"];
}

interface ChildSession {
  /** Vibe reuses entry ids across sibling sessions, so each child keeps its own. */
  readonly entries: Map<string, Record<string, unknown>>;
  readonly ordinals: Map<string, number>;
  thread?: ChildThread;
}

/** Projects each Vibe child session onto the read-only thread T3 opens for a subagent. */
export function makeVibeChildThreads(options: {
  readonly instanceId: ProviderInstanceId;
  readonly derive: IdAllocatorV2["Service"]["derive"];
  readonly emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<void>;
}) {
  const { instanceId, derive, emit } = options;
  const driver = VIBE_PROVIDER;
  const sessions = new Map<string, ChildSession>();

  const nativeRef = (nativeId: string) => ({ driver, nativeId, strength: "strong" as const });

  const sessionOf = (sessionId: string) => {
    let session = sessions.get(sessionId);
    if (!session) sessions.set(sessionId, (session = { entries: new Map(), ordinals: new Map() }));
    return session;
  };

  const publishRoot = (sessionId: string, thread: ChildThread, at: DateTime.Utc) =>
    emit({
      type: "node.updated",
      driver,
      node: {
        id: thread.rootNodeId,
        threadId: thread.threadId,
        runId: null,
        parentNodeId: null,
        rootNodeId: thread.rootNodeId,
        kind: "root_turn",
        status: thread.status,
        countsForRun: false,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: nativeRef(sessionId),
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: thread.startedAt,
        completedAt: isOrchestrationV2WorkActive(thread.status) ? null : at,
      },
    });

  const project = Effect.fnUntraced(function* (
    sessionId: string,
    { ordinals, thread }: ChildSession,
    entryId: string,
    entry: Record<string, unknown>,
  ) {
    let ordinal = ordinals.get(entryId);
    if (ordinal === undefined) ordinals.set(entryId, (ordinal = ordinals.size + 1));
    // The parent conversation shows a subagent's approvals and questions.
    if (!thread || entry["type"] === "callback") return;
    const nativeItemId = `${sessionId}:${entryId}`;
    const turnItemId = derive.turnItemFromProviderItem({ driver, nativeItemId });
    const at = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
    if (entry["type"] === "message") {
      const role = entry["role"];
      const text = entryText(entry);
      if ((role !== "user" && role !== "assistant") || !text) return;
      const streaming = entry["generationStatus"] === "in_progress";
      const { message, turnItem } = makeSubagentConversationArtifacts({
        messageId: derive.messageFromProviderItem({ driver, nativeItemId }),
        senderThreadId: thread.parentThreadId,
        turnItemId,
        threadId: thread.threadId,
        rootNodeId: thread.rootNodeId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: nativeRef(nativeItemId),
        role,
        text,
        ordinal,
        now: at,
      });
      yield* emit({ type: "message.updated", driver, message: { ...message, streaming } });
      yield* emit({
        type: "turn_item.updated",
        driver,
        turnItem:
          streaming && turnItem.type === "assistant_message"
            ? { ...turnItem, status: "running", completedAt: null, streaming }
            : turnItem,
      });
      return;
    }
    const settled =
      entry["type"] === "effect" ? vibeEffectSettled(entry) : !isOpenHistoryEntry(entry);
    const projected = vibeHistoryTurnItem(
      {
        id: turnItemId,
        threadId: thread.threadId,
        runId: null,
        nodeId: thread.rootNodeId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: nativeRef(nativeItemId),
        parentItemId: null,
        ordinal,
        startedAt: entryTime(entry, "createdAt"),
        completedAt: settled ? at : null,
        updatedAt: at,
      },
      entry,
    );
    if (!projected) return;
    if (projected.type === "command_execution" && !settled) {
      const { output: _output, ...running } = projected;
      yield* emit({ type: "turn_item.updated", driver, turnItem: running });
      return;
    }
    yield* emit({
      type: "turn_item.updated",
      driver,
      turnItem: projected.type === "compaction" ? { ...projected, driver } : projected,
    });
  });

  const adopt = Effect.fnUntraced(function* (
    sessionId: string,
    entryId: string,
    entry: Record<string, unknown>,
  ) {
    const session = sessionOf(sessionId);
    session.entries.set(entryId, entry);
    yield* project(sessionId, session, entryId, entry);
  });

  return {
    adopt,

    /** Applies a child's history notification. Returns undefined for an update to an unknown entry. */
    receive: Effect.fnUntraced(function* (
      sessionId: string,
      method: string,
      record: Record<string, unknown>,
    ) {
      if (method === "history/entryAdded") {
        const entry = asRecord(record["entry"]);
        const entryId = nonEmpty(entry?.["id"]);
        if (entry && entryId) yield* adopt(sessionId, entryId, entry);
        return entry;
      }
      const entryId = nonEmpty(record["entryId"]);
      const { entries, ordinals } = sessionOf(sessionId);
      const stored = entryId === undefined ? undefined : entries.get(entryId);
      if (entryId === undefined || stored === undefined) {
        // An entry dropped once its subagent settled needs no late patch.
        return entryId !== undefined && ordinals.has(entryId) ? record : undefined;
      }
      const patch = Array.isArray(record["patch"]) ? record["patch"] : [];
      const entry = applyVibeHistoryPatch(stored, patch);
      const onlyCommandOutput =
        asRecord(entry["detail"])?.["kind"] === "shell" &&
        !vibeEffectSettled(entry) &&
        patch.every((operation) => {
          const path = asRecord(operation)?.["path"];
          return path === "/state/outputText" || path === "/updatedAt";
        });
      if (onlyCommandOutput) entries.set(entryId, entry);
      else yield* adopt(sessionId, entryId, entry);
      return entry;
    }),

    /** Opens the subagent's thread, with what its session already reported. */
    open: Effect.fnUntraced(function* (input: {
      readonly sessionId: string;
      readonly parentThread: OrchestrationV2AppThread;
      readonly modelSelection: ModelSelection;
      readonly task: OrchestrationV2Subagent;
      readonly ordinal: number;
    }) {
      const { sessionId, parentThread, task } = input;
      const session = sessionOf(sessionId);
      if (session.thread) return session.thread.threadId;
      const startedAt = task.startedAt ?? (yield* DateTime.now);
      const threadId = derive.subagentThread({
        driver,
        providerInstanceId: instanceId,
        nativeThreadId: sessionId,
      });
      const thread: ChildThread = {
        threadId,
        rootNodeId: derive.nodeFromProviderItem({
          driver,
          nativeItemId: `${sessionId}:thread-root`,
        }),
        parentThreadId: parentThread.id,
        startedAt,
        status: task.status,
      };
      session.thread = thread;
      yield* emit({
        type: "app_thread.created",
        driver,
        appThread: makeSubagentChildThread({
          parentThread,
          childThreadId: threadId,
          parentNodeId: task.id,
          activeProviderThreadId: null,
          providerInstanceId: instanceId,
          modelSelection: input.modelSelection,
          title: subagentThreadTitle({
            parentTitle: parentThread.title,
            title: task.title,
            prompt: task.prompt,
            ordinal: input.ordinal,
          }),
          now: startedAt,
          createdBy: "agent",
          creationSource: "provider",
        }),
      });
      yield* publishRoot(sessionId, thread, startedAt);
      for (const [entryId, entry] of session.entries) {
        yield* project(sessionId, session, entryId, entry);
      }
      return threadId;
    }),

    setStatus: Effect.fnUntraced(function* (
      sessionId: string,
      status: OrchestrationV2Subagent["status"],
      at: DateTime.Utc,
    ) {
      const session = sessions.get(sessionId);
      if (!session?.thread || session.thread.status === status) return;
      session.thread.status = status;
      if (!isOrchestrationV2WorkActive(status)) {
        for (const [entryId, entry] of session.entries) {
          if (!isOpenHistoryEntry(entry)) continue;
          yield* project(
            sessionId,
            session,
            entryId,
            settledHistoryEntry(entry, {
              status: status === "failed" || status === "completed" ? status : "interrupted",
              completedAt: at,
            }),
          );
        }
        session.entries.clear();
      }
      yield* publishRoot(sessionId, session.thread, at);
    }),

    clear: () => sessions.clear(),
  };
}
