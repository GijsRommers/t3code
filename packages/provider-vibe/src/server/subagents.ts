import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2Notification,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import { backgroundWorkNotification } from "@t3tools/provider-core/server/notification";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import type { makeVibeChildThreads } from "./childThreads.ts";
import { adapterError, isTurnGone, unconfirmed } from "./errors.ts";
import { entryTime } from "./historyItems.ts";
import { asRecord, nonEmpty } from "./record.ts";

// Spawn completion acknowledges launch. Child status and agent_result belong to
// the original spawn even when they arrive during a different parent turn.
interface Spawn {
  task: OrchestrationV2Subagent;
  turn: OrchestrationV2ProviderTurn;
  childId: string | undefined;
  name: string | undefined;
  /** The turn that spawned it, which its thread inherits from. */
  input: ProviderAdapter.ProviderAdapterTurnInput | undefined;
  hasResult: boolean;
  /** T3 asked Vibe to stop it, so going idle without a result is not success. */
  stopping?: Deferred.Deferred<void>;
}

type DynamicToolItem = Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>;

const nativeRef = (nativeId: string) => ({
  driver: VIBE_PROVIDER,
  nativeId,
  strength: "strong" as const,
});

const unique = <T>(matches: T[]) => (matches.length === 1 ? matches[0] : undefined);

export const isVibeSpawn = (
  turnItem: DynamicToolItem,
  detail: Record<string, unknown> | undefined,
): detail is Record<string, unknown> =>
  detail?.["kind"] === "subagent" &&
  (turnItem.toolName === "agents.spawn" || turnItem.toolName === "subagent.spawn");

/** Follows the subagents a Vibe session spawns, by their spawn tool call and their child session. */
export function makeVibeSubagents(options: {
  readonly instanceId: ProviderInstanceId;
  readonly derive: IdAllocatorV2["Service"]["derive"];
  readonly emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<void>;
  readonly childThreads: ReturnType<typeof makeVibeChildThreads>;
  readonly offerWake: (
    detail: string,
    notification: OrchestrationV2Notification,
  ) => Effect.Effect<void>;
  readonly client: () => VibeAppServerClient;
  /** A child session stopped running, so Vibe no longer waits for anything it asked. */
  readonly onSessionEnded: (sessionId: string) => Effect.Effect<void>;
}) {
  const { derive, emit, childThreads } = options;
  const spawns = new Map<string, Spawn>();
  const sessions = new Map<string, { active: boolean; child: Record<string, unknown> }>();

  const publishSpawn = Effect.fnUntraced(function* (entryId: string, spawn: Spawn) {
    const { childId, input: spawnInput, turn } = spawn;
    if (childId && spawnInput && spawn.task.childThreadId === null) {
      spawn.task = {
        ...spawn.task,
        childThreadId: yield* childThreads.open({
          sessionId: childId,
          parentThread: spawnInput.appThread,
          modelSelection: spawnInput.modelSelection,
          task: spawn.task,
          ordinal: spawns.size,
        }),
      };
    }
    const { task } = spawn;
    const { threadId, runId, providerThreadId, status, startedAt, completedAt, driver } = task;
    const common = {
      threadId,
      runId,
      providerThreadId,
      status,
      startedAt,
      completedAt,
      providerTurnId: turn.id,
      nativeItemRef: nativeRef(entryId),
    };
    yield* emit({ type: "subagent.updated", driver, subagent: task });
    yield* emit({
      type: "node.updated",
      driver,
      node: {
        ...common,
        id: task.id,
        parentNodeId: task.parentNodeId,
        rootNodeId: task.parentNodeId,
        kind: "subagent",
        countsForRun: false,
        runtimeRequestId: null,
        checkpointScopeId: null,
      },
    });
    yield* emit({
      type: "turn_item.updated",
      driver,
      turnItem: {
        ...common,
        id: derive.turnItemFromProviderItem({
          driver,
          providerThreadId: turn.providerThreadId,
          nativeItemId: entryId,
        }),
        nodeId: task.id,
        parentItemId: null,
        ordinal: 0,
        updatedAt: task.updatedAt,
        type: "subagent",
        subagentId: task.id,
        origin: task.origin,
        driver,
        providerInstanceId: task.providerInstanceId,
        childThreadId: task.childThreadId,
        title: task.title,
        prompt: task.prompt,
        result: task.result,
      },
    });
    if (childId) yield* childThreads.setStatus(childId, task.status, task.updatedAt);
    if (spawn.stopping && !isOrchestrationV2WorkActive(task.status)) {
      yield* Deferred.succeed(spawn.stopping, undefined);
      delete spawn.stopping;
    }
  });

  const applyChild = (spawn: Spawn, value: Record<string, unknown>, now: DateTime.Utc) => {
    const result = value["type"] === "agent_result";
    const childId = nonEmpty(value[result ? "childSessionId" : "id"]);
    const childStatus = asRecord(value["status"]);
    const raw = result ? value["outcome"] : childStatus?.["type"];
    const status =
      raw === "blocked"
        ? "waiting"
        : raw === "idle" || raw === "archived" || raw === "closed"
          ? spawn.stopping
            ? "cancelled"
            : "completed"
          : raw;
    if (
      status !== "running" &&
      status !== "waiting" &&
      status !== "completed" &&
      status !== "failed" &&
      status !== "cancelled"
    )
      return;
    if (!result && spawn.hasResult) {
      const timestamp = entryTime(value, "updatedAt");
      if (
        (status !== "running" && status !== "waiting") ||
        !timestamp ||
        !DateTime.isGreaterThan(timestamp, spawn.task.updatedAt)
      )
        return;
    }
    const task = spawn.task;
    const active = status === "running" || status === "waiting";
    if (active) spawn.hasResult = false;
    if (result) spawn.hasResult = true;
    spawn.childId ??= childId;
    const model = nonEmpty(asRecord(value["model"])?.["displayName"]) ?? task.model;
    const answer = result
      ? (nonEmpty(value["message"]) ?? nonEmpty(value["output"]) ?? null)
      : active
        ? null
        : (nonEmpty(childStatus?.["message"]) ?? task.result);
    if (
      task.status === status &&
      task.result === answer &&
      task.model === model &&
      (!spawn.childId || task.nativeTaskRef?.nativeId === spawn.childId)
    )
      return;
    const updatedAt = entryTime(value, "updatedAt") ?? now;
    spawn.task = {
      ...task,
      status,
      model,
      result: answer,
      updatedAt,
      nativeTaskRef: spawn.childId ? nativeRef(spawn.childId) : task.nativeTaskRef,
      completedAt: active ? null : updatedAt,
    };
  };

  /** Applies a child session's state, or the `agent_result` entry that reports its answer. */
  const update = Effect.fnUntraced(function* (value: Record<string, unknown>) {
    const result = value["type"] === "agent_result";
    const path = nonEmpty(value["agentPath"]);
    const name = nonEmpty(value["name"]) ?? path?.split("/").at(-1);
    const childId =
      nonEmpty(value[result ? "childSessionId" : "id"]) ??
      (path
        ? unique([...sessions].filter(([, { child }]) => child["agentPath"] === path))?.[0]
        : undefined);
    const entries = [...spawns.entries()];
    const match =
      (childId && entries.find(([, spawn]) => spawn.childId === childId)) ||
      unique(entries.filter(([, spawn]) => name && spawn.name === name));
    if (!match) return;
    const [entryId, spawn] = match;
    if (childId && spawn.childId && spawn.childId !== childId) return;
    if (!childId && path && spawn.childId) {
      const knownPath = nonEmpty(sessions.get(spawn.childId)?.child["agentPath"]);
      if (knownPath && knownPath !== path) return;
    }
    const previous = spawn.task;
    const timestamp = entryTime(value, "updatedAt");
    if (
      timestamp &&
      DateTime.isLessThan(timestamp, previous.updatedAt) &&
      (!result || previous.status === "running" || previous.status === "waiting")
    )
      return;
    applyChild(spawn, value, yield* DateTime.now);
    if (spawn.task === previous) return;
    yield* publishSpawn(entryId, spawn);
    const { status, title, childThreadId } = spawn.task;
    if (!result || (status !== "completed" && status !== "failed")) return;
    yield* options.offerWake(
      `Subagent ${title ? `"${title}" ` : ""}${status}. Vibe added its result to this conversation. Continue from there.`,
      backgroundWorkNotification([
        {
          kind: "subagent",
          ...(title ? { label: title } : {}),
          outcome: status,
          ...(childThreadId ? { childThreadId } : {}),
        },
      ]),
    );
  });

  const recordSession = Effect.fnUntraced(function* (value: unknown) {
    const child = asRecord(value);
    const id = nonEmpty(child?.["id"]);
    const status = asRecord(child?.["status"])?.["type"];
    if (!id || !child) return;
    const previous = sessions.get(id)?.child;
    const previousTime = previous && entryTime(previous, "updatedAt");
    const timestamp = entryTime(child, "updatedAt");
    if (previousTime && timestamp && DateTime.isLessThan(timestamp, previousTime)) return;
    const active = status === "running" || status === "blocked";
    sessions.set(id, { active, child });
    yield* update(child);
    if (!active && status !== undefined) yield* options.onSessionEnded(id);
  });

  const interrupt = Effect.fn("VibeAdapter.interruptSubagent")(function* (sessionId: string) {
    const expectedTurnId = nonEmpty(
      asRecord(sessions.get(sessionId)?.child["status"])?.["activeTurnId"],
    );
    if (expectedTurnId === undefined) return;
    yield* options
      .client()
      .turnInterrupt({ sessionId, expectedTurnId })
      .pipe(Effect.catchIf(isTurnGone, () => Effect.void));
  });

  const spawnOf = (sessionId: string) =>
    [...spawns.values()].find(({ childId }) => childId === sessionId);

  return {
    hasSession: (sessionId: string) => sessions.has(sessionId),
    sessionEnded: (sessionId: string) => sessions.get(sessionId)?.active === false,
    hasLiveSession: () => [...sessions.values()].some(({ active }) => active),
    recordSession,
    update,
    /** Takes the child sessions an opened or compacted session reports as the full list. */
    adoptSessions: Effect.fnUntraced(function* (
      reported: ReadonlyArray<unknown> | undefined,
      /** The session's state was replaced, so older reports say nothing about these. */
      replace: boolean,
    ) {
      if (reported === undefined) return;
      const ids = new Set(reported.map((child) => nonEmpty(asRecord(child)?.["id"])));
      for (const id of sessions.keys()) {
        if (ids.has(id)) continue;
        yield* recordSession({ id, status: { type: "closed" } });
        sessions.delete(id);
      }
      if (replace) sessions.clear();
      for (const child of reported) yield* recordSession(child);
    }),
    /** A finished or running `agents.spawn` tool call, which is what starts a subagent. */
    projectSpawn: Effect.fnUntraced(function* (spawned: {
      readonly entryId: string;
      readonly entry: Record<string, unknown>;
      readonly detail: Record<string, unknown>;
      readonly turnItem: DynamicToolItem;
      readonly threadId: ThreadId;
      readonly runId: RunId | null;
      readonly turn: OrchestrationV2ProviderTurn;
      readonly providerThreadId: OrchestrationV2ProviderThread["id"];
      readonly timestamp: DateTime.Utc;
      readonly input: ProviderAdapter.ProviderAdapterTurnInput | undefined;
    }) {
      const { entryId, entry, detail, turnItem, timestamp } = spawned;
      const previous = spawns.get(entryId);
      const childId = nonEmpty(detail["childSessionId"]) ?? previous?.childId;
      const name =
        nonEmpty(detail["agentName"]) ?? nonEmpty(asRecord(detail["display"])?.["message"]);
      const args = asRecord(detail["input"]);
      const task: OrchestrationV2Subagent = {
        id: derive.nodeFromProviderItem({ driver: VIBE_PROVIDER, nativeItemId: turnItem.id }),
        threadId: spawned.threadId,
        runId: spawned.runId,
        parentNodeId: spawned.turn.nodeId,
        origin: "provider_native",
        createdBy: "agent",
        driver: VIBE_PROVIDER,
        providerInstanceId: options.instanceId,
        providerThreadId: spawned.providerThreadId,
        childThreadId: previous?.task.childThreadId ?? null,
        nativeTaskRef: nativeRef(childId ?? entryId),
        prompt: nonEmpty(args?.["task"]) ?? "",
        title: name ?? nonEmpty(args?.["agent"]) ?? turnItem.title,
        model: previous?.task.model ?? null,
        status: turnItem.status === "completed" ? "idle" : turnItem.status,
        result: turnItem.status === "failed" ? (nonEmpty(turnItem.output) ?? null) : null,
        startedAt: entryTime(entry, "createdAt") ?? previous?.task.startedAt ?? timestamp,
        completedAt: turnItem.status === "completed" ? null : turnItem.completedAt,
        updatedAt: timestamp,
      };
      if (previous?.hasResult) return;
      const child = childId
        ? sessions.get(childId)?.child
        : name && ![...spawns].some(([id, other]) => id !== entryId && other.name === name)
          ? unique([...sessions.values()].filter(({ child }) => child["name"] === name))?.child
          : undefined;
      const spawn: Spawn = {
        task,
        turn: spawned.turn,
        childId,
        name,
        input: previous?.input ?? spawned.input,
        hasResult: false,
        ...(previous?.stopping ? { stopping: previous.stopping } : {}),
      };
      if (child) applyChild(spawn, child, timestamp);
      spawns.set(entryId, spawn);
      if (!previous || !Equal.equals(previous.task, spawn.task)) {
        yield* publishSpawn(entryId, spawn);
      }
    }),
    clear: () => {
      spawns.clear();
      sessions.clear();
    },
    /** A rewind removed turns, and with them the subagents they spawned. */
    retainSpawns: (keeps: (nativeTurnId: string) => boolean) => {
      for (const [id, spawn] of spawns) {
        if (!keeps(spawn.turn.nativeTurnRef?.nativeId ?? "")) spawns.delete(id);
      }
    },
    // Interrupting a Vibe turn leaves the subagents it started running.
    interruptAll: Effect.suspend(() =>
      Effect.forEach(
        [...sessions].filter(([, { active }]) => active),
        ([sessionId]) =>
          Effect.gen(function* () {
            const spawn = spawnOf(sessionId);
            if (spawn) spawn.stopping ??= yield* Deferred.make<void>();
            const stopping = spawn?.stopping;
            yield* interrupt(sessionId).pipe(
              Effect.timeout("5 seconds"),
              Effect.catch((cause) => {
                // It may still finish by itself, which is then not a cancellation.
                if (spawn?.stopping === stopping) delete spawn?.stopping;
                return Effect.logWarning("Vibe did not confirm stopping a subagent", { cause });
              }),
            );
          }),
        { concurrency: "unbounded", discard: true },
      ),
    ),
    stop: Effect.fnUntraced(function* (sessionId: string, requestedAt: DateTime.Utc | undefined) {
      const spawn = spawnOf(sessionId);
      if (!spawn)
        return yield* adapterError("This Vibe subagent is not running in the current session.");
      const outcome = () => {
        const { completedAt, result, status, updatedAt } = spawn.task;
        return status === "completed" || status === "failed" || status === "cancelled"
          ? { status, result, completedAt: completedAt ?? updatedAt }
          : undefined;
      };
      const { startedAt } = spawn.task;
      if (requestedAt && startedAt && DateTime.isGreaterThan(startedAt, requestedAt)) return;
      if (!isOrchestrationV2WorkActive(spawn.task.status)) return outcome();
      const stopped = (spawn.stopping ??= yield* Deferred.make<void>());
      yield* interrupt(sessionId).pipe(
        Effect.andThen(Deferred.await(stopped)),
        Effect.timeout("5 seconds"),
        Effect.mapError((cause) => {
          if (spawn.stopping === stopped) delete spawn.stopping;
          return unconfirmed("Vibe did not confirm that the subagent stopped.", cause);
        }),
      );
      return outcome();
    }),
  };
}
