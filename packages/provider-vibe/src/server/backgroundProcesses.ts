import type { ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Notification,
  OrchestrationV2PendingBackgroundTask,
} from "@t3tools/contracts/orchestrationV2";
import { reportLabel, type BackgroundWorkReport } from "@t3tools/provider-core/server/notification";
import type { ProviderContinuationRequest } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as Effect from "effect/Effect";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import { asRecord, nonEmpty } from "./record.ts";

export const VIBE_BACKGROUND_WAIT_INSTRUCTIONS =
  'To wait for a background process you started (tests, a build), call `t3_background_wait` with `taskIds: ["<processId>"]` before you end your turn. It returns at once, and T3 wakes you when the process ends. If it ends only after the user acts, such as approving a sign-in link you sent, also pass `needsUserAction: true`. Do not mark work you leave running, or PRs.';

type CommandReport = Extract<BackgroundWorkReport, { readonly kind: "command" }>;

interface RunningProcess {
  readonly command: string;
  awaited: boolean;
  needsUserAction: boolean;
}

/** Vibe always reports the full list of processes the session started, finished ones included. */
export function makeVibeBackgroundProcesses() {
  const running = new Map<string, RunningProcess>();
  let latestEventId: number | undefined;

  return {
    clear: () => {
      running.clear();
      latestEventId = undefined;
    },
    /** `adopted` lists come from opening the session and replace whatever was reported before. */
    update: (reported: unknown, eventId: number | undefined, adopted = false) => {
      const ended: CommandReport[] = [];
      const stale =
        !adopted &&
        eventId !== undefined &&
        latestEventId !== undefined &&
        eventId <= latestEventId;
      if (!Array.isArray(reported) || stale) return { changed: false, ended };
      latestEventId = eventId ?? latestEventId;
      let changed = false;
      const listed = new Set<string>();
      for (const item of reported) {
        const process = asRecord(item);
        const processId = nonEmpty(process?.["processId"]);
        if (!process || !processId) continue;
        const known = running.get(processId);
        const status = process["status"];
        if (status === "running") {
          listed.add(processId);
          if (known) continue;
          running.set(processId, {
            command: nonEmpty(process["command"]) ?? "",
            awaited: false,
            needsUserAction: false,
          });
          changed = true;
        } else if (known?.awaited && (status === "completed" || status === "failed")) {
          const exitCode =
            typeof process["exitCode"] === "number" ? process["exitCode"] : undefined;
          ended.push({
            kind: "command",
            label: known.command,
            exitCode,
            // Vibe calls every process that ran to its end `completed`, whatever its exit code.
            outcome:
              status === "failed" || (exitCode !== undefined && exitCode !== 0)
                ? "failed"
                : exitCode === 0
                  ? "completed"
                  : "unknown",
          });
        }
      }
      for (const processId of running.keys()) {
        if (listed.has(processId)) continue;
        running.delete(processId);
        changed = true;
      }
      return { changed, ended };
    },
    has: (processId: string) => running.has(processId),
    isEmpty: () => running.size === 0,
    mark: (taskIds: ReadonlyArray<string>, awaited: boolean, needsUserAction: boolean) =>
      [...new Set(taskIds)].filter((taskId) => {
        const process = running.get(taskId);
        if (!process) return false;
        process.awaited = awaited;
        process.needsUserAction = awaited && needsUserAction;
        return true;
      }),
    /** Nobody waits any more for what a Stop reached, even if Vibe fails to end it. */
    release: () => {
      for (const process of running.values()) {
        process.awaited = false;
        process.needsUserAction = false;
      }
      return [...running.keys()];
    },
    tasks: (): Array<OrchestrationV2PendingBackgroundTask> =>
      [...running].map(([taskId, { command, awaited, needsUserAction }]) => ({
        taskId,
        kind: "command",
        command,
        ...(command.trim() ? { description: command.trim() } : {}),
        ...(awaited ? { awaited } : {}),
        ...(needsUserAction ? { needsUserAction } : {}),
      })),
  };
}

/**
 * Whether an entry shows a model call that reads whatever ended before it. Vibe applies the same
 * rule in `_process_wake.py`, but only wakes sessions of its own desktop app.
 */
export function vibeCallsModelAgain(entry: Record<string, unknown>) {
  if (entry["type"] === "effect") {
    const status = asRecord(entry["state"])?.["status"];
    return status === "completed" || status === "failed";
  }
  if (entry["type"] === "message" && entry["role"] === "user") return entry["turnId"] != null;
  return (
    (entry["type"] === "reasoning" ||
      (entry["type"] === "message" && entry["role"] === "assistant")) &&
    entry["generationStatus"] === "in_progress"
  );
}

export function vibeProcessWakeDetail(ended: ReadonlyArray<CommandReport>) {
  const lines = ended.map(({ label, exitCode, outcome }) => {
    const verb = outcome === "failed" ? "failed" : "finished";
    const exit = exitCode === undefined ? "" : ` (exit ${exitCode})`;
    return `Background command ${verb}${exit}: ${reportLabel(label) ?? "unnamed"}`;
  });
  return [...lines, "", "Vibe added the result to this conversation. Continue from there."].join(
    "\n",
  );
}

/**
 * Vibe hands the result of finished background work to the next turn, whoever starts it. With no
 * turn running, T3 has to start that turn.
 */
export function makeVibeWakes(options: {
  readonly threadId: ThreadId;
  readonly request: (request: ProviderContinuationRequest) => Effect.Effect<void>;
  readonly providerThreadId: () => ProviderThreadId | undefined;
  /** A turn runs or is about to, so the model may still read what ended. */
  readonly inTurn: () => boolean;
}) {
  let generation = 0;
  // Work that ended during a turn, until the model is called again and reads it.
  let unread: Array<readonly [detail: string, OrchestrationV2Notification]> = [];

  const offer = Effect.fnUntraced(function* (
    detail: string,
    notification: OrchestrationV2Notification,
  ) {
    const providerThreadId = options.providerThreadId();
    if (!providerThreadId) return;
    if (options.inTurn()) {
      unread.push([detail, notification]);
      return;
    }
    const offered = generation;
    yield* options.request({
      threadId: options.threadId,
      providerThreadId,
      driver: VIBE_PROVIDER,
      dispatchIfCurrent: (dispatch) =>
        Effect.suspend(() =>
          offered === generation ? Effect.asSome(dispatch) : Effect.succeedNone,
        ),
      delivery: "message_text",
      detail,
      notification,
    });
  });

  return {
    offer,
    /** A turn starts or Stop was pressed: wakes offered before it no longer start a turn. */
    supersede: () => {
      generation++;
    },
    forget: () => {
      unread = [];
    },
    read: (entry: Record<string, unknown>) => {
      if (vibeCallsModelAgain(entry)) unread = [];
    },
    /** Vibe leaves what ended after the turn's last reply for a next turn, which T3 has to start. */
    offerUnread: (turnStatus: string) =>
      Effect.suspend(() => {
        const wakes = unread;
        unread = [];
        return turnStatus === "interrupted"
          ? Effect.void
          : Effect.forEach(wakes, (wake) => offer(...wake), { discard: true });
      }),
  };
}
