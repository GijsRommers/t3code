import * as NodeUtil from "node:util";
import type {
  OrchestrationV2ProviderGoal,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { PublicGoal, PublicSessionState } from "@t3tools/vibe-app-server/client";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import { asRecord } from "./record.ts";

export const goalHooks = ["pre_agent", "pre_llm", "pre_tool"].map((type) => ({
  type,
  id: "t3-goal-" + type,
  onError: "block",
  timeoutSeconds: 10,
}));

export function sameGoal(expected: PublicGoal, current: PublicGoal | null | undefined) {
  return (
    current?.goalId === expected.goalId &&
    current.revision === expected.revision &&
    current.objectiveRevision === expected.objectiveRevision &&
    current.objective === expected.objective &&
    current.status === expected.status
  );
}

export function matchesGoalPrompt(input: unknown, goal: PublicGoal) {
  const prompt = asRecord(input)?.["prompt"];
  const escaped = goal.objective
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
  return (
    typeof prompt === "string" &&
    prompt.includes(`<goal_objective>\n${escaped}\n</goal_objective>`) &&
    prompt.includes(`\nGoal state: revision ${goal.objectiveRevision},`)
  );
}

export function goalTurnNotice(state: PublicSessionState, turnId: string, goalId: string) {
  const entries = (state.history ?? [])
    .map(asRecord)
    .filter((e) => e?.["sessionId"] === state.session.id && e["turnId"] === turnId);
  const notices = entries.filter((entry) => {
    const detail = asRecord(entry?.["detail"]);
    return (
      entry?.["type"] === "notice" && detail?.["kind"] === "goal" && detail["event"] === "continued"
    );
  });
  const notice = notices[0];
  return notices.length === 1 && asRecord(notice?.["detail"])?.["goalId"] === goalId
    ? notice
    : undefined;
}

export function ownsGoalTurn(state: PublicSessionState, turnId: string, expected: PublicGoal) {
  if (
    !sameGoal(expected, state.session.goal) ||
    state.session.loops?.length !== 0 ||
    state.turnQueue?.items.length !== 0 ||
    state.turnQueue.paused
  )
    return false;
  const running = state.turns?.filter((t) => t.status === "in_progress");
  const turn = running?.[0];
  if (
    running?.length !== 1 ||
    turn?.id !== turnId ||
    turn.sessionId !== state.session.id ||
    turn.queueItemId != null
  )
    return false;
  const notice = goalTurnNotice(state, turnId, expected.goalId);
  if (!notice) return false;
  // Vibe first reports null, then binds the input to the hook notice or the tool call.
  return (
    turn.inputEntryId == null ||
    turn.inputEntryId === notice["id"] ||
    state.history?.some((item) => {
      const e = asRecord(item);
      return (
        e?.["turnId"] === turnId &&
        e["sessionId"] === state.session.id &&
        e["id"] === turn.inputEntryId &&
        (e["type"] === "effect" ||
          (e["type"] === "notice" && asRecord(e["detail"])?.["kind"] === "hook_run_started"))
      );
    }) === true
  );
}

export function matchesGoalCallback(
  state: PublicSessionState,
  delivered: Record<string, unknown>,
  turnId: string,
) {
  const detail = asRecord(delivered["detail"]);
  const effectId = delivered["relatedEntryId"];
  if (typeof effectId !== "string" || detail?.["relatedEntryId"] !== effectId) return false;
  const matches = (value: unknown) => {
    const cb = asRecord(value);
    return (
      cb?.["type"] === "callback" &&
      cb["sessionId"] === state.session.id &&
      cb["turnId"] === turnId &&
      cb["callbackId"] === delivered["callbackId"] &&
      cb["relatedEntryId"] === effectId &&
      asRecord(cb["state"])?.["status"] === "open" &&
      NodeUtil.isDeepStrictEqual(cb["detail"], detail)
    );
  };
  const history = (state.history ?? []).map(asRecord);
  const effects = history.filter((e) => e?.["id"] === effectId);
  const effect = effects[0];
  if (
    state.activeCallbacks?.length !== 1 ||
    !matches(state.activeCallbacks[0]) ||
    history.filter(matches).length !== 1 ||
    history.some(
      (e) =>
        e?.["type"] === "callback" && asRecord(e["state"])?.["status"] === "open" && !matches(e),
    ) ||
    effects.length !== 1 ||
    effect?.["type"] !== "effect" ||
    effect["sessionId"] !== state.session.id ||
    effect["turnId"] !== turnId ||
    asRecord(effect["state"])?.["status"] !== "running"
  )
    return false;
  return detail["kind"] === "approval"
    ? NodeUtil.isDeepStrictEqual(detail["effect"], effect["detail"])
    : detail["kind"] === "user_input" &&
        NodeUtil.isDeepStrictEqual(
          asRecord(detail["request"])?.["questions"],
          asRecord(asRecord(effect["detail"])?.["input"])?.["questions"],
        );
}

export const providerGoalFromVibe = (goal: PublicGoal): OrchestrationV2ProviderGoal => ({
  objective: goal.objective,
  status: goal.status,
  tokensUsed: Math.max(0, goal.tokensUsed),
  tokenBudget: goal.tokenBudget ?? null,
  timeUsedSeconds: Math.max(0, goal.timeUsedSeconds),
});

export const describeVibeGoal = (goal: PublicGoal) =>
  `Goal ${goal.status.replace("_", " ")}: ${goal.objective}`;

/** Answers a `/goal` command that starts no native turn with a turn of its own. */
export const completeGoalControlTurn = Effect.fnUntraced(function* (
  emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<void>,
  derive: IdAllocatorV2["Service"]["derive"],
  turnInput: ProviderAdapter.ProviderAdapterTurnInput,
  reply: string | null,
) {
  const now = yield* DateTime.now;
  const nativeId = `goal-command:${turnInput.attemptId}`;
  const providerTurn = {
    id: derive.providerTurn({ driver: VIBE_PROVIDER, nativeTurnId: nativeId }),
    providerThreadId: turnInput.providerThread.id,
    nodeId: turnInput.rootNodeId,
    runAttemptId: turnInput.attemptId,
    nativeTurnRef: null,
    ordinal: turnInput.providerTurnOrdinal,
    status: "running",
    startedAt: now,
    completedAt: null,
  } satisfies OrchestrationV2ProviderTurn;
  yield* emit({
    type: "provider_turn.updated",
    driver: VIBE_PROVIDER,
    threadId: turnInput.threadId,
    providerTurn,
  });
  if (reply !== null) {
    const itemIdentity = {
      driver: VIBE_PROVIDER,
      providerThreadId: turnInput.providerThread.id,
      nativeItemId: nativeId,
    };
    const messageId = derive.messageFromProviderItem(itemIdentity);
    yield* emit({
      type: "message.updated",
      driver: VIBE_PROVIDER,
      message: {
        id: messageId,
        threadId: turnInput.threadId,
        runId: turnInput.runId,
        nodeId: turnInput.rootNodeId,
        role: "assistant",
        createdBy: "agent",
        creationSource: "provider",
        text: reply,
        attachments: [],
        streaming: false,
        createdAt: now,
        updatedAt: now,
      },
    });
    yield* emit({
      type: "turn_item.updated",
      driver: VIBE_PROVIDER,
      turnItem: {
        id: derive.turnItemFromProviderItem(itemIdentity),
        threadId: turnInput.threadId,
        runId: turnInput.runId,
        nodeId: turnInput.rootNodeId,
        providerThreadId: turnInput.providerThread.id,
        providerTurnId: providerTurn.id,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 0,
        status: "completed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "assistant_message",
        messageId,
        text: reply,
        textOmitted: true,
        streaming: false,
      },
    });
  }
  yield* emit({
    type: "provider_turn.updated",
    driver: VIBE_PROVIDER,
    threadId: turnInput.threadId,
    providerTurn: { ...providerTurn, status: "completed", completedAt: now },
  });
  yield* emit({
    type: "turn.terminal",
    driver: VIBE_PROVIDER,
    providerThreadId: turnInput.providerThread.id,
    providerTurnId: providerTurn.id,
    runOrdinal: turnInput.runOrdinal,
    status: "completed",
    failure: null,
    threadDisposition: "reusable",
  });
});
