import { mistralIssue } from "@t3tools/shared/mistral";
import { mistralIssueMessage } from "@t3tools/contracts/speech";
import {
  NodeId,
  PlanId,
  RunId,
  RunAttemptId,
  RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import { isOrchestrationV2WorkActive, parseGoalCommand } from "@t3tools/contracts/orchestrationV2";
import { isRuntimeModeAbove, type RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Notification,
  OrchestrationV2PlanArtifact,
  OrchestrationV2ProviderGoal,
  OrchestrationV2ProviderRetry,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { AgentFeedbackMode } from "@t3tools/contracts/settings";
import {
  refuseVibeCallback,
  vibeApprovalResult,
  vibeCallback,
  vibeQuestionResult,
} from "./callbacks.ts";
import { vibeSlashCommandsFromSkills } from "./catalog.ts";
import type { VibeSettings } from "../settings.ts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as VibeAppServerError from "@t3tools/vibe-app-server/errors";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { backgroundWorkNotification } from "@t3tools/provider-core/server/notification";
import {
  isProviderNativeImageAttachment,
  providerMessageTextWithAttachmentPaths,
} from "@t3tools/provider-core/server/attachmentPrompt";
import {
  makeLatestPromptSampler,
  offerablePromptSuggestion,
} from "@t3tools/provider-core/server/promptSuggestion";
import {
  makeProviderFailure,
  makeProviderRetryTurnItem,
} from "@t3tools/provider-core/server/failure";
import type { ServerProviderUsageLimits } from "@t3tools/contracts/providerUsageLimits";
import { VIBE_RATE_LIMIT_CODE, VIBE_USAGE_LIMIT_CODE } from "@t3tools/shared/usageLimits";
import { exhaustedVibeAllowance } from "./usageLimits.ts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { withAgentDeviceEnvironment } from "@t3tools/provider-core/server/mcpSession";
import {
  T3_CODE_ACP_DEFAULT_MODE_INSTRUCTIONS,
  t3AcpPromptWithInstructions,
  t3OrchestrationPrompt,
} from "@t3tools/provider-core/server/orchestrationInstructions";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import {
  applyVibeHistoryPatch,
  stripT3PromptInstructions,
  VIBE_PROVIDER,
  VibeModeUnavailableError,
  VibeSignInRequiredError,
  isVibeFileTool,
  readVibeImageAttachments,
  confirmVibeReadOnly,
  vibePermissionProblem,
  VIBE_PLAN_TOOLS,
  serveVibeFileTool,
  spawnVibeAppServer,
  resolveVibeModelId,
  vibeAgentForRuntimeMode,
  vibeModelPickError,
} from "./appServerSupport.ts";
import {
  goalHooks,
  matchesGoalPrompt,
  goalTurnNotice,
  ownsGoalTurn,
  sameGoal,
  matchesGoalCallback,
} from "./goals.ts";
import { VibeHandoffForkCapabilities, VibeProviderCapabilities } from "./capabilities.ts";
import {
  makeVibeBackgroundProcesses,
  VIBE_BACKGROUND_WAIT_INSTRUCTIONS,
  vibeCallsModelAgain,
  vibeProcessWakeDetail,
} from "./backgroundProcesses.ts";
import { makeVibeChildThreads } from "./childThreads.ts";
import { makeVibeMcpSignIn } from "./mcpSignIn.ts";
import {
  entryTime,
  isOpenHistoryEntry,
  settledHistoryEntry,
  vibeEffectSettled,
  vibeHistoryTurnItem,
} from "./historyItems.ts";
import { makeVibeMcpAppCaptures, makeVibeMcpAppRequests } from "./mcpApps.ts";
import { asRecord, entryText, nonEmpty } from "./record.ts";
import { makeVibeSteerReceipts } from "./steerReceipts.ts";
import { vibeMcpServers, vibeToolsEnvironment } from "./sessionTools.ts";

// Resume needs a visible native user entry as a rewind anchor. The display
// annotation lets T3 omit that synthetic entry from its conversation.
const VIBE_RESUME_DISPLAY_CONTENT = {
  version: "1",
  host: "t3-code",
  content: [{ type: "resume" }],
};

export interface VibeAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly settings: VibeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly refreshLimits?: Effect.Effect<ServerProviderUsageLimits | undefined>;
  readonly onWorkspaceRescan?: (cwd: string) => Effect.Effect<void>;
  readonly onSessionAttached?: (
    client: VibeClient,
    getSessionId: () => string | undefined,
  ) => Effect.Effect<void, never, Scope.Scope>;
  readonly onSessionAuthenticationRequired?: Effect.Effect<void>;
}

const decodeRuntimeSkills = Schema.decodeUnknownOption(Schema.Array(VibeAppServer.SkillSummary));
const decodeNativeSessionState = Schema.decodeUnknownOption(VibeAppServer.PublicSessionState);
const MAX_SETTLED_HISTORY_ENTRIES = 512;
const FAILURE_ITEM_ORDINAL = 1;

type VibeClient = VibeAppServer.VibeAppServerClient;
type VibeContextWindow = { readonly maxTokens: number; readonly autoCompactThreshold?: number };

const nativeRef = (nativeId: string) => ({
  driver: VIBE_PROVIDER,
  nativeId,
  strength: "strong" as const,
});

export function vibeTurnFailure(error: unknown): ReturnType<typeof makeProviderFailure> {
  const nativeError = asRecord(error);
  const code = nativeError?.["code"];
  const details = asRecord(nativeError?.["details"]);
  const httpStatus = details?.["httpStatus"];
  const issue = mistralIssue(httpStatus, details?.["apiErrorCode"] ?? code);
  if (code === "invalid_api_key" || issue === "auth") {
    return makeProviderFailure({
      message: new VibeSignInRequiredError().message + " " + mistralIssueMessage("auth"),
      class: "provider_error",
      code: "invalid_api_key",
    });
  }
  const exception = nonEmpty(details?.["exceptionType"]);
  if (
    (code === "backend_error" || code === "model_stream_failed") &&
    exception !== undefined &&
    ["ConnectError", "ConnectTimeout", "ReadError", "ReadTimeout", "RemoteProtocolError"].includes(
      exception,
    )
  ) {
    return makeProviderFailure({
      message: "Vibe lost its connection to the model. Check the connection and try again.",
      class: "transport_error",
      code,
    });
  }
  if (issue && issue !== "vibe" && issue !== "throttle") {
    return makeProviderFailure({
      class: "provider_error",
      code: "mistral_" + issue,
      message: mistralIssueMessage(issue),
    });
  }
  if (code === "usage_limit" || issue === "vibe" || code === "rate_limit" || issue === "throttle") {
    const throttled = issue !== "vibe" && code !== "usage_limit";
    return makeProviderFailure({
      class: "usage_limit",
      code: throttled ? VIBE_RATE_LIMIT_CODE : VIBE_USAGE_LIMIT_CODE,
      message: mistralIssueMessage(throttled ? "throttle" : "vibe"),
    });
  }
  if (code === "compaction_replacement_too_large" || code === "compaction_request_too_large") {
    return makeProviderFailure({
      message:
        "Vibe couldn't shorten this conversation enough to continue. Raise Auto-compact after in the Vibe settings if you set it, or continue in a new thread.",
      class: "provider_error",
      code,
    });
  }
  const unavailable = typeof httpStatus === "number" && httpStatus >= 500;
  return makeProviderFailure({
    message: unavailable
      ? `Mistral's API is unavailable (HTTP ${httpStatus}). Try again later.`
      : "Vibe turn failed.",
    class: "provider_error",
    code: typeof code === "number" || typeof code === "string" ? String(code) : null,
  });
}

interface ProviderRetry {
  readonly failure: ReturnType<typeof makeProviderFailure>;
  readonly retry: OrchestrationV2ProviderRetry;
  readonly startedAt: DateTime.Utc;
  /** Vibe stopped retrying, which it also reports just before a stopped or failed turn ends. */
  cleared?: boolean;
}

const VIBE_RETRY_MESSAGES: Record<string, string> = {
  rate_limited: "The model is limiting requests",
  server_error: "The model's API is unavailable",
  timed_out: "The model did not answer in time",
  connection: "Vibe lost its connection to the model",
};

function vibeRetry(retrying: Record<string, unknown>, now: DateTime.Utc) {
  const { category, detail, retryAt, retryAttempt } = retrying;
  // Vibe's detail can hold raw server text, so show only a bare HTTP status.
  const status =
    typeof detail === "string" && /^HTTP \d{3}$/.test(detail.trim()) ? ` (${detail.trim()})` : "";
  const connection = category === "connection" || category === "timed_out";
  return {
    failure: makeProviderFailure({
      message: `${VIBE_RETRY_MESSAGES[String(category)] ?? "The model request failed"}${status}.`,
      class: connection ? "transport_error" : "provider_error",
      retryable: true,
    }),
    retry: {
      attempt: typeof retryAttempt === "number" ? Math.max(1, Math.trunc(retryAttempt)) : 1,
      maxAttempts: null,
      retryDelayMs:
        typeof retryAt === "number"
          ? Math.max(0, Math.trunc(retryAt - DateTime.toEpochMillis(now)))
          : null,
    },
  };
}

interface RunIdentity {
  readonly runId: RunId;
  readonly runAttemptId: RunAttemptId;
  readonly rootNodeId: NodeId;
  readonly ordinal: number;
  readonly providerTurnOrdinal: number;
  readonly model: string;
}

const providerGoalFromVibe = (goal: VibeAppServer.PublicGoal): OrchestrationV2ProviderGoal => ({
  objective: goal.objective,
  status: goal.status,
  tokensUsed: Math.max(0, goal.tokensUsed),
  tokenBudget: goal.tokenBudget ?? null,
  timeUsedSeconds: Math.max(0, goal.timeUsedSeconds),
});

const describeProviderGoal = (goal: OrchestrationV2ProviderGoal) =>
  `Goal ${goal.status.replace("_", " ")}: ${goal.objective}`;

interface GoalChain {
  readonly sessionId: string;
  readonly generation: string;
  readonly client: VibeClient;
  readonly goal: VibeAppServer.PublicGoal;
  readonly input: ProviderAdapter.ProviderAdapterTurnInput;
  readonly context: string;
  readonly admitted: Deferred.Deferred<void>;
  run: RunIdentity;
  turnId?: string;
  waiting?: OrchestrationV2ProviderTurn;
  stopping: boolean;
}

interface VibeConnection {
  readonly interactive: boolean;
  readonly canInspectStoredSession: boolean;
  pristine?: boolean;
  /** Whether this process opened its session for Plan mode, once it opened one. */
  planning?: boolean;
  /** The most access Vibe may have, counting a looser mode it did not confirm. */
  runtimeMode?: RuntimeMode;
  readonly client: VibeClient;
  readonly scope: Scope.Closeable;
  closing: boolean;
  attachedSessionId: string | undefined;
  unreconciledSessionId: string | undefined;
  fileToolCwd: string | undefined;
  /** The user's tools this process started with; undefined once the next turn has to reopen it. */
  toolsFingerprint: string | undefined;
}

const isTurnTerminalNotification = (method: string) =>
  method === "turn/completed" || method === "turn/interrupted" || method === "turn/failed";

const unconfirmedRequest = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag !== "VibeAppServerRequestError" || cause.code === "terminated";

const isCallbackClosed = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag === "VibeAppServerRequestError" && cause.code === "callback_closed";

const adapterError = (
  detail: string,
  extra?: { readonly cause?: unknown; readonly outcomeUnknown?: true },
) => new ProviderAdapter.ProviderAdapterProtocolError({ driver: VIBE_PROVIDER, detail, ...extra });

// Fixed detail only: raw server text stays in `cause` and must not reach the UI.
const protocolError = (cause: unknown) =>
  adapterError("Vibe app-server request failed.", { cause });

/** The request may have reached Vibe, so it must not be sent again. */
const unconfirmed = (detail: string, cause?: unknown) =>
  adapterError(detail, { outcomeUnknown: true, ...(cause === undefined ? {} : { cause }) });

const unconfirmedStart = (cause?: VibeAppServerError.VibeAppServerError) =>
  unconfirmed("Vibe did not confirm the turn start", cause);

interface AdoptionEvent {
  readonly replay: Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
  readonly sessionId?: string | undefined;
  readonly startedTurnId?: string | undefined;
  readonly historyEntryId?: string | undefined;
  readonly eventId?: number | undefined;
  readonly cancel?: Effect.Effect<boolean>;
  readonly recover?: (sessionId: string) => Effect.Effect<void>;
}

interface ThreadAdoption {
  readonly notifications: AdoptionEvent[];
  unconfirmedOpen?: "timeout" | "interrupted" | "unconfirmed";
  historyUnconfirmed?: true;
  snapshot?: {
    readonly state: VibeAppServer.PublicSessionState;
    readonly watermark: number | undefined;
  };
}

interface AdapterState {
  thread: OrchestrationV2ProviderThread | undefined;
  activeTurn:
    | {
        readonly providerTurn: OrchestrationV2ProviderTurn;
        readonly nativeTurnId: string;
        readonly run: RunIdentity | undefined;
        readonly runOrdinal: number;
        readonly input?: ProviderAdapter.ProviderAdapterTurnInput;
        providerRetry?: ProviderRetry;
        proposal?: Omit<Extract<OrchestrationV2PlanArtifact, { kind: "proposed_plan" }>, "status">;
      }
    | undefined;
  recoveredStop: AdapterState["activeTurn"];
  turnOrdinals: Map<string, number>;
  childSessions: Map<string, { active: boolean; child: Record<string, unknown> }>;
  observedTurns: Map<
    string,
    { readonly turn: OrchestrationV2ProviderTurn; readonly run: RunIdentity | undefined }
  >;
  startingRun: RunIdentity | undefined;
  startingInput: ProviderAdapter.ProviderAdapterTurnInput | undefined;
  /** An end Vibe sent before it answered the `turn/start` that names its turn. */
  unstartedTerminal:
    | { readonly nativeTurnId: string; readonly method: string; readonly params: unknown }
    | undefined;
  adoptingThread: AdoptionEvent[] | undefined;
  /** History entries by native id, so `history/entryUpdated` patches can be applied. */
  entries: Map<string, Record<string, unknown>>;
  historyEventIds: Map<string, number>;
  settledEntries: Set<string>;
  manualCompactions: Map<
    string,
    { readonly itemNativeId: string; readonly summary?: string | undefined }
  >;
  /** Terminals held back while a steer, callback reply, history reload or app read is in flight, by native turn id. */
  deferredTerminals: Map<
    string,
    {
      readonly method: string;
      readonly params: unknown;
      readonly turn: NonNullable<AdapterState["activeTurn"]>;
    }
  >;
  steering: number;
  /** T3 instructions ride on the prompt, so send each block once per app-server session. */
  instructionsDelivered: {
    orchestration: boolean;
    device: boolean;
    browser: boolean;
    runtime?: string;
  };
  /** The last mode Vibe was told may be Plan, so the next normal turn must say it ended. */
  mayBePlanning: boolean;
  /** Resumed turns carry no feedback mode, so they reuse the last one sent. */
  agentFeedback: AgentFeedbackMode;
  /** Maps a T3 runtime-request id to the native callback id answered via `callback/result`. */
  callbackByRequest: Map<
    RuntimeRequestId,
    {
      readonly callbackId: string;
      readonly delivered: Record<string, unknown>;
      sessionId: string;
      /** An answer is on its way to Vibe. */
      responding: boolean;
      closedAt?: DateTime.Utc;
      readonly runtimeRequest: OrchestrationV2RuntimeRequest;
      readonly turnItem: Extract<
        OrchestrationV2TurnItem,
        { type: "user_input_request" | "approval_request" }
      >;
    }
  >;
}

export const makeVibeAdapter = Effect.fn("makeVibeAdapter")(function* (
  options: VibeAdapterOptions,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const host = yield* ProviderHost.ProviderHost;
  const random = yield* SecureRandom.SecureRandom;

  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;

  // Vibe refuses to fork a session another process holds, so the holder has to do it.
  const openConnections = new Set<VibeConnection>();
  // Optimistic until a process reports its version; a refused fork falls back to a handoff.
  let nativeFork: { readonly version?: string; readonly supported: boolean } = { supported: true };
  const capabilities = () =>
    nativeFork.supported ? VibeProviderCapabilities : VibeHandoffForkCapabilities;

  const openSession = Effect.fn("VibeAdapter.openSession")(function* (
    input: ProviderAdapter.ProviderAdapterOpenSessionInput,
  ) {
    const cwd = input.runtimePolicy.cwd ?? host.paths.cwd;
    const environment = withAgentDeviceEnvironment(
      // Lets tools run from the agent's shell find their T3 thread, as Claude and Codex do.
      {
        ...options.environment,
        ...ProviderAdapter.runtimePolicyEnvironment(input.runtimePolicy),
        T3CODE_THREAD_ID: input.threadId,
      },
      yield* mcpSessions.read(input.threadId),
    );
    const sessionScope = yield* Scope.Scope;
    const termination = yield* Deferred.make<never, ProviderAdapter.ProviderAdapterProtocolError>();

    const spawnClient = Effect.fn("VibeAdapter.spawnClient")(function* (interactive = false) {
      const tools = (yield* mcpSessions.read(input.threadId))?.tools;
      const spawned = yield* spawnVibeAppServer({
        settings: options.settings,
        cwd,
        environment: vibeToolsEnvironment(environment, tools),
        clientName: "t3-code",
        capabilities: {
          callbackKinds: ["approval", "user_input"],
          childSessionEvents: true,
          mcpServerApps: true,
          ...(interactive
            ? { todoPlan: true, clientHooks: ["hooks/invoke"], clientHookDefinitions: goalHooks }
            : {}),
          clientTools: ["filesystem/read", "filesystem/write"],
        },
      }).pipe(
        Effect.timeout("30 seconds"),
        Effect.mapError(protocolError),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      );
      const { client, registeredClientHooks, protocolVersion } = spawned;
      if (
        interactive &&
        (protocolVersion !== 1 ||
          !goalHooks.every((hook) => registeredClientHooks?.includes(hook.id)))
      ) {
        return yield* adapterError(
          "Vibe did not register the required goal hooks. Update Vibe and try again.",
        );
      }
      const { version } = spawned.serverInfo;
      if (nativeFork.version !== version)
        nativeFork = { version, supported: protocolVersion === 1 };
      return {
        client,
        canInspectStoredSession: protocolVersion === 1,
        toolsFingerprint: tools?.fingerprint ?? "",
      };
    });

    const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterEvent>();
    const emit = (event: ProviderAdapter.ProviderAdapterEvent) =>
      Effect.asVoid(PubSub.publish(events, event));

    const childThreads = makeVibeChildThreads({
      instanceId: options.instanceId,
      derive: idAllocator.derive,
      emit,
    });

    const mcpAppCaptures = makeVibeMcpAppCaptures({
      snapshotMcpApp: host.snapshotMcpApp,
      emit,
      onSettled: Effect.suspend(() => flushDeferredTerminal),
    });

    const mcpSignIn = yield* makeVibeMcpSignIn({
      instanceId: options.instanceId,
      threadId: input.threadId,
      reportStartup: mcpSessions.reportStartup,
      mcpSession: mcpSessions.read(input.threadId),
      reopenForNextTurn: () => {
        connection.toolsFingerprint = undefined;
      },
      session: () => {
        const { client, scope, closing, attachedSessionId: sessionId } = connection;
        return closing || sessionId === undefined || state.thread === undefined
          ? undefined
          : { client, scope, sessionId, providerThreadId: state.thread.id };
      },
    });

    const emitProviderRetry = Effect.fnUntraced(function* (
      turn: NonNullable<AdapterState["activeTurn"]>,
      status: "running" | "completed" | "interrupted" | "cancelled",
      updatedAt: DateTime.Utc,
    ) {
      if (!turn.providerRetry) return;
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: makeProviderRetryTurnItem({
          ...turn.providerRetry,
          driver: VIBE_PROVIDER,
          threadId: input.threadId,
          runId: turn.run?.runId ?? null,
          nodeId: turn.providerTurn.nodeId,
          providerThreadId: turn.providerTurn.providerThreadId,
          providerTurnId: turn.providerTurn.id,
          itemOrdinal: FAILURE_ITEM_ORDINAL,
          status,
          updatedAt,
        }),
      });
      if (status !== "running") delete turn.providerRetry;
    });

    const updateProviderRetry = Effect.fnUntraced(function* (retrying: unknown) {
      const turn = state.activeTurn;
      if (!turn || retrying === undefined) return;
      const reported = asRecord(retrying);
      if (!reported) {
        if (turn.providerRetry) turn.providerRetry.cleared = true;
        return;
      }
      if (reported["turnId"] !== turn.nativeTurnId) return;
      const now = yield* DateTime.now;
      const next = vibeRetry(reported, now);
      // Vibe repeats a pending retry in every snapshot.
      if (!turn.providerRetry?.cleared && turn.providerRetry?.retry.attempt === next.retry.attempt)
        return;
      turn.providerRetry = { ...next, startedAt: turn.providerRetry?.startedAt ?? now };
      yield* emitProviderRetry(turn, "running", now);
    });

    const recoverProviderRetry = Effect.fnUntraced(function* (entry: Record<string, unknown>) {
      const turn = state.activeTurn;
      if (!turn?.providerRetry?.cleared) return;
      if (entry["turnId"] !== turn.nativeTurnId || entry["role"] === "user") return;
      yield* emitProviderRetry(turn, "completed", yield* DateTime.now);
    });

    const cancelCallback = Effect.fnUntraced(function* (
      requestId: RuntimeRequestId,
      resolvedAt: DateTime.Utc,
    ) {
      const pending = state.callbackByRequest.get(requestId);
      if (!pending) return;
      state.callbackByRequest.delete(requestId);
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: {
          ...pending.turnItem,
          status: "cancelled",
          completedAt: resolvedAt,
          updatedAt: resolvedAt,
        },
      });
      yield* emit({
        type: "runtime_request.updated",
        driver: VIBE_PROVIDER,
        threadId: input.threadId,
        runtimeRequest: { ...pending.runtimeRequest, status: "cancelled", resolvedAt },
      });
    });

    const findCallback = (callbackId: unknown, sessionId: unknown) =>
      [...state.callbackByRequest].find(
        ([, pending]) =>
          pending.callbackId === callbackId &&
          (sessionId === undefined || sessionId === pending.sessionId),
      );

    const forgetHistoryEntry = (id: string) => {
      state.entries.delete(id);
      state.historyEventIds.delete(id);
      state.settledEntries.delete(id);
    };

    const rememberHistoryEntry = (id: string, entry: Record<string, unknown>, eventId?: number) => {
      state.entries.set(id, entry);
      if (eventId !== undefined) state.historyEventIds.set(id, eventId);
      state.settledEntries.delete(id);
      if (isOpenHistoryEntry(entry)) return;
      state.settledEntries.add(id);
      if (state.settledEntries.size > MAX_SETTLED_HISTORY_ENTRIES) {
        forgetHistoryEntry(state.settledEntries.values().next().value!);
      }
    };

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
    const spawns = new Map<string, Spawn>();
    // Vibe hands the result of finished background work to the next turn, whoever starts it.
    let wakeGeneration = 0;
    // Work that ended during a turn, until the model is called again and reads it.
    let unreadWakes: Array<readonly [detail: string, OrchestrationV2Notification]> = [];
    const offerWake = Effect.fnUntraced(function* (
      detail: string,
      notification: OrchestrationV2Notification,
    ) {
      if (!state.thread) return;
      if (state.activeTurn || state.startingRun || chain) {
        unreadWakes.push([detail, notification]);
        return;
      }
      const generation = wakeGeneration;
      yield* continuationRequests.offer({
        threadId: input.threadId,
        providerThreadId: state.thread.id,
        driver: VIBE_PROVIDER,
        dispatchIfCurrent: (dispatch) =>
          Effect.suspend(() =>
            generation === wakeGeneration ? Effect.asSome(dispatch) : Effect.succeedNone,
          ),
        delivery: "message_text",
        detail,
        notification,
      });
    });

    const markWakesRead = (entry: Record<string, unknown>) => {
      if (vibeCallsModelAgain(entry)) unreadWakes = [];
    };
    /** Vibe leaves what ended after the turn's last reply for a next turn, which T3 has to start. */
    const offerUnreadWakes = (turnStatus: string) =>
      Effect.suspend(() => {
        const wakes = unreadWakes;
        unreadWakes = [];
        return turnStatus === "interrupted"
          ? Effect.void
          : Effect.forEach(wakes, (wake) => offerWake(...wake), { discard: true });
      });

    const backgroundProcesses = makeVibeBackgroundProcesses();
    const publishProcesses = Effect.fnUntraced(function* () {
      if (!state.thread) return;
      state.thread = {
        ...state.thread,
        pendingBackgroundTasks: backgroundProcesses.tasks(),
        updatedAt: yield* DateTime.now,
      };
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: state.thread,
        ...(!state.activeTurn ? { sessionScoped: true } : {}),
      });
    });
    const updateProcesses = Effect.fnUntraced(function* (
      ...reported: Parameters<typeof backgroundProcesses.update>
    ) {
      const { changed, ended } = backgroundProcesses.update(...reported);
      if (changed) yield* publishProcesses();
      const notification = backgroundWorkNotification(ended);
      if (notification) yield* offerWake(vibeProcessWakeDetail(ended), notification);
    });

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
          id: idAllocator.derive.turnItemFromProviderItem({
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

    const unique = <T>(matches: T[]) => (matches.length === 1 ? matches[0] : undefined);

    const updateSpawn = Effect.fnUntraced(function* (value: Record<string, unknown>) {
      const result = value["type"] === "agent_result";
      const path = nonEmpty(value["agentPath"]);
      const name = nonEmpty(value["name"]) ?? path?.split("/").at(-1);
      const childId =
        nonEmpty(value[result ? "childSessionId" : "id"]) ??
        (path
          ? unique(
              [...state.childSessions].filter(([, { child }]) => child["agentPath"] === path),
            )?.[0]
          : undefined);
      const entries = [...spawns.entries()];
      const match =
        (childId && entries.find(([, spawn]) => spawn.childId === childId)) ||
        unique(entries.filter(([, spawn]) => name && spawn.name === name));
      if (!match) return;
      const [entryId, spawn] = match;
      if (childId && spawn.childId && spawn.childId !== childId) return;
      if (!childId && path && spawn.childId) {
        const knownPath = nonEmpty(state.childSessions.get(spawn.childId)?.child["agentPath"]);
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
      yield* offerWake(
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

    const projectHistoryEntry = Effect.fnUntraced(function* (
      entry: Record<string, unknown>,
      nativeItemId: string,
      threadId: ThreadId,
      update?: {
        readonly previous: Record<string, unknown> | undefined;
        readonly patch?: ReadonlyArray<unknown>;
        readonly replaceOutput?: boolean;
      },
    ) {
      if (!state.thread) return;
      if (entry["type"] === "callback") {
        const status = asRecord(entry["state"])?.["status"];
        const pending =
          status === "expired" || status === "cancelled" || (chain && status === "answered")
            ? findCallback(entry["callbackId"], entry["sessionId"])
            : undefined;
        if (
          pending &&
          (!chain ||
            (entry["turnId"] === chain.turnId &&
              entry["sessionId"] === pending[1].sessionId &&
              entry["relatedEntryId"] === pending[1].delivered["relatedEntryId"]))
        ) {
          const closedAt = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
          if (chain && pending[1].responding) {
            pending[1].closedAt = closedAt;
            return;
          }
          yield* cancelCallback(pending[0], closedAt);
          if (chain && state.deferredTerminals.size)
            yield* flushDeferredTerminal.pipe(Effect.forkIn(connection.scope));
        }
        return;
      }
      const nativeTurnId = nonEmpty(entry["turnId"]);
      const observed =
        nativeTurnId === undefined ? undefined : state.observedTurns.get(nativeTurnId);
      const attribution = {
        runId: observed?.run?.runId ?? null,
        nodeId: observed?.turn.nodeId ?? null,
        providerTurnId: observed?.turn.id ?? null,
      };
      if (entry["type"] === "agent_result") {
        yield* updateSpawn(entry);
        return;
      }
      const streaming = entry["generationStatus"] === "in_progress";
      const manualCompaction =
        entry["type"] === "checkpoint" &&
        entry["kind"] === "compaction" &&
        nativeTurnId !== undefined
          ? state.manualCompactions.get(nativeTurnId)
          : undefined;
      const itemIdentity = {
        driver: VIBE_PROVIDER,
        providerThreadId: state.thread.id,
        nativeItemId: manualCompaction?.itemNativeId ?? nativeItemId,
      };
      if (entry["type"] !== "message") {
        const timestamp = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
        const projected = vibeHistoryTurnItem(
          {
            id: idAllocator.derive.turnItemFromProviderItem(itemIdentity),
            threadId,
            ...attribution,
            providerThreadId: state.thread.id,
            nativeItemRef: manualCompaction ? null : nativeRef(nativeItemId),
            parentItemId: null,
            ordinal: 0,
            startedAt: null,
            completedAt:
              ((entry["type"] === "reasoning" || entry["type"] === "checkpoint") && !streaming) ||
              vibeEffectSettled(entry)
                ? timestamp
                : null,
            updatedAt: timestamp,
          },
          entry,
        );
        const turnItem =
          projected?.type === "compaction"
            ? {
                ...projected,
                driver: VIBE_PROVIDER,
                ...(manualCompaction?.summary !== undefined
                  ? { summary: manualCompaction.summary }
                  : {}),
              }
            : projected;
        const detail = asRecord(entry["detail"]);
        if (
          observed &&
          turnItem?.type === "dynamic_tool" &&
          detail?.["kind"] === "subagent" &&
          (turnItem.toolName === "agents.spawn" || turnItem.toolName === "subagent.spawn")
        ) {
          const previous = spawns.get(nativeItemId);
          const childId = nonEmpty(detail["childSessionId"]) ?? previous?.childId;
          const name =
            nonEmpty(detail["agentName"]) ?? nonEmpty(asRecord(detail["display"])?.["message"]);
          const args = asRecord(detail["input"]);
          const task: OrchestrationV2Subagent = {
            id: idAllocator.derive.nodeFromProviderItem({
              driver: VIBE_PROVIDER,
              nativeItemId: turnItem.id,
            }),
            threadId,
            runId: attribution.runId,
            parentNodeId: observed.turn.nodeId,
            origin: "provider_native",
            createdBy: "agent",
            driver: VIBE_PROVIDER,
            providerInstanceId: options.instanceId,
            providerThreadId: state.thread.id,
            childThreadId: previous?.task.childThreadId ?? null,
            nativeTaskRef: nativeRef(childId ?? nativeItemId),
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
            ? state.childSessions.get(childId)?.child
            : name && ![...spawns].some(([id, other]) => id !== nativeItemId && other.name === name)
              ? unique(
                  [...state.childSessions.values()].filter(({ child }) => child["name"] === name),
                )?.child
              : undefined;
          const spawn: Spawn = {
            task,
            turn: observed.turn,
            childId,
            name,
            input: previous?.input ?? state.activeTurn?.input,
            hasResult: false,
            ...(previous?.stopping ? { stopping: previous.stopping } : {}),
          };
          if (child) applyChild(spawn, child, timestamp);
          spawns.set(nativeItemId, spawn);
          if (!previous || !Equal.equals(previous.task, spawn.task)) {
            yield* publishSpawn(nativeItemId, spawn);
          }
          return;
        }
        if (turnItem?.type === "compaction" && turnItem.status === "completed") {
          state.instructionsDelivered = { orchestration: false, device: false, browser: false };
        }
        if (turnItem?.type === "todo_list" && turnItem.nodeId) {
          yield* emit({
            type: "plan.updated",
            driver: VIBE_PROVIDER,
            plan: {
              id: turnItem.planId,
              threadId,
              runId: turnItem.runId,
              nodeId: turnItem.nodeId,
              kind: "todo_list",
              status: turnItem.steps.every((step) => step.status === "completed")
                ? "completed"
                : "active",
              steps: turnItem.steps,
            },
          });
        }
        if (turnItem?.type === "command_execution" && turnItem.completedAt === null) {
          const { output, ...lifecycle } = turnItem;
          const outputOnly = update?.patch?.every((operation) => {
            const path = asRecord(operation)?.["path"];
            return path === "/state/outputText" || path === "/updatedAt";
          });
          if (!outputOnly) {
            yield* emit({ type: "turn_item.updated", driver: VIBE_PROVIDER, turnItem: lifecycle });
          }
          const previous = nonEmpty(asRecord(update?.previous?.["state"])?.["outputText"]) ?? "";
          const current = nonEmpty(asRecord(entry["state"])?.["outputText"]) ?? output ?? "";
          if (current !== previous || update?.previous === undefined || update.replaceOutput) {
            // With no earlier entry the hub may still hold this command's output: replace it.
            const appended =
              update?.previous !== undefined &&
              !update.replaceOutput &&
              current.startsWith(previous);
            yield* emit({
              type: "command_output.delta",
              driver: VIBE_PROVIDER,
              threadId,
              itemId: turnItem.id,
              chunk: appended ? current.slice(previous.length) : current,
              ...(appended ? {} : { replace: true as const }),
            });
          }
          return;
        }
        if (turnItem?.type === "dynamic_tool") {
          yield* mcpAppCaptures.publish({
            turnItem,
            entry,
            client: connection.client,
            sessionId: sessionIdOf(),
            scope: connection.scope,
          });
          return;
        }
        if (turnItem) yield* emit({ type: "turn_item.updated", driver: VIBE_PROVIDER, turnItem });
        return;
      }
      const role = nonEmpty(entry["role"]);
      // User input is echoed back as a history entry and the app already owns it; system
      // entries are not conversation. Only assistant entries become messages.
      if (role !== "assistant") return;
      const text = entryText(entry);
      if (!text) return;
      const messageId = idAllocator.derive.messageFromProviderItem(itemIdentity);
      const turnItemId = idAllocator.derive.turnItemFromProviderItem(itemIdentity);
      const timestamp = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
      const base = {
        id: turnItemId,
        threadId,
        ...attribution,
        providerThreadId: state.thread.id,
        nativeItemRef: nativeRef(nativeItemId),
        parentItemId: null,
        ordinal: 0,
        status: streaming ? ("running" as const) : ("completed" as const),
        title: null,
        startedAt: null,
        completedAt: streaming ? null : timestamp,
        updatedAt: timestamp,
      };
      if (
        state.activeTurn?.input?.runtimePolicy.interactionMode === "plan" &&
        state.activeTurn.nativeTurnId === nativeTurnId &&
        attribution.nodeId
      ) {
        const planId = PlanId.make(`vibe-plan-${turnItemId}`);
        const plan = {
          id: planId,
          threadId,
          runId: attribution.runId,
          nodeId: attribution.nodeId,
          kind: "proposed_plan" as const,
          markdown: text,
        };
        const previous = state.activeTurn.proposal;
        if (previous && previous.id !== planId) {
          yield* emit({
            type: "plan.updated",
            driver: VIBE_PROVIDER,
            plan: { ...previous, status: "superseded" },
          });
        }
        state.activeTurn.proposal = plan;
        yield* emit({
          type: "plan.updated",
          driver: VIBE_PROVIDER,
          plan: { ...plan, status: "draft" },
        });
        yield* emit({
          type: "turn_item.updated",
          driver: VIBE_PROVIDER,
          turnItem: {
            ...base,
            type: "proposed_plan",
            planId,
            markdown: text,
            streaming,
          },
        });
        return;
      }
      const message: OrchestrationV2ConversationMessage = {
        createdBy: "agent",
        creationSource: "provider",
        id: messageId,
        threadId,
        runId: attribution.runId,
        nodeId: attribution.nodeId,
        role: "assistant",
        text,
        attachments: [],
        streaming,
        createdAt: entryTime(entry, "createdAt") ?? timestamp,
        updatedAt: timestamp,
      };
      const item = {
        ...base,
        type: "assistant_message" as const,
        messageId,
        text,
        textOmitted: true as const,
        streaming,
      };
      yield* emit({ type: "message.updated", driver: VIBE_PROVIDER, message });
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: item as OrchestrationV2TurnItem,
      });
    });

    const now = yield* DateTime.now;
    const providerSessionId = input.providerSessionId;
    const providerSession: OrchestrationV2ProviderSession = {
      id: providerSessionId,
      driver: VIBE_PROVIDER,
      providerInstanceId: options.instanceId,
      status: "ready",
      cwd,
      model: input.modelSelection.model || null,
      capabilities: VibeProviderCapabilities,
      createdAt: now,
      updatedAt: now,
      lastError: null,
    };
    const state: AdapterState = {
      thread: undefined,
      activeTurn: undefined,
      recoveredStop: undefined,
      turnOrdinals: new Map(),
      childSessions: new Map(),
      observedTurns: new Map(),
      startingRun: undefined,
      startingInput: undefined,
      unstartedTerminal: undefined,
      adoptingThread: undefined,
      entries: new Map(),
      historyEventIds: new Map(),
      settledEntries: new Set(),
      manualCompactions: new Map(),
      deferredTerminals: new Map(),
      steering: 0,
      callbackByRequest: new Map(),
      instructionsDelivered: { orchestration: false, device: false, browser: false },
      mayBePlanning: false,
      agentFeedback: "off",
    };

    const steerReceipts = makeVibeSteerReceipts();
    let chain: GoalChain | undefined;
    let activating: Deferred.Deferred<void> | undefined;
    let goalReadVersion = 0;
    const projectGoal = Effect.fnUntraced(function* (goal: VibeAppServer.PublicGoal | null) {
      if (!state.thread) return;
      goalReadVersion++;
      const projected = goal === null ? null : providerGoalFromVibe(goal);
      if (Equal.equals(state.thread.goal ?? null, projected)) return;
      state.thread = { ...state.thread, goal: projected, updatedAt: yield* DateTime.now };
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: state.thread,
        ...(!state.activeTurn ? { sessionScoped: true } : {}),
      });
    });

    let workspaceCwd: string | undefined;
    let lastCommands: ReturnType<typeof vibeSlashCommandsFromSkills> | undefined;
    let contextReading: unknown;
    let contextEventId: number | undefined;
    let contextModel: string | undefined;
    let contextWindow: VibeContextWindow | null | undefined;
    /** The model whose auto-compact limit this session was given; Vibe keeps one per model. */
    let compactionLimitModel: string | undefined;
    let contextVersion = 0;
    let retryWindowAt = 0;
    const invalidateWindow = () => {
      contextVersion++;
      contextWindow = undefined;
    };

    const adoptContext = (
      session: VibeAppServer.PublicSessionState["session"],
      watermark: number | undefined,
    ) => {
      contextReading = session.contextUsage;
      contextEventId = watermark;
      contextModel = session.model ?? undefined;
      compactionLimitModel = undefined;
      invalidateWindow();
    };

    const fetchWindow = (sessionId: string) =>
      connection.client.sessionContextRead(sessionId).pipe(
        Effect.timeout("1 second"),
        Effect.map(({ breakdown }): VibeContextWindow | null => {
          const { contextWindow: maxTokens, compactionThreshold = 0 } = breakdown;
          if (!Number.isSafeInteger(maxTokens) || maxTokens <= 0) return null;
          return Number.isSafeInteger(compactionThreshold) && compactionThreshold > 0
            ? { maxTokens, autoCompactThreshold: compactionThreshold }
            : { maxTokens };
        }),
        Effect.orElseSucceed(() => null),
      );

    /**
     * Applies the user's auto-compact limit to `model` for this session only. Vibe's own setting
     * for all models gives way to a model's built-in limit, so the model's entry has to be set.
     * Answers whether the limit changed.
     */
    const limitCompaction = Effect.fn("VibeAdapter.limitCompaction")(function* (
      sessionId: string,
      model: string,
    ) {
      const threshold = Number(options.settings.autoCompactThreshold);
      if (threshold === 0 || compactionLimitModel === model) return false;
      const key = model.replaceAll("~", "~0").replaceAll("/", "~1");
      const problem = yield* connection.client
        .configWrite({
          sessionId,
          ops: [
            {
              op: "set",
              path: `/models/${key}/auto_compact_threshold`,
              value: threshold,
              targetLayer: "overrides",
            },
          ],
          reason: "T3 Code auto-compact",
        })
        .pipe(
          Effect.timeout("10 seconds"),
          Effect.map((written) =>
            written.rejected || written.failures?.length
              ? (written.reason ?? written.failures?.join("; ") ?? "rejected")
              : undefined,
          ),
          Effect.catch((cause) => Effect.succeed(cause.message)),
        );
      // The turn can still run on the model's own limit, which is the one T3 then shows.
      if (problem !== undefined) {
        yield* Effect.logWarning("Vibe did not take the auto-compact limit.", { model, problem });
        return false;
      }
      compactionLimitModel = model;
      return true;
    });

    const contextSnapshot = () => {
      const reading = asRecord(contextReading);
      if (!reading) return null;
      const { inputTokens = 0, outputTokens = 0 } = reading;
      if (
        typeof inputTokens !== "number" ||
        typeof outputTokens !== "number" ||
        !Number.isSafeInteger(inputTokens) ||
        !Number.isSafeInteger(outputTokens) ||
        inputTokens < 0 ||
        outputTokens < 0 ||
        !Number.isSafeInteger(inputTokens + outputTokens) ||
        (reading["inputTokens"] === undefined && reading["outputTokens"] === undefined)
      )
        return null;
      return {
        usedTokens: inputTokens + outputTokens,
        inputTokens,
        outputTokens,
        ...contextWindow,
      };
    };

    const publishContext = Effect.fnUntraced(function* () {
      const contextUsage = contextSnapshot();
      if (!state.thread || Equal.equals(state.thread.contextUsage ?? null, contextUsage)) return;
      state.thread = { ...state.thread, contextUsage, updatedAt: yield* DateTime.now };
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: state.thread,
        ...(!state.activeTurn ? { sessionScoped: true } : {}),
      });
    });

    const sessionIdOf = () => state.thread?.nativeThreadRef?.nativeId ?? undefined;
    const historyReloads = new Map<string, { revision: number }>();
    const historyReloadLock = yield* Semaphore.make(1);
    const notificationProjectionLock = yield* Semaphore.make(1);

    // The notification reader also delivers RPC replies. Never wait for one in a patch handler.
    const refreshWindow = Effect.fnUntraced(function* (sessionId: string) {
      if (contextWindow || !contextSnapshot()) return;
      if (contextWindow === null && (yield* Clock.currentTimeMillis) < retryWindowAt) return;
      const version = contextVersion;
      contextWindow = null;
      retryWindowAt = Infinity;
      yield* fetchWindow(sessionId).pipe(
        Effect.flatMap((limit) =>
          notificationProjectionLock.withPermits(1)(
            Effect.gen(function* () {
              if (contextVersion !== version || sessionIdOf() !== sessionId) return;
              if (!limit) {
                retryWindowAt = (yield* Clock.currentTimeMillis) + 30_000;
                return;
              }
              contextWindow = limit;
              yield* publishContext();
            }),
          ),
        ),
        Effect.forkIn(connection.scope),
      );
    });

    const projectContext = Effect.fnUntraced(function* (sessionId: string) {
      yield* publishContext();
      yield* refreshWindow(sessionId);
    });
    const hasLiveChild = () =>
      [...state.childSessions.values()].some(({ active }) => active) ||
      [...state.callbackByRequest.values()].some(({ sessionId }) => sessionId !== sessionIdOf());
    const historyNotificationEntryId = (method: string, record: Record<string, unknown>) =>
      method === "history/entryUpdated"
        ? nonEmpty(record["entryId"])
        : method === "history/entryAdded"
          ? nonEmpty(asRecord(record["entry"])?.["id"])
          : undefined;

    const promptSuggestionsEnabled = input.promptSuggestions ?? Effect.succeed(false);
    const runPromptSampler = makeLatestPromptSampler(
      sessionScope,
      "orchestration-v2.vibe-prompt-suggestion-failed",
    );
    const samplePromptSuggestion = Effect.fn("VibeAdapter.samplePromptSuggestion")(function* (
      client: VibeClient,
      nativeSessionId: string,
      nativeTurnId: string,
      turnInput: ProviderAdapter.ProviderAdapterTurnInput,
      isCurrent: () => boolean,
    ) {
      if (!(yield* promptSuggestionsEnabled) || !isCurrent()) return;
      const result = yield* client
        .sessionSuggestPrompt({ sessionId: nativeSessionId })
        .pipe(Effect.timeout("15 seconds"));
      const text = offerablePromptSuggestion(turnInput, result.text ?? "");
      if (
        text === null ||
        !(yield* promptSuggestionsEnabled) ||
        !isCurrent() ||
        state.observedTurns.get(nativeTurnId)?.run?.runId !== turnInput.runId
      ) {
        return;
      }
      yield* emit({
        type: "prompt_suggestion.updated",
        driver: VIBE_PROVIDER,
        threadId: turnInput.threadId,
        runId: turnInput.runId,
        text,
      });
    });

    const hasBackgroundWork = () =>
      chain !== undefined || hasLiveChild() || !backgroundProcesses.isEmpty();

    const updateThread = Effect.fnUntraced(function* (
      status: "active" | "idle",
      expectedTurnId: string | undefined,
    ) {
      const updatedAt = yield* DateTime.now;
      if (!state.thread || state.activeTurn?.nativeTurnId !== expectedTurnId) return;
      state.thread = { ...state.thread, status, updatedAt };
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: state.thread,
      });
    });

    const recordChildSession = Effect.fnUntraced(function* (value: unknown) {
      const child = asRecord(value);
      const id = nonEmpty(child?.["id"]);
      const status = asRecord(child?.["status"])?.["type"];
      if (!id || !child) return;
      const previous = state.childSessions.get(id)?.child;
      const previousTime = previous && entryTime(previous, "updatedAt");
      const timestamp = entryTime(child, "updatedAt");
      if (previousTime && timestamp && DateTime.isLessThan(timestamp, previousTime)) return;
      const active = status === "running" || status === "blocked";
      state.childSessions.set(id, { active, child });
      yield* updateSpawn(child);
      if (!active && status !== undefined) {
        for (const [requestId, request] of state.callbackByRequest) {
          if (request.sessionId === id && !request.responding) {
            yield* cancelCallback(requestId, yield* DateTime.now);
          }
        }
      }
    });

    const finishWaiting = Effect.fnUntraced(function* (
      owner: GoalChain,
      status: "completed" | "interrupted",
    ) {
      const turn = owner.waiting;
      if (chain !== owner || !turn) return;
      chain = undefined;
      yield* updateThread("idle", undefined);
      yield* emit({
        type: "turn.terminal",
        driver: VIBE_PROVIDER,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: owner.run.ordinal,
        threadDisposition: "reusable",
        status,
        failure: null,
      });
      yield* offerUnreadWakes(status);
    });

    const pauseOwned = Effect.fnUntraced(function* (owner: GoalChain) {
      if (
        chain !== owner ||
        connection.client !== owner.client ||
        connection.attachedSessionId !== owner.sessionId
      )
        return;
      owner.stopping = true;
      const paused = yield* owner.client
        .goalSet({
          sessionId: owner.sessionId,
          expectedGoalId: owner.goal.goalId,
          expectedRevision: owner.goal.revision,
          status: "paused",
        })
        .pipe(Effect.timeoutOption("3 seconds"), Effect.orElseSucceed(Option.none));
      if (chain === owner && Option.isSome(paused)) yield* projectGoal(paused.value.goal);
    });

    const checkGoalEnd = Effect.fnUntraced(function* (
      owner: GoalChain,
      turn: OrchestrationV2ProviderTurn,
    ) {
      const read = yield* owner.client
        .goalGet({ sessionId: owner.sessionId })
        .pipe(Effect.timeoutOption("3 seconds"), Effect.orElseSucceed(Option.none));
      if (chain !== owner || owner.waiting !== turn) return;
      if (Option.isSome(read)) {
        const current = read.value.goal ?? null;
        yield* projectGoal(current);
        if (!sameGoal(owner.goal, current)) {
          return yield* finishWaiting(
            owner,
            current === null || current.status === "complete" ? "completed" : "interrupted",
          );
        }
      }
      // Vibe schedules continuations on an idle tick. A lost tick must not pin the run.
      yield* Effect.sleep("10 seconds");
      if (chain === owner && owner.waiting === turn) {
        yield* pauseOwned(owner);
        yield* finishWaiting(owner, "interrupted");
      }
    });

    const applyCompactionHandoff = Effect.fnUntraced(function* (record: Record<string, unknown>) {
      const previousSessionId = nonEmpty(record["oldSessionId"]);
      const decoded = decodeNativeSessionState(record["state"]);
      if (previousSessionId === undefined || Option.isNone(decoded) || !state.thread) return;
      const nativeState = decoded.value;
      const nativeSessionId = nativeState.session.id;
      if ((nonEmpty(record["sessionId"]) ?? nativeSessionId) !== nativeSessionId) return;
      const currentSessionId = sessionIdOf() ?? connection.attachedSessionId;
      if (currentSessionId !== previousSessionId) return;

      const changedSession = nativeSessionId !== previousSessionId;
      const compactedOwner = chain;
      if (compactedOwner) {
        compactedOwner.stopping = true;
        yield* finishWaiting(compactedOwner, "interrupted");
      }
      const previousEntries = new Map(state.entries);
      const updatedAt = yield* DateTime.now;
      const watermark =
        typeof record["eventId"] === "number" ? record["eventId"] : nativeState.eventId;
      if (changedSession) {
        connection.attachedSessionId = nativeSessionId;
        connection.unreconciledSessionId = undefined;
        for (const pending of state.callbackByRequest.values()) {
          if (pending.sessionId === previousSessionId) pending.sessionId = nativeSessionId;
        }
        for (const [nativeTurnId, deferred] of state.deferredTerminals) {
          const params = asRecord(deferred.params);
          if (params?.["sessionId"] === previousSessionId) {
            state.deferredTerminals.set(nativeTurnId, {
              ...deferred,
              params: {
                ...params,
                sessionId: nativeSessionId,
                turn: { ...asRecord(params["turn"]), sessionId: nativeSessionId },
              },
              turn: {
                ...deferred.turn,
                providerTurn: {
                  ...deferred.turn.providerTurn,
                  nativeThreadRef: nativeRef(nativeSessionId),
                },
              },
            });
          }
        }
      }

      state.instructionsDelivered = { orchestration: false, device: false, browser: false };
      state.entries.clear();
      state.historyEventIds.clear();
      state.settledEntries.clear();
      historyReloads.clear();
      for (const item of nativeState.history ?? []) {
        const entry = asRecord(item);
        const entryId = nonEmpty(entry?.["id"]);
        if (entry && entryId) rememberHistoryEntry(entryId, entry, watermark);
      }
      if (nativeState.childSessions !== undefined) {
        const reported = new Set(
          nativeState.childSessions.map((child) => nonEmpty(asRecord(child)?.["id"])),
        );
        for (const id of state.childSessions.keys()) {
          if (reported.has(id)) continue;
          yield* recordChildSession({ id, status: { type: "closed" } });
          state.childSessions.delete(id);
        }
        state.childSessions.clear();
        for (const child of nativeState.childSessions) yield* recordChildSession(child);
      }

      adoptContext(nativeState.session, watermark);
      if (!changedSession) yield* projectContext(nativeSessionId);
      if (changedSession) {
        state.thread = {
          ...state.thread,
          contextUsage: contextSnapshot(),
          nativeThreadRef: nativeRef(nativeSessionId),
          updatedAt,
        };
        yield* emit({
          type: "provider_thread.updated",
          driver: VIBE_PROVIDER,
          providerThread: state.thread,
        });
        yield* refreshWindow(nativeSessionId);
        const active = state.activeTurn;
        if (active) {
          const migrated = state.deferredTerminals.get(active.nativeTurnId)?.turn ?? {
            ...active,
            providerTurn: { ...active.providerTurn, nativeThreadRef: nativeRef(nativeSessionId) },
          };
          const { providerTurn } = migrated;
          state.activeTurn = migrated;
          state.observedTurns.set(active.nativeTurnId, { turn: providerTurn, run: active.run });
          yield* emit({ type: "provider_turn.updated", driver: VIBE_PROVIDER, providerTurn });
        }
      }

      yield* updateProcesses(nativeState.backgroundProcesses, watermark, true);
      if (connection.interactive) yield* projectGoal(nativeState.session.goal ?? null);
      const target = compactedOwner?.turnId;
      if (
        target &&
        compactedOwner &&
        chain === compactedOwner &&
        state.activeTurn?.nativeTurnId === target
      ) {
        // The handoff invalidates the hook generation. Only interrupt the already admitted turn.
        const attached = connection;
        yield* attached.client
          .turnInterrupt({ sessionId: nativeSessionId, expectedTurnId: target })
          .pipe(
            Effect.timeout("5 seconds"),
            Effect.ignore,
            Effect.andThen(Effect.sleep("10 seconds")),
            Effect.andThen(
              Effect.suspend(() =>
                chain === compactedOwner && state.activeTurn?.nativeTurnId === target
                  ? Deferred.fail(
                      termination,
                      unconfirmed("Vibe did not confirm the goal stopped after compaction."),
                    )
                  : Effect.void,
              ),
            ),
            Effect.forkIn(attached.scope),
          );
      }
      for (const item of nativeState.history ?? []) {
        const entry = asRecord(item);
        const entryId = nonEmpty(entry?.["id"]);
        if (
          entry &&
          entryId &&
          compactedOwner &&
          entry["type"] === "callback" &&
          entry["sessionId"] === nativeSessionId
        ) {
          yield* projectHistoryEntry(entry, entryId, input.threadId);
          continue;
        }
        if (
          !entry ||
          !entryId ||
          entry["type"] !== "checkpoint" ||
          entry["kind"] !== "compaction"
        ) {
          continue;
        }
        const previous = previousEntries.get(entryId);
        if (
          previous?.["generationStatus"] === entry["generationStatus"] &&
          previous?.["message"] === entry["message"] &&
          Equal.equals(previous?.["details"], entry["details"])
        ) {
          continue;
        }
        yield* projectHistoryEntry(entry, entryId, input.threadId, { previous });
      }
    });

    // Notifications include streaming deltas; avoid a span for each update.
    const onNotification = Effect.fnUntraced(function* (
      method: string,
      params: unknown,
      persistedTurn?: OrchestrationV2ProviderTurn,
      deferredTurn?: AdapterState["activeTurn"],
    ) {
      const record = asRecord(params) ?? {};
      const notificationSessionId = nonEmpty(record["sessionId"]);
      const currentSessionId = sessionIdOf();
      yield* mcpSignIn.onNotification(method, record);
      if (method === "runtime/updated") {
        if (
          !workspaceCwd ||
          !options.onWorkspaceRescan ||
          !currentSessionId ||
          notificationSessionId !== currentSessionId
        )
          return;
        const skills = decodeRuntimeSkills(asRecord(record["runtime"])?.["skills"]);
        if (Option.isNone(skills)) return;
        const commands = vibeSlashCommandsFromSkills(skills.value);
        if (!Equal.equals(lastCommands, commands)) {
          lastCommands = commands;
          yield* options.onWorkspaceRescan(workspaceCwd);
        }
        return;
      }
      if (method === "session/compacted") {
        yield* applyCompactionHandoff(record);
        return;
      }
      const childSession =
        notificationSessionId !== undefined && state.childSessions.has(notificationSessionId);
      if (
        notificationSessionId !== undefined &&
        currentSessionId !== undefined &&
        notificationSessionId !== currentSessionId
      ) {
        if (!childSession || !method.startsWith("history/entry")) return;
        const entry = yield* childThreads.receive(notificationSessionId, method, record);
        if (entry === undefined) {
          const entryId = nonEmpty(record["entryId"]);
          if (entryId) yield* reloadHistoryEntry(notificationSessionId, entryId, true);
          return;
        }
        if (entry["type"] !== "callback") return;
      }
      if (method === "session/snapshot") {
        const eventId = record["eventId"];
        const snapshot = asRecord(record["state"]);
        yield* updateProcesses(
          snapshot?.["backgroundProcesses"],
          typeof eventId === "number" ? eventId : undefined,
        );
        yield* updateProviderRetry(snapshot?.["retrying"]);
        return;
      }
      if (method === "session/childSessionUpdated") {
        if (notificationSessionId === currentSessionId)
          yield* recordChildSession(record["childSession"]);
        return;
      }
      if (method === "session/updated") {
        // A buffered patch can predate the session snapshot adopted on resume.
        const owner = chain;
        const patch = record["patch"];
        const eventId = record["eventId"];
        if (
          currentSessionId &&
          notificationSessionId === currentSessionId &&
          Array.isArray(patch) &&
          (typeof eventId !== "number" || contextEventId === undefined || eventId > contextEventId)
        ) {
          const changes = patch.filter((op) => {
            const path = asRecord(op)?.["path"];
            return (
              path === "/model" ||
              path === "/contextUsage" ||
              (typeof path === "string" && path.startsWith("/contextUsage/"))
            );
          });
          if (changes.length) {
            const next = applyVibeHistoryPatch(
              { contextUsage: contextReading, model: contextModel },
              changes,
            );
            contextReading = next["contextUsage"];
            const model = nonEmpty(next["model"]);
            if (model !== contextModel) invalidateWindow();
            contextModel = model;
            if (typeof eventId === "number") contextEventId = eventId;
            yield* projectContext(currentSessionId);
          }
        }
        if (
          owner &&
          !owner.stopping &&
          !owner.waiting &&
          notificationSessionId === owner.sessionId &&
          Array.isArray(patch) &&
          patch.some((op) => {
            const path = asRecord(op)?.["path"];
            return path === "/goal" || (typeof path === "string" && path.startsWith("/goal/"));
          })
        ) {
          const version = ++goalReadVersion;
          yield* owner.client.goalGet({ sessionId: owner.sessionId }).pipe(
            Effect.timeout("3 seconds"),
            Effect.flatMap((result) =>
              version === goalReadVersion && chain === owner && !owner.waiting && !owner.stopping
                ? projectGoal(result.goal ?? null)
                : Effect.void,
            ),
            Effect.ignore,
            Effect.forkIn(connection.scope),
          );
        }
        return;
      }
      const eventId = record["eventId"];
      const historyEntryId = historyNotificationEntryId(method, record);
      const historyEventId = !childSession && typeof eventId === "number" ? eventId : undefined;
      const projectedEventId =
        historyEntryId === undefined ? undefined : state.historyEventIds.get(historyEntryId);
      if (
        historyEventId !== undefined &&
        projectedEventId !== undefined &&
        historyEventId <= projectedEventId
      )
        return;
      if (method === "turn/started") {
        const turn = asRecord(record["turn"]);
        const nativeTurnId = nonEmpty(turn?.["id"]);
        if (!nativeTurnId || !state.thread) return;
        yield* Effect.forEach(
          steerReceipts.read(nativeTurnId, nonEmpty(turn?.["inputEntryId"])),
          emit,
          { discard: true },
        );
        const startedAt =
          entryTime(turn ?? {}, "startedAt") ?? persistedTurn?.startedAt ?? (yield* DateTime.now);
        const providerTurnId =
          persistedTurn?.id ??
          idAllocator.derive.providerTurn({
            driver: VIBE_PROVIDER,
            nativeTurnId,
          });
        if (state.observedTurns.has(nativeTurnId)) return;
        if (
          connection.interactive &&
          !persistedTurn &&
          (!state.startingRun || chain?.turnId !== nativeTurnId)
        )
          return;
        const run = state.startingRun;
        const startingInput = state.startingInput;
        state.startingRun = undefined;
        state.startingInput = undefined;
        let ordinal =
          run?.providerTurnOrdinal ??
          persistedTurn?.ordinal ??
          state.turnOrdinals.get(nativeTurnId);
        if (ordinal === undefined) {
          ordinal = 1;
          for (const assigned of state.turnOrdinals.values())
            ordinal = Math.max(ordinal, assigned + 1);
        }
        state.turnOrdinals.set(nativeTurnId, ordinal);
        const model = run?.model ?? persistedTurn?.model;
        const providerTurn: OrchestrationV2ProviderTurn = {
          id: providerTurnId,
          providerThreadId: state.thread.id,
          nodeId:
            run?.rootNodeId ??
            persistedTurn?.nodeId ??
            state.thread.ownerNodeId ??
            NodeId.make(`vibe-root-${nativeTurnId}`),
          runAttemptId: run?.runAttemptId ?? persistedTurn?.runAttemptId ?? null,
          nativeTurnRef: persistedTurn?.nativeTurnRef ?? nativeRef(nativeTurnId),
          ...(persistedTurn?.nativeThreadRef === undefined
            ? {}
            : { nativeThreadRef: persistedTurn.nativeThreadRef }),
          ordinal,
          status: "running",
          startedAt,
          completedAt: null,
          ...(model ? { model } : {}),
        };
        state.activeTurn = {
          providerTurn,
          nativeTurnId,
          run,
          runOrdinal: run?.ordinal ?? state.thread.lastRunOrdinal ?? 1,
          ...(startingInput === undefined ? {} : { input: startingInput }),
        };
        state.observedTurns.set(nativeTurnId, { turn: providerTurn, run });
        yield* updateThread("active", nativeTurnId);
        if (state.activeTurn?.providerTurn !== providerTurn) return;
        yield* emit({
          type: "provider_turn.updated",
          driver: VIBE_PROVIDER,
          providerTurn,
        });
        return;
      }
      if (isTurnTerminalNotification(method)) {
        const turn = asRecord(record["turn"]);
        const nativeTurnId = nonEmpty(turn?.["id"]);
        if (!nativeTurnId || !state.thread) return;
        // A deferred terminal keeps its own turn: a resume may have made another turn active.
        const tracked =
          deferredTurn ??
          (state.activeTurn?.nativeTurnId === nativeTurnId
            ? state.activeTurn
            : state.recoveredStop?.nativeTurnId === nativeTurnId
              ? state.recoveredStop
              : undefined);
        if (!tracked) {
          if (
            state.startingRun &&
            notificationSessionId === sessionIdOf() &&
            !state.observedTurns.has(nativeTurnId)
          )
            state.unstartedTerminal = { nativeTurnId, method, params };
          return;
        }
        if (
          chain &&
          (notificationSessionId !== sessionIdOf() ||
            turn?.["sessionId"] !== notificationSessionId ||
            chain.turnId !== nativeTurnId)
        )
          return;
        // A held terminal can be replayed after another one already settled its turn.
        if (state.observedTurns.get(nativeTurnId)?.turn.completedAt != null) return;
        const { providerTurn, runOrdinal, run, input: turnInput } = tracked;
        const providerTurnId = providerTurn.id;
        if (
          state.steering > 0 ||
          historyReloads.size > 0 ||
          mcpAppCaptures.pending() ||
          [...state.callbackByRequest.values()].some(
            (pending) =>
              (pending.responding || chain?.turnId === nativeTurnId) &&
              pending.runtimeRequest.providerTurnId === providerTurnId,
          )
        ) {
          // The reader must keep running to receive the in-flight reply, which belongs to this turn.
          if (chain?.turnId === nativeTurnId && !state.deferredTerminals.has(nativeTurnId)) {
            const owner = chain;
            yield* Effect.sleep("20 seconds").pipe(
              Effect.andThen(
                Effect.suspend(() => {
                  if (chain !== owner || !state.deferredTerminals.has(nativeTurnId))
                    return Effect.void;
                  owner.stopping = true;
                  return Deferred.fail(
                    termination,
                    unconfirmed("Vibe did not confirm closure of the goal request."),
                  );
                }),
              ),
              Effect.forkIn(connection.scope),
            );
          }
          state.deferredTerminals.set(nativeTurnId, { method, params, turn: tracked });
          return;
        }
        if (state.recoveredStop?.nativeTurnId === nativeTurnId) state.recoveredStop = undefined;
        const completedAt = entryTime(turn ?? {}, "completedAt") ?? (yield* DateTime.now);
        const status = nonEmpty(turn?.["status"]) ?? method.replace("turn/", "");
        // A user-cancelled turn is its own terminal status, not a failure.
        const terminalStatus =
          chain?.turnId === nativeTurnId &&
          (turn?.["skipReason"] || (chain.stopping && status === "completed"))
            ? "interrupted"
            : (VibeAppServer.TERMINAL_TURN_STATUSES.find((terminal) => terminal === status) ??
              "completed");
        for (const [entryId, entry] of state.entries) {
          if (entry["turnId"] !== nativeTurnId || !isOpenHistoryEntry(entry)) continue;
          const finalEntry = settledHistoryEntry(entry, { status: terminalStatus, completedAt });
          rememberHistoryEntry(entryId, finalEntry);
          yield* projectHistoryEntry(finalEntry, entryId, input.threadId);
        }
        const { providerRetry } = tracked;
        // A failed turn's terminal settles the same row.
        if (terminalStatus !== "failed")
          yield* emitProviderRetry(tracked, terminalStatus, completedAt);
        if (tracked.proposal) {
          yield* emit({
            type: "plan.updated",
            driver: VIBE_PROVIDER,
            plan: {
              ...tracked.proposal,
              status: terminalStatus === "completed" ? "active" : "superseded",
            },
          });
        }
        yield* Effect.forEach(
          steerReceipts.ended(
            nativeTurnId,
            nonEmpty(turn?.["inputEntryId"]),
            terminalStatus === "completed",
          ),
          emit,
          { discard: true },
        );
        const completedTurn = {
          ...providerTurn,
          status: terminalStatus,
          completedAt,
        } satisfies OrchestrationV2ProviderTurn;
        state.observedTurns.set(nativeTurnId, { turn: completedTurn, run });
        yield* emit({
          type: "provider_turn.updated",
          driver: VIBE_PROVIDER,
          providerTurn: completedTurn,
        });
        for (const [requestId, { runtimeRequest }] of state.callbackByRequest) {
          if (runtimeRequest.providerTurnId !== providerTurnId) continue;
          // The ingestor cancels questions and their timeline cards together.
          if (runtimeRequest.kind === "user_input") state.callbackByRequest.delete(requestId);
          else yield* cancelCallback(requestId, completedAt);
        }
        if (state.activeTurn === tracked) state.activeTurn = undefined;
        const owner = chain;
        if (owner && owner.turnId === nativeTurnId) {
          if (!owner.stopping && terminalStatus === "completed" && !turn?.["skipReason"]) {
            owner.waiting = completedTurn;
            yield* checkGoalEnd(owner, completedTurn).pipe(Effect.forkIn(connection.scope));
            return;
          }
          chain = undefined;
          const version = ++goalReadVersion;
          yield* owner.client.goalGet({ sessionId: owner.sessionId }).pipe(
            Effect.timeout("3 seconds"),
            Effect.flatMap((result) =>
              version === goalReadVersion &&
              connection.client === owner.client &&
              !chain &&
              sessionIdOf() === owner.sessionId
                ? projectGoal(result.goal ?? null)
                : Effect.void,
            ),
            Effect.ignore,
            Effect.forkIn(connection.scope),
          );
        }
        if (!state.activeTurn) yield* updateThread("idle", undefined);
        yield* emit({
          type: "turn.terminal",
          driver: VIBE_PROVIDER,
          providerThreadId: state.thread.id,
          providerTurnId,
          runOrdinal,
          threadDisposition: "reusable",
          ...(terminalStatus === "failed"
            ? {
                status: terminalStatus,
                failure: vibeTurnFailure(turn?.["error"]),
                failureItemOrdinal: FAILURE_ITEM_ORDINAL,
                ...(providerRetry && {
                  retry: providerRetry.retry,
                  retryStartedAt: providerRetry.startedAt,
                }),
              }
            : { status: terminalStatus, failure: null }),
        });
        yield* offerUnreadWakes(terminalStatus);
        if (
          terminalStatus === "completed" &&
          turnInput !== undefined &&
          run?.runId === turnInput.runId &&
          !turnInput.resume &&
          turnInput.restartContinuationOfRunId === undefined &&
          !(
            turnInput.message.createdBy === "agent" &&
            turnInput.message.creationSource === "provider"
          ) &&
          !turnInput.message.text.trim().startsWith("/")
        ) {
          const attached = connection;
          const nativeSessionId = sessionIdOf();
          if (nativeSessionId !== undefined) {
            yield* runPromptSampler(
              turnInput.threadId,
              samplePromptSuggestion(
                attached.client,
                nativeSessionId,
                nativeTurnId,
                turnInput,
                // The RPC names only a session, so publish only while this is still the latest turn.
                () =>
                  connection === attached &&
                  attached.attachedSessionId === nativeSessionId &&
                  state.activeTurn === undefined &&
                  state.startingRun === undefined &&
                  [...state.observedTurns.keys()].at(-1) === nativeTurnId,
              ),
            );
          }
        }
        return;
      }
      if (method === "history/entryAdded") {
        const entry = asRecord(record["entry"]);
        if (!entry || !state.thread) return;
        const nativeItemId = nonEmpty(entry["id"]) ?? `${method}:${yield* random.uuidV4()}`;
        const previous = state.entries.get(nativeItemId);
        rememberHistoryEntry(nativeItemId, entry, historyEventId);
        markWakesRead(entry);
        yield* recoverProviderRetry(entry);
        yield* projectHistoryEntry(entry, nativeItemId, input.threadId, { previous });
        return;
      }
      if (method === "history/entryUpdated") {
        // Updates carry `entryId` + a JSON patch, not the full entry: apply the patch to the stored entry.
        const entryId = nonEmpty(record["entryId"]);
        if (!entryId || !state.thread) return;
        const stored = state.entries.get(entryId);
        if (!stored) {
          const sessionId = notificationSessionId ?? currentSessionId;
          if (sessionId) yield* reloadHistoryEntry(sessionId, entryId, childSession);
          return;
        }
        const patch = Array.isArray(record["patch"]) ? record["patch"] : [];
        const patched = applyVibeHistoryPatch(stored, patch);
        rememberHistoryEntry(entryId, patched, historyEventId);
        markWakesRead(patched);
        yield* recoverProviderRetry(patched);
        yield* projectHistoryEntry(patched, entryId, input.threadId, { previous: stored, patch });
        return;
      }
    }, notificationProjectionLock.withPermits(1));
    const flushDeferredTerminal: Effect.Effect<void> = Effect.suspend(() => {
      const deferred = [...state.deferredTerminals.values()];
      state.deferredTerminals.clear();
      return Effect.forEach(
        deferred,
        ({ method, params, turn }) => onNotification(method, params, undefined, turn),
        { discard: true },
      );
    });

    const recoverNotification = Effect.fnUntraced(function* (
      sessionId: string,
      method: string,
      params: unknown,
    ) {
      const record = asRecord(params);
      const activeTurn = state.activeTurn;
      if (!activeTurn || record?.["sessionId"] !== sessionId) return;
      const entryId = nonEmpty(record["entryId"]);
      if (method === "history/entryUpdated" && entryId && !state.entries.has(entryId)) {
        // Only native history can say which turn an entry never seen belongs to.
        return yield* reloadHistoryEntry(sessionId, entryId, false, activeTurn.nativeTurnId);
      }
      const entry =
        method === "history/entryAdded"
          ? asRecord(record["entry"])
          : method === "history/entryUpdated" && entryId
            ? state.entries.get(entryId)
            : undefined;
      if (isTurnTerminalNotification(method) || entry?.["turnId"] === activeTurn.nativeTurnId) {
        yield* onNotification(method, params);
      }
    });

    const receiveNotification = (method: string, params: unknown) =>
      Effect.suspend(() => {
        const projection = onNotification(method, params);
        if (!state.adoptingThread) return projection;
        const record = asRecord(params) ?? {};
        state.adoptingThread.push({
          replay: projection,
          sessionId: nonEmpty(record["sessionId"]),
          startedTurnId:
            method === "turn/started" ? nonEmpty(asRecord(record["turn"])?.["id"]) : undefined,
          historyEntryId: historyNotificationEntryId(method, record),
          eventId: typeof record["eventId"] === "number" ? record["eventId"] : undefined,
          recover: (sessionId) => recoverNotification(sessionId, method, params),
        });
        return Effect.void;
      });

    // Approvals and structured questions arrive as the `callback/call` server request:
    // surface them as a live runtime request, ack the call, and answer later via `callback/result`.
    const projectCallback = Effect.fn("VibeAdapter.projectCallback")(function* (
      callback: NonNullable<ReturnType<typeof vibeCallback>>,
      delivered: Record<string, unknown>,
    ) {
      const { callbackId, kind, questions, sessionId, turnId, prompt, reason, options } = callback;
      const rootSessionId = sessionIdOf();
      const nativeSessionId = sessionId ?? rootSessionId;
      if (!nativeSessionId) return false;
      const turn = nativeSessionId === rootSessionId ? state.activeTurn : undefined;
      if (nativeSessionId === rootSessionId) {
        if (turnId !== undefined && turnId !== turn?.nativeTurnId) return false;
      } else if (!state.childSessions.has(nativeSessionId)) {
        return false;
      }
      const duplicate = findCallback(callbackId, nativeSessionId);
      if (duplicate)
        return !connection.interactive || Equal.equals(duplicate[1].delivered, delivered);
      const requestId = yield* idAllocator.allocate
        .runtimeRequest({
          driver: VIBE_PROVIDER,
          ...(turn !== undefined ? { providerTurnId: turn.providerTurn.id } : {}),
          nativeRequestId: callbackId,
        })
        .pipe(Effect.orElseSucceed(() => undefined));
      if (requestId === undefined) return false;
      const createdAt = yield* DateTime.now;
      const itemBase = {
        threadId: input.threadId,
        runId: turn?.run?.runId ?? null,
        nodeId: turn?.providerTurn.nodeId ?? null,
        providerThreadId: state.thread?.id ?? null,
        providerTurnId: turn?.providerTurn.id ?? null,
        nativeItemRef: nativeRef(callbackId),
        parentItemId: null,
        ordinal: 0,
        status: "waiting" as const,
        title: null,
        startedAt: createdAt,
        completedAt: null,
        updatedAt: createdAt,
        requestId,
      };
      const turnItem: OrchestrationV2TurnItem =
        kind === "user_input"
          ? {
              ...itemBase,
              id: idAllocator.derive.approvalTurnItem({ requestId }),
              type: "user_input_request",
              questions,
            }
          : {
              ...itemBase,
              id: idAllocator.derive.approvalTurnItem({ requestId }),
              type: "approval_request",
              requestKind: kind,
              ...(prompt === undefined ? {} : { prompt }),
              ...(reason === undefined ? {} : { reason }),
              ...(options === undefined ? {} : { options }),
            };
      const runtimeRequest: OrchestrationV2RuntimeRequest = {
        id: requestId,
        nodeId: turn?.providerTurn.nodeId ?? NodeId.make(`vibe-request-${requestId}`),
        providerTurnId: turn?.providerTurn.id ?? null,
        nativeRequestRef: nativeRef(callbackId),
        kind,
        status: "pending",
        responseCapability: { type: "live", providerSessionId },
        createdAt,
        resolvedAt: null,
      };
      state.callbackByRequest.set(requestId, {
        delivered,
        callbackId,
        sessionId: nativeSessionId,
        responding: false,
        runtimeRequest,
        turnItem,
      });
      yield* emit({ type: "turn_item.updated", driver: VIBE_PROVIDER, turnItem });
      yield* emit({
        type: "runtime_request.updated",
        driver: VIBE_PROVIDER,
        threadId: input.threadId,
        runtimeRequest,
      });
      return true;
    });

    const onServerRequest = Effect.fn("VibeAdapter.onServerRequest")(function* (
      client: VibeClient,
      method: string,
      params: unknown,
      fileToolCwd: string | undefined,
    ) {
      if (isVibeFileTool(method)) {
        return yield* serveVibeFileTool(method, params, fileToolCwd).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
        );
      }
      if (method !== "callback/call") {
        return yield* new VibeAppServerError.VibeAppServerRequestError({
          method,
          code: "method_not_found",
          detail: "Unsupported vibe-app-server request.",
        });
      }
      const callback = vibeCallback(params);
      if (!callback) return refuseVibeCallback(params);
      const delivered = asRecord(asRecord(params)?.["callback"]);
      if (!delivered) return refuseVibeCallback(params);
      if (
        connection.interactive &&
        (state.adoptingThread ||
          !chain ||
          chain.stopping ||
          chain.turnId !== callback.turnId ||
          chain.sessionId !== callback.sessionId ||
          chain.client !== client ||
          !callback.turnId)
      )
        return refuseVibeCallback(params);
      const projection = projectCallback(callback, delivered);
      const callbackSessionId = callback.sessionId ?? sessionIdOf();
      if (state.adoptingThread) {
        if (!callbackSessionId) return refuseVibeCallback(params);
        const cancel = Effect.suspend(() => {
          if (findCallback(callback.callbackId, callbackSessionId)) return Effect.succeed(true);
          return client
            .callbackResult({
              sessionId: callbackSessionId,
              callbackId: callback.callbackId,
              result:
                callback.kind === "user_input"
                  ? vibeQuestionResult([], {}, true)
                  : vibeApprovalResult("cancel"),
            })
            .pipe(
              Effect.asVoid,
              Effect.catchIf(isCallbackClosed, () => Effect.void),
              Effect.timeoutOption("2 seconds"),
              Effect.map(Option.isSome),
              Effect.orElseSucceed(() => false),
              Effect.interruptible,
            );
        });
        state.adoptingThread.push({
          replay: projection.pipe(
            Effect.flatMap((accepted) =>
              accepted
                ? Effect.void
                : cancel.pipe(
                    Effect.flatMap((settled) =>
                      settled
                        ? Effect.void
                        : Effect.suspend(() => {
                            const unsettled = adapterError(
                              "Could not settle an untracked Vibe callback.",
                            );
                            return Deferred.fail(termination, unsettled).pipe(
                              Effect.andThen(Effect.fail(unsettled)),
                            );
                          }),
                    ),
                  ),
            ),
          ),
          cancel,
        });
      } else if (!(yield* projection)) return refuseVibeCallback(params);
      return { callbackId: callback.callbackId, accepted: true };
    });

    const handleGoalHook = Effect.fn("VibeAdapter.goalHook")(function* (
      attached: VibeConnection,
      params: unknown,
    ) {
      const deny = { decision: "deny" };
      const hook = asRecord(params);
      const turnId = nonEmpty(hook?.["turnId"]);
      const kind = hook?.["hookType"];
      if (activating) yield* Deferred.await(activating);
      const owner = chain;
      if (
        !owner ||
        owner.stopping ||
        !turnId ||
        !attached.interactive ||
        attached.closing ||
        attached.client !== owner.client ||
        hook?.["sessionId"] !== owner.sessionId ||
        hook["parentSessionId"] != null ||
        state.adoptingThread ||
        !goalHooks.some((h) => h.id === hook["hookId"] && h.type === kind)
      )
        return deny;
      if (kind !== "pre_agent") {
        if (owner.turnId !== turnId || state.activeTurn?.nativeTurnId !== turnId || owner.waiting)
          return deny;
        const live = yield* owner.client.sessionRead({
          sessionId: owner.sessionId,
          history: null,
          turns: { limit: 10 },
        });
        if (
          live.runtimeGeneration !== owner.generation ||
          live.state.session.id !== owner.sessionId ||
          !live.state.turns?.some(
            (t) => t.id === turnId && t.sessionId === owner.sessionId && t.status === "in_progress",
          ) ||
          state.deferredTerminals.has(turnId) ||
          attached.closing
        )
          return deny;
        const { goal } = live.state.session;
        const finalReport =
          kind === "pre_llm" &&
          goal?.goalId === owner.goal.goalId &&
          goal.objectiveRevision === owner.goal.objectiveRevision &&
          goal.objective === owner.goal.objective &&
          (goal.status === "complete" || goal.status === "blocked");
        return chain === owner &&
          !owner.stopping &&
          owner.turnId === turnId &&
          !owner.waiting &&
          (sameGoal(owner.goal, goal) || finalReport)
          ? { decision: "allow" }
          : deny;
      }
      if (!matchesGoalPrompt(hook["input"], owner.goal)) return deny;
      const previous = owner.waiting;
      if (state.activeTurn || (owner.turnId && !previous) || state.observedTurns.has(turnId))
        return deny;
      const snapshot = yield* owner.client.sessionRead({
        sessionId: owner.sessionId,
        history: { limit: 100 },
        turns: { limit: 10 },
      });
      const native = snapshot.state;
      const turn = native.turns?.find((t) => t.id === turnId);
      if (
        !turn ||
        snapshot.runtimeGeneration !== owner.generation ||
        native.session.id !== owner.sessionId ||
        native.activeCallbacks?.length !== 0 ||
        !ownsGoalTurn(native, turnId, owner.goal)
      )
        return deny;
      if (previous) {
        const turns = yield* owner.client.sessionTurnsList(owner.sessionId);
        const predecessor = turns.items.filter((t) => t.id === owner.turnId);
        if (
          predecessor.length !== 1 ||
          predecessor[0]?.sessionId !== owner.sessionId ||
          predecessor[0].status !== "completed"
        )
          return deny;
      }
      if (
        chain !== owner ||
        owner.stopping ||
        owner.waiting !== previous ||
        state.activeTurn ||
        state.callbackByRequest.size ||
        attached.closing
      )
        return deny;
      if (previous)
        owner.run = { ...owner.run, providerTurnOrdinal: owner.run.providerTurnOrdinal + 1 };
      delete owner.waiting;
      owner.turnId = turnId;
      state.startingRun = owner.run;
      state.startingInput = owner.input;
      yield* onNotification("turn/started", { sessionId: owner.sessionId, turn });
      if (chain !== owner || owner.stopping || state.startingRun) return deny;
      yield* Deferred.succeed(owner.admitted, undefined);
      return {
        decision: "allow",
        ...(!previous && owner.context.trim() ? { additionalContext: owner.context } : {}),
      };
    });

    const openConnection = Effect.fn("VibeAdapter.openConnection")(function* (interactive = false) {
      const scope = yield* Scope.fork(sessionScope);
      const { client, canInspectStoredSession, toolsFingerprint } = yield* spawnClient(
        interactive,
      ).pipe(
        Effect.provideService(Scope.Scope, scope),
        Effect.onError(() => Scope.close(scope, Exit.void)),
      );
      const connection: VibeConnection = {
        interactive,
        canInspectStoredSession,
        client,
        scope,
        closing: false,
        attachedSessionId: undefined,
        unreconciledSessionId: undefined,
        fileToolCwd: undefined,
        toolsFingerprint,
      };
      openConnections.add(connection);
      yield* Scope.addFinalizer(
        scope,
        Effect.sync(() => openConnections.delete(connection)),
      );
      const acceptsEvents = () =>
        !connection.closing &&
        (connection.attachedSessionId !== undefined || state.adoptingThread !== undefined);
      yield* client.handleUnknownServerNotification((method, params) =>
        Effect.suspend(() => {
          if (acceptsEvents()) return receiveNotification(method, params);
          if (!connection.closing && connection.unreconciledSessionId !== undefined) {
            return recoverNotification(connection.unreconciledSessionId, method, params);
          }
          return Effect.void;
        }),
      );
      yield* client.handleUnknownServerRequest((method, params) =>
        Effect.suspend(() => {
          if (method === "hooks/invoke")
            return handleGoalHook(connection, params).pipe(
              Effect.timeout("7 seconds"),
              Effect.orElseSucceed(() => ({ decision: "deny" })),
            );
          if (acceptsEvents()) {
            return onServerRequest(
              client,
              method,
              params,
              state.adoptingThread === undefined &&
                !(connection.planning && method === "clientTool/writeTextFile")
                ? connection.fileToolCwd
                : undefined,
            );
          }
          if (method === "callback/call")
            return Effect.succeed<unknown>(refuseVibeCallback(params));
          return Effect.fail(
            new VibeAppServerError.VibeAppServerRequestError({
              method,
              code: "conflict",
              detail: "No attached Vibe session.",
            }),
          );
        }),
      );
      yield* client.awaitTermination.pipe(
        Effect.catch((cause) =>
          connection.closing
            ? Effect.void
            : Deferred.fail(
                termination,
                state.startingRun ? unconfirmedStart(cause) : protocolError(cause),
              ),
        ),
        Effect.forkIn(scope),
      );
      return connection;
    });
    let connection: VibeConnection = yield* openConnection();

    const retireConnection = Effect.fn("VibeAdapter.retireConnection")(function* (
      retiring: typeof connection,
    ) {
      retiring.closing = true;
      const nativeSessionId = retiring.attachedSessionId;
      retiring.attachedSessionId = undefined;
      if (nativeSessionId) {
        yield* retiring.client
          .sessionStop({ sessionId: nativeSessionId })
          .pipe(Effect.timeoutOption("2 seconds"), Effect.ignore);
      }
      yield* Scope.close(retiring.scope, Exit.void);
    });

    const replaceConnection = Effect.fn("VibeAdapter.replaceConnection")(function* (
      interactive = false,
    ) {
      const old = connection;
      connection = yield* openConnection(interactive);
      yield* retireConnection(old);
    });

    const historyPages = (sessionId: string, client: VibeClient) =>
      Stream.paginate(
        { cursor: null as string | null, seen: new Set<string>() },
        ({ cursor, seen }) =>
          Effect.gen(function* () {
            const page = yield* client
              .sessionHistoryList({ sessionId, limit: 500, cursor })
              .pipe(Effect.mapError(protocolError));
            const next = page.nextCursor;
            if (next != null && seen.has(next))
              return yield* protocolError("Vibe history pagination repeated a cursor.");
            if (next != null) seen.add(next);
            const entries = page.items.flatMap((item) => {
              const entry = asRecord(item);
              return entry ? [entry] : [];
            });
            return [
              [entries],
              next == null ? Option.none() : Option.some({ cursor: next, seen }),
            ] as const;
          }),
      );

    const readAllHistoryEntries = Effect.fn("VibeAdapter.readAllHistoryEntries")(function* (
      nativeSessionId: string,
      client = connection.client,
    ) {
      const pages = yield* historyPages(nativeSessionId, client).pipe(
        Stream.runCollect,
        Effect.timeoutOrElse({
          duration: "30 seconds",
          orElse: () => Effect.fail(adapterError("Timed out reading Vibe session history.")),
        }),
      );
      // Vibe pages newest-first and `nextCursor` points at older items.
      return [...pages].reverse().flat();
    });

    const reloadHistoryEntry = Effect.fnUntraced(function* (
      sessionId: string,
      entryId: string,
      childSession: boolean,
      onlyTurnId?: string,
    ): Effect.fn.Return<void> {
      const pending = historyReloads.get(entryId);
      if (pending) {
        pending.revision++;
        return;
      }
      const attached = connection;
      if (attached.closing) return;
      const reload = { revision: 0 };
      historyReloads.set(entryId, reload);
      yield* Effect.gen(function* () {
        while (
          historyReloads.get(entryId) === reload &&
          !attached.closing &&
          (childSession ? state.childSessions.has(sessionId) : sessionIdOf() === sessionId)
        ) {
          const revision = reload.revision;
          const entry = yield* historyPages(sessionId, attached.client).pipe(
            Stream.flattenIterable,
            Stream.filter((item) => item["id"] === entryId),
            Stream.runHead,
          );
          const reread = yield* notificationProjectionLock.withPermits(1)(
            Effect.gen(function* () {
              if (
                historyReloads.get(entryId) !== reload ||
                attached.closing ||
                state.entries.has(entryId)
              )
                return false;
              // The page has no watermark, so a patch received during the read needs another read.
              if (revision !== reload.revision) return true;
              if (Option.isNone(entry))
                return yield* protocolError("Vibe history no longer contains the updated entry.");
              if (childSession) {
                if (!state.childSessions.has(sessionId)) return false;
                yield* childThreads.adopt(sessionId, entryId, entry.value);
                if (entry.value["type"] !== "callback") return false;
              }
              const nativeTurnId = nonEmpty(entry.value["turnId"]);
              if (onlyTurnId !== undefined && nativeTurnId !== onlyTurnId) return false;
              const turn =
                nativeTurnId === undefined
                  ? undefined
                  : state.observedTurns.get(nativeTurnId)?.turn;
              const recovered =
                turn?.completedAt != null && isOpenHistoryEntry(entry.value)
                  ? settledHistoryEntry(entry.value, {
                      status: turn.status,
                      completedAt: turn.completedAt,
                    })
                  : entry.value;
              rememberHistoryEntry(entryId, recovered);
              yield* projectHistoryEntry(recovered, entryId, input.threadId, {
                previous: undefined,
                replaceOutput: true,
              });
              return false;
            }),
          );
          if (!reread) return;
        }
      }).pipe(
        historyReloadLock.withPermits(1),
        Effect.timeout("10 seconds"),
        Effect.catch(() => Effect.logWarning("Could not reload an updated Vibe history entry")),
        Effect.ensuring(
          Effect.suspend(() => {
            if (historyReloads.get(entryId) === reload) historyReloads.delete(entryId);
            return flushDeferredTerminal;
          }),
        ),
        // Started here: a fiber interrupted before it runs would never release a held terminal.
        Effect.forkIn(attached.scope, { startImmediately: true }),
      );
    });

    const retainedTurnIds = (
      history: ReadonlyArray<Record<string, unknown>>,
      turns: ReadonlyArray<VibeAppServer.PublicTurn>,
    ) => {
      const ids = new Set<string>();
      for (const entry of history) {
        const id = nonEmpty(entry["turnId"]);
        if (id) ids.add(id);
      }
      for (const turn of turns) ids.add(turn.id);
      return [...ids];
    };

    const trackedTerminalTurn = (turns: ReadonlyArray<VibeAppServer.PublicTurn>) =>
      turns.find(
        (turn) =>
          turn.id === state.activeTurn?.nativeTurnId &&
          VibeAppServer.TERMINAL_TURN_STATUSES.some((status) => status === turn.status),
      );

    const reconcileAdoptionHistory = Effect.fn("VibeAdapter.reconcileAdoptionHistory")(function* (
      sessionId: string,
      snapshot: NonNullable<ThreadAdoption["snapshot"]>,
      notifications: ReadonlyArray<AdoptionEvent>,
    ) {
      const covered = new Set<AdoptionEvent>();
      if (snapshot.watermark !== undefined) return Option.some({ ...snapshot, covered });
      const historyIds = (state: VibeAppServer.PublicSessionState) =>
        new Set((state.history ?? []).map((item) => nonEmpty(asRecord(item)?.["id"])));
      const belongsToHistory = (event: AdoptionEvent, ids: ReadonlySet<string | undefined>) =>
        event.historyEntryId !== undefined &&
        ids.has(event.historyEntryId) &&
        (event.sessionId === undefined || event.sessionId === sessionId);
      const originalIds = historyIds(snapshot.state);
      const beforeRead = notifications.length;
      const overlap = notifications.filter((event) => belongsToHistory(event, originalIds));
      if (overlap.length === 0) return Option.some({ ...snapshot, covered });

      // Events already received when we request a fresh snapshot precede that read.
      const current = yield* connection.client
        .sessionRead({ sessionId, history: { limit: 500 }, turns: { limit: 500 } })
        .pipe(
          Effect.timeoutOption("5 seconds"),
          Effect.orElseSucceed(Option.none),
          Effect.interruptible,
        );
      if (Option.isNone(current) || current.value.state.session.id !== sessionId)
        return Option.none();
      const watermark = current.value.state.eventId ?? current.value.lastEventId;
      const confirmedIds = historyIds(current.value.state);
      if (
        overlap.some((event) => !confirmedIds.has(event.historyEntryId)) ||
        notifications
          .slice(beforeRead)
          .some(
            (event) =>
              belongsToHistory(event, confirmedIds) &&
              (watermark === undefined || event.eventId === undefined),
          )
      )
        return Option.none();
      for (const event of notifications.slice(0, beforeRead)) {
        if (belongsToHistory(event, confirmedIds)) covered.add(event);
      }
      return Option.some({ state: current.value.state, watermark, covered });
    });

    const recoverFailedAdoption = Effect.fn("VibeAdapter.recoverFailedAdoption")(function* (
      sessionId: string,
      adoption: ThreadAdoption,
    ) {
      const activeTurn = state.activeTurn;
      let snapshot = adoption.snapshot;
      const terminalSnapshot = trackedTerminalTurn(snapshot?.state.turns ?? []);
      let covered: ReadonlySet<AdoptionEvent> = new Set();
      if (activeTurn && snapshot && terminalSnapshot && snapshot.watermark === undefined) {
        const current = yield* reconcileAdoptionHistory(
          sessionId,
          snapshot,
          adoption.notifications,
        );
        if (Option.isNone(current) || !trackedTerminalTurn(current.value.state.turns ?? []))
          return false;
        snapshot = current.value;
        covered = current.value.covered;
      }
      if (activeTurn && snapshot && (snapshot.watermark !== undefined || terminalSnapshot)) {
        for (const item of snapshot.state.history ?? []) {
          const entry = asRecord(item);
          const entryId = nonEmpty(entry?.["id"]);
          if (!entryId || entry?.["turnId"] !== activeTurn.nativeTurnId) continue;
          const previous = state.entries.get(entryId);
          rememberHistoryEntry(entryId, entry, snapshot.watermark);
          yield* projectHistoryEntry(entry, entryId, input.threadId, { previous });
        }
      }
      for (const event of adoption.notifications) {
        if (covered.has(event)) continue;
        yield* event.recover?.(sessionId) ?? Effect.void;
      }
      const settled = trackedTerminalTurn(snapshot?.state.turns ?? []);
      if (settled) {
        connection.unreconciledSessionId = undefined;
        yield* onNotification("turn/completed", { sessionId, turn: settled });
      }
      state.adoptingThread = undefined;
      return true;
    });

    /** Fails a resume with the error that callers never answer by replacing the native session. */
    const keepsNativeThread = (
      ensureInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      cause: NonNullable<ReturnType<typeof vibePermissionProblem>>,
    ) => {
      const providerThread = ensureInput.existingProviderThread;
      return providerThread?.nativeThreadRef?.nativeId == null || ensureInput.forceNewNativeThread
        ? protocolError(cause)
        : new ProviderAdapter.ProviderAdapterThreadInUseError({
            driver: VIBE_PROVIDER,
            providerThreadId: providerThread.id,
            detail: cause.message,
            cause,
          });
    };

    // A session that is live in a Vibe process keeps the MCP servers it opened with, whatever a
    // resume asks for: they would stay callable in Plan mode, and stay missing after it.
    const applyPlanChange = Effect.fn("VibeAdapter.applyPlanChange")(function* (
      ensureInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
    ) {
      const planning = ensureInput.runtimePolicy.interactionMode === "plan";
      if (chain || connection.closing || (connection.planning ?? planning) === planning) return;
      if (state.activeTurn || state.startingRun || state.callbackByRequest.size || hasLiveChild()) {
        return yield* keepsNativeThread(
          ensureInput,
          new VibeModeUnavailableError({
            detail: "Wait for Vibe to finish before changing Plan mode.",
          }),
        );
      }
      if (!backgroundProcesses.isEmpty()) {
        return yield* keepsNativeThread(
          ensureInput,
          new VibeModeUnavailableError({
            detail:
              "Changing Plan mode would end the commands Vibe runs in the background. Wait for them to finish, or press Stop, then send the message again.",
          }),
        );
      }
      yield* replaceConnection(connection.interactive).pipe(
        Effect.mapError((cause) =>
          unconfirmed("Vibe could not restart to change Plan mode.", cause),
        ),
      );
    });

    /**
     * Whether the user's tools changed since this process started. It has to be replaced to get
     * them, so while it still has work it keeps the old ones and a later turn asks again.
     */
    const needsToolsRestart = Effect.fn("VibeAdapter.needsToolsRestart")(function* (
      turnInput: ProviderAdapter.ProviderAdapterTurnInput,
    ) {
      const { message, resume, restartContinuationOfRunId, threadId } = turnInput;
      const wake = message.createdBy === "agent" && message.creationSource === "provider";
      if (wake || resume || restartContinuationOfRunId !== undefined) return false;
      let mcpSession = yield* mcpSessions.read(threadId);
      if (mcpSession?.refreshGatewayTools)
        mcpSession = yield* mcpSession.refreshGatewayTools(turnInput.appThread);
      return (
        !connection.closing &&
        connection.toolsFingerprint !== (mcpSession?.tools?.fingerprint ?? "") &&
        !state.activeTurn &&
        !state.startingRun &&
        state.callbackByRequest.size === 0 &&
        !hasBackgroundWork() &&
        state.thread?.goal?.status !== "active"
      );
    });

    const ensureNativeThread = Effect.fn("VibeAdapter.ensureThread")(function* (
      ensureInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      adoption: ThreadAdoption,
    ) {
      if (connection.closing) yield* replaceConnection();
      const planning = ensureInput.runtimePolicy.interactionMode === "plan";
      const agent = vibeAgentForRuntimeMode(
        planning ? "approval-required" : ensureInput.runtimePolicy.runtimeMode,
      );
      const threadCwd = ensureInput.runtimePolicy.cwd ?? cwd;
      const checkout = yield* Effect.option(fileSystem.realPath(threadCwd));
      const nativeId = ensureInput.forceNewNativeThread
        ? undefined
        : (ensureInput.existingProviderThread?.nativeThreadRef?.nativeId ?? undefined);
      if (nativeId && !connection.interactive && !connection.attachedSessionId && !state.thread) {
        // A crash can leave a native activation newer than T3's persisted thread projection.
        const stored = connection.canInspectStoredSession
          ? yield* connection.client
              .sessionRead({ sessionId: nativeId, history: { limit: 500 }, turns: { limit: 10 } })
              .pipe(
                Effect.timeout("5 seconds"),
                Effect.mapError((cause) =>
                  cause._tag === "VibeAppServerRequestError" && cause.code === "not_found"
                    ? protocolError(cause)
                    : unconfirmed("Vibe could not inspect the saved session.", cause),
                ),
              )
          : undefined;
        if (stored && stored.state.session.id !== nativeId)
          return yield* unconfirmed("Vibe returned another session.");
        const goal = stored ? stored.state.session.goal : ensureInput.existingProviderThread?.goal;
        if (
          goal &&
          (!stored ||
            goal.status === "active" ||
            stored.state.turns?.some(
              (t) =>
                t.status === "in_progress" ||
                (stored.state.session.goal &&
                  goalTurnNotice(stored.state, t.id, stored.state.session.goal.goalId)),
            ))
        )
          yield* replaceConnection(true).pipe(
            Effect.mapError((cause) =>
              unconfirmed("Vibe could not restore the goal hooks.", cause),
            ),
          );
      }
      const mcpSession = yield* mcpSessions.read(ensureInput.threadId);
      // No `worktree`: T3 already owns the checkout, so Vibe runs in place at `cwd`. Vibe
      // rejects `worktree` on resume, and `existing` fails outside linked worktrees.
      const agentConfig = {
        mcpServers: planning ? [] : yield* vibeMcpServers(mcpSession),
        ...(planning ? { enabledTools: VIBE_PLAN_TOOLS } : {}),
        cwd: threadCwd,
        headless: !connection.interactive,
        trustWorkspace: false,
        ...agent,
      };
      const attached = connection;
      const previousAttachment = attached.attachedSessionId;
      const previousUnreconciled = attached.unreconciledSessionId;
      const previousSessionId = previousAttachment ?? previousUnreconciled;
      attached.attachedSessionId = undefined;
      attached.planning = planning;
      attached.unreconciledSessionId =
        nativeId === previousSessionId ? previousSessionId : undefined;
      const open = nativeId
        ? attached.client.sessionResume({ sessionId: nativeId, agentConfig, historyLimit: 500 })
        : attached.client.sessionStart({
            agentConfig,
            ...(ensureInput.title ? { title: ensureInput.title } : {}),
            ...(ensureInput.modelSelection.model
              ? { model: resolveVibeModelId(ensureInput.modelSelection.model) }
              : {}),
            sessionOnly: true,
            reasoningEffort: getModelSelectionStringOptionValue(
              ensureInput.modelSelection,
              "thinking",
            ),
          });
      let started = yield* open.pipe(
        Effect.timeoutOrElse({
          duration: "30 seconds",
          orElse: () =>
            Effect.suspend(() => {
              adoption.unconfirmedOpen = "timeout";
              return Effect.fail(
                new VibeAppServerError.VibeAppServerProtocolError({
                  detail: "Timed out opening the Vibe session.",
                }),
              );
            }),
        }),
        Effect.tapError((cause) =>
          Effect.sync(() => {
            if (!unconfirmedRequest(cause)) {
              attached.attachedSessionId = previousAttachment;
              attached.unreconciledSessionId = previousUnreconciled;
            } else if (
              attached.unreconciledSessionId === undefined ||
              cause._tag !== "VibeAppServerProtocolError"
            ) {
              adoption.unconfirmedOpen ??= "unconfirmed";
            }
          }),
        ),
        Effect.tapError((cause) =>
          cause._tag === "VibeAppServerRequestError" && cause.code === "unauthorized"
            ? (options.onSessionAuthenticationRequired ?? Effect.void)
            : Effect.void,
        ),
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            adoption.unconfirmedOpen = "interrupted";
          }),
        ),
        Effect.mapError((cause) => {
          const providerThread = ensureInput.existingProviderThread;
          const signInRequired =
            cause._tag === "VibeAppServerRequestError" && cause.code === "unauthorized";
          const harnessCode =
            cause._tag === "VibeAppServerRequestError"
              ? asRecord(asRecord(cause.cause)?.["data"])?.["harnessCode"]
              : undefined;
          const sessionBusy = harnessCode === "session_busy";
          const newerVibeRequired =
            harnessCode === "store_requires_newer_writer" ||
            harnessCode === "store_requires_newer_reader";
          // The user can recover the session in each case, so callers must not replace it.
          if (
            nativeId !== undefined &&
            providerThread !== undefined &&
            (signInRequired || sessionBusy || newerVibeRequired)
          ) {
            return new ProviderAdapter.ProviderAdapterThreadInUseError({
              driver: VIBE_PROVIDER,
              providerThreadId: providerThread.id,
              detail: signInRequired
                ? new VibeSignInRequiredError().message
                : newerVibeRequired
                  ? "This conversation was saved by a newer Mistral Vibe. Update Mistral Vibe and retry."
                  : "This conversation is open in another Vibe process. Close it there and retry.",
              cause,
            });
          }
          if (nativeId !== undefined && (attached.interactive || unconfirmedRequest(cause))) {
            return unconfirmed("Vibe did not confirm the session resume.", cause);
          }
          return protocolError(
            signInRequired
              ? new VibeSignInRequiredError()
              : vibeModelPickError(resolveVibeModelId(ensureInput.modelSelection.model), cause),
          );
        }),
      );
      const nativeThreadId = started.state.session.id;
      attached.pristine = nativeId === undefined;
      const resumedGoal = started.state.session.goal;
      const leftover = started.state.turns?.find((t) => t.status === "in_progress");
      if (
        nativeId &&
        resumedGoal &&
        leftover &&
        started.state.session.id === nativeId &&
        started.runtimeGeneration &&
        ownsGoalTurn(started.state, leftover.id, resumedGoal) &&
        !chain
      ) {
        // Only stop a positively identified goal continuation, never all work on cold resume.
        yield* attached.client
          .turnInterrupt({ sessionId: nativeId, expectedTurnId: leftover.id })
          .pipe(
            Effect.timeout("5 seconds"),
            Effect.mapError((cause) =>
              unconfirmed("Vibe did not confirm interruption of the previous goal turn.", cause),
            ),
          );
        const confirmed = yield* attached.client
          .sessionRead({ sessionId: nativeId, history: { limit: 500 }, turns: { limit: 500 } })
          .pipe(
            Effect.timeout("5 seconds"),
            Effect.mapError((cause) =>
              unconfirmed("Vibe could not verify the previous goal turn stopped.", cause),
            ),
          );
        if (
          confirmed.runtimeGeneration !== started.runtimeGeneration ||
          confirmed.state.session.id !== nativeId ||
          confirmed.state.activeCallbacks?.length !== 0 ||
          !confirmed.state.turns?.some((t) => t.id === leftover.id && t.status === "interrupted")
        ) {
          return yield* unconfirmed(
            "Vibe could not confirm interruption of the previous goal turn.",
          );
        }
        started = confirmed;
      }
      if (
        resumedGoal &&
        leftover &&
        started.state.turns?.some((t) => t.status === "in_progress") &&
        attached.interactive
      ) {
        return yield* unconfirmed(
          "Vibe could not identify the unfinished turn in the goal session.",
        );
      }
      const sameNativeSession = nativeThreadId === sessionIdOf();
      // A same-session resume can settle the tracked turn even if adoption fails.
      attached.unreconciledSessionId = nativeId && sameNativeSession ? nativeThreadId : undefined;
      // The open response's history and event watermark describe the same instant.
      const initialSnapshot = {
        state: started.state,
        watermark: started.state.eventId ?? started.lastEventId,
      };
      if (attached.unreconciledSessionId !== undefined) {
        adoption.snapshot = initialSnapshot;
      }
      if (planning) {
        const readOnly = yield* confirmVibeReadOnly(
          attached.client,
          nativeThreadId,
          VIBE_PLAN_TOOLS,
        ).pipe(Effect.orElseSucceed(() => false));
        if (!readOnly) {
          return yield* keepsNativeThread(
            ensureInput,
            new VibeModeUnavailableError({
              detail:
                "Vibe could not confirm read-only tools for Plan mode. If bypass_tool_permissions is on in your Vibe settings, turn it off or leave Plan mode.",
            }),
          );
        }
      }
      if (!planning) {
        // Vibe's own settings can overrule the mode asked for, so T3 must not show it unconfirmed.
        const response = yield* attached.client
          .request("runtime/read", { sessionId: nativeThreadId })
          .pipe(Effect.timeoutOption("5 seconds"), Effect.orElseSucceed(Option.none));
        const problem = vibePermissionProblem(agent, Option.getOrUndefined(response));
        if (problem) return yield* keepsNativeThread(ensureInput, problem);
        attached.runtimeMode = ensureInput.runtimePolicy.runtimeMode;
      }
      const reportedCwd = started.state.session.cwd;
      const nativeCheckout =
        reportedCwd == null ? checkout : yield* Effect.option(fileSystem.realPath(reportedCwd));
      const fileToolCwd =
        Option.isSome(checkout) &&
        Option.isSome(nativeCheckout) &&
        checkout.value === nativeCheckout.value
          ? checkout.value
          : undefined;
      const updatedAt = yield* DateTime.now;
      const reconciled = yield* reconcileAdoptionHistory(
        nativeThreadId,
        initialSnapshot,
        adoption.notifications,
      );
      if (Option.isNone(reconciled)) {
        adoption.historyUnconfirmed = true;
        return yield* unconfirmed("Could not reconcile the resumed Vibe history.");
      }
      const { state: nativeState, watermark, covered } = reconciled.value;
      const nativeTurns = nativeState.turns ?? [];
      if (!sameNativeSession) {
        for (const requestId of state.callbackByRequest.keys()) {
          yield* cancelCallback(requestId, updatedAt);
        }
        state.activeTurn = undefined;
        state.recoveredStop = undefined;
        state.observedTurns.clear();
        spawns.clear();
        backgroundProcesses.clear();
        unreadWakes = [];
        childThreads.clear();
        state.turnOrdinals.clear();
        state.childSessions.clear();
        historyReloads.clear();
        state.deferredTerminals.clear();
        state.manualCompactions.clear();
        state.instructionsDelivered = { orchestration: false, device: false, browser: false };
        state.mayBePlanning = nativeId !== undefined;
      }
      for (const turn of ensureInput.providerThreadTurns ?? []) {
        const id = turn.nativeTurnRef?.nativeId;
        if (id != null) state.turnOrdinals.set(id, turn.ordinal);
      }
      if (nativeState.childSessions !== undefined) {
        const reported = new Set(
          nativeState.childSessions.map((child) => nonEmpty(asRecord(child)?.["id"])),
        );
        for (const id of state.childSessions.keys()) {
          if (reported.has(id)) continue;
          yield* recordChildSession({ id, status: { type: "closed" } });
          state.childSessions.delete(id);
        }
        for (const child of nativeState.childSessions) yield* recordChildSession(child);
      }
      adoptContext(nativeState.session, watermark);
      if (contextSnapshot()) {
        contextWindow = yield* fetchWindow(nativeThreadId);
        if (!contextWindow) retryWindowAt = (yield* Clock.currentTimeMillis) + 30_000;
      }
      const thread: OrchestrationV2ProviderThread = {
        ...(ensureInput.existingProviderThread ?? {
          id: idAllocator.derive.providerThread({
            driver: VIBE_PROVIDER,
            providerInstanceId: options.instanceId,
            nativeThreadId,
          }),
          driver: VIBE_PROVIDER,
          ownerNodeId: null,
          nativeConversationHeadRef: null,
          firstRunOrdinal: null,
          lastRunOrdinal: null,
          handoffIds: [],
          forkedFrom: null,
          createdAt: updatedAt,
        }),
        contextUsage: contextSnapshot(),
        providerInstanceId: options.instanceId,
        providerSessionId,
        ...(nativeState.session.goal !== undefined
          ? {
              goal: nativeState.session.goal
                ? providerGoalFromVibe(nativeState.session.goal)
                : null,
            }
          : {}),
        appThreadId: ensureInput.threadId,
        nativeThreadRef: nativeRef(nativeThreadId),
        status: state.activeTurn ? "active" : "idle",
        pendingBackgroundTasks: backgroundProcesses.tasks(),
        updatedAt,
      };
      const runningTurn = nativeTurns.find((turn) => turn.status === "in_progress");
      const trackedTurnId = state.activeTurn?.nativeTurnId;
      let settledTurn = trackedTerminalTurn(nativeTurns);
      const settleTrackedTurn = Effect.suspend(() => {
        const turn = settledTurn;
        settledTurn = undefined;
        return turn
          ? onNotification("turn/completed", { sessionId: nativeThreadId, turn })
          : Effect.void;
      });
      const previousSnapshotEntries = new Map<string, Record<string, unknown> | undefined>();
      // The same live session has already supplied the pre-resume baseline for tracked entries.
      for (const [id, entry] of state.entries) {
        if (
          !sameNativeSession ||
          trackedTurnId === undefined ||
          entry["turnId"] !== trackedTurnId
        ) {
          forgetHistoryEntry(id);
        }
      }
      for (const item of nativeState.history ?? []) {
        const entry = asRecord(item);
        const entryId = nonEmpty(entry?.["id"]);
        if (!entryId || !entry) continue;
        previousSnapshotEntries.set(entryId, state.entries.get(entryId));
        rememberHistoryEntry(entryId, entry, watermark);
      }
      if (!sameNativeSession || workspaceCwd !== threadCwd) lastCommands = undefined;
      workspaceCwd = fileToolCwd === undefined ? undefined : threadCwd;
      state.thread = thread;
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: thread,
      });
      yield* updateProcesses(nativeState.backgroundProcesses, watermark, true);
      const projectSnapshotEntries = Effect.fnUntraced(function* (nativeTurnId: string) {
        for (const [entryId, entry] of state.entries) {
          if (entry["turnId"] === nativeTurnId && previousSnapshotEntries.has(entryId)) {
            yield* projectHistoryEntry(entry, entryId, ensureInput.threadId, {
              previous: previousSnapshotEntries.get(entryId),
            });
          }
        }
      });
      if (trackedTurnId !== undefined) yield* projectSnapshotEntries(trackedTurnId);
      if (runningTurn) {
        yield* settleTrackedTurn;
        const persistedTurn = ensureInput.providerThreadTurns?.find(
          (turn) =>
            turn.providerThreadId === thread.id && turn.nativeTurnRef?.nativeId === runningTurn.id,
        );
        yield* onNotification(
          "turn/started",
          { sessionId: nativeThreadId, turn: runningTurn },
          persistedTurn,
        );
        if (runningTurn.id !== trackedTurnId) yield* projectSnapshotEntries(runningTurn.id);
      }
      if (spawns.size > 0) {
        for (const entry of state.entries.values()) {
          if (entry["type"] === "agent_result" && !entry["turnId"]) yield* updateSpawn(entry);
        }
      }
      let replayed = 0;
      for (const event of adoption.notifications) {
        if (settledTurn && event.startedTurnId && event.startedTurnId !== settledTurn.id) {
          yield* settleTrackedTurn;
        }
        if (!covered.has(event)) yield* event.replay;
        replayed++;
      }
      if (settledTurn) {
        yield* settleTrackedTurn;
        // Settling the snapshot can suspend while the reader buffers more events.
        for (; replayed < adoption.notifications.length; replayed++) {
          const event = adoption.notifications[replayed]!;
          if (!covered.has(event)) yield* event.replay;
        }
      }
      attached.attachedSessionId = nativeThreadId;
      attached.fileToolCwd = fileToolCwd;
      attached.unreconciledSessionId = undefined;
      state.adoptingThread = undefined;
      yield* mcpSignIn.onAttached;
      if (options.onSessionAttached !== undefined) {
        yield* options
          .onSessionAttached(attached.client, () =>
            attached.closing ? undefined : attached.attachedSessionId,
          )
          .pipe(Effect.provideService(Scope.Scope, attached.scope));
      }
      return state.thread ?? thread;
    });

    const turnInputLock = yield* Semaphore.make(1);

    const adoptThread: ProviderAdapter.ProviderAdapterSessionRuntime["ensureThread"] = (
      ensureInput,
    ) =>
      Effect.flatMap(applyPlanChange(ensureInput), () => {
        if (chain && state.thread) {
          if (
            !ensureInput.forceNewNativeThread &&
            ensureInput.existingProviderThread?.id === state.thread.id
          )
            return Effect.succeed(state.thread);
          return Effect.fail(adapterError("Stop the active Vibe goal before changing sessions."));
        }
        const adoption: ThreadAdoption = { notifications: [] };
        state.adoptingThread = adoption.notifications;
        return ensureNativeThread(ensureInput, adoption).pipe(
          Effect.onError(() => {
            return Effect.gen(function* () {
              if (connection.attachedSessionId !== undefined) {
                // A committed adoption has already replayed its buffer.
                if (state.adoptingThread) {
                  for (const event of adoption.notifications) yield* Effect.ignore(event.replay);
                }
                state.adoptingThread = undefined;
                return;
              }
              const sessionId = connection.unreconciledSessionId;
              const recovered =
                !adoption.historyUnconfirmed &&
                (sessionId === undefined || (yield* recoverFailedAdoption(sessionId, adoption)));
              state.adoptingThread = undefined;
              const outcomes = yield* Effect.forEach(
                adoption.notifications,
                (event) => event.cancel ?? Effect.succeed(true),
                { concurrency: "unbounded" },
              );
              // A tracked turn whose terminal is only held back has a known outcome.
              const unresolvedOpen =
                adoption.unconfirmedOpen !== undefined &&
                (sessionId === undefined ||
                  (state.activeTurn !== undefined &&
                    !state.deferredTerminals.has(state.activeTurn.nativeTurnId)) ||
                  state.startingRun !== undefined);
              // A failed callback replay has already failed `termination`; the connection is unusable.
              if (Deferred.isDoneUnsafe(termination)) {
                yield* retireConnection(connection);
                return;
              }
              if (!recovered || unresolvedOpen || outcomes.some((settled) => !settled)) {
                yield* retireConnection(connection);
                yield* Deferred.fail(
                  termination,
                  adapterError(
                    !recovered
                      ? "Could not reconcile final output from the Vibe session."
                      : unresolvedOpen
                        ? adoption.unconfirmedOpen === "timeout"
                          ? "Timed out recovering the Vibe session."
                          : adoption.unconfirmedOpen === "interrupted"
                            ? "Could not recover the Vibe session after an interrupted open."
                            : "Could not confirm the Vibe session opened."
                        : "Could not cancel a pending Vibe callback during session recovery.",
                  ),
                );
              }
            });
          }),
          Effect.ensuring(
            Effect.sync(() => {
              state.adoptingThread = undefined;
            }),
          ),
        );
      });

    const ensureThread: ProviderAdapter.ProviderAdapterSessionRuntime["ensureThread"] = (input) =>
      turnInputLock.withPermits(1)(adoptThread(input));

    const completeGoalControlTurn = Effect.fnUntraced(function* (
      turnInput: ProviderAdapter.ProviderAdapterTurnInput,
      reply: string | null,
      status: "completed" | "interrupted" = "completed",
    ) {
      const now = yield* DateTime.now;
      const nativeId = `goal-command:${turnInput.attemptId}`;
      const providerTurn = {
        id: idAllocator.derive.providerTurn({ driver: VIBE_PROVIDER, nativeTurnId: nativeId }),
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
        const messageId = idAllocator.derive.messageFromProviderItem(itemIdentity);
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
            id: idAllocator.derive.turnItemFromProviderItem(itemIdentity),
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
        providerTurn: { ...providerTurn, status, completedAt: now },
      });
      yield* emit({
        type: "turn.terminal",
        driver: VIBE_PROVIDER,
        providerThreadId: turnInput.providerThread.id,
        providerTurnId: providerTurn.id,
        runOrdinal: turnInput.runOrdinal,
        status,
        failure: null,
        threadDisposition: "reusable",
      });
    });

    const prepareTurnMessage = Effect.fn("VibeAdapter.prepareTurnMessage")(function* (
      text: string,
      attachments: ReadonlyArray<ChatAttachment>,
    ) {
      const images = yield* readVibeImageAttachments(attachments, host.resolveAttachmentPath).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
      );
      const message = yield* providerMessageTextWithAttachmentPaths({
        text,
        attachments,
        includeAttachmentPath: (attachment) => !isProviderNativeImageAttachment(attachment),
        resolveAttachmentPath: host.resolveAttachmentPath,
        resolveExtractedTextPath: host.resolveExtractedTextPath,
      });
      return { text: message, images };
    });

    const applyRuntimeMode: ProviderAdapter.ProviderAdapterSessionRuntime["applyRuntimeMode"] =
      Effect.fn("VibeAdapter.applyRuntimeMode")(function* ({ providerThread, runtimeMode }) {
        const sessionId = connection.attachedSessionId;
        // Plan stays read-only in every mode, and leaving it opens a new process with this mode.
        if (
          sessionId === undefined ||
          sessionId !== providerThread.nativeThreadRef?.nativeId ||
          connection.planning
        )
          return;
        const agent = vibeAgentForRuntimeMode(runtimeMode);
        const response = yield* connection.client
          .request("session/approvalPolicy/update", {
            sessionId,
            approvalPolicy: agent.autoApprove ? "auto-approve" : agent.agent,
          })
          .pipe(Effect.timeoutOption("5 seconds"), Effect.orElseSucceed(Option.none));
        const problem = vibePermissionProblem(agent, Option.getOrUndefined(response));
        const previous = connection.runtimeMode ?? "full-access";
        connection.runtimeMode = runtimeMode;
        if (!problem) return;
        // Without a looser mode Vibe only asks more than needed. Reopening the session for the next
        // turn applies it, or tells the user why Vibe refuses.
        if (!isRuntimeModeAbove(previous, runtimeMode)) {
          connection.toolsFingerprint = undefined;
          return yield* Effect.logWarning(problem.message);
        }
        // Without a stricter one, work could go on with more access than T3 shows.
        yield* Deferred.fail(
          termination,
          unconfirmed("Stopped Vibe because it did not confirm the new permission mode.", problem),
        );
      });

    const startTurn: ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"] = Effect.fn(
      "VibeAdapter.startTurn",
    )(function* (turnInput) {
      wakeGeneration++;
      const continuation = turnInput.resume || turnInput.restartContinuationOfRunId !== undefined;
      const command = continuation ? null : parseGoalCommand(turnInput.message);
      if (chain)
        return yield* adapterError("Stop the active Vibe goal before starting another turn.");
      const planning = turnInput.runtimePolicy.interactionMode === "plan";
      if (planning && command)
        return yield* adapterError("Leave Plan mode before starting a Vibe goal.");
      const interactive = command !== null;
      const changingPlan = planning !== (connection.planning ?? planning);
      const switchMode = interactive !== connection.interactive;
      const changedTools = yield* needsToolsRestart(turnInput);
      const fresh =
        connection.pristine === true && state.observedTurns.size === 0 && state.entries.size === 0;
      if (switchMode) {
        if (state.activeTurn || state.startingRun || state.callbackByRequest.size || hasLiveChild())
          return yield* adapterError("Wait for Vibe to finish before changing the goal.");
        if (!backgroundProcesses.isEmpty())
          return yield* adapterError(
            "Starting or leaving a goal would end the commands Vibe runs in the background. Wait for them to finish, or press Stop, then send the message again.",
          );
        if (!interactive && connection.attachedSessionId) {
          const current = yield* connection.client
            .sessionRead({
              sessionId: connection.attachedSessionId,
              history: null,
              turns: { limit: 10 },
            })
            .pipe(Effect.timeout("5 seconds"), Effect.mapError(protocolError));
          if (
            current.state.session.id !== connection.attachedSessionId ||
            current.state.session.goal?.status === "active" ||
            current.state.activeCallbacks?.length !== 0 ||
            !current.state.turns ||
            current.state.turns.some((t) => t.status === "in_progress")
          )
            return yield* adapterError(
              "Pause or clear the current Vibe goal before sending another message.",
            );
        }
        yield* replaceConnection(interactive);
      } else if (changedTools && !changingPlan) {
        yield* replaceConnection(interactive);
      }
      if (connection.attachedSessionId === undefined || changingPlan) {
        yield* adoptThread({
          threadId: turnInput.threadId,
          existingProviderThread: state.thread ?? turnInput.providerThread,
          ...((switchMode || changingPlan || changedTools) && fresh
            ? { forceNewNativeThread: true }
            : {}),
          runtimePolicy: turnInput.runtimePolicy,
          modelSelection: turnInput.modelSelection,
        });
      }
      const adopted = state.activeTurn;
      if (continuation && adopted && !adopted.run && !state.startingRun) {
        // Vibe resumes an interrupted turn when its session reopens; the continuation takes it over.
        state.activeTurn = undefined;
        state.observedTurns.delete(adopted.nativeTurnId);
        state.startingRun = {
          runId: turnInput.runId,
          runAttemptId: turnInput.attemptId,
          rootNodeId: turnInput.rootNodeId,
          ordinal: turnInput.runOrdinal,
          providerTurnOrdinal: turnInput.providerTurnOrdinal,
          model: resolveVibeModelId(turnInput.modelSelection.model),
        };
        state.startingInput = turnInput;
        return yield* onNotification(
          "turn/started",
          { sessionId: connection.attachedSessionId, turn: { id: adopted.nativeTurnId } },
          adopted.providerTurn,
        );
      }
      if (state.activeTurn || state.startingRun) {
        return yield* adapterError(
          "Wait for the active Vibe turn to finish before starting another.",
        );
      }
      const nativeSessionId = connection.attachedSessionId;
      if (nativeSessionId === undefined) {
        return yield* adapterError("No Mistral Vibe session owns this thread.");
      }
      const message = yield* prepareTurnMessage(
        turnInput.resume ? ProviderAdapter.RESUME_PROMPT : turnInput.message.text,
        turnInput.message.attachments,
      ).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapter.ProviderAdapterTurnStartError({
              driver: VIBE_PROVIDER,
              threadId: turnInput.threadId,
              providerThreadId: turnInput.providerThread.id,
              runId: turnInput.runId,
              cause,
              refusedBeforePrompt: true,
            }),
        ),
      );
      const modelAlias = resolveVibeModelId(turnInput.modelSelection.model);
      const modelWriteRejected = (cause: unknown) =>
        new ProviderAdapter.ProviderAdapterTurnStartError({
          driver: VIBE_PROVIDER,
          threadId: turnInput.threadId,
          providerThreadId: turnInput.providerThread.id,
          runId: turnInput.runId,
          cause: vibeModelPickError(modelAlias, cause),
          refusedBeforePrompt: true,
        });
      const modelWrite = yield* connection.client
        .configModelWrite({
          sessionId: nativeSessionId,
          modelAlias,
          reasoningEffort: getModelSelectionStringOptionValue(turnInput.modelSelection, "thinking"),
          sessionOnly: true,
        })
        .pipe(Effect.timeout("10 seconds"), Effect.mapError(modelWriteRejected));
      if (modelWrite.rejected || modelWrite.failures?.length) {
        return yield* modelWriteRejected(modelWrite);
      }
      const limited = yield* limitCompaction(nativeSessionId, modelAlias);
      // Read before the old window is dropped, so the context meter doesn't lose its size.
      const limitedWindow =
        limited && contextModel === modelAlias ? yield* fetchWindow(nativeSessionId) : null;
      yield* notificationProjectionLock.withPermits(1)(
        Effect.gen(function* () {
          if (sessionIdOf() !== nativeSessionId) return;
          if (contextModel === modelAlias && !limited) return;
          contextModel = modelAlias;
          invalidateWindow();
          if (limitedWindow) contextWindow = limitedWindow;
          yield* projectContext(nativeSessionId);
        }),
      );
      const mcpSession = yield* mcpSessions.read(turnInput.threadId);
      const hasDeviceTools = mcpSession?.capabilities?.has("device") === true;
      const hasBrowserTools = mcpSession?.capabilities?.has("preview") === true;
      const agentFeedback = turnInput.agentFeedback ?? state.agentFeedback;
      // Leave out the model, which can change between turns; resend when the feedback mode changes.
      const runtimeInstructions = [
        buildRuntimeInstructions({
          harness: "Mistral Vibe",
          agentFeedback,
          runtimePolicy: turnInput.runtimePolicy,
        }),
        ...(mcpSession?.capabilities?.has("background-wait")
          ? [VIBE_BACKGROUND_WAIT_INSTRUCTIONS]
          : []),
      ].join("\n\n");
      const endsPlan = !planning && state.mayBePlanning;
      const promptText =
        planning || (endsPlan && !command && mcpSession === undefined)
          ? t3AcpPromptWithInstructions({
              prompt: message.text,
              state: {
                interactionMode: turnInput.runtimePolicy.interactionMode,
                hasT3Mcp: false,
                hasDeviceTools: false,
                hasBrowserTools: false,
              },
            })
          : t3OrchestrationPrompt({
              prompt: command ? "" : message.text,
              nativeSubagents: false,
              hasT3Mcp: mcpSession !== undefined,
              hasDeviceTools,
              hasBrowserTools,
              orchestrationDelivered: state.instructionsDelivered.orchestration,
              deviceInstructionsDelivered: state.instructionsDelivered.device,
              browserInstructionsDelivered: state.instructionsDelivered.browser,
              providerInstructions: endsPlan
                ? `${T3_CODE_ACP_DEFAULT_MODE_INSTRUCTIONS}\n\n${runtimeInstructions}`
                : runtimeInstructions,
              providerInstructionsDelivered:
                !endsPlan && state.instructionsDelivered.runtime === runtimeInstructions,
            });
      const startingRun = {
        runId: turnInput.runId,
        runAttemptId: turnInput.attemptId,
        rootNodeId: turnInput.rootNodeId,
        ordinal: turnInput.runOrdinal,
        providerTurnOrdinal: turnInput.providerTurnOrdinal,
        model: modelAlias,
      } satisfies RunIdentity;
      if (command) {
        const snapshot = yield* connection.client
          .sessionRead({ sessionId: nativeSessionId, history: null, turns: { limit: 10 } })
          .pipe(Effect.timeout("5 seconds"), Effect.mapError(protocolError));
        const { session, turns, activeCallbacks, turnQueue } = snapshot.state;
        const generation = snapshot.runtimeGeneration;
        if (
          !generation ||
          session.id !== nativeSessionId ||
          !session.capabilities?.supportsGoals ||
          !connection.interactive
        )
          return yield* adapterError("The attached Vibe session cannot run native goals.");
        const current = session.goal ?? null;
        yield* projectGoal(current);
        if (command.type === "show" || (!current && command.type !== "set")) {
          return yield* completeGoalControlTurn(
            turnInput,
            current ? describeProviderGoal(providerGoalFromVibe(current)) : "No goal is set.",
          );
        }
        if (
          activeCallbacks?.length !== 0 ||
          !turns ||
          turns.some((t) => t.status === "in_progress") ||
          state.callbackByRequest.size ||
          hasLiveChild()
        )
          return yield* adapterError(
            "Wait for Vibe to settle the current turn before changing its goal.",
          );
        if (command.type === "clear" && current) {
          const result = yield* connection.client
            .goalClear({
              sessionId: nativeSessionId,
              expectedGoalId: current.goalId,
              idempotencyKey: "clear-" + turnInput.attemptId,
            })
            .pipe(Effect.timeout("5 seconds"), Effect.mapError(protocolError));
          if (!result.cleared) return yield* adapterError("Vibe did not clear the current goal.");
          yield* projectGoal(null);
          return yield* completeGoalControlTurn(turnInput, null);
        }
        if (command.type === "pause" && current?.status !== "active")
          return yield* completeGoalControlTurn(turnInput, null);
        if (
          command.type !== "pause" &&
          (session.loops?.length !== 0 || turnQueue?.items.length !== 0 || turnQueue.paused)
        )
          return yield* adapterError(
            "Finish queued work and remove scheduled Vibe loops before starting a goal.",
          );
        if (command.type !== "pause") yield* turnInput.onPromptOffer ?? Effect.void;
        const gate = yield* Deferred.make<void>();
        activating = gate;
        const release = Effect.suspend(() => {
          if (activating === gate) activating = undefined;
          return Deferred.succeed(gate, undefined);
        });
        const { goal } = yield* connection.client
          .goalSet({
            sessionId: nativeSessionId,
            ...(current
              ? { expectedGoalId: current.goalId, expectedRevision: current.revision }
              : {}),
            ...(command.type === "set"
              ? { objective: command.objective, replace: current !== null }
              : {}),
            idempotencyKey: "goal-" + turnInput.attemptId,
            status: command.type === "pause" ? "paused" : "active",
          })
          .pipe(
            Effect.timeout("10 seconds"),
            Effect.mapError(protocolError),
            Effect.onError(() => release),
          );
        if (goal.status !== "active" || connection.attachedSessionId !== nativeSessionId) {
          yield* release;
          if (connection.attachedSessionId !== nativeSessionId)
            return yield* unconfirmed("Vibe changed sessions while setting the goal.");
          yield* projectGoal(goal);
          return yield* completeGoalControlTurn(
            turnInput,
            describeProviderGoal(providerGoalFromVibe(goal)),
          );
        }
        const owner: GoalChain = {
          sessionId: nativeSessionId,
          client: connection.client,
          generation,
          goal,
          context: promptText,
          input: turnInput,
          run: startingRun,
          admitted: yield* Deferred.make<void>(),
          stopping: false,
        };
        chain = owner;
        yield* release;
        yield* projectGoal(goal);
        yield* Deferred.await(owner.admitted).pipe(
          Effect.timeoutOrElse({
            duration: "12 seconds",
            orElse: () => Effect.fail(adapterError("Vibe did not confirm the first goal turn.")),
          }),
          Effect.onError(() =>
            Effect.gen(function* () {
              yield* pauseOwned(owner);
              if (chain === owner) chain = undefined;
            }),
          ),
        );
        return;
      }
      yield* turnInput.onPromptOffer ?? Effect.void;
      state.startingRun = startingRun;
      state.startingInput = turnInput;
      state.unstartedTerminal = undefined;
      const startingConnection = connection;
      const retireUnconfirmedStart = (error: ProviderAdapter.ProviderAdapterProtocolError) =>
        retireConnection(startingConnection).pipe(
          Effect.andThen(Deferred.fail(termination, error)),
        );
      const turn = yield* startingConnection.client
        .turnStart({
          sessionId: nativeSessionId,
          ...(steerReceipts.claimed(turnInput.message.messageId)
            ? {}
            : { clientUserMessageId: turnInput.message.messageId }),
          ...(turnInput.resume ? { userDisplayContent: VIBE_RESUME_DISPLAY_CONTENT } : {}),
          message: [{ type: "text", text: promptText }, ...message.images],
        })
        .pipe(
          Effect.map(({ turn }) => turn),
          Effect.timeoutOrElse({
            duration: "10 seconds",
            orElse: () =>
              Effect.fail(
                new VibeAppServerError.VibeAppServerProtocolError({
                  detail: "Timed out waiting for Vibe to start the turn.",
                }),
              ),
          }),
          Effect.catch((cause) =>
            Effect.suspend(
              (): Effect.Effect<
                undefined,
                | ProviderAdapter.ProviderAdapterProtocolError
                | ProviderAdapter.ProviderAdapterTurnStartError
              > => {
                // An answered error means Vibe did not admit the turn, so the prompt is unsent.
                if (!unconfirmedRequest(cause)) {
                  return Effect.fail(
                    new ProviderAdapter.ProviderAdapterTurnStartError({
                      driver: VIBE_PROVIDER,
                      threadId: turnInput.threadId,
                      providerThreadId: turnInput.providerThread.id,
                      runId: turnInput.runId,
                      cause: protocolError(cause),
                      refusedBeforePrompt: true,
                    }),
                  );
                }
                if (state.startingRun !== startingRun) return Effect.undefined;
                const failure = unconfirmedStart(cause);
                return retireUnconfirmedStart(failure).pipe(Effect.andThen(Effect.fail(failure)));
              },
            ),
          ),
          Effect.onInterrupt(() =>
            Effect.suspend(() =>
              state.startingRun === startingRun
                ? retireUnconfirmedStart(unconfirmedStart())
                : Effect.void,
            ),
          ),
          Effect.onError(() =>
            Effect.sync(() => {
              if (state.startingRun === startingRun) {
                state.startingRun = undefined;
                state.startingInput = undefined;
              }
            }),
          ),
        );
      if (turn !== undefined) {
        // Vibe already runs the turn, so finish projecting it even if this start is interrupted.
        yield* Effect.uninterruptible(
          Effect.gen(function* () {
            yield* onNotification("turn/started", { sessionId: nativeSessionId, turn });
            const ended = state.unstartedTerminal;
            state.unstartedTerminal = undefined;
            if (ended?.nativeTurnId !== turn.id) return;
            // Its history came before the turn too, so those rows don't belong to a run yet.
            yield* notificationProjectionLock.withPermits(1)(
              Effect.forEach(
                [...state.entries].filter(([, entry]) => entry["turnId"] === turn.id),
                ([entryId, entry]) => projectHistoryEntry(entry, entryId, input.threadId),
                { discard: true },
              ),
            );
            yield* onNotification(ended.method, ended.params);
          }),
        );
      }
      state.agentFeedback = agentFeedback;
      if (planning) state.mayBePlanning = true;
      else if (!command || mcpSession !== undefined) state.mayBePlanning = false;
      if (!planning && mcpSession !== undefined) {
        state.instructionsDelivered = {
          orchestration: true,
          device: state.instructionsDelivered.device || hasDeviceTools,
          browser: state.instructionsDelivered.browser || hasBrowserTools,
          runtime: runtimeInstructions,
        };
      }
    }, turnInputLock.withPermits(1));

    const manualCompactionEntry = (
      sessionId: string,
      nativeTurnId: string,
      itemNativeId: string,
      startedAt: DateTime.Utc,
      completedAt?: DateTime.Utc,
      summary?: string,
    ) => ({
      id: itemNativeId,
      sessionId,
      turnId: nativeTurnId,
      type: "checkpoint",
      kind: "compaction",
      message: completedAt ? "Context compacted" : "Compacting context",
      generationStatus: completedAt ? "completed" : "in_progress",
      createdAt: DateTime.toEpochMillis(startedAt),
      updatedAt: DateTime.toEpochMillis(completedAt ?? startedAt),
      details: summary === undefined ? {} : { summary },
    });

    const runManualCompaction = Effect.fn("VibeAdapter.runManualCompaction")(function* (
      attached: VibeConnection,
      previousSessionId: string,
      nativeTurnId: string,
      startedAt: DateTime.Utc,
    ) {
      const outcome = yield* attached.client
        .sessionCompact({ sessionId: previousSessionId, extraInstructions: "" })
        .pipe(Effect.timeout("20 minutes"), Effect.result);
      if (outcome._tag === "Failure") {
        const sessionId = sessionIdOf() ?? previousSessionId;
        yield* onNotification("turn/failed", {
          sessionId,
          turn: { id: nativeTurnId, sessionId, status: "failed", error: outcome.failure },
        });
        return;
      }

      const response = outcome.success;
      yield* notificationProjectionLock.withPermits(1)(
        applyCompactionHandoff({
          sessionId: response.state.session.id,
          oldSessionId: previousSessionId,
          state: response.state,
          eventId: response.state.eventId,
        }),
      );
      const manual = state.manualCompactions.get(nativeTurnId);
      if (!manual) return;
      state.manualCompactions.set(nativeTurnId, { ...manual, summary: response.summary });
      const sessionId = sessionIdOf() ?? response.state.session.id;
      const completedAt = yield* DateTime.now;
      yield* onNotification("history/entryAdded", {
        sessionId,
        entry: manualCompactionEntry(
          sessionId,
          nativeTurnId,
          manual.itemNativeId,
          startedAt,
          completedAt,
          response.summary,
        ),
      });
      yield* onNotification("turn/completed", {
        sessionId,
        turn: {
          id: nativeTurnId,
          sessionId,
          status: "completed",
          completedAt: DateTime.toEpochMillis(completedAt),
        },
      });
    });

    const compactThread: ProviderAdapter.ProviderAdapterSessionRuntime["compactThread"] = Effect.fn(
      "VibeAdapter.compactThread",
    )(function* (turnInput) {
      if (connection.attachedSessionId === undefined) {
        yield* adoptThread({
          threadId: turnInput.threadId,
          existingProviderThread: turnInput.providerThread,
          runtimePolicy: turnInput.runtimePolicy,
          modelSelection: turnInput.modelSelection,
        });
      }
      if (state.activeTurn || state.startingRun) {
        return yield* adapterError("Wait for the active Vibe turn to finish before compacting it.");
      }
      const nativeSessionId = connection.attachedSessionId;
      if (nativeSessionId === undefined || !state.thread) {
        return yield* adapterError("No Mistral Vibe session owns this thread.");
      }

      yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const startedAt = yield* DateTime.now;
          const nativeTurnId = `${nativeSessionId}:attempt:${turnInput.attemptId}`;
          const itemNativeId = `${nativeTurnId}:compaction`;
          const run = {
            runId: turnInput.runId,
            runAttemptId: turnInput.attemptId,
            rootNodeId: turnInput.rootNodeId,
            ordinal: turnInput.runOrdinal,
            providerTurnOrdinal: turnInput.providerTurnOrdinal,
            model: resolveVibeModelId(turnInput.modelSelection.model),
          } satisfies RunIdentity;
          const persistedTurn: OrchestrationV2ProviderTurn = {
            id: idAllocator.derive.providerTurn({
              driver: VIBE_PROVIDER,
              nativeTurnId,
            }),
            providerThreadId: state.thread!.id,
            nodeId: turnInput.rootNodeId,
            runAttemptId: turnInput.attemptId,
            nativeTurnRef: {
              driver: VIBE_PROVIDER,
              nativeId: nativeTurnId,
              strength: "weak",
            },
            nativeThreadRef: nativeRef(nativeSessionId),
            ordinal: turnInput.providerTurnOrdinal,
            status: "running",
            startedAt,
            completedAt: null,
            model: run.model,
          };
          state.startingRun = run;
          state.startingInput = turnInput;
          state.manualCompactions.set(nativeTurnId, { itemNativeId });
          yield* onNotification(
            "turn/started",
            {
              sessionId: nativeSessionId,
              turn: {
                id: nativeTurnId,
                sessionId: nativeSessionId,
                status: "in_progress",
                startedAt: DateTime.toEpochMillis(startedAt),
              },
            },
            persistedTurn,
          );
          yield* onNotification("history/entryAdded", {
            sessionId: nativeSessionId,
            entry: manualCompactionEntry(nativeSessionId, nativeTurnId, itemNativeId, startedAt),
          });
          const attached = connection;
          yield* runManualCompaction(attached, nativeSessionId, nativeTurnId, startedAt).pipe(
            Effect.forkIn(attached.scope),
          );
        }),
      );
    }, turnInputLock.withPermits(1));

    const steerTurn: ProviderAdapter.ProviderAdapterSessionRuntime["steerTurn"] = Effect.fn(
      "VibeAdapter.steerTurn",
    )(function* (steerInput) {
      const nativeSessionId = sessionIdOf();
      if (!nativeSessionId || !state.activeTurn) {
        return yield* new ProviderAdapter.ProviderAdapterSteerRunUnsupportedError({
          driver: VIBE_PROVIDER,
          providerThreadId: steerInput.providerThread.id,
        });
      }
      const activeTurn = state.activeTurn;
      if (activeTurn.providerTurn.id !== steerInput.providerTurnId) {
        return yield* adapterError("The Vibe turn to steer is no longer active.");
      }
      const message = yield* prepareTurnMessage(
        steerInput.message.text,
        steerInput.message.attachments,
      );
      const { messageId } = steerInput.message;
      state.steering += 1;
      yield* Effect.gen(function* () {
        steerReceipts.sent({
          threadId: steerInput.threadId,
          runId: steerInput.runId,
          messageId,
          nativeTurnId: activeTurn.nativeTurnId,
        });
        const delivery = yield* connection.client
          .turnSteer({
            sessionId: nativeSessionId,
            clientUserMessageId: messageId,
            expectedTurnId: activeTurn.nativeTurnId,
            message: [{ type: "text", text: message.text }, ...message.images],
          })
          .pipe(Effect.timeoutOption("10 seconds"), Effect.result);
        if (delivery._tag === "Failure" && !unconfirmedRequest(delivery.failure)) {
          const cause = delivery.failure;
          // Vibe answers `conflict` or `stale_turn` when the turn can no longer take the steer.
          if (
            cause._tag === "VibeAppServerRequestError" &&
            (cause.code === "conflict" || cause.code === "stale_turn")
          ) {
            steerReceipts.declined(messageId);
            return yield* new ProviderAdapter.ProviderAdapterSteerDeclinedError({
              driver: VIBE_PROVIDER,
              providerThreadId: steerInput.providerThread.id,
              providerTurnId: steerInput.providerTurnId,
            });
          }
          yield* Effect.forEach(
            steerReceipts.refused(messageId, steerInput.requeuedIfUnread === true),
            emit,
            { discard: true },
          );
          return yield* protocolError(cause);
        }
        if (delivery._tag === "Success" && Option.isSome(delivery.success)) {
          return steerReceipts.accepted(messageId);
        }
        // Vibe may have taken the steer, so sending it again could deliver it twice.
        const now = yield* DateTime.now;
        yield* emit({
          type: "turn_item.updated",
          driver: VIBE_PROVIDER,
          turnItem: {
            id: idAllocator.derive.runSignalTurnItem({
              runId: steerInput.runId,
              signal: `unconfirmed-steer:${messageId}`,
            }),
            threadId: steerInput.threadId,
            runId: steerInput.runId,
            nodeId: activeTurn.providerTurn.nodeId,
            providerThreadId: steerInput.providerThread.id,
            providerTurnId: steerInput.providerTurnId,
            nativeItemRef: null,
            parentItemId: idAllocator.derive.userTurnItem({ messageId }),
            ordinal: 0,
            type: "system_notice",
            status: "completed",
            title: "Steer delivery not confirmed",
            message:
              "The provider did not confirm receipt. It may still have received your message.",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          },
        });
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() => {
            state.steering -= 1;
            return flushDeferredTerminal;
          }),
        ),
      );
    });

    const interruptSubagent = Effect.fn("VibeAdapter.interruptSubagent")(function* (
      sessionId: string,
    ) {
      const expectedTurnId = nonEmpty(
        asRecord(state.childSessions.get(sessionId)?.child["status"])?.["activeTurnId"],
      );
      if (expectedTurnId === undefined) return;
      yield* connection.client.turnInterrupt({ sessionId, expectedTurnId }).pipe(
        // Vibe answers `conflict` or `stale_turn` when the turn has already ended.
        Effect.catchIf(
          (cause) =>
            cause._tag === "VibeAppServerRequestError" &&
            (cause.code === "conflict" || cause.code === "stale_turn"),
          () => Effect.void,
        ),
      );
    });

    // Interrupting a Vibe turn leaves the subagents it started running.
    const interruptSubagents = Effect.suspend(() => {
      wakeGeneration++;
      unreadWakes = [];
      return Effect.forEach(
        [...state.childSessions].filter(([, { active }]) => active),
        ([sessionId]) =>
          Effect.gen(function* () {
            const spawn = [...spawns.values()].find(({ childId }) => childId === sessionId);
            if (spawn) spawn.stopping ??= yield* Deferred.make<void>();
            const stopping = spawn?.stopping;
            yield* interruptSubagent(sessionId).pipe(
              Effect.timeout("5 seconds"),
              Effect.catch((cause) => {
                // It may still finish by itself, which is then not a cancellation.
                if (spawn?.stopping === stopping) delete spawn?.stopping;
                return Effect.logWarning("Vibe did not confirm stopping a subagent", { cause });
              }),
            );
          }),
        { concurrency: "unbounded", discard: true },
      );
    });

    // Interrupting a Vibe turn leaves the commands it started in the background running too.
    const stopBackgroundProcesses = Effect.suspend(() => {
      const sessionId = sessionIdOf();
      const processIds = backgroundProcesses.release();
      if (sessionId === undefined || processIds.length === 0) return Effect.void;
      return Effect.forEach(
        processIds,
        (processId) =>
          connection.client
            .request("session/backgroundProcess/stop", { sessionId, processId })
            .pipe(
              Effect.timeout("5 seconds"),
              Effect.catch((cause) =>
                Effect.logWarning("Vibe did not confirm stopping a background process", { cause }),
              ),
            ),
        { concurrency: "unbounded", discard: true },
      ).pipe(
        Effect.andThen(
          Effect.suspend(() => (backgroundProcesses.isEmpty() ? Effect.void : publishProcesses())),
        ),
      );
    });

    const awaitBackgroundTasks: ProviderAdapter.ProviderAdapterSessionRuntime["awaitBackgroundTasks"] =
      Effect.fn("VibeAdapter.awaitBackgroundTasks")(function* ({
        providerThread,
        taskIds,
        awaited,
        needsUserAction,
      }) {
        const sessionId = sessionIdOf();
        if (providerThread.id !== state.thread?.id || sessionId === undefined)
          return { matched: [] };
        // The agent can ask before Vibe's own report of the process it just started is handled.
        if (taskIds.some((taskId) => !backgroundProcesses.has(taskId))) {
          yield* connection.client
            .sessionRead({ sessionId, history: null, turns: { limit: 1 } })
            .pipe(
              Effect.timeout("5 seconds"),
              Effect.flatMap(({ state: current }) =>
                updateProcesses(current.backgroundProcesses, current.eventId),
              ),
              Effect.ignore,
            );
        }
        const matched = backgroundProcesses.mark(taskIds, awaited, needsUserAction === true);
        if (matched.length > 0) yield* publishProcesses();
        return { matched };
      });

    const stopSubagent: ProviderAdapter.ProviderAdapterSessionRuntime["stopSubagent"] = Effect.fn(
      "VibeAdapter.stopSubagent",
    )(function* ({ nativeTaskId, providerThread, requestedAt }) {
      const spawn = [...spawns.values()].find(({ childId }) => childId === nativeTaskId);
      if (!spawn || providerThread.nativeThreadRef?.nativeId !== sessionIdOf())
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
      yield* interruptSubagent(nativeTaskId).pipe(
        Effect.andThen(Deferred.await(stopped)),
        Effect.timeout("5 seconds"),
        Effect.mapError((cause) => {
          if (spawn.stopping === stopped) delete spawn.stopping;
          return unconfirmed("Vibe did not confirm that the subagent stopped.", cause);
        }),
      );
      return outcome();
    });

    const interruptTurn: ProviderAdapter.ProviderAdapterSessionRuntime["interruptTurn"] = Effect.fn(
      "VibeAdapter.interruptTurn",
    )(function* (interruptInput) {
      const nativeSessionId = sessionIdOf();
      if (!nativeSessionId) {
        return yield* new ProviderAdapter.ProviderAdapterSessionStoppedError({
          driver: VIBE_PROVIDER,
        });
      }
      const activeTurn = state.activeTurn;
      const owner = chain;
      const stoppingSameRun =
        owner !== undefined &&
        [...state.observedTurns.values()].some(
          ({ turn, run }) =>
            turn.id === interruptInput.providerTurnId &&
            run?.runId === owner.run.runId &&
            run.runAttemptId === owner.run.runAttemptId,
        );
      if (owner?.waiting && stoppingSameRun) {
        yield* pauseOwned(owner);
        yield* finishWaiting(owner, "interrupted");
        return;
      }
      if (
        activeTurn &&
        activeTurn.providerTurn.id !== interruptInput.providerTurnId &&
        !stoppingSameRun
      ) {
        if (interruptInput.requestRuntimeRestart) return;
        return yield* adapterError("The Vibe turn to stop is no longer active.");
      }
      if (activeTurn && state.manualCompactions.has(activeTurn.nativeTurnId)) {
        const completedAt = yield* DateTime.now;
        yield* onNotification("turn/interrupted", {
          sessionId: nativeSessionId,
          turn: {
            id: activeTurn.nativeTurnId,
            sessionId: nativeSessionId,
            status: "interrupted",
            completedAt: DateTime.toEpochMillis(completedAt),
          },
        });
        return;
      }
      const recorded = interruptInput.providerTurn;
      const recordedNativeTurnId = recorded?.nativeTurnRef?.nativeId;
      let recovered: typeof state.activeTurn;
      if (!activeTurn) {
        if (
          state.startingRun ||
          connection.attachedSessionId !== nativeSessionId ||
          interruptInput.providerThread.nativeThreadRef?.nativeId !== nativeSessionId ||
          recorded?.id !== interruptInput.providerTurnId ||
          recorded.status !== "running" ||
          recorded.providerThreadId !== state.thread?.id ||
          recorded.nativeTurnRef?.driver !== VIBE_PROVIDER ||
          recorded.nativeTurnRef.strength !== "strong" ||
          recordedNativeTurnId == null ||
          state.observedTurns.has(recordedNativeTurnId)
        )
          return;
        recovered = {
          nativeTurnId: recordedNativeTurnId,
          providerTurn: recorded,
          runOrdinal: state.thread.lastRunOrdinal ?? recorded.ordinal,
          run: undefined,
        };
        state.recoveredStop = recovered;
      }
      if (owner && activeTurn && owner.turnId === activeTurn.nativeTurnId) owner.stopping = true;
      const target = activeTurn ?? recovered;
      if (!target) return;
      const timeoutMs = 10_000;
      const unconfirmedStop = () =>
        new ProviderAdapter.ProviderAdapterInterruptTimeoutError({
          driver: VIBE_PROVIDER,
          providerThreadId: interruptInput.providerThread.id,
          providerTurnId: interruptInput.providerTurnId,
          timeoutMs,
        });
      const attached = connection;
      yield* attached.client
        .turnInterrupt({
          sessionId: nativeSessionId,
          expectedTurnId: target.nativeTurnId,
        })
        .pipe(
          // Vibe answers `conflict` or `stale_turn` when the turn has already ended.
          Effect.catchIf(
            (cause) =>
              cause._tag === "VibeAppServerRequestError" &&
              (cause.code === "conflict" || cause.code === "stale_turn"),
            () => Effect.void,
          ),
          Effect.tapError((cause) =>
            Effect.sync(() => {
              if (!unconfirmedRequest(cause) && recovered && state.recoveredStop === recovered) {
                state.recoveredStop = undefined;
              }
            }),
          ),
          Effect.mapError((cause) =>
            unconfirmedRequest(cause) ? unconfirmedStop() : protocolError(cause),
          ),
          Effect.timeoutOrElse({
            duration: timeoutMs,
            orElse: () => Effect.fail(unconfirmedStop()),
          }),
        );
      if (!recovered || state.recoveredStop !== recovered) return;
      const recent = yield* attached.client
        .sessionRead({ sessionId: nativeSessionId, history: null, turns: { limit: 500 } })
        .pipe(Effect.timeoutOption("2 seconds"), Effect.orElseSucceed(Option.none));
      if (state.recoveredStop !== recovered) return;
      if (
        Option.isNone(recent) ||
        recent.value.state.session.id !== nativeSessionId ||
        recent.value.state.turns == null
      ) {
        return yield* unconfirmedStop();
      }
      const saved = recent.value.state.turns.find((turn) => turn.id === recovered.nativeTurnId);
      if (saved?.status === "in_progress") {
        if (!state.activeTurn) {
          state.activeTurn = recovered;
          state.recoveredStop = undefined;
          state.observedTurns.set(recovered.nativeTurnId, {
            turn: recovered.providerTurn,
            run: recovered.run,
          });
        }
        return;
      }
      yield* onNotification("turn/interrupted", {
        sessionId: nativeSessionId,
        turn: saved ?? { id: recovered.nativeTurnId, status: "interrupted" },
      });
    });
    const stopTurn: typeof interruptTurn = (interruptInput) =>
      Effect.suspend(() => {
        const active = state.activeTurn?.providerTurn.id;
        const stop =
          active === interruptInput.providerTurnId
            ? Effect.andThen(mcpAppCaptures.cancel, interruptTurn(interruptInput))
            : interruptTurn(interruptInput);
        // A late Stop for an earlier run must not reach the work of a newer one.
        return interruptInput.requestRuntimeRestart === true &&
          (active === undefined || active === interruptInput.providerTurnId)
          ? Effect.ensuring(
              stop,
              Effect.all([interruptSubagents, stopBackgroundProcesses], {
                concurrency: "unbounded",
                discard: true,
              }),
            )
          : stop;
      });

    const respondToRuntimeRequest: ProviderAdapter.ProviderAdapterSessionRuntime["respondToRuntimeRequest"] =
      Effect.fn("VibeAdapter.respondToRuntimeRequest")(function* (responseInput) {
        const nativeSessionId = sessionIdOf();
        if (!nativeSessionId) {
          return yield* adapterError("No Mistral Vibe session owns this runtime request.");
        }
        const pending = state.callbackByRequest.get(responseInput.requestId);
        if (!pending || pending.responding) {
          return yield* adapterError("The Vibe runtime request is no longer pending.");
        }
        const { callbackId, sessionId, runtimeRequest } = pending;
        const requestKind = runtimeRequest.kind;
        // An answer-only response (no decision) on a user_input callback must still deliver the
        // answers; defaulting to cancel here would discard them.
        const decision =
          responseInput.decision ?? (requestKind === "user_input" ? undefined : "cancel");
        if (
          pending.turnItem.type === "approval_request" &&
          pending.turnItem.options !== undefined &&
          !pending.turnItem.options.some((option) => option.decision === decision)
        ) {
          return yield* adapterError("Vibe did not offer this approval response.");
        }
        const output =
          requestKind === "user_input"
            ? vibeQuestionResult(
                pending.turnItem.type === "user_input_request" ? pending.turnItem.questions : [],
                responseInput.answers ?? {},
                decision === "cancel",
              )
            : vibeApprovalResult(decision, responseInput.feedback);
        if (connection.interactive) {
          const owner = chain;
          const turnId = owner?.turnId;
          if (
            !owner ||
            !turnId ||
            owner.stopping ||
            owner.waiting ||
            owner.sessionId !== sessionId ||
            owner.client !== connection.client ||
            state.activeTurn?.providerTurn.id !== runtimeRequest.providerTurnId
          )
            return yield* adapterError("This Vibe goal request is no longer active.");
          const fresh = yield* owner.client
            .sessionRead({ sessionId, history: { limit: 500 }, turns: { limit: 10 } })
            .pipe(Effect.timeout("5 seconds"), Effect.mapError(protocolError));
          if (
            chain !== owner ||
            owner.stopping ||
            owner.turnId !== turnId ||
            owner.waiting ||
            state.callbackByRequest.get(responseInput.requestId) !== pending ||
            state.deferredTerminals.has(turnId) ||
            (pending.turnItem.type === "approval_request" && !pending.turnItem.options) ||
            fresh.runtimeGeneration !== owner.generation ||
            fresh.state.session.id !== sessionId ||
            !ownsGoalTurn(fresh.state, turnId, owner.goal) ||
            !matchesGoalCallback(fresh.state, pending.delivered, turnId)
          )
            return yield* adapterError(
              "Vibe could not confirm this request still belongs to the active goal.",
            );
        }
        pending.responding = true;
        yield* Effect.gen(function* () {
          const closed = yield* connection.client
            .callbackResult({
              sessionId,
              callbackId,
              result: output,
            })
            .pipe(
              Effect.as(false),
              Effect.catchIf(isCallbackClosed, () => Effect.succeed(true)),
              Effect.timeout("15 seconds"),
              Effect.mapError(protocolError),
            );
          const resolvedAt = yield* DateTime.now;
          if (closed) return yield* cancelCallback(responseInput.requestId, resolvedAt);
          yield* emit({
            type: "turn_item.updated",
            driver: VIBE_PROVIDER,
            turnItem: {
              ...pending.turnItem,
              status: decision === "cancel" ? "cancelled" : "completed",
              completedAt: resolvedAt,
              updatedAt: resolvedAt,
            },
          });
          yield* emit({
            type: "runtime_request.updated",
            driver: VIBE_PROVIDER,
            threadId: input.threadId,
            runtimeRequest: {
              ...runtimeRequest,
              status: "resolved",
              resolvedAt,
              decision,
              ...(responseInput.answers ? { answers: responseInput.answers } : {}),
            } satisfies OrchestrationV2RuntimeRequest,
          });
          state.callbackByRequest.delete(responseInput.requestId);
        }).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              pending.responding = false;
              if (pending.closedAt)
                yield* cancelCallback(responseInput.requestId, pending.closedAt);
              if (state.childSessions.get(sessionId)?.active === false) {
                yield* cancelCallback(responseInput.requestId, yield* DateTime.now);
              }
              yield* flushDeferredTerminal;
            }),
          ),
        );
      }, turnInputLock.withPermits(1));

    const buildThreadSnapshot = Effect.fn("VibeAdapter.buildThreadSnapshot")(function* (
      providerThread: OrchestrationV2ProviderThread,
      historyEntries: ReadonlyArray<Record<string, unknown>>,
    ) {
      const now = yield* DateTime.now;
      const messages: OrchestrationV2ConversationMessage[] = [];
      for (const entry of historyEntries) {
        const role = entry["role"];
        if (entry["type"] !== "message" || (role !== "user" && role !== "assistant")) continue;
        if (asRecord(entry["outcome"])?.["type"] === "discarded") continue;
        const display = asRecord(entry["userDisplayContent"]);
        if (
          role === "user" &&
          display?.["host"] === VIBE_RESUME_DISPLAY_CONTENT.host &&
          Array.isArray(display["content"]) &&
          asRecord(display["content"][0])?.["type"] === VIBE_RESUME_DISPLAY_CONTENT.content[0]?.type
        )
          continue;
        const text =
          role === "user" ? stripT3PromptInstructions(entryText(entry)) : entryText(entry);
        if (!text) continue;
        const nativeItemId = nonEmpty(entry["id"]) ?? `entry-${messages.length}`;
        const createdAt = entryTime(entry, "createdAt") ?? now;
        messages.push({
          createdBy: role === "user" ? "user" : "agent",
          creationSource: "provider",
          id: idAllocator.derive.messageFromProviderItem({
            driver: VIBE_PROVIDER,
            providerThreadId: providerThread.id,
            nativeItemId,
          }),
          threadId: input.threadId,
          runId: null,
          nodeId: null,
          role,
          text,
          attachments: [],
          streaming: false,
          createdAt,
          updatedAt: entryTime(entry, "updatedAt") ?? createdAt,
        });
      }
      return {
        providerThread,
        messages,
        runtimeRequests: [],
      } satisfies ProviderAdapter.ProviderAdapterThreadSnapshot;
    });

    const readThreadSnapshot = Effect.fn("VibeAdapter.readThreadSnapshot")(function* (
      snapshotInput: ProviderAdapter.ProviderAdapterReadThreadSnapshotInput,
    ) {
      const nativeSessionId = snapshotInput.providerThread.nativeThreadRef?.nativeId;
      if (!nativeSessionId) {
        return yield* new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
          driver: VIBE_PROVIDER,
          providerThreadId: snapshotInput.providerThread.id,
        });
      }
      const historyEntries = yield* readAllHistoryEntries(nativeSessionId);
      return yield* buildThreadSnapshot(snapshotInput.providerThread, historyEntries);
    });

    const rollbackThread: ProviderAdapter.ProviderAdapterSessionRuntime["rollbackThread"] =
      Effect.fn("VibeAdapter.rollbackThread")(function* (rollbackInput) {
        const nativeSessionId = rollbackInput.providerThread.nativeThreadRef?.nativeId;
        if (!nativeSessionId) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
          });
        }
        const target = rollbackInput.target;
        const rollbackError = (cause?: unknown) =>
          new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: target.checkpointId,
            ...(cause === undefined ? {} : { cause }),
          });
        const targetTurnId =
          target.type === "provider_turn" ? target.providerTurn.nativeTurnRef?.nativeId : undefined;
        if (target.type === "provider_turn" && !targetTurnId) return yield* rollbackError();
        if (connection.attachedSessionId !== nativeSessionId) {
          yield* adoptThread({
            threadId: input.threadId,
            existingProviderThread: rollbackInput.providerThread,
            providerThreadTurns: rollbackInput.providerThreadTurns,
            modelSelection: input.modelSelection,
            runtimePolicy: input.runtimePolicy,
          }).pipe(Effect.mapError(rollbackError));
        }
        const historyEntries = yield* readAllHistoryEntries(nativeSessionId);
        const targetIndex =
          targetTurnId === undefined
            ? -1
            : historyEntries.findIndex(
                (entry) =>
                  nonEmpty(entry["turnId"]) === targetTurnId && nonEmpty(entry["role"]) === "user",
              );
        if (targetTurnId !== undefined && targetIndex < 0) return yield* rollbackError();
        // A fork starts after the conversation it inherited, whose entries may have no turn id.
        const ownTurnIds =
          target.type === "thread_start" && rollbackInput.providerThread.forkedFrom !== null
            ? new Set(rollbackInput.providerThreadTurns.map((turn) => turn.nativeTurnRef?.nativeId))
            : undefined;
        const isOwnEntry = (entry: Record<string, unknown>) => {
          if (ownTurnIds === undefined) return true;
          const turnId = nonEmpty(entry["turnId"]);
          return turnId !== undefined && ownTurnIds.has(turnId);
        };
        // Native rewind drops its anchor. At thread start the first user input is the anchor.
        const nextInput = historyEntries.findIndex(
          (entry, index) =>
            index > targetIndex &&
            nonEmpty(entry["role"]) === "user" &&
            isOwnEntry(entry) &&
            (targetTurnId === undefined || nonEmpty(entry["turnId"]) !== targetTurnId),
        );
        const anchor = nextInput < 0 ? historyEntries.length : nextInput;
        if (
          target.type === "thread_start" &&
          nextInput < 0 &&
          historyEntries.some(
            (entry) =>
              isOwnEntry(entry) &&
              entry["type"] !== "checkpoint" &&
              nonEmpty(entry["role"]) !== "system",
          )
        ) {
          return yield* rollbackError();
        }
        const rewind =
          nextInput < 0
            ? undefined
            : yield* connection.client
                .request("session/rewind", {
                  sessionId: nativeSessionId,
                  entryId: nonEmpty(historyEntries[anchor]?.["id"]),
                  inplace: true,
                })
                .pipe(Effect.timeoutOption("30 seconds"), Effect.result);
        // Vibe can cut the history and then answer `internal_error` while building its reply.
        if (
          rewind?._tag === "Failure" &&
          rewind.failure._tag === "VibeAppServerRequestError" &&
          rewind.failure.code !== "terminated" &&
          rewind.failure.code !== "internal_error"
        ) {
          return yield* rollbackError(rewind.failure);
        }
        const receipt = rewind?._tag === "Success" ? rewind.success : Option.none();
        const nativeState = decodeNativeSessionState(
          asRecord(Option.getOrUndefined(receipt))?.["state"],
        ).pipe(Option.filter(({ session }) => session.id === nativeSessionId));
        let retainedHistory = historyEntries.slice(0, anchor);
        if (rewind !== undefined && Option.isNone(nativeState)) {
          // A missing or malformed acknowledgement does not tell us whether Vibe removed the anchor.
          const unanswered =
            rewind._tag === "Failure"
              ? unconfirmedRequest(rewind.failure)
                ? protocolError(rewind.failure)
                : undefined
              : Option.isNone(rewind.success)
                ? adapterError("Vibe did not answer the rewind in time.")
                : undefined;
          const liveRead = yield* (
            unanswered ? Effect.fail(unanswered) : readAllHistoryEntries(nativeSessionId)
          ).pipe(Effect.result);
          const connectionLost = liveRead._tag === "Failure" ? liveRead.failure : undefined;
          if (connectionLost) yield* retireConnection(connection);
          const recovery = connectionLost
            ? yield* Effect.scoped(
                spawnClient().pipe(
                  Effect.flatMap(({ client }) => readAllHistoryEntries(nativeSessionId, client)),
                ),
              ).pipe(Effect.result)
            : liveRead;
          // Vibe 3.2 leaves a `checkpoint` entry where it cut the history.
          const actual =
            recovery._tag === "Success"
              ? recovery.success.filter((entry) => entry["type"] !== "checkpoint")
              : undefined;
          const expected = retainedHistory.filter((entry) => entry["type"] !== "checkpoint");
          const matches =
            actual?.length === expected.length &&
            actual.every((entry, index) => {
              const id = nonEmpty(entry["id"]);
              return id !== undefined && id === nonEmpty(expected[index]?.["id"]);
            });
          if (!matches) {
            const failure = adapterError(
              "Could not confirm the Vibe rewind after losing its reply.",
              recovery._tag === "Failure" ? { cause: recovery.failure } : {},
            );
            if (!connection.closing) yield* retireConnection(connection);
            yield* Deferred.fail(termination, failure);
            return yield* rollbackError(failure);
          }
          retainedHistory = actual;
          if (connectionLost) yield* Deferred.fail(termination, connectionLost);
        }
        if (nativeSessionId === sessionIdOf()) {
          if (nextInput >= 0) {
            state.instructionsDelivered = { orchestration: false, device: false, browser: false };
          }
          const retainedIds = retainedTurnIds(
            retainedHistory,
            Option.getOrUndefined(nativeState)?.turns ?? [],
          );
          const persistedOrdinals = new Map(
            rollbackInput.providerThreadTurns.map((turn) => [
              turn.nativeTurnRef?.nativeId,
              turn.ordinal,
            ]),
          );
          state.turnOrdinals = new Map(
            retainedIds.map((id, index) => [
              id,
              state.observedTurns.get(id)?.turn.ordinal ??
                persistedOrdinals.get(id) ??
                state.turnOrdinals.get(id) ??
                index + 1,
            ]),
          );
          state.entries.clear();
          state.historyEventIds.clear();
          state.settledEntries.clear();
          historyReloads.clear();
          for (const entry of retainedHistory) {
            const id = nonEmpty(entry["id"]);
            if (id) rememberHistoryEntry(id, entry);
          }
          for (const [id, spawn] of spawns) {
            if (!state.turnOrdinals.has(spawn.turn.nativeTurnRef?.nativeId ?? ""))
              spawns.delete(id);
          }
          for (const nativeTurnId of state.observedTurns.keys()) {
            if (!state.turnOrdinals.has(nativeTurnId)) state.observedTurns.delete(nativeTurnId);
          }
        }
        return yield* buildThreadSnapshot(rollbackInput.providerThread, retainedHistory);
      }, turnInputLock.withPermits(1));

    const forkNativeSession = Effect.fn("VibeAdapter.forkNativeSession")(function* (
      client: VibeClient,
      sourceSessionId: string,
      nativeTurnId: string | undefined,
    ) {
      let entryId: string | undefined;
      if (nativeTurnId !== undefined) {
        const history = yield* readAllHistoryEntries(sourceSessionId, client);
        const lastTurnId = history.map((entry) => nonEmpty(entry["turnId"])).findLast(Boolean);
        if (lastTurnId !== nativeTurnId) {
          // Vibe copies up to the next user message, so a steered turn ends at its last one.
          entryId = nonEmpty(
            history.findLast(
              (entry) =>
                entry["turnId"] === nativeTurnId &&
                entry["type"] === "message" &&
                entry["role"] === "user" &&
                asRecord(entry["outcome"])?.["type"] !== "discarded",
            )?.["id"],
          );
          if (entryId === undefined)
            return yield* adapterError("Vibe history no longer contains the turn to fork from.");
        }
      }
      const forked = yield* client
        .sessionFork({ sourceSessionId, ...(entryId === undefined ? {} : { entryId }) })
        .pipe(
          Effect.timeout("30 seconds"),
          Effect.tapError((cause) =>
            Effect.sync(() => {
              if (cause._tag !== "VibeAppServerRequestError") return;
              // `harnessCode` marks a refusal of this one fork, not of the request's shape.
              const refusal = asRecord(asRecord(cause.cause)?.["data"])?.["harnessCode"];
              if (
                cause.code === "method_not_found" ||
                (cause.code === "invalid_params" && refusal === undefined)
              )
                nativeFork = { ...nativeFork, supported: false };
            }),
          ),
          Effect.mapError(protocolError),
        );
      const { session } = forked.state;
      if (session.id === sourceSessionId)
        return yield* adapterError("Vibe returned the source session instead of a fork.");
      return session;
    });

    const forkThread: ProviderAdapter.ProviderAdapterSessionRuntime["forkThread"] = Effect.fn(
      "VibeAdapter.forkThread",
    )(
      function* (forkInput) {
        if (chain || state.activeTurn || state.startingRun)
          return yield* adapterError("Cannot fork into a Vibe session with a running turn.");
        const source = forkInput.sourceProviderThread;
        const sourceSessionId = source.nativeThreadRef?.nativeId;
        if (!sourceSessionId) return yield* adapterError("The fork source has no Vibe session.");
        const sourceTurn = forkInput.sourceProviderTurns?.find(
          (turn) => turn.id === forkInput.providerTurnId && turn.providerThreadId === source.id,
        );
        const nativeTurnId = sourceTurn?.nativeTurnRef?.nativeId ?? undefined;
        if (
          forkInput.providerTurnId !== undefined &&
          (nativeTurnId === undefined || sourceTurn?.status === "running")
        )
          return yield* adapterError("The turn to fork from has no finished Vibe turn.");
        if (connection.closing) yield* replaceConnection();
        const holder =
          [...openConnections].find(
            (open) => !open.closing && open.attachedSessionId === sourceSessionId,
          ) ?? connection;
        if (!nativeFork.supported)
          return yield* adapterError("This Vibe version cannot fork sessions.");

        const runtimePolicy = forkInput.runtimePolicy ?? input.runtimePolicy;
        const targetCwd = yield* fileSystem
          .realPath(runtimePolicy.cwd ?? cwd)
          .pipe(Effect.mapError(protocolError));
        const inTargetCwd = (sessionCwd: string | null | undefined) =>
          sessionCwd == null
            ? Effect.succeed(false)
            : fileSystem.realPath(sessionCwd).pipe(
                Effect.map((real) => real === targetCwd),
                Effect.orElseSucceed(() => false),
              );
        const forked = yield* forkNativeSession(holder.client, sourceSessionId, nativeTurnId);
        return yield* Effect.gen(function* () {
          // Vibe pins a fork to its source's folder, whatever `cwd` the fork or resume asks for.
          if (!(yield* inTargetCwd(forked.cwd))) {
            const moved = yield* holder.client
              .sessionRelocate({ sessionId: forked.id, cwd: targetCwd })
              .pipe(Effect.timeout("30 seconds"), Effect.mapError(protocolError));
            if (!(yield* inTargetCwd(moved.state.session.cwd)))
              return yield* adapterError("Vibe did not move the fork to its checkout.");
          }
          const now = yield* DateTime.now;
          return yield* adoptThread({
            threadId: forkInput.targetThreadId,
            modelSelection: forkInput.modelSelection ?? input.modelSelection,
            runtimePolicy,
            existingProviderThread: {
              id: idAllocator.derive.providerThread({
                driver: VIBE_PROVIDER,
                providerInstanceId: options.instanceId,
                nativeThreadId: forked.id,
              }),
              driver: VIBE_PROVIDER,
              providerInstanceId: options.instanceId,
              providerSessionId,
              appThreadId: forkInput.targetThreadId,
              ownerNodeId: forkInput.ownerNodeId ?? null,
              nativeThreadRef: nativeRef(forked.id),
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: {
                providerThreadId: source.id,
                ...(forkInput.providerTurnId === undefined
                  ? {}
                  : { providerTurnId: forkInput.providerTurnId }),
              },
              createdAt: now,
              updatedAt: now,
            },
          });
        }).pipe(
          // A retry or handoff starts another session, so do not leave this one in Vibe's list.
          Effect.onError(() =>
            holder.client
              .sessionDelete(forked.id)
              .pipe(Effect.timeoutOption("5 seconds"), Effect.ignore),
          ),
        );
      },
      (effect, forkInput) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterForkThreadError({
                driver: VIBE_PROVIDER,
                providerThreadId: forkInput.sourceProviderThread.id,
                cause,
              }),
          ),
          turnInputLock.withPermits(1),
        ),
    );

    const applyThreadTitle: ProviderAdapter.ProviderAdapterSessionRuntime["applyThreadTitle"] =
      Effect.fn("VibeAdapter.applyThreadTitle")(function* ({ providerThread, title }) {
        const nativeSessionId = providerThread.nativeThreadRef?.nativeId;
        if (nativeSessionId == null) return;
        yield* connection.client
          .request("session/rename", { sessionId: nativeSessionId, title })
          .pipe(Effect.timeoutOption("10 seconds"), Effect.ignore);
      });

    return {
      instanceId: options.instanceId,
      driver: VIBE_PROVIDER,
      providerSessionId,
      providerSession: { ...providerSession, capabilities: capabilities() },
      // Fail the event stream when the app-server process dies so pumps don't wait forever.
      events: Stream.merge(
        // The JSON-RPC reader delivers both terminal notifications and account/read replies.
        // Refresh from the consumer so the reader stays free to deliver that reply.
        Stream.fromPubSub(events).pipe(
          Stream.mapEffect((event): Effect.Effect<ProviderAdapter.ProviderAdapterEvent> => {
            const refresh = options.refreshLimits;
            if (
              event.type !== "turn.terminal" ||
              event.status !== "failed" ||
              event.failure.class !== "usage_limit" ||
              !refresh
            )
              return Effect.succeed(event);
            return Effect.gen(function* () {
              const limits = yield* refresh;
              const now = DateTime.toEpochMillis(yield* DateTime.now);
              const allowance = exhaustedVibeAllowance(limits, now);
              if (!allowance) return event;
              return {
                ...event,
                failure: makeProviderFailure({
                  class: "usage_limit",
                  code: VIBE_USAGE_LIMIT_CODE,
                  message: "Vibe usage limit reached.",
                  resetAt: allowance.resetAt,
                }),
              };
            });
          }),
        ),
        Stream.fromEffect(Deferred.await(termination)),
      ),
      ensureThread,
      resumeThread: (resumeInput) =>
        ensureThread({
          threadId: resumeInput.threadId ?? input.threadId,
          modelSelection: resumeInput.modelSelection ?? input.modelSelection,
          runtimePolicy: resumeInput.runtimePolicy ?? input.runtimePolicy,
          providerSessionId,
          existingProviderThread: resumeInput.providerThread,
          ...(resumeInput.providerThreadTurns === undefined
            ? {}
            : { providerThreadTurns: resumeInput.providerThreadTurns }),
        }),
      startTurn,
      compactThread,
      resumeTurn: (resumeInput) => startTurn(ProviderAdapter.resumeTurnInput(resumeInput)),
      reportsSteerAcceptance: true,
      steerTurn,
      interruptTurn: stopTurn,
      stopSubagent,
      awaitBackgroundTasks,
      applyRuntimeMode,
      hasPendingBackgroundWork: Effect.sync(() => !connection.closing && hasBackgroundWork()),
      // Vibe reuses a model connection for 30 seconds after its last answer, even a dead one, and
      // then waits up to 12 minutes for the next answer.
      releaseOnNetworkChange: Effect.sync(
        () =>
          !state.activeTurn &&
          !state.startingRun &&
          !state.adoptingThread &&
          state.callbackByRequest.size === 0 &&
          !hasBackgroundWork(),
      ),
      backgroundTasksEndWithProcess: true,
      respondToRuntimeRequest,
      mcpApps: makeVibeMcpAppRequests((providerThread) =>
        connection.closing ||
        connection.attachedSessionId === undefined ||
        providerThread.id !== state.thread?.id
          ? undefined
          : { client: connection.client, sessionId: connection.attachedSessionId },
      ),
      mcpSignIn: mcpSignIn.signIn,
      readThreadSnapshot,
      rollbackThread,
      forkThread,
      applyThreadTitle,
    } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
  });

  return ProviderAdapter.ProviderAdapter.of({
    instanceId: options.instanceId,
    driver: VIBE_PROVIDER,
    getCapabilities: Effect.fn("VibeAdapter.getCapabilities")(function () {
      return Effect.succeed(capabilities());
    }),
    planSelectionTransition: Effect.fn("VibeAdapter.planSelectionTransition")(function () {
      return Effect.succeed(turnScopedSelectionTransition());
    }),
    openSession,
  });
});

export type VibeAdapterEnv =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path
  | SecureRandom.SecureRandom
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderHost.ProviderHost;
