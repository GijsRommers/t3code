import { NodeId, type RuntimeRequestId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import type { vibeCallback } from "./callbacks.ts";

interface PendingRequest {
  /** The native callback id answered via `callback/result`. */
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

/** The approvals and questions Vibe waits on, by the T3 runtime request that shows each one. */
export function makeVibeRuntimeRequests(options: {
  readonly threadId: ThreadId;
  readonly providerSessionId: OrchestrationV2ProviderSession["id"];
  readonly idAllocator: IdAllocatorV2["Service"];
  readonly emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<void>;
}) {
  const { emit, idAllocator } = options;
  const pending = new Map<RuntimeRequestId, PendingRequest>();

  const publish = (runtimeRequest: OrchestrationV2RuntimeRequest) =>
    emit({
      type: "runtime_request.updated",
      driver: VIBE_PROVIDER,
      threadId: options.threadId,
      runtimeRequest,
    });

  return {
    pending: pending as ReadonlyMap<RuntimeRequestId, PendingRequest>,
    find: (callbackId: unknown, sessionId: unknown) =>
      [...pending].find(
        ([, request]) =>
          request.callbackId === callbackId &&
          (sessionId === undefined || sessionId === request.sessionId),
      ),
    /** Drops a request whose card something else settles. */
    forget: (requestId: RuntimeRequestId) => pending.delete(requestId),
    /** Surfaces a `callback/call` as a live runtime request. False when it cannot be tracked. */
    open: Effect.fnUntraced(function* (
      callback: NonNullable<ReturnType<typeof vibeCallback>>,
      delivered: Record<string, unknown>,
      owner: {
        readonly sessionId: string;
        readonly providerThreadId: OrchestrationV2ProviderThread["id"] | null;
        readonly turn:
          | {
              readonly providerTurn: OrchestrationV2ProviderTurn;
              readonly run: { readonly runId: OrchestrationV2TurnItem["runId"] } | undefined;
            }
          | undefined;
      },
    ) {
      const { callbackId, kind, questions, prompt, reason, options: choices } = callback;
      const turn = owner.turn?.providerTurn;
      const requestId = yield* idAllocator.allocate
        .runtimeRequest({
          driver: VIBE_PROVIDER,
          ...(turn !== undefined ? { providerTurnId: turn.id } : {}),
          nativeRequestId: callbackId,
        })
        .pipe(Effect.orElseSucceed(() => undefined));
      if (requestId === undefined) return false;
      const createdAt = yield* DateTime.now;
      const nativeRef = {
        driver: VIBE_PROVIDER,
        nativeId: callbackId,
        strength: "strong" as const,
      };
      const itemBase = {
        id: idAllocator.derive.approvalTurnItem({ requestId }),
        threadId: options.threadId,
        runId: owner.turn?.run?.runId ?? null,
        nodeId: turn?.nodeId ?? null,
        providerThreadId: owner.providerThreadId,
        providerTurnId: turn?.id ?? null,
        nativeItemRef: nativeRef,
        parentItemId: null,
        ordinal: 0,
        status: "waiting" as const,
        title: null,
        startedAt: createdAt,
        completedAt: null,
        updatedAt: createdAt,
        requestId,
      };
      const turnItem: PendingRequest["turnItem"] =
        kind === "user_input"
          ? { ...itemBase, type: "user_input_request", questions }
          : {
              ...itemBase,
              type: "approval_request",
              requestKind: kind,
              ...(prompt === undefined ? {} : { prompt }),
              ...(reason === undefined ? {} : { reason }),
              ...(choices === undefined ? {} : { options: choices }),
            };
      const runtimeRequest: OrchestrationV2RuntimeRequest = {
        id: requestId,
        nodeId: turn?.nodeId ?? NodeId.make(`vibe-request-${requestId}`),
        providerTurnId: turn?.id ?? null,
        nativeRequestRef: nativeRef,
        kind,
        status: "pending",
        responseCapability: { type: "live", providerSessionId: options.providerSessionId },
        createdAt,
        resolvedAt: null,
      };
      pending.set(requestId, {
        delivered,
        callbackId,
        sessionId: owner.sessionId,
        responding: false,
        runtimeRequest,
        turnItem,
      });
      yield* emit({ type: "turn_item.updated", driver: VIBE_PROVIDER, turnItem });
      yield* publish(runtimeRequest);
      return true;
    }),
    /** Vibe no longer waits for an answer. Does nothing for a request already settled. */
    cancel: Effect.fnUntraced(function* (requestId: RuntimeRequestId, resolvedAt: DateTime.Utc) {
      const request = pending.get(requestId);
      if (!request) return;
      pending.delete(requestId);
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: {
          ...request.turnItem,
          status: "cancelled",
          completedAt: resolvedAt,
          updatedAt: resolvedAt,
        },
      });
      yield* publish({ ...request.runtimeRequest, status: "cancelled", resolvedAt });
    }),
    /** Vibe took the answer. */
    resolve: Effect.fnUntraced(function* (
      requestId: RuntimeRequestId,
      request: PendingRequest,
      decision: ProviderAdapter.ProviderAdapterRuntimeRequestResponseInput["decision"],
      answers: ProviderAdapter.ProviderAdapterRuntimeRequestResponseInput["answers"],
      resolvedAt: DateTime.Utc,
    ) {
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: {
          ...request.turnItem,
          status: decision === "cancel" ? "cancelled" : "completed",
          completedAt: resolvedAt,
          updatedAt: resolvedAt,
        },
      });
      yield* publish({
        ...request.runtimeRequest,
        status: "resolved",
        resolvedAt,
        decision,
        ...(answers ? { answers } : {}),
      });
      pending.delete(requestId);
    }),
  };
}
