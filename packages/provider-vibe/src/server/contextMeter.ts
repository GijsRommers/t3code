import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import type { PublicSessionState, VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";
import type * as Semaphore from "effect/Semaphore";

import { applyVibeHistoryPatch } from "./appServerSupport.ts";
import { asRecord, nonEmpty } from "./record.ts";

type VibeContextWindow = { readonly maxTokens: number; readonly autoCompactThreshold?: number };

/** What the session's model has read and written, and of how large a context window. */
export function makeVibeContextMeter(options: {
  /** The user's auto-compact limit in tokens; 0 leaves each model its own. */
  readonly autoCompactThreshold: number;
  readonly connection: () => { readonly client: VibeAppServerClient; readonly scope: Scope.Scope };
  readonly sessionId: () => string | undefined;
  /** Held while a notification is handled, which is what else changes the reading. */
  readonly lock: Semaphore.Semaphore;
  readonly publish: (
    usage: NonNullable<OrchestrationV2ProviderThread["contextUsage"]> | null,
  ) => Effect.Effect<void>;
}) {
  let reading: unknown;
  let eventId: number | undefined;
  let model: string | undefined;
  let window: VibeContextWindow | null | undefined;
  /** The model whose auto-compact limit this session was given; Vibe keeps one per model. */
  let limitedModel: string | undefined;
  let version = 0;
  let retryWindowAt = 0;
  const invalidateWindow = () => {
    version++;
    window = undefined;
  };

  const fetchWindow = (sessionId: string) =>
    options
      .connection()
      .client.sessionContextRead(sessionId)
      .pipe(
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
    const threshold = options.autoCompactThreshold;
    if (threshold === 0 || limitedModel === model) return false;
    const key = model.replaceAll("~", "~0").replaceAll("/", "~1");
    const problem = yield* options
      .connection()
      .client.configWrite({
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
    limitedModel = model;
    return true;
  });

  const snapshot = () => {
    const usage = asRecord(reading);
    if (!usage) return null;
    const { inputTokens = 0, outputTokens = 0 } = usage;
    if (
      typeof inputTokens !== "number" ||
      typeof outputTokens !== "number" ||
      !Number.isSafeInteger(inputTokens) ||
      !Number.isSafeInteger(outputTokens) ||
      inputTokens < 0 ||
      outputTokens < 0 ||
      !Number.isSafeInteger(inputTokens + outputTokens) ||
      (usage["inputTokens"] === undefined && usage["outputTokens"] === undefined)
    )
      return null;
    return {
      usedTokens: inputTokens + outputTokens,
      inputTokens,
      outputTokens,
      ...window,
    };
  };

  // The notification reader also delivers RPC replies. Never wait for one in a patch handler.
  const refreshWindow = Effect.fnUntraced(function* (sessionId: string) {
    if (window || !snapshot()) return;
    if (window === null && (yield* Clock.currentTimeMillis) < retryWindowAt) return;
    const read = version;
    window = null;
    retryWindowAt = Infinity;
    yield* fetchWindow(sessionId).pipe(
      Effect.flatMap((limit) =>
        options.lock.withPermits(1)(
          Effect.gen(function* () {
            if (version !== read || options.sessionId() !== sessionId) return;
            if (!limit) {
              retryWindowAt = (yield* Clock.currentTimeMillis) + 30_000;
              return;
            }
            window = limit;
            yield* options.publish(snapshot());
          }),
        ),
      ),
      Effect.forkIn(options.connection().scope),
    );
  });

  const project = Effect.fnUntraced(function* (sessionId: string) {
    yield* options.publish(snapshot());
    yield* refreshWindow(sessionId);
  });

  return {
    snapshot,
    project,
    refreshWindow,
    /** Starts over from the state of an opened, resumed or compacted session. */
    adopt: (session: PublicSessionState["session"], watermark: number | undefined) => {
      reading = session.contextUsage;
      eventId = watermark;
      model = session.model ?? undefined;
      limitedModel = undefined;
      invalidateWindow();
    },
    /** Reads the window while the session opens, when nothing else waits on the reader. */
    loadWindow: Effect.fnUntraced(function* (sessionId: string) {
      if (!snapshot()) return;
      window = yield* fetchWindow(sessionId);
      if (!window) retryWindowAt = (yield* Clock.currentTimeMillis) + 30_000;
    }),
    /** Takes a `session/updated` patch. A buffered one can predate the adopted session state. */
    applyPatch: Effect.fnUntraced(function* (
      sessionId: string,
      patch: ReadonlyArray<unknown>,
      patchEventId: unknown,
    ) {
      if (typeof patchEventId === "number" && eventId !== undefined && patchEventId <= eventId)
        return;
      const changes = patch.filter((op) => {
        const path = asRecord(op)?.["path"];
        return (
          path === "/model" ||
          path === "/contextUsage" ||
          (typeof path === "string" && path.startsWith("/contextUsage/"))
        );
      });
      if (!changes.length) return;
      const next = applyVibeHistoryPatch({ contextUsage: reading, model }, changes);
      reading = next["contextUsage"];
      const nextModel = nonEmpty(next["model"]);
      if (nextModel !== model) invalidateWindow();
      model = nextModel;
      if (typeof patchEventId === "number") eventId = patchEventId;
      yield* project(sessionId);
    }),
    /** The next turn runs on `selected`, whose window and auto-compact limit can differ. */
    selectModel: Effect.fnUntraced(function* (sessionId: string, selected: string) {
      const limited = yield* limitCompaction(sessionId, selected);
      // Read before the old window is dropped, so the context meter doesn't lose its size.
      const limitedWindow = limited && model === selected ? yield* fetchWindow(sessionId) : null;
      yield* options.lock.withPermits(1)(
        Effect.gen(function* () {
          if (options.sessionId() !== sessionId) return;
          if (model === selected && !limited) return;
          model = selected;
          invalidateWindow();
          if (limitedWindow) window = limitedWindow;
          yield* project(sessionId);
        }),
      );
    }),
  };
}
