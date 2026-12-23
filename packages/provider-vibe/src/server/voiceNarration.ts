import {
  ProviderVoiceNarrationError,
  type ProviderVoiceNarration,
  type ProviderVoiceNarrationCatalog,
  type ProviderVoiceNarrationEvent,
} from "@t3tools/provider-core/server/voiceNarration";
import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as VibeError from "@t3tools/vibe-app-server/errors";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { VibeSettings } from "../settings.ts";
import { spawnVibeAppServer } from "./appServerSupport.ts";
import { asRecord, nonBlank } from "./record.ts";

const isNarrationError = Schema.is(ProviderVoiceNarrationError);
const isRequestError = Schema.is(VibeError.VibeAppServerRequestError);
const decodeNarrationError = Schema.decodeUnknownEffect(VibeAppServer.VoiceNarrationError);
const SAFE_ERROR = "Vibe narration is unavailable on the selected environment.";
const MODEL_ERROR = "Choose an available Vibe speech model and voice in Settings → Voice.";

const narrationError = (reason: ProviderVoiceNarrationError["reason"], cause?: unknown) =>
  new ProviderVoiceNarrationError({
    reason,
    detail: reason === "model-unavailable" ? MODEL_ERROR : SAFE_ERROR,
    ...(cause === undefined ? {} : { cause }),
  });

const reasonFromDetail = (detail: string | undefined): ProviderVoiceNarrationError["reason"] => {
  const text = detail?.toLowerCase() ?? "";
  if (/rate|quota|too many|429/.test(text)) return "rate-limit";
  if (/changed|rotation|revision/.test(text)) return "key-changed";
  if (/missing|sign in|no .*key|required|not configured/.test(text)) return "missing-key";
  if (/key|credential|unauthor|forbidden|401|403|rejected/.test(text)) return "rejected-key";
  if (/unknown model|model.*not found|voice.*not found/.test(text)) return "model-unavailable";
  return "unavailable";
};

const requestDetail = (error: VibeError.VibeAppServerRequestError) =>
  nonBlank(asRecord(error.cause)?.["message"]) ?? error.detail;

const mapNarrationError = (cause: unknown) => {
  if (isNarrationError(cause)) return cause;
  if (isRequestError(cause)) return narrationError(reasonFromDetail(requestDetail(cause)), cause);
  return narrationError("unavailable", cause);
};

const responseError = (detail: string | null | undefined) =>
  narrationError(
    reasonFromDetail(detail ?? undefined),
    detail ? new Error("Vibe narration request failed") : undefined,
  );

/** Maps only the public, credential-redacted effective config into the native catalog. */
export function narrationCatalogFromConfig(
  config: VibeAppServer.ConfigEffective,
): ProviderVoiceNarrationCatalog {
  const providers = config.tts_providers ?? [];
  return {
    activeModel: config.active_tts_model ?? "",
    models: (config.tts_models ?? []).flatMap((model) => {
      // Vibe's host AudioPlayer decodes WAV only, regardless of the other formats its schema allows.
      if (model.response_format !== "wav") return [];
      const provider = providers.find((candidate) => candidate.name === model.provider);
      if (!provider || !model.alias.trim() || !model.voice.trim() || !model.name.trim()) return [];
      return [
        {
          alias: model.alias,
          name: model.name,
          provider: model.provider,
          providerName: provider.name,
          voice: model.voice,
          responseFormat: model.response_format,
        },
      ];
    }),
  };
}

export const makeVibeVoiceNarration = Effect.fn("VibeVoiceNarration.make")(function* (input: {
  readonly cwd: string;
  readonly settings: VibeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly spawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
}) {
  const { cwd } = input;
  // Vibe materializes its narrator on the first voice RPC and does not sync it on config/write.
  // Every job therefore gets a new disposable worker; a materialized worker is never reused.
  const narrationLock = yield* Semaphore.make(1);

  const acquireWorker = Effect.fn("VibeVoiceNarration.worker")(function* (requestedCwd: string) {
    if (requestedCwd !== cwd) return yield* narrationError("unavailable");
    const { client } = yield* spawnVibeAppServer({
      settings: input.settings,
      cwd,
      environment: {
        ...input.environment,
        VIBE_ENABLE_MCP: "false",
        VIBE_ENABLE_CONNECTORS: "false",
      },
      clientName: "t3-code-narration",
      capabilities: { callbackKinds: [] },
    }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, input.spawner));
    const started = yield* client.sessionStart({
      kind: "ephemeral",
      agentConfig: {
        cwd,
        headless: true,
        agent: "ask",
        autoApprove: false,
        disabledTools: ["*"],
        trustWorkspace: false,
      },
      sessionOnly: true,
    });
    return { client, sessionId: started.state.session.id };
  });

  const readConfig = (client: VibeAppServer.VibeAppServerClient, sessionId: string) =>
    client.configEffectiveRead(sessionId).pipe(Effect.mapError(mapNarrationError));

  const catalog = Effect.fn("VibeVoiceNarration.catalog")(function* ({
    cwd: requestedCwd,
  }: Parameters<ProviderVoiceNarration["catalog"]>[0]) {
    const { client, sessionId } = yield* acquireWorker(requestedCwd);
    return narrationCatalogFromConfig(yield* readConfig(client, sessionId));
  });

  const start = Effect.fn("VibeVoiceNarration.start")(function* (
    input: Parameters<ProviderVoiceNarration["start"]>[0],
  ) {
    const acquired = yield* Effect.acquireRelease(narrationLock.takeIfAvailable(1), (held) =>
      held ? narrationLock.release(1) : Effect.void,
    );
    if (!acquired) return yield* narrationError("unavailable");
    const { client, sessionId } = yield* acquireWorker(input.cwd);
    const before = yield* readConfig(client, sessionId);
    const catalog = narrationCatalogFromConfig(before);
    const alias = input.model || catalog.activeModel || catalog.models[0]?.alias || "";
    const model = catalog.models.find((candidate) => candidate.alias === alias);
    if (!model) return yield* narrationError("model-unavailable");
    const voice = input.voice || model.voice;
    if (voice !== model.voice) return yield* narrationError("model-unavailable");

    // These are session overrides in a disposable ephemeral worker, not the user's global config.
    // They must be present before the first voice RPC materializes NarratorManager.
    const written = yield* client
      .configWrite({
        sessionId,
        ops: [
          {
            op: "set",
            path: "/active_tts_model",
            value: model.alias,
            targetLayer: "overrides",
          },
          {
            op: "set",
            path: "/narrator_enabled",
            value: true,
            targetLayer: "overrides",
          },
        ],
        reason: "T3 Code read aloud",
        reloadRuntime: false,
      })
      .pipe(Effect.mapError(mapNarrationError));
    if (written.rejected || written.failures?.length)
      return yield* responseError(written.reason ?? written.failures?.join("; "));

    const after = yield* readConfig(client, sessionId);
    const selectedBefore = (before.tts_models ?? []).find(
      (candidate) => candidate.alias === model.alias,
    );
    const selectedAfter = (after.tts_models ?? []).find(
      (candidate) => candidate.alias === model.alias,
    );
    const providerBefore = (before.tts_providers ?? []).find(
      (candidate) => candidate.name === model.provider,
    );
    const providerAfter = (after.tts_providers ?? []).find(
      (candidate) => candidate.name === model.provider,
    );
    if (
      !Equal.equals(selectedBefore, selectedAfter) ||
      !Equal.equals(providerBefore, providerAfter)
    )
      return yield* narrationError("key-changed");
    const active = (after.tts_models ?? []).find(
      (candidate) => candidate.alias === after.active_tts_model,
    );
    if (after.active_tts_model !== model.alias || active?.voice !== model.voice)
      return yield* narrationError("model-unavailable");
    if (after.narrator_enabled !== true || active?.response_format !== "wav")
      return yield* narrationError("unavailable");

    const events = yield* Queue.unbounded<ProviderVoiceNarrationEvent>();
    let finished = false;
    const offer = (event: ProviderVoiceNarrationEvent) =>
      Effect.suspend(() => {
        if (finished) return Effect.void;
        if (event.type !== "prep") finished = true;
        return Queue.offer(events, event).pipe(Effect.asVoid);
      });
    yield* client.handleUnknownServerNotification((method, params) => {
      if (method === "voice/narrationPrep") return offer({ type: "prep" });
      if (method === "voice/narrationDone") return offer({ type: "done" });
      if (method !== "voice/narrationError") return Effect.void;
      return decodeNarrationError(params).pipe(
        Effect.flatMap(() => offer({ type: "error", message: SAFE_ERROR })),
        Effect.catch(() => offer({ type: "error", message: SAFE_ERROR })),
      );
    });
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        yield* client.handleUnknownServerNotification(() => Effect.void);
        yield* Queue.shutdown(events);
      }),
    );
    yield* client.awaitTermination.pipe(
      Effect.catch(() => offer({ type: "error", message: SAFE_ERROR })),
      Effect.forkScoped,
    );

    const response = yield* client
      .voiceNarrate({
        sessionId,
        assistantText: input.text,
        userMessage: input.userMessage ?? "",
      })
      .pipe(Effect.mapError(mapNarrationError));
    if (!response.ok) return yield* responseError(response.error);
    const cancel = Effect.suspend(() => {
      if (finished) return Effect.void;
      return client.voiceNarrateCancel({ sessionId }).pipe(
        Effect.mapError(mapNarrationError),
        Effect.flatMap((result) =>
          result.ok ? offer({ type: "done" }) : Effect.fail(responseError(result.error)),
        ),
      );
    });
    return {
      events: Stream.fromQueue(events).pipe(
        Stream.takeUntil((event) => event.type === "done" || event.type === "error"),
      ),
      cancel,
    };
  });

  return {
    minimumVersion: "3.2.9",
    catalog: (input) => catalog(input).pipe(Effect.mapError(mapNarrationError)),
    start: (input) => start(input).pipe(Effect.mapError(mapNarrationError)),
  } satisfies ProviderVoiceNarration;
});
