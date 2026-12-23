import {
  SpeechSynthesisError,
  type SpeechSynthesisCatalog,
  type VibeNarrationRequest,
  type VibeNarrationStatus,
} from "@t3tools/contracts/readAloud";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  ProviderVoiceNarrationError,
  type ProviderVoiceNarration,
} from "@t3tools/provider-core/server/voiceNarration";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";

const isProviderError = Schema.is(ProviderVoiceNarrationError);
const isSynthesisError = Schema.is(SpeechSynthesisError);
const SAFE_ERROR = "Vibe could not narrate on the selected environment. Try again later.";

const asSpeechError = (cause: unknown): SpeechSynthesisError => {
  if (isSynthesisError(cause)) return cause;
  if (isProviderError(cause))
    return new SpeechSynthesisError({
      provider: "vibe",
      reason: cause.reason,
      cause,
    });
  return new SpeechSynthesisError({ provider: "vibe", reason: "unavailable", cause });
};

type NarrationProgress = {
  readonly state: "active" | "done" | "error";
  readonly revision: number;
  readonly error?: string | undefined;
};

type Job = {
  readonly progress: SubscriptionRef.SubscriptionRef<NarrationProgress>;
  readonly scope: Scope.Closeable;
  fiber?: Fiber.Fiber<void, never>;
  cancel?: Effect.Effect<void, SpeechSynthesisError>;
  idle: number;
  cancelRequested: boolean;
};

export class VibeNarrationStreams extends Context.Service<
  VibeNarrationStreams,
  {
    readonly catalog: (
      providerInstanceId: ProviderInstanceId,
    ) => Effect.Effect<SpeechSynthesisCatalog, SpeechSynthesisError>;
    readonly start: (
      providerInstanceId: ProviderInstanceId,
      request: VibeNarrationRequest,
    ) => Effect.Effect<string, SpeechSynthesisError>;
    readonly status: (token: string, after: number) => Effect.Effect<VibeNarrationStatus>;
    readonly cancel: (token: string) => Effect.Effect<void, SpeechSynthesisError>;
  }
>()("t3/speech/VibeNarration/VibeNarrationStreams") {}

const make = Effect.gen(function* () {
  const instances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const config = yield* ServerConfig.ServerConfig;
  const random = yield* SecureRandom.SecureRandom;
  const scope = yield* Effect.scope;
  const jobs = new Map<string, Job>();

  const narrationFor = Effect.fn("VibeNarrationStreams.narrationFor")(function* (
    providerInstanceId: ProviderInstanceId,
  ) {
    const instance = yield* instances.getInstance(providerInstanceId);
    const narration = instance?.voiceNarration;
    const snapshot = instance ? yield* instance.snapshot.getSnapshot : undefined;
    if (
      !instance?.enabled ||
      !narration ||
      snapshot?.installed === false ||
      snapshot?.supportsVoiceNarration !== true
    )
      return yield* new SpeechSynthesisError({ provider: "vibe", reason: "unavailable" });
    return narration;
  });

  const catalog = Effect.fn("VibeNarrationStreams.catalog")(function* (
    providerInstanceId: ProviderInstanceId,
  ) {
    const narration: ProviderVoiceNarration = yield* narrationFor(providerInstanceId);
    const result = yield* narration
      .catalog({ cwd: config.cwd })
      .pipe(Effect.scoped, Effect.mapError(asSpeechError));
    const models = result.models.map((model) => ({
      id: model.alias,
      name: model.name,
      description: `${model.providerName} · ${model.responseFormat.toUpperCase()}`,
      provider: model.provider,
      providerName: model.providerName,
      responseFormat: model.responseFormat,
      voices: [model.voice],
      voiceNames: { [model.voice]: model.voice },
    }));
    return {
      defaultModel: models.some((model) => model.id === result.activeModel)
        ? result.activeModel
        : (models[0]?.id ?? ""),
      apiKeyProvider: null,
      supportsModelSelection: true,
      supportsVoiceSelection: false,
      speedAppliedByProvider: false,
      audioLocation: "environment" as const,
      providerInstanceId,
      supportsSpeed: false,
      supportsLanguage: false,
      models,
    };
  });

  // Terminal state is sticky. Late prep/done/error notifications only wake status readers once.
  const publish = (job: Job, state: "active" | "done" | "error", error?: string) =>
    SubscriptionRef.update(job.progress, (current) =>
      current.state !== "active"
        ? current
        : {
            state,
            revision: current.revision + 1,
            ...(error === undefined ? {} : { error }),
          },
    );

  const closeScope = (job: Job) => Scope.close(job.scope, Exit.void).pipe(Effect.ignore);

  const expire: (token: string, job: Job) => Effect.Effect<void> = Effect.fn(
    "VibeNarrationStreams.expire",
  )(function* (token, job) {
    const generation = ++job.idle;
    const current = yield* SubscriptionRef.get(job.progress);
    yield* Effect.sleep(current.state === "active" ? "5 minutes" : "2 minutes");
    if (
      job.idle !== generation ||
      (yield* SubscriptionRef.get(job.progress)).state !== current.state
    )
      return yield* expire(token, job);
    jobs.delete(token);
    const cancel = current.state === "active" && job.cancel ? job.cancel : Effect.void;
    yield* cancel.pipe(
      Effect.ignore,
      Effect.ensuring(job.fiber ? Fiber.interrupt(job.fiber) : Effect.void),
      Effect.ensuring(closeScope(job)),
    );
  });

  const start = Effect.fn("VibeNarrationStreams.start")(function* (
    providerInstanceId: ProviderInstanceId,
    request: VibeNarrationRequest,
  ) {
    const narration = yield* narrationFor(providerInstanceId);
    const token = yield* random.uuidV4();
    const jobScope = yield* Scope.make();
    const job: Job = {
      progress: yield* SubscriptionRef.make<NarrationProgress>({ state: "active", revision: 0 }),
      scope: jobScope,
      idle: 0,
      cancelRequested: false,
    };
    let handedOff = false;
    return yield* Effect.gen(function* () {
      const stream = yield* narration
        .start({
          cwd: config.cwd,
          text: request.text,
          ...(request.userMessage === undefined ? {} : { userMessage: request.userMessage }),
          ...(request.model ? { model: request.model } : {}),
          ...(request.voice ? { voice: request.voice } : {}),
        })
        .pipe(Effect.provideService(Scope.Scope, jobScope), Effect.mapError(asSpeechError));
      job.cancel = stream.cancel.pipe(Effect.timeout("5 seconds"), Effect.mapError(asSpeechError));
      jobs.set(token, job);
      job.fiber = yield* stream.events.pipe(
        // Status polls keep the token alive even if the worker never sends a terminal event.
        Stream.timeoutOrElse({ duration: "10 minutes", orElse: () => Stream.empty }),
        Stream.runForEach((event) => {
          if (event.type === "prep") return publish(job, "active");
          if (event.type === "done") return publish(job, "done");
          return publish(job, "error", SAFE_ERROR);
        }),
        Effect.mapError(asSpeechError),
        Effect.onExit(() =>
          Effect.gen(function* () {
            const current = yield* SubscriptionRef.get(job.progress);
            if (current.state === "active" && !job.cancelRequested)
              yield* publish(job, "error", SAFE_ERROR);
            // An in-flight cancel still needs the worker for its RPC; its handler closes the scope.
            if (!job.cancelRequested) yield* closeScope(job);
          }),
        ),
        Effect.ignore,
        Effect.forkIn(scope),
      );
      yield* expire(token, job).pipe(Effect.forkIn(scope));
      handedOff = true;
      return token;
    }).pipe(
      Effect.onExit(() =>
        handedOff
          ? Effect.void
          : Effect.gen(function* () {
              jobs.delete(token);
              yield* closeScope(job);
            }),
      ),
    );
  });

  const status = Effect.fn("VibeNarrationStreams.status")(function* (token: string, after: number) {
    const job = jobs.get(token);
    // Unknown and expired tokens are finished, never a new playback session.
    if (!job) return { state: "done" as const, revision: after };
    job.idle++;
    yield* SubscriptionRef.changes(job.progress).pipe(
      Stream.filter((current) => current.revision > after || current.state !== "active"),
      Stream.runHead,
      Effect.timeoutOption("10 seconds"),
    );
    const current = yield* SubscriptionRef.get(job.progress);
    return {
      state: current.state,
      revision: current.revision,
      ...(current.error === undefined ? {} : { error: current.error }),
    };
  });

  const cancel = Effect.fn("VibeNarrationStreams.cancel")(function* (token: string) {
    const job = jobs.get(token);
    if (!job) return;
    job.idle++;
    const current = yield* SubscriptionRef.get(job.progress);
    if (current.state !== "active") return;
    job.cancelRequested = true;
    return yield* Effect.gen(function* () {
      if (job.cancel) yield* job.cancel;
      yield* publish(job, "done");
    }).pipe(
      Effect.onExit((exit) =>
        Effect.gen(function* () {
          if (Exit.isFailure(exit)) yield* publish(job, "error", SAFE_ERROR);
          job.cancelRequested = false;
          yield* closeScope(job);
        }),
      ),
    );
  });

  return VibeNarrationStreams.of({ catalog, start, status, cancel });
});

export const layer = Layer.effect(VibeNarrationStreams, make);
