import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  ProviderVoiceNarrationError,
  type ProviderVoiceNarration,
  type ProviderVoiceNarrationEvent,
} from "@t3tools/provider-core/server/voiceNarration";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { expect, vi } from "vite-plus/test";
import * as ServerConfig from "../config.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as VibeNarration from "./VibeNarration.ts";

const instanceId = ProviderInstanceId.make("vibe-test");
const request = { text: "Read this", model: "alias-a", voice: "voice-a" };

const registryLayer = (narration: ProviderVoiceNarration, supported = true) => {
  const instance = {
    instanceId,
    enabled: true,
    voiceNarration: narration,
    snapshot: {
      getSnapshot: Effect.succeed({ installed: true, supportsVoiceNarration: supported }),
    },
  } as unknown as ProviderInstance;
  return Layer.effect(
    ProviderInstanceRegistry.ProviderInstanceRegistry,
    Effect.map(ProviderInstanceRegistry.ProviderInstanceRegistry, (empty) =>
      ProviderInstanceRegistry.ProviderInstanceRegistry.of({
        ...empty,
        getInstance: (id) => Effect.succeed(id === instanceId ? instance : undefined),
      }),
    ),
  ).pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty));
};

const withNarration = (narration: ProviderVoiceNarration, supported = true) =>
  VibeNarration.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        registryLayer(narration, supported),
        ServerConfig.layerTest("/tmp", { prefix: "t3-vibe-narration-test-" }).pipe(
          Layer.provide(NodeServices.layer),
        ),
        NodeCrypto.layerSecureRandom,
        NodeServices.layer,
      ),
    ),
  );

const catalog = {
  activeModel: "alias-a",
  models: [
    {
      alias: "alias-a",
      name: "Model A",
      provider: "mistral",
      providerName: "Mistral",
      voice: "voice-a",
      responseFormat: "wav",
    },
  ],
};

it.effect("maps the host catalog and keeps terminal status sticky against late events", () =>
  Effect.gen(function* () {
    const consumed = yield* Deferred.make<void>();
    let cancelCalls = 0;
    const cancel = Effect.sync(() => {
      cancelCalls++;
    });
    const start = vi.fn(() =>
      Effect.succeed({
        events: Stream.make<readonly ProviderVoiceNarrationEvent[]>(
          { type: "prep" },
          { type: "done" },
          { type: "prep" },
          { type: "error", message: "late untrusted diagnostic" },
        ).pipe(Stream.onEnd(Deferred.succeed(consumed, undefined))),
        cancel,
      }),
    );
    const narration: ProviderVoiceNarration = {
      catalog: () => Effect.succeed(catalog),
      start,
    };
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      expect(yield* service.catalog(instanceId)).toMatchObject({
        defaultModel: "alias-a",
        audioLocation: "environment",
        providerInstanceId: instanceId,
        supportsModelSelection: true,
        supportsVoiceSelection: false,
        supportsSpeed: false,
        supportsLanguage: false,
        models: [
          {
            id: "alias-a",
            voices: ["voice-a"],
            responseFormat: "wav",
          },
        ],
      });
      const token = yield* service.start(instanceId, { ...request, userMessage: "Question" });
      expect(start).toHaveBeenCalledWith({
        cwd: "/tmp",
        text: "Read this",
        userMessage: "Question",
        model: "alias-a",
        voice: "voice-a",
      });
      yield* Deferred.await(consumed);
      expect(yield* service.status(token, 0)).toEqual({ state: "done", revision: 2 });
      expect(yield* service.status(token, 2)).toEqual({ state: "done", revision: 2 });
      yield* service.cancel(token);
      expect(cancelCalls).toBe(0);
      expect(yield* service.status("unknown", 7)).toEqual({ state: "done", revision: 7 });
      yield* service.cancel("unknown");
    }).pipe(Effect.provide(withNarration(narration)));
  }),
);

it.effect("maps start failures and refuses instances without the negotiated capability", () =>
  Effect.gen(function* () {
    const failure = new ProviderVoiceNarrationError({
      reason: "rejected-key",
      detail: "safe detail",
      cause: new Error("sensitive cause"),
    });
    const narration: ProviderVoiceNarration = {
      catalog: () => Effect.succeed(catalog),
      start: () => Effect.fail(failure),
    };
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      expect(yield* Effect.flip(service.start(instanceId, request))).toMatchObject({
        provider: "vibe",
        reason: "rejected-key",
      });
    }).pipe(Effect.provide(withNarration(narration)));
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      expect(yield* Effect.flip(service.start(instanceId, request))).toMatchObject({
        provider: "vibe",
        reason: "unavailable",
      });
    }).pipe(Effect.provide(withNarration(narration, false)));
  }),
);

it.effect("lets an in-flight cancel finish before closing the worker and publishes done once", () =>
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<ProviderVoiceNarrationEvent>();
    const cancelStarted = yield* Deferred.make<void>();
    const finishCancel = yield* Deferred.make<void>();
    const closed = yield* Deferred.make<void>();
    const narration: ProviderVoiceNarration = {
      catalog: () => Effect.succeed(catalog),
      start: () =>
        Effect.gen(function* () {
          yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined));
          return {
            events: Stream.fromQueue(events),
            cancel: Deferred.succeed(cancelStarted, undefined).pipe(
              Effect.andThen(Deferred.await(finishCancel)),
            ),
          };
        }),
    };
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      const token = yield* service.start(instanceId, request);
      yield* Queue.offer(events, { type: "prep" });
      const canceling = yield* Effect.forkChild(service.cancel(token));
      yield* Deferred.await(cancelStarted);
      yield* Queue.offer(events, { type: "done" });
      yield* Effect.yieldNow;
      expect(yield* Deferred.isDone(closed)).toBe(false);
      yield* Deferred.succeed(finishCancel, undefined);
      yield* Fiber.join(canceling);
      expect(yield* Deferred.isDone(closed)).toBe(true);
      expect(yield* service.status(token, 0)).toEqual({ state: "done", revision: 2 });
    }).pipe(Effect.provide(withNarration(narration)));
  }),
);

it.effect("closes the worker and reports a safe error when cancellation fails", () =>
  Effect.gen(function* () {
    const closed = yield* Deferred.make<void>();
    const narration: ProviderVoiceNarration = {
      catalog: () => Effect.succeed(catalog),
      start: () =>
        Effect.gen(function* () {
          yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined));
          return {
            events: Stream.never,
            cancel: Effect.fail(
              new ProviderVoiceNarrationError({ reason: "unavailable", detail: "safe" }),
            ),
          };
        }),
    };
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      const token = yield* service.start(instanceId, request);
      expect(yield* Effect.flip(service.cancel(token))).toMatchObject({
        provider: "vibe",
        reason: "unavailable",
      });
      expect(yield* Deferred.isDone(closed)).toBe(true);
      const status = yield* service.status(token, 0);
      expect(status.state).toBe("error");
      expect(status.error).not.toContain("sensitive");
    }).pipe(Effect.provide(withNarration(narration)));
  }),
);

it.effect("cancels and closes an abandoned active job after its expiry", () =>
  Effect.gen(function* () {
    const closed = yield* Deferred.make<void>();
    let cancelCalls = 0;
    const cancel = Effect.sync(() => {
      cancelCalls++;
    });
    const narration: ProviderVoiceNarration = {
      catalog: () => Effect.succeed(catalog),
      start: () =>
        Effect.gen(function* () {
          yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined));
          return { events: Stream.never, cancel };
        }),
    };
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      const token = yield* service.start(instanceId, request);
      yield* TestClock.adjust("5 minutes");
      expect(cancelCalls).toBe(1);
      expect(yield* Deferred.isDone(closed)).toBe(true);
      expect(yield* service.status(token, 4)).toEqual({ state: "done", revision: 4 });
    }).pipe(Effect.provide(withNarration(narration)));
  }),
);
