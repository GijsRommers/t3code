import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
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
import { expect } from "vite-plus/test";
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

it.effect("reports a stalled worker and closes it despite ongoing status requests", () =>
  Effect.gen(function* () {
    const closed = yield* Deferred.make<void>();
    const events = yield* Queue.unbounded<ProviderVoiceNarrationEvent>();
    const narration: ProviderVoiceNarration = {
      catalog: () => Effect.succeed(catalog),
      start: () =>
        Effect.gen(function* () {
          yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined));
          return { events: Stream.fromQueue(events), cancel: Effect.void };
        }),
    };
    yield* Effect.gen(function* () {
      const service = yield* VibeNarration.VibeNarrationStreams;
      const token = yield* service.start(instanceId, request);
      yield* TestClock.adjust("1 minute");
      yield* Queue.offer(events, { type: "prep" });
      expect(yield* service.status(token, 0)).toEqual({ state: "active", revision: 1 });
      yield* TestClock.adjust("5 minutes");
      expect(yield* service.status(token, 0)).toEqual({ state: "active", revision: 1 });
      yield* TestClock.adjust("299 seconds");
      expect(yield* Deferred.isDone(closed)).toBe(false);
      const waiting = yield* Effect.forkChild(service.status(token, 1));
      yield* TestClock.adjust("1 second");
      expect(yield* Fiber.join(waiting)).toEqual({
        state: "error",
        revision: 2,
        error: "Vibe could not narrate on the selected environment. Try again later.",
      });
      expect(yield* Deferred.isDone(closed)).toBe(true);
    }).pipe(Effect.provide(withNarration(narration)));
  }),
);
