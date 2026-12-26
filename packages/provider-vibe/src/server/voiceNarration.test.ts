import { expect, it } from "@effect/vitest";
import type { ProviderVoiceNarrationEvent } from "@t3tools/provider-core/server/voiceNarration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { VibeSettings } from "../settings.ts";
import { makeFakeVibeAppServer, type FakeReplier } from "./fakeVibeAppServer.ts";
import { makeVibeVoiceNarration, narrationCatalogFromConfig } from "./voiceNarration.ts";

const configFixture = () => ({
  active_tts_model: "alias-a",
  narrator_enabled: false,
  tts_providers: [
    {
      name: "mistral",
      api_base: "https://api.mistral.ai",
      api_key_env_var: "MISTRAL_API_KEY",
      client: "mistral",
    },
  ],
  tts_models: [
    {
      name: "Model A",
      provider: "mistral",
      alias: "alias-a",
      voice: "voice-a",
      response_format: "wav",
    },
    {
      name: "Model B",
      provider: "mistral",
      alias: "alias-b",
      voice: "voice-b",
      response_format: "wav",
    },
    {
      name: "MP3 model",
      provider: "mistral",
      alias: "alias-mp3",
      voice: "voice-mp3",
      response_format: "mp3",
    },
  ],
});

const fakeVibeProcess = Effect.fn("fakeVibeNarrationProcess")(function* (
  reply: (method: string, config: Record<string, unknown>) => ReturnType<FakeReplier> = () =>
    undefined,
) {
  const configs = new Map<number, Record<string, unknown>>();
  const { spawner, ...fake } = yield* makeFakeVibeAppServer((method, params, process) => {
    const config: Record<string, unknown> = configs.get(process) ?? configFixture();
    configs.set(process, config);
    const custom = reply(method, config);
    if (custom) return custom;
    if (method === "session/start")
      return { result: { state: { session: { id: `native-session-${process}` } } } };
    if (method === "config/effective/read") return { result: { config } };
    if (method === "config/write") {
      for (const { path, value } of params["ops"] as ReadonlyArray<{
        path: string;
        value: unknown;
      }>)
        config[path.slice(1)] = value;
      return { result: { rejected: false, failures: [] } };
    }
    if (method === "voice/narrate" || method === "voice/narrateCancel")
      return { result: { ok: true, error: null } };
    return undefined;
  });
  const service = yield* makeVibeVoiceNarration({
    cwd: "/tmp",
    settings: defaultVibeSettings,
    environment: {},
    spawner,
  });
  return { ...fake, service };
});

const defaultVibeSettings = Schema.decodeSync(VibeSettings)({});
const prep = { method: "voice/narrationPrep", params: {} } as const;
const finished = { method: "voice/narrationDone", params: {} } as const;

it("maps only configured WAV alias/voice pairs without exposing provider connection fields", () => {
  const config = configFixture();
  expect(narrationCatalogFromConfig(config)).toEqual({
    activeModel: "alias-a",
    models: [
      {
        alias: "alias-a",
        name: "Model A",
        provider: "mistral",
        providerName: "mistral",
        voice: "voice-a",
        responseFormat: "wav",
      },
      {
        alias: "alias-b",
        name: "Model B",
        provider: "mistral",
        providerName: "mistral",
        voice: "voice-b",
        responseFormat: "wav",
      },
    ],
  });
  expect(narrationCatalogFromConfig(config)).not.toHaveProperty("tts_providers");
});

it.effect("uses a fresh disposable worker for catalog and every narration selection", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method) =>
      method === "voice/narrate"
        ? { result: { ok: true, error: null }, notifications: [prep, finished] }
        : undefined,
    );
    expect(running.service.minimumVersion).toBe("3.2.9");
    const catalog = yield* running.service.catalog({ cwd: "/tmp" }).pipe(Effect.scoped);
    expect(catalog.models.map((model) => model.alias)).toEqual(["alias-a", "alias-b"]);
    expect(running.count()).toBe(1);
    expect(yield* running.hasExited).toBe(true);

    const firstScope = yield* Scope.make();
    const first = yield* running.service
      .start({
        cwd: "/tmp",
        text: "Read this",
        userMessage: "Original question",
        model: "alias-b",
        voice: "voice-b",
      })
      .pipe(Scope.provide(firstScope));
    expect(running.count()).toBe(2);
    const write = running.seenRequests.find(
      (request) => request.process === 2 && request.method === "config/write",
    );
    expect(write?.params).toMatchObject({
      sessionId: "native-session-2",
      reloadRuntime: false,
      ops: [
        {
          op: "set",
          path: "/active_tts_model",
          value: "alias-b",
          targetLayer: "overrides",
        },
        { op: "set", path: "/narrator_enabled", value: true, targetLayer: "overrides" },
      ],
    });
    expect(
      running.seenRequests.find(
        (request) => request.process === 2 && request.method === "voice/narrate",
      )?.params,
    ).toEqual({
      sessionId: "native-session-2",
      assistantText: "Read this",
      userMessage: "Original question",
    });
    expect(yield* Stream.runCollect(first.events)).toEqual([
      { type: "prep" },
      { type: "done" },
    ] satisfies ReadonlyArray<ProviderVoiceNarrationEvent>);
    yield* Scope.close(firstScope, Exit.void);
    expect(yield* running.hasExited).toBe(true);

    const secondScope = yield* Scope.make();
    yield* running.service
      .start({ cwd: "/tmp", text: "Again", model: "alias-a", voice: "voice-a" })
      .pipe(Scope.provide(secondScope));
    expect(running.count()).toBe(3);
    expect(
      running.seenRequests.find(
        (request) => request.process === 3 && request.method === "config/write",
      )?.params,
    ).toMatchObject({
      ops: [
        { path: "/active_tts_model", value: "alias-a" },
        { path: "/narrator_enabled", value: true },
      ],
    });
    yield* Scope.close(secondScope, Exit.void);
  }),
);

it.effect("serializes host narration and releases the lock with the job scope", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess();
    const scope = yield* Scope.make();
    yield* running.service
      .start({ cwd: "/tmp", text: "First", model: "alias-a", voice: "voice-a" })
      .pipe(Scope.provide(scope));
    const failure = yield* Effect.flip(
      running.service
        .start({ cwd: "/tmp", text: "Second", model: "alias-b", voice: "voice-b" })
        .pipe(Effect.scoped),
    );
    expect(failure.reason).toBe("unavailable");
    expect(running.count()).toBe(1);
    yield* Scope.close(scope, Exit.void);
    const nextScope = yield* Scope.make();
    yield* running.service
      .start({ cwd: "/tmp", text: "Second", model: "alias-b", voice: "voice-b" })
      .pipe(Scope.provide(nextScope));
    expect(running.count()).toBe(2);
    yield* Scope.close(nextScope, Exit.void);
  }),
);

it.effect("rejects a voice outside the selected public alias before writing config", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess();
    const failure = yield* Effect.flip(
      running.service
        .start({ cwd: "/tmp", text: "Read", model: "alias-a", voice: "voice-b" })
        .pipe(Effect.scoped),
    );
    expect(failure.reason).toBe("model-unavailable");
    expect(running.seenRequests.some((request) => request.method === "config/write")).toBe(false);
    expect(running.seenRequests.some((request) => request.method === "voice/narrate")).toBe(false);
    expect(yield* running.hasExited).toBe(true);
  }),
);

it.effect("detects a config revision instead of narrating with a changed voice", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method, config) => {
      if (method !== "config/write") return undefined;
      const models = config["tts_models"] as Array<Record<string, unknown>>;
      models[1] = { ...models[1]!, voice: "changed-voice" };
      return { result: { rejected: false, failures: [] } };
    });
    const failure = yield* Effect.flip(
      running.service
        .start({ cwd: "/tmp", text: "Read", model: "alias-b", voice: "voice-b" })
        .pipe(Effect.scoped),
    );
    expect(failure.reason).toBe("key-changed");
    expect(running.seenRequests.some((request) => request.method === "voice/narrate")).toBe(false);
  }),
);

it.effect.each([
  { error: "Missing MISTRAL_API_KEY environment variable", reason: "missing-key" },
  { error: "401 unauthorized API key", reason: "rejected-key" },
  { error: "429 rate limit exceeded", reason: "rate-limit" },
])("classifies a start failure without returning its diagnostic", ({ error, reason }) =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method) =>
      method === "voice/narrate" ? { result: { ok: false, error } } : undefined,
    );
    const failure = yield* Effect.flip(
      running.service
        .start({ cwd: "/tmp", text: "Read", model: "alias-a", voice: "voice-a" })
        .pipe(Effect.scoped),
    );
    expect(failure.reason).toBe(reason);
    expect(failure.detail).not.toContain(error);
    expect(yield* running.hasExited).toBe(true);
  }),
);

it.effect("maps asynchronous notifications to safe events and cancellation to done", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method) =>
      method === "voice/narrateCancel"
        ? { result: { ok: true, error: null }, notifications: [finished, finished] }
        : undefined,
    );
    const scope = yield* Scope.make();
    const stream = yield* running.service
      .start({ cwd: "/tmp", text: "Read", model: "alias-a", voice: "voice-a" })
      .pipe(Scope.provide(scope));
    yield* running.send({
      method: "voice/narrationError",
      params: { error: "sensitive upstream diagnostic" },
    });
    expect(yield* Stream.runHead(stream.events)).toMatchObject({
      value: {
        type: "error",
        message: "Vibe narration is unavailable on the selected environment.",
      },
    });
    yield* Scope.close(scope, Exit.void);

    const cancelScope = yield* Scope.make();
    const canceling = yield* running.service
      .start({ cwd: "/tmp", text: "Read", model: "alias-a", voice: "voice-a" })
      .pipe(Scope.provide(cancelScope));
    yield* canceling.cancel;
    expect(yield* Stream.runCollect(canceling.events)).toEqual([{ type: "done" }]);
    expect(
      running.seenRequests.filter((request) => request.method === "voice/narrateCancel"),
    ).toHaveLength(1);
    yield* Scope.close(cancelScope, Exit.void);
  }),
);

it.effect("reports a worker exit instead of leaving the event stream pending", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess();
    const stream = yield* running.service.start({
      cwd: "/tmp",
      text: "Read",
      model: "alias-a",
      voice: "voice-a",
    });
    yield* running.crash;
    expect(yield* Stream.runHead(stream.events)).toMatchObject({
      value: {
        type: "error",
        message: "Vibe narration is unavailable on the selected environment.",
      },
    });
  }).pipe(Effect.scoped),
);
