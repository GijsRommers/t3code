import { expect, it } from "@effect/vitest";
import type { ProviderVoiceNarrationEvent } from "@t3tools/provider-core/server/voiceNarration";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { VibeSettings } from "../settings.ts";
import { makeVibeVoiceNarration, narrationCatalogFromConfig } from "./voiceNarration.ts";

type FakeMessage = { readonly method: string; readonly params: Record<string, unknown> };
type FakeReply = (
  | { readonly result: unknown }
  | { readonly error: { readonly code: string; readonly message: string } }
) & { readonly notifications?: ReadonlyArray<FakeMessage> };

type FakeProcess = {
  readonly id: number;
  readonly sessionId: string;
  readonly config: Record<string, unknown>;
  readonly stdout: Queue.Queue<Uint8Array, Cause.Done>;
  readonly exit: Deferred.Deferred<ChildProcessSpawner.ExitCode>;
};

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
  reply: (
    method: string,
    params: Record<string, unknown>,
    process: FakeProcess,
  ) => FakeReply | undefined,
) {
  const encoder = new TextEncoder();
  const frame = (message: object) =>
    encoder.encode(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
  const processes = new Map<number, FakeProcess>();
  const seenRequests: Array<{
    readonly process: number;
    readonly method: string;
    readonly params: Record<string, unknown>;
  }> = [];
  let processCount = 0;
  const spawner = ChildProcessSpawner.make(() =>
    Effect.gen(function* () {
      const id = ++processCount;
      const processExit = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
      const stdout = yield* Queue.unbounded<Uint8Array, Cause.Done>();
      const process: FakeProcess = {
        id,
        sessionId: `native-session-${id}`,
        config: configFixture(),
        stdout,
        exit: processExit,
      };
      processes.set(id, process);
      yield* Effect.addFinalizer(() =>
        Deferred.succeed(processExit, ChildProcessSpawner.ExitCode(0)).pipe(Effect.asVoid),
      );
      const sendToProcess = (message: object) => Queue.offer(stdout, frame(message));
      const decoder = new TextDecoder();
      let buffer = "";
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(900_000_000 + id),
        exitCode: Deferred.await(processExit),
        exitStatus: Effect.map(Deferred.await(processExit), (code) => ({ _tag: "Exited", code })),
        isRunning: Effect.succeed(true),
        kill: () =>
          Deferred.succeed(processExit, ChildProcessSpawner.ExitCode(0)).pipe(Effect.asVoid),
        unref: Effect.succeed(Effect.void),
        stdin: Sink.forEach((chunk: Uint8Array) =>
          Effect.gen(function* () {
            buffer += decoder.decode(chunk, { stream: true });
            while (buffer.includes("\n")) {
              const end = buffer.indexOf("\n");
              const message = JSON.parse(buffer.slice(0, end)) as Record<string, unknown>;
              buffer = buffer.slice(end + 1);
              if (!("id" in message) || !("method" in message)) continue;
              const method = String(message["method"]);
              const params = (message["params"] ?? {}) as Record<string, unknown>;
              seenRequests.push({ process: id, method, params });
              const custom = reply(method, params, process);
              if (custom) {
                for (const pushed of custom.notifications ?? []) {
                  yield* sendToProcess(pushed);
                }
                if ("error" in custom) {
                  yield* sendToProcess({ id: message["id"], error: custom.error });
                } else {
                  yield* sendToProcess({ id: message["id"], result: custom.result });
                }
                continue;
              }
              let result: unknown = {};
              if (method === "initialize") {
                result = { serverInfo: { name: "vibe-app-server", version: "3.2.9" } };
              } else if (method === "session/start") {
                result = { state: { session: { id: process.sessionId } } };
              } else if (method === "config/effective/read") {
                result = { config: process.config };
              } else if (method === "config/write") {
                for (const op of (params["ops"] ?? []) as Array<Record<string, unknown>>) {
                  if (op["op"] !== "set" || typeof op["path"] !== "string") continue;
                  const key = op["path"].slice(1);
                  if (key === "active_tts_model" || key === "narrator_enabled")
                    process.config[key] = op["value"];
                }
                result = { rejected: false, failures: [] };
              } else if (method === "voice/narrate" || method === "voice/narrateCancel") {
                result = { ok: true, error: null };
              }
              yield* sendToProcess({ id: message["id"], result });
            }
          }),
        ),
        stdout: Stream.fromQueue(stdout),
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  const service = yield* makeVibeVoiceNarration({
    cwd: "/tmp",
    settings: defaultVibeSettings,
    environment: {},
    spawner,
  });
  const send = (processId: number, message: FakeMessage) =>
    Effect.suspend(() => {
      const process = processes.get(processId);
      return process
        ? Queue.offer(process.stdout, frame(message)).pipe(Effect.asVoid)
        : Effect.die(`Unknown fake process ${processId}`);
    });
  return {
    service,
    seenRequests,
    send,
    count: () => processCount,
    crash: (processId: number) =>
      Effect.suspend(() => {
        const process = processes.get(processId);
        return process
          ? Deferred.succeed(process.exit, ChildProcessSpawner.ExitCode(1)).pipe(Effect.asVoid)
          : Effect.die(`Unknown fake process ${processId}`);
      }),
    hasExited: (processId: number) =>
      Effect.suspend(() => {
        const process = processes.get(processId);
        return process ? Deferred.isDone(process.exit) : Effect.succeed(false);
      }),
  };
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
    expect(yield* running.hasExited(1)).toBe(true);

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
    expect(yield* running.hasExited(2)).toBe(true);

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
    const running = yield* fakeVibeProcess(() => undefined);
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
    const running = yield* fakeVibeProcess(() => undefined);
    const failure = yield* Effect.flip(
      running.service
        .start({ cwd: "/tmp", text: "Read", model: "alias-a", voice: "voice-b" })
        .pipe(Effect.scoped),
    );
    expect(failure.reason).toBe("model-unavailable");
    expect(running.seenRequests.some((request) => request.method === "config/write")).toBe(false);
    expect(running.seenRequests.some((request) => request.method === "voice/narrate")).toBe(false);
    expect(yield* running.hasExited(1)).toBe(true);
  }),
);

it.effect("detects a config revision instead of narrating with a changed voice", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method, _params, process) => {
      if (method !== "config/write") return undefined;
      const models = process.config["tts_models"] as Array<Record<string, unknown>>;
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
    expect(yield* running.hasExited(1)).toBe(true);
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
    yield* running.send(1, {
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
    const running = yield* fakeVibeProcess(() => undefined);
    const stream = yield* running.service.start({
      cwd: "/tmp",
      text: "Read",
      model: "alias-a",
      voice: "voice-a",
    });
    yield* running.crash(1);
    expect(yield* Stream.runHead(stream.events)).toMatchObject({
      value: {
        type: "error",
        message: "Vibe narration is unavailable on the selected environment.",
      },
    });
  }).pipe(Effect.scoped),
);
