import { expect, it } from "@effect/vitest";
import type { ProviderVoiceTranscriptionEvent } from "@t3tools/provider-core/server/voiceTranscription";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { VibeSettings } from "../settings.ts";
import { makeFakeVibeAppServer, type FakeReplier } from "./fakeVibeAppServer.ts";
import { makeVibeVoiceTranscription } from "./voiceTranscription.ts";

const fakeVibeProcess = Effect.fn("fakeVibeProcess")(function* (reply: FakeReplier) {
  const { spawner, ...fake } = yield* makeFakeVibeAppServer(reply);
  const service = yield* makeVibeVoiceTranscription({
    cwd: "/tmp",
    settings: defaultVibeSettings,
    environment: {},
    spawner,
  });
  return { ...fake, service };
});

const defaultVibeSettings = Schema.decodeSync(VibeSettings)({});
const startReply = { result: { ok: true } } as const;
const cancelReply = { result: { ok: true } } as const;

it.effect("reuses only a drained session and isolates consecutive transcripts", () =>
  Effect.gen(function* () {
    const { service, seenRequests, send } = yield* fakeVibeProcess((method) => {
      if (method === "voice/transcribeStart") return startReply;
      if (method === "voice/transcribeCancel") return cancelReply;
      if (method === "voice/transcribeStop") {
        return {
          result: { ok: true, text: "" },
          notifications: [{ method: "voice/transcriptionDelta", params: { text: " world" } }],
        };
      }
      return undefined;
    });
    const scope = yield* Scope.make();
    const stream = yield* service.start({ cwd: "/tmp", language: "en" }).pipe(Scope.provide(scope));
    const events = yield* Queue.unbounded<ProviderVoiceTranscriptionEvent>();
    yield* stream.events.pipe(
      Stream.runForEach((event) => Queue.offer(events, event)),
      Effect.forkIn(scope),
    );

    expect((yield* Effect.flip(service.start({ cwd: "/tmp", language: "auto" }))).detail).toContain(
      "already recording",
    );
    yield* send({ method: "voice/transcriptionDelta", params: { text: "hello" } });
    expect(yield* Queue.take(events)).toEqual({ type: "delta", text: "hello" });
    yield* stream.stop;
    expect(yield* Queue.take(events)).toEqual({ type: "delta", text: " world" });
    expect(yield* Queue.take(events)).toEqual({ type: "finished", text: "hello world" });
    expect(
      seenRequests.find((request) => request.method === "voice/transcribeStart")?.params,
    ).toEqual({ sessionId: "native-session", language: "en" });

    yield* Scope.close(scope, Exit.void);
    const next = yield* service.start({ cwd: "/tmp", language: "auto" });
    expect(seenRequests.filter((r) => r.method === "initialize")).toHaveLength(1);
    expect(seenRequests.filter((r) => r.method === "session/start")).toHaveLength(1);
    yield* next.stop;
    expect(yield* Stream.runCollect(next.events.pipe(Stream.take(2)))).toEqual([
      { type: "delta", text: " world" },
      { type: "finished", text: " world" },
    ]);
  }),
);

it.effect("reports a Vibe process exit while recording without waiting for Stop", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method) =>
      method === "voice/transcribeStart" ? startReply : undefined,
    );
    const stream = yield* running.service.start({ cwd: "/tmp", language: "auto" });
    yield* running.crash;
    expect(yield* Stream.runHead(stream.events)).toMatchObject({ value: { type: "error" } });
  }).pipe(Effect.scoped),
);

it.effect(
  "discards cancelled workers immediately and keeps prepared and stopped workers until idle",
  () =>
    Effect.gen(function* () {
      const running = yield* fakeVibeProcess((method) => {
        if (method === "voice/transcribeStart" || method === "voice/transcribeCancel")
          return startReply;
        if (method === "voice/transcribeStop") return { result: { ok: true, text: "done" } };
        return undefined;
      });
      const start = running.service.start({ cwd: "/tmp", language: "auto" });
      yield* running.service.prepare;
      expect(running.seenRequests.map(({ method }) => method)).toEqual([
        "initialize",
        "session/start",
      ]);
      yield* Effect.scoped(start);
      expect(running.count()).toBe(1);
      expect(yield* running.hasExited).toBe(true);
      yield* Effect.scoped(start.pipe(Effect.flatMap((stream) => stream.stop)));
      expect(yield* running.hasExited).toBe(false);
      yield* TestClock.adjust("11 minutes");
      expect(yield* running.hasExited).toBe(true);
    }),
);
