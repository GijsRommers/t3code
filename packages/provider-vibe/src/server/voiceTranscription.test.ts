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

it.effect("surfaces start failures and asynchronous transcription errors", () =>
  Effect.gen(function* () {
    const starting = yield* fakeVibeProcess((method) =>
      method === "voice/transcribeStart"
        ? { result: { ok: false, error: "No microphone" } }
        : method === "voice/transcribeCancel"
          ? cancelReply
          : undefined,
    );
    const startFailure = yield* Effect.flip(
      starting.service.start({ cwd: "/tmp", language: "auto" }).pipe(Effect.scoped),
    );
    expect(startFailure.detail).toBe("No microphone");

    const running = yield* fakeVibeProcess((method) => {
      if (method === "voice/transcribeStart") return startReply;
      if (method === "voice/transcribeCancel") return cancelReply;
      return undefined;
    });
    const scope = yield* Scope.make();
    const stream = yield* running.service
      .start({ cwd: "/tmp", language: "auto" })
      .pipe(Scope.provide(scope));
    const events = yield* Queue.unbounded<ProviderVoiceTranscriptionEvent>();
    yield* stream.events.pipe(
      Stream.runForEach((event) => Queue.offer(events, event)),
      Effect.forkIn(scope),
    );
    yield* running.send({
      method: "voice/transcriptionDelta",
      params: { error: "Mistral sign-in required" },
    });
    expect(yield* Queue.take(events)).toEqual({
      type: "error",
      message: "Mistral sign-in required",
    });
    expect((yield* Effect.flip(stream.stop)).detail).toBe("Mistral sign-in required");
    yield* Scope.close(scope, Exit.void);
    expect(running.seenRequests.map((r) => r.method)).toContain("voice/transcribeCancel");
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

it.effect("reports billing failures during recording and distinguishes throttling at Stop", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method) => {
      if (method === "voice/transcribeStart") return startReply;
      if (method === "voice/transcribeCancel") return cancelReply;
      if (method === "voice/transcribeStop")
        return { error: { code: "rate_limit", message: "Too many requests" } };
      return undefined;
    });
    yield* Effect.gen(function* () {
      const stream = yield* running.service.start({ cwd: "/tmp", language: "auto" });
      yield* running.send({
        method: "voice/transcriptionDelta",
        params: { error: "server rejected WebSocket connection: HTTP 402" },
      });
      const event = yield* Stream.runHead(stream.events);
      expect(event).toMatchObject({
        value: { type: "error", message: expect.stringContaining("usage limit") },
      });
      expect((yield* Effect.flip(stream.stop)).detail).toContain("usage limit");
    }).pipe(Effect.scoped);
    const next = yield* running.service.start({ cwd: "/tmp", language: "auto" });
    expect((yield* Effect.flip(next.stop)).detail).toContain("rate limited");
  }),
);

it.effect("checks an ambiguous dictation disconnect against the active Vibe allowance", () =>
  Effect.gen(function* () {
    const running = yield* fakeVibeProcess((method) => {
      if (method === "voice/transcribeStart") return startReply;
      if (method === "voice/transcribeCancel") return cancelReply;
      if (method === "account/read")
        return {
          result: {
            account: {
              status: "ready",
              budget: {
                usagePercentage: 30,
                paygEnabled: false,
                windows: [{ name: "week", usagePercentage: 100, resetsAt: "2099-01-02T00:00:00Z" }],
              },
            },
          },
        };
      return undefined;
    });
    const stream = yield* running.service.start({ cwd: "/tmp", language: "auto" });
    yield* running.send({
      method: "voice/transcriptionDelta",
      params: { error: "Connection closed before the recording finished" },
    });
    expect(yield* Stream.runHead(stream.events)).toMatchObject({
      value: { type: "error", message: expect.stringContaining("usage limit") },
    });
    expect((yield* Effect.flip(stream.stop)).detail).toContain("02 Jan 2099");
    expect(running.seenRequests.filter(({ method }) => method === "account/read")).toHaveLength(1);
  }),
);

it.effect("classifies dictation limits only from RPC codes and HTTP statuses", () =>
  Effect.gen(function* () {
    const startError = (error: { code: string; message: string }) =>
      fakeVibeProcess((method) =>
        method === "voice/transcribeStart"
          ? { error }
          : method === "voice/transcribeCancel"
            ? cancelReply
            : undefined,
      ).pipe(
        Effect.flatMap((running) =>
          Effect.flip(running.service.start({ cwd: "/tmp", language: "auto" })).pipe(
            Effect.map((failure) => failure.detail),
            Effect.scoped,
          ),
        ),
      );
    const responseError = (error: string) =>
      fakeVibeProcess((method) =>
        method === "voice/transcribeStart"
          ? { result: { ok: false, error } }
          : method === "voice/transcribeCancel"
            ? cancelReply
            : undefined,
      ).pipe(
        Effect.flatMap((running) =>
          Effect.flip(running.service.start({ cwd: "/tmp", language: "auto" })).pipe(
            Effect.map((failure) => failure.detail),
            Effect.scoped,
          ),
        ),
      );

    expect(yield* startError({ code: "2308", message: "private" })).toContain("prepaid credits");
    expect(yield* startError({ code: "402", message: "Audio device busy" })).toContain(
      "usage limit",
    );
    expect(yield* startError({ code: "quota_exceeded", message: "No microphone" })).toContain(
      "usage limit",
    );
    expect(yield* startError({ code: "billing_error", message: "No microphone" })).toContain(
      "billing",
    );
    expect(yield* startError({ code: "429", message: "Audio device busy" })).toContain(
      "rate limited",
    );
    expect(yield* startError({ code: "rate_limit", message: "No microphone" })).toContain(
      "rate limited",
    );
    expect(yield* startError({ code: "backend_error", message: "HTTP 402 from model" })).toContain(
      "usage limit",
    );
    expect(yield* startError({ code: "backend_error", message: "HTTP 429 from model" })).toContain(
      "rate limited",
    );
    expect(yield* startError({ code: "backend_error", message: "insufficient_quota" })).toContain(
      "usage limit",
    );
    expect(yield* startError({ code: "backend_error", message: "billing blocked" })).toContain(
      "usage limit",
    );

    expect(yield* startError({ code: "backend_error", message: "Audio device 429 is busy" })).toBe(
      "Vibe dictation failed. Check the Vibe app server and try again.",
    );
    expect(yield* startError({ code: "backend_error", message: "device error 402" })).toBe(
      "Vibe dictation failed. Check the Vibe app server and try again.",
    );
    expect(yield* responseError("Audio device 429 is busy")).toBe("Audio device 429 is busy");
    expect(yield* responseError("device error 402")).toBe("device error 402");
  }),
);
