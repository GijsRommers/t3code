import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { it } from "@effect/vitest";
import { openMistralStream } from "./mistral.ts";
import { expect, vi } from "vite-plus/test";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Socket from "effect/socket/Socket";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { SpeechStreamEvent, DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS } from "@t3tools/contracts/speech";
import type {
  ProviderVoiceTranscriptionEvent,
  ProviderVoiceTranscriptionStream,
} from "@t3tools/provider-core/server/voiceTranscription";
import type { SpeechService, SpeechStream } from "./SpeechService.ts";
import {
  isLocalProviderDictationRequest,
  runSpeechSocket,
  type ProviderSpeechStarter,
} from "./stream.ts";
import type * as NetAddress from "effect/net/NetAddress";

const decodeEvent = Schema.decodeUnknownSync(Schema.fromJsonString(SpeechStreamEvent));

function client(
  url: string,
  wire: { audioEncoding?: "pcm16"; partialText?: boolean } = {},
  command?: Record<string, unknown>,
) {
  const socket = new WebSocket(url);
  socket.addEventListener("open", () =>
    socket.send(
      JSON.stringify(
        command ?? { type: "start", options: DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS, ...wire },
      ),
    ),
  );
  const events: SpeechStreamEvent[] = [];
  let waiter: ReturnType<typeof Promise.withResolvers<SpeechStreamEvent>> | undefined;
  socket.addEventListener("message", ({ data }) => {
    const event = decodeEvent(data);
    if (waiter) {
      waiter.resolve(event);
      waiter = undefined;
    } else events.push(event);
  });
  socket.addEventListener("error", () => waiter?.reject(new Error("Speech socket failed.")));
  socket.addEventListener("close", () => waiter?.reject(new Error("Speech socket closed.")));
  return {
    socket,
    next: () => {
      const event = events.shift();
      if (event) return Promise.resolve(event);
      waiter = Promise.withResolvers<SpeechStreamEvent>();
      return waiter.promise;
    },
  };
}

const withServer = Effect.fn("test.speech.withServer")(function* (
  startStream: SpeechService["Service"]["startStream"],
  run: (url: string) => Promise<void>,
  options: Parameters<typeof runSpeechSocket>[2] = {},
) {
  const routes = HttpRouter.add(
    "GET",
    "/ws/voice",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const socket = yield* request.upgrade;
      yield* runSpeechSocket(socket, { startStream }, options).pipe(Effect.scoped);
      return HttpServerResponse.empty();
    }),
  );
  yield* Layer.build(HttpRouter.serve(routes, { disableLogger: true, disableListenLog: true }));
  const server = yield* HttpServer.HttpServer;
  const address = server.address as NetAddress.InetAddress;
  const host = address._tag === "InetAddressV6" ? "[::1]" : "127.0.0.1";
  const url = `ws://${host}:${address.port}/ws/voice`;
  yield* Effect.promise(() => run(url));
});

it.live.each([
  { client: "older", sent: {}, expected: { audioEncoding: "float32", partialText: true } },
  {
    client: "PCM16",
    sent: { audioEncoding: "pcm16", partialText: false },
    expected: { audioEncoding: "pcm16", partialText: false },
  },
] as const)("passes an $client client's audio choices to the stream", ({ sent, expected }) => {
  const stream: SpeechStream = { feed: () => Effect.never, finish: Effect.never };
  let wire: unknown;
  return withServer(
    (_options, choices) =>
      Effect.sync(() => {
        wire = choices;
        return stream;
      }),
    async (url) => {
      const connection = client(url, sent);
      try {
        expect(await connection.next()).toEqual({ type: "ready" });
        expect(wire).toEqual(expected);
      } finally {
        connection.socket.close();
      }
    },
  ).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest));
});

it.live("acknowledges binary audio and returns the finalized transcript over a real socket", () => {
  const closed = Promise.withResolvers<void>();
  const received: number[] = [];
  const stream: SpeechStream = {
    feed: (bytes) =>
      Effect.sync(() => {
        received.push(
          new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getFloat32(0, true),
        );
        return { revision: received.length, text: { committed: "hello ", tentative: "world" } };
      }),
    finish: Effect.sync(() => {
      expect(received).toEqual([0.25, 0.5]);
      return "hello world";
    }),
  };
  return withServer(
    () => Effect.acquireRelease(Effect.succeed(stream), () => Effect.sync(() => closed.resolve())),
    async (url) => {
      const connection = client(url);
      try {
        expect(await connection.next()).toEqual({ type: "ready" });
        for (const value of [0.25, 0.5]) {
          connection.socket.send(new Float32Array([value]));
          expect(await connection.next()).toMatchObject({
            type: "update",
            text: { tentative: "world" },
          });
        }
        connection.socket.send(JSON.stringify({ type: "finish" }));
        expect(await connection.next()).toEqual({ type: "finished", text: "hello world" });
        await closed.promise;
      } finally {
        connection.socket.close();
      }
    },
  ).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest));
});

it.live("bridges the Mistral handshake, PCM frames, live text and final transcript", () => {
  const upstream = Promise.withResolvers<EventTarget>();
  const sent = vi.fn<(frame: string) => void>();
  const closed = Promise.withResolvers<void>();
  const connect = (url: string, headers: Record<string, string>) => {
    expect(url).toBe("wss://api.mistral.ai/v1/audio/transcriptions/realtime?model=live-test");
    expect(headers.Authorization).toBe("Bearer test-key");
    const peer = Object.assign(new EventTarget(), {
      readyState: 1,
      bufferedAmount: 0,
      send: sent,
      close: () => closed.resolve(),
    });
    upstream.resolve(peer);
    return peer;
  };
  return withServer(
    () => Effect.die("unexpected local transcription"),
    async (url) => {
      const connection = client(
        url,
        {},
        {
          type: "mistralStart",
          model: "live-test",
          options: DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
          partialText: true,
        },
      );
      try {
        const peer = await upstream.promise;
        const receive = (type: string, text?: string) =>
          peer.dispatchEvent(new MessageEvent("message", { data: JSON.stringify({ type, text }) }));
        sent.mockImplementationOnce(() => receive("session.updated"));
        receive("session.created");
        expect(await connection.next()).toEqual({ type: "ready" });
        expect(JSON.parse(sent.mock.calls[0]![0])).toMatchObject({
          type: "session.update",
          session: { audio_format: { encoding: "pcm_s16le", sample_rate: 16000 } },
        });
        connection.socket.send(Uint8Array.of(1, 2, 3, 4));
        expect(await connection.next()).toMatchObject({ type: "update", revision: 1 });
        expect(JSON.parse(sent.mock.calls[1]![0])).toEqual({
          type: "input_audio.append",
          audio: "AQIDBA==",
        });
        receive("transcription.text.delta", "hello");
        expect(await connection.next()).toEqual({ type: "providerDelta", text: "hello" });
        sent.mockImplementationOnce(() => receive("transcription.done", "Hello world."));
        connection.socket.send(JSON.stringify({ type: "finish" }));
        expect(await connection.next()).toEqual({ type: "finished", text: "Hello world." });
        expect(JSON.parse(sent.mock.calls[2]![0])).toEqual({ type: "input_audio.end" });
        await closed.promise;
      } finally {
        connection.socket.close();
      }
    },
    {
      startMistral: (model, options, partialText) =>
        openMistralStream("test-key", model, options, partialText, connect),
    },
  ).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest));
});

it.live("releases in-flight inference after disconnect", () => {
  const feeding = Promise.withResolvers<void>();
  const closed = Promise.withResolvers<void>();
  const stream: SpeechStream = {
    feed: () => Effect.sync(() => feeding.resolve()).pipe(Effect.andThen(Effect.never)),
    finish: Effect.succeed("unexpected"),
  };
  return withServer(
    () => Effect.acquireRelease(Effect.succeed(stream), () => Effect.sync(() => closed.resolve())),
    async (url) => {
      const connection = client(url);
      try {
        await connection.next();
        connection.socket.send(new Float32Array([0.25]));
        await feeding.promise;
        connection.socket.close();
        await closed.promise;
      } finally {
        connection.socket.close();
      }
    },
  ).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest));
});

it.live("processes pipelined audio before the finish command", () => {
  const firstFeed = Promise.withResolvers<void>();
  const releaseFirst = Promise.withResolvers<void>();
  const received: number[] = [];
  const stream: SpeechStream = {
    feed: (bytes) =>
      Effect.promise(async () => {
        const value = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getFloat32(
          0,
          true,
        );
        received.push(value);
        if (received.length === 1) {
          firstFeed.resolve();
          await releaseFirst.promise;
        }
        return { revision: received.length, text: null };
      }),
    finish: Effect.sync(() => {
      expect(received).toEqual([0.25, 0.5]);
      return "done";
    }),
  };
  return withServer(
    () => Effect.succeed(stream),
    async (url) => {
      const connection = client(url);
      try {
        expect(await connection.next()).toEqual({ type: "ready" });
        connection.socket.send(new Float32Array([0.25]));
        await firstFeed.promise;
        connection.socket.send(new Float32Array([0.5]));
        connection.socket.send(JSON.stringify({ type: "finish" }));
        releaseFirst.resolve();
        expect(await connection.next()).toMatchObject({ type: "update", revision: 1 });
        expect(await connection.next()).toMatchObject({ type: "update", revision: 2 });
        expect(await connection.next()).toEqual({ type: "finished", text: "done" });
      } finally {
        connection.socket.close();
      }
    },
  ).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest));
});

it.effect("releases the stream when a started client goes silent", () =>
  Effect.gen(function* () {
    const released = yield* Deferred.make<void>();
    let pulls = 0;
    const socket = Socket.make({
      reader: Effect.succeed({
        pull: Effect.suspend(() =>
          pulls++ === 0
            ? Effect.succeed([
                JSON.stringify({ type: "start", options: DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS }),
              ] as const)
            : Effect.never,
        ),
        upgrade: () => Effect.void,
      }),
      writer: Effect.succeed({ write: () => Effect.void, writeAll: () => Effect.void }),
    });
    const stream: SpeechStream = { feed: () => Effect.never, finish: Effect.never };
    yield* runSpeechSocket(socket, {
      startStream: () =>
        Effect.acquireRelease(Effect.succeed(stream), () => Deferred.succeed(released, undefined)),
    }).pipe(Effect.scoped, Effect.forkChild);

    yield* TestClock.adjust("1 minute");
    expect(yield* Deferred.isDone(released)).toBe(true);
  }),
);

it.effect("releases the stream when the engine never answers a frame", () =>
  Effect.gen(function* () {
    const released = yield* Deferred.make<void>();
    let pulls = 0;
    const socket = Socket.make({
      reader: Effect.succeed({
        pull: Effect.suspend((): Effect.Effect<readonly [string | Uint8Array]> => {
          const pull = pulls++;
          if (pull === 0)
            return Effect.succeed([
              JSON.stringify({ type: "start", options: DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS }),
            ]);
          if (pull === 1) return Effect.succeed([new Uint8Array(new Float32Array([0.25]).buffer)]);
          return Effect.never;
        }),
        upgrade: () => Effect.void,
      }),
      writer: Effect.succeed({ write: () => Effect.void, writeAll: () => Effect.void }),
    });
    const stream: SpeechStream = { feed: () => Effect.never, finish: Effect.never };
    yield* runSpeechSocket(socket, {
      startStream: () =>
        Effect.acquireRelease(Effect.succeed(stream), () => Deferred.succeed(released, undefined)),
    }).pipe(Effect.scoped, Effect.forkChild);

    yield* TestClock.adjust("1 minute");
    expect(yield* Deferred.isDone(released)).toBe(false);
    yield* TestClock.adjust("2 minutes");
    expect(yield* Deferred.isDone(released)).toBe(true);
  }),
);

it.effect("releases native capture when a client never sends Stop", () =>
  Effect.gen(function* () {
    const released = yield* Deferred.make<void>();
    const frames = yield* Queue.unbounded<string>();
    yield* Queue.offer(
      frames,
      JSON.stringify({ type: "providerStart", providerInstanceId: "vibe", language: "auto" }),
    );
    const socket = Socket.make({
      reader: Effect.succeed({
        pull: Queue.take(frames).pipe(Effect.map((frame) => [frame] as const)),
        upgrade: () => Effect.void,
      }),
      writer: Effect.succeed({ write: () => Effect.void, writeAll: () => Effect.void }),
    });
    yield* runSpeechSocket(
      socket,
      { startStream: () => Effect.die("unexpected local stream") },
      {
        startProviderStream: () =>
          Effect.acquireRelease(Effect.succeed({ events: Stream.never, stop: Effect.never }), () =>
            Deferred.succeed(released, undefined),
          ),
      },
    ).pipe(Effect.scoped, Effect.forkChild);
    yield* TestClock.adjust("5 minutes");
    expect(yield* Deferred.isDone(released)).toBe(false);
    yield* TestClock.adjust("15 seconds");
    expect(yield* Deferred.isDone(released)).toBe(true);
  }),
);

it.live("orders provider-native deltas through stop and releases their scope", () =>
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<ProviderVoiceTranscriptionEvent>();
    const released = Promise.withResolvers<void>();
    let received: { providerInstanceId: string; language: string } | undefined;
    const providerStream: ProviderVoiceTranscriptionStream = {
      events: Stream.fromQueue(events),
      stop: Queue.offer(events, { type: "delta", text: " world" }).pipe(
        Effect.andThen(Queue.offer(events, { type: "finished", text: "hello world" })),
        Effect.asVoid,
      ),
    };
    const startProviderStream: ProviderSpeechStarter = (input) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          received = input;
          return providerStream;
        }),
        () => Effect.sync(() => released.resolve()),
      );
    yield* withServer(
      () => Effect.die("unexpected local transcription"),
      async (url) => {
        const connection = client(
          url,
          {},
          { type: "providerStart", providerInstanceId: "vibe", language: "en" },
        );
        try {
          expect(await connection.next()).toEqual({ type: "ready" });
          Queue.offerUnsafe(events, { type: "delta", text: "hello" });
          expect(await connection.next()).toEqual({
            type: "providerDelta",
            text: "hello",
          });
          connection.socket.send(JSON.stringify({ type: "providerFinish" }));
          expect(await connection.next()).toEqual({
            type: "providerDelta",
            text: " world",
          });
          expect(await connection.next()).toEqual({
            type: "finished",
            text: "hello world",
          });
          await released.promise;
          expect(received).toEqual({ providerInstanceId: "vibe", language: "en" });
        } finally {
          connection.socket.close();
        }
      },
      { startProviderStream },
    ).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest));
  }),
);

it("allows native capture only for a direct loopback client", () => {
  const request = (
    remoteAddress: string | undefined,
    headers: Record<string, string> = {},
  ): HttpServerRequest.HttpServerRequest =>
    ({ source: { remoteAddress }, headers }) as unknown as HttpServerRequest.HttpServerRequest;
  expect(isLocalProviderDictationRequest(request("127.0.0.1"))).toBe(true);
  expect(isLocalProviderDictationRequest(request("::1"))).toBe(true);
  expect(isLocalProviderDictationRequest(request("::ffff:127.0.0.1"))).toBe(true);
  expect(isLocalProviderDictationRequest(request("192.168.1.20"))).toBe(false);
  expect(isLocalProviderDictationRequest(request(undefined))).toBe(false);
  expect(
    isLocalProviderDictationRequest(request("127.0.0.1", { "x-forwarded-for": "192.168.1.20" })),
  ).toBe(false);
  expect(isLocalProviderDictationRequest(request("127.0.0.1", { "cf-ray": "proxy" }))).toBe(false);
});
