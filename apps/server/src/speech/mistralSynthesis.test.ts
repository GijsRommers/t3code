import * as Clock from "effect/Clock";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it as effectIt } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import { describe, expect, it, vi } from "vite-plus/test";
import * as SecretResolverLayer from "../secrets/SecretResolver.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CloudSpeech from "./CloudSpeech.ts";
import { mistralSpeechLanguage, mistralSynthesisChoices, mistralVoiceChoices } from "./mistral.ts";

const modelCatalog = {
  data: [
    {
      id: "voxtral-mini-tts-3-0",
      name: "Voxtral Mini TTS",
      audio_speech_capabilities: { modes: ["offline"], response_formats: ["mp3", "wav"] },
    },
    {
      id: "realtime-only",
      audio_speech_capabilities: { modes: ["realtime"], response_formats: ["mp3"] },
    },
    { id: "legacy-tts", capabilities: { audio_speech: true } },
    { id: "transcribe-only", capabilities: { audio_transcription: true } },
    { id: "not a model", capabilities: { audio_speech: true } },
  ],
};

const voicePages = [
  {
    data: [
      {
        id: "internal-preset-id",
        slug: "gb_jane_neutral",
        name: "Jane",
        type: "preset",
        languages: ["en-GB", "ur"],
      },
      {
        id: "550e8400-e29b-41d4-a716-446655440000",
        slug: null,
        name: "Workspace voice",
        type: "custom",
        languages: ["fr"],
      },
    ],
    next_page_token: "second",
  },
  {
    data: [
      { id: "voice_478", slug: null, name: "Voice 478", type: "preset", languages: ["en"] },
      {
        id: "custom:voice/42",
        slug: null,
        name: "Opaque custom id",
        type: "custom",
        languages: ["lb", "de"],
      },
    ],
    next_page_token: null,
  },
];

const makeService = () =>
  CloudSpeech.CloudSpeech.pipe(
    Effect.provide(
      CloudSpeech.layer.pipe(
        Layer.provide(SecretResolverLayer.layer),
        Layer.provide(NodeCrypto.layerSecureRandom),
        Layer.provide(NodeServices.layer),
        Layer.provide(FetchHttpClient.layer),
        Layer.provide(ServerSettings.ServerSettingsService.layerTest()),
      ),
    ),
  );

const catalogFetch = (speech: (init: RequestInit | undefined) => Response | Promise<Response>) =>
  vi.fn<typeof fetch>(async (input, init) => {
    const url = new URL(String(input));
    if (url.pathname === "/v1/models") return Response.json(modelCatalog);
    if (url.pathname === "/v2/audio/voices") {
      const page = url.searchParams.get("page_token") === "second" ? 1 : 0;
      return Response.json(voicePages[page]);
    }
    if (url.pathname === "/v1/audio/speech") return speech(init);
    throw new Error(`Unexpected URL: ${url}`);
  });

const delta = (bytes: ReadonlyArray<number>) =>
  `event: speech.audio.delta\ndata: ${JSON.stringify({ audio_data: Buffer.from(bytes).toString("base64") })}\n\n`;
const done = 'event: speech.audio.done\ndata: {"usage":{"total_tokens":1}}\n\n';
const sse = (body: string) =>
  new Response(body, { headers: { "content-type": "text/event-stream" } });

const request = {
  text: "Hello from T3.",
  model: "voxtral-mini-tts-3-0",
  voice: "550e8400-e29b-41d4-a716-446655440000",
  speed: 1.5,
  language: "en-GB",
};

const collectAudio = (
  service: CloudSpeech.CloudSpeech["Service"],
  upstream: typeof fetch,
  input = request,
) =>
  service.stream("mistral", input).pipe(
    Stream.runFold(
      () => [] as Uint8Array[],
      (parts, part) => {
        if (part instanceof Uint8Array) parts.push(part);
        return parts;
      },
    ),
    Effect.map((parts) => Buffer.concat(parts)),
    Effect.provideService(FetchHttpClient.Fetch, upstream),
  );

describe("Mistral synthesis catalog mapping", () => {
  it("uses offline speech capabilities and opaque preset/custom voice identifiers", () => {
    expect(mistralSynthesisChoices(modelCatalog)).toEqual([
      {
        id: "voxtral-mini-tts-3-0",
        name: "Voxtral Mini TTS",
        responseFormats: ["mp3", "wav"],
      },
      { id: "legacy-tts", name: "legacy-tts", responseFormats: ["mp3"] },
    ]);
    expect(mistralVoiceChoices({ data: voicePages[0]!.data, next_page_token: null })).toEqual([
      { id: "gb_jane_neutral", name: "Jane", languages: ["en"] },
      {
        id: "550e8400-e29b-41d4-a716-446655440000",
        name: "Workspace voice",
        languages: ["fr"],
      },
    ]);
    expect(mistralVoiceChoices({ data: voicePages[1]!.data, next_page_token: null })).toEqual([
      { id: "voice_478", name: "Voice 478", languages: ["en"] },
      { id: "custom:voice/42", name: "Opaque custom id", languages: ["de"] },
    ]);
  });

  it("normalizes only documented forceable base language codes", () => {
    expect(mistralSpeechLanguage("en-GB")).toBe("en");
    expect(mistralSpeechLanguage(" FR ")).toBe("fr");
    expect(mistralSpeechLanguage("yue-HK")).toBe("yue");
    expect(mistralSpeechLanguage("fil")).toBe("fil");
    expect(mistralSpeechLanguage("zz")).toBeUndefined();
    expect(mistralSpeechLanguage("auto")).toBeUndefined();
    expect(mistralSpeechLanguage("ur")).toBeUndefined();
    expect(mistralSpeechLanguage("lb-LU")).toBeUndefined();
    expect(mistralSpeechLanguage("not a language")).toBeUndefined();
  });
});

effectIt.effect("builds a dynamic catalog and sends documented streamed MP3 JSON", () =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    const upstream = catalogFetch(() => sse(delta([0xff, 0xfb]) + delta([0x90, 0x00]) + done));
    const catalog = yield* service
      .synthesisModels("mistral")
      .pipe(Effect.provideService(FetchHttpClient.Fetch, upstream));
    expect(catalog).toMatchObject({
      defaultModel: "voxtral-mini-tts-3-0",
      apiKeyProvider: "mistral",
      supportsModelSelection: true,
      supportsVoiceSelection: true,
      supportsSpeed: true,
      supportsLanguage: true,
      speedAppliedByProvider: false,
      audioLocation: "client",
    });
    expect(catalog.models.map((model) => model.id)).toEqual(["voxtral-mini-tts-3-0", "legacy-tts"]);
    expect(catalog.models[0]?.voices).toEqual([
      "gb_jane_neutral",
      "550e8400-e29b-41d4-a716-446655440000",
      "voice_478",
      "custom:voice/42",
    ]);
    expect(catalog.models[0]?.languages).toEqual(["en", "fr", "de"]);
    expect(catalog.models[0]?.voiceNames?.["custom:voice/42"]).toBe("Opaque custom id");
    const voiceCalls = upstream.mock.calls.filter(([input]) =>
      String(input).includes("/v2/audio/voices"),
    );
    expect(voiceCalls).toHaveLength(2);
    expect(new URL(String(voiceCalls[1]![0])).searchParams.get("page_token")).toBe("second");
    for (const [, init] of voiceCalls) {
      const url = new URL(String(voiceCalls[0]![0]));
      expect(url.searchParams.get("page_size")).toBe("100");
      expect(url.searchParams.get("type")).toBe("all");
      expect(new Headers(init?.headers).get("authorization")).toBe("Bearer speech-key");
    }

    const audio = yield* collectAudio(service, upstream);
    expect(audio).toEqual(Buffer.from([0xff, 0xfb, 0x90, 0x00]));
    const speechCall = upstream.mock.calls.find(([input]) =>
      String(input).includes("/v1/audio/speech"),
    )!;
    expect(String(speechCall[0])).toBe("https://api.mistral.ai/v1/audio/speech");
    expect(speechCall[1]?.redirect).toBe("error");
    expect(new Headers(speechCall[1]?.headers).get("authorization")).toBe("Bearer speech-key");
    const body = JSON.parse(String(speechCall[1]?.body)) as Record<string, unknown>;
    expect(body).toEqual({
      model: "voxtral-mini-tts-3-0",
      input: "Hello from T3.",
      voice_id: "550e8400-e29b-41d4-a716-446655440000",
      response_format: "mp3",
      stream: true,
      language: "en",
    });
    expect(body).not.toHaveProperty("speed");
  }),
);

effectIt.effect("accepts a non-streaming JSON audio response", () =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    const upstream = catalogFetch(() =>
      Response.json({ audio_data: Buffer.from([0xff, 0xfb, 0x90]).toString("base64") }),
    );
    expect(yield* collectAudio(service, upstream)).toEqual(Buffer.from([0xff, 0xfb, 0x90]));
  }),
);

effectIt.effect.each([
  { name: "missing terminal event", response: sse(delta([0xff, 0xfb])) },
  { name: "empty terminal event", response: sse(done) },
  {
    name: "malformed base64",
    response: sse('event: speech.audio.delta\ndata: {"audio_data":"%%%"}\n\n' + done),
  },
  {
    name: "empty base64",
    response: sse('event: speech.audio.delta\ndata: {"audio_data":""}\n\n' + done),
  },
  {
    name: "provider error event",
    response: sse(
      delta([0xff, 0xfb]) + 'event: speech.audio.error\ndata: {"error":{"message":"secret"}}\n\n',
    ),
  },
  {
    name: "malformed event JSON",
    response: sse("event: speech.audio.delta\ndata: {not-json}\n\n" + done),
  },
])("rejects $name without exposing provider diagnostics", ({ response }) =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    const upstream = catalogFetch(() => response);
    const error = yield* Effect.flip(collectAudio(service, upstream));
    expect(error).toMatchObject({ provider: "mistral", reason: "unavailable" });
    expect(error.message).not.toContain("secret");
    expect(error.message).not.toContain("speech-key");
  }),
);

effectIt.effect.each([
  { status: 401, reason: "rejected-key" },
  { status: 403, reason: "rejected-key" },
  { status: 404, reason: "model-unavailable" },
  { status: 429, reason: "rate-limit" },
] as const)("maps speech HTTP $status to $reason", ({ status, reason }) =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    const upstream = catalogFetch(() => new Response("sensitive upstream body", { status }));
    const error = yield* Effect.flip(collectAudio(service, upstream));
    expect(error).toMatchObject({ provider: "mistral", reason });
    expect(error.message).not.toContain("sensitive upstream body");
    expect(error.message).not.toContain("speech-key");
  }),
);

effectIt.effect("does not reuse a catalog across credential fingerprints", () =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("first-key"));
    const keys: Array<string | null> = [];
    const upstream = vi.fn<typeof fetch>(async (input, init) => {
      const url = new URL(String(input));
      const key = new Headers(init?.headers).get("authorization")?.replace(/^Bearer /, "") ?? null;
      keys.push(key);
      if (url.pathname === "/v1/models") {
        return key === "second-key"
          ? new Response("no", { status: 401 })
          : Response.json(modelCatalog);
      }
      if (url.pathname === "/v2/audio/voices") return Response.json(voicePages[1]);
      return sse(delta([0xff, 0xfb]) + done);
    });
    const first = yield* service
      .synthesisModels("mistral")
      .pipe(Effect.provideService(FetchHttpClient.Fetch, upstream));
    expect(first.error).toBeUndefined();
    yield* service.setKey("mistral", Redacted.make("second-key"));
    const second = yield* service
      .synthesisModels("mistral")
      .pipe(Effect.provideService(FetchHttpClient.Fetch, upstream));
    expect(second.models).toEqual([]);
    expect(second.error).toContain("rejected");
    expect(keys).toEqual(["first-key", "first-key", "second-key"]);
  }),
);

effectIt.effect("fails a catalog that still has a page token after twenty pages", () =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    let pages = 0;
    const upstream = vi.fn<typeof fetch>(async (input) => {
      const url = new URL(String(input));
      if (url.pathname === "/v1/models") return Response.json(modelCatalog);
      if (url.pathname === "/v2/audio/voices") {
        pages++;
        return Response.json({ data: [], next_page_token: `page-${pages}` });
      }
      throw new Error("speech should not be requested");
    });
    const catalog = yield* service
      .synthesisModels("mistral")
      .pipe(Effect.provideService(FetchHttpClient.Fetch, upstream));
    expect(pages).toBe(20);
    expect(catalog.models).toEqual([]);
    expect(catalog.error).toBeTruthy();
  }),
);

effectIt.effect("reports a Mistral spending reset without forwarding private diagnostics", () =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    const speech = catalogFetch(() =>
      Response.json({ code: 2312, message: "Private workspace" }, { status: 402 }),
    );
    const upstream: typeof fetch = async (input, init) => {
      if (String(input) !== "https://api.mistral.ai/v1/billing/spending-limits/me")
        return speech(input, init);
      expect(init?.redirect).toBe("error");
      expect(new Headers(init?.headers).get("authorization")).toBe("Bearer speech-key");
      return Response.json({
        blocked: {
          api: { reason: "spend_limit_workspace", limit: { resets_at: "2099-01-02T03:04:05Z" } },
        },
      });
    };
    const error = yield* Effect.flip(collectAudio(service, upstream));
    expect(error).toMatchObject({ mistralIssue: "spending", retryAt: "2099-01-02T03:04:05.000Z" });
    expect(error.message).not.toContain("Private workspace");
    expect(error.message).toContain("spending-limits");
  }),
);

effectIt.effect("uses Retry-After for Mistral throttling without assuming a monthly reset", () =>
  Effect.gen(function* () {
    const service = yield* makeService();
    yield* service.setKey("mistral", Redacted.make("speech-key"));
    const upstream = catalogFetch(() =>
      Response.json(
        { code: 1300 },
        {
          status: 429,
          headers: { "retry-after": "120" },
        },
      ),
    );
    const now = yield* Clock.currentTimeMillis;
    const error = yield* Effect.flip(collectAudio(service, upstream));
    if (error._tag !== "SpeechSynthesisError") throw error;
    expect(error.mistralIssue).toBe("throttle");
    expect(Date.parse(error.retryAt ?? "")).toEqual(now + 120000);
  }),
);
