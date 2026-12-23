import {
  CloudSpeechError,
  MistralModelId,
  type MistralSpeechModels,
  type SpeechTranscriptionOptions,
} from "@t3tools/contracts/speech";
import { cloudSpeechLanguagesFor, effectiveSpeechLanguage } from "@t3tools/shared/speech";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import type { ProviderVoiceTranscriptionEvent } from "@t3tools/provider-core/server/voiceTranscription";
import * as Schema from "effect/Schema";
import type * as Socket from "effect/socket/Socket";
import { WebSocket } from "undici";
import { applySpeechAliases, speechRecognitionWords } from "./customWords.ts";
import { removeSpeechFillerWords } from "./fillerWords.ts";

export const MistralCatalog = Schema.Struct({
  data: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      name: Schema.optional(Schema.NullOr(Schema.String)),
      audio_transcription_capabilities: Schema.optional(
        Schema.NullOr(
          Schema.Struct({
            modes: Schema.Array(Schema.String),
          }),
        ),
      ),
      audio_speech_capabilities: Schema.optional(
        Schema.NullOr(
          Schema.Struct({
            modes: Schema.Array(Schema.String),
            response_formats: Schema.optional(Schema.Array(Schema.String)),
          }),
        ),
      ),
      capabilities: Schema.optional(
        Schema.NullOr(
          Schema.Struct({
            audio: Schema.optional(Schema.Boolean),
            audio_speech: Schema.optional(Schema.Boolean),
            audio_transcription: Schema.optional(Schema.Boolean),
            audio_transcription_realtime: Schema.optional(Schema.Boolean),
          }),
        ),
      ),
    }),
  ),
});

const validId = Schema.is(MistralModelId);
export function mistralChoices({ data }: typeof MistralCatalog.Type): MistralSpeechModels {
  const choices = new Map<string, string>();
  for (const { id, name, audio_transcription_capabilities: audio, capabilities } of data) {
    if (!validId(id)) continue;
    const label = name?.trim() || id;
    if (audio ? audio.modes.includes("offline") : capabilities?.audio_transcription)
      choices.set(id, label);
    if (audio ? audio.modes.includes("realtime") : capabilities?.audio_transcription_realtime)
      choices.set("realtime:" + id, /realtime/i.test(label) ? label : label + " · Realtime");
  }
  return { models: Array.from(choices, ([id, name]) => ({ id, name })) };
}

export const MistralVoiceCatalog = Schema.Struct({
  data: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      name: Schema.String,
      slug: Schema.optional(Schema.NullOr(Schema.String)),
      type: Schema.String,
      languages: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
    }),
  ),
  next_page_token: Schema.optional(Schema.NullOr(Schema.String)),
});
export type MistralVoiceCatalog = typeof MistralVoiceCatalog.Type;

export type MistralSynthesisCatalog = {
  readonly models: ReadonlyArray<{
    readonly id: string;
    readonly name: string;
    readonly responseFormats: ReadonlyArray<string>;
  }>;
  readonly voices: ReadonlyArray<{
    readonly id: string;
    readonly name: string;
    readonly languages: ReadonlyArray<string>;
  }>;
};

/** Offline speech models from the same public model catalog, never the transcription fallback. */
export function mistralSynthesisChoices({ data }: typeof MistralCatalog.Type) {
  const models: {
    id: string;
    name: string;
    responseFormats: ReadonlyArray<string>;
  }[] = [];
  for (const { id, name, audio_speech_capabilities: speech, capabilities } of data) {
    if (!validId(id)) continue;
    if (
      speech
        ? !speech.modes.includes("offline")
        : !(capabilities?.audio_speech || capabilities?.audio)
    )
      continue;
    models.push({
      id,
      name: name?.trim() || id,
      responseFormats: speech?.response_formats ?? ["mp3"],
    });
  }
  return models;
}

// Mistral can infer Urdu and Luxembourgish but rejects them as explicit speech languages.
// https://docs.mistral.ai/studio/audio/specs-and-limits/languages
const forceableSpeechLanguages = new Set(
  "ar bg yue ca zh hr cs da nl en fil fi fr de el hi hu is id it ja ko lv no pl pt ro ru sk sl es sv ta th tr uk vi".split(
    " ",
  ),
);

export function mistralSpeechLanguage(intent: string): string | undefined {
  if (intent === "auto") return undefined;
  const base = intent.trim().split("-")[0]?.toLowerCase() ?? "";
  return forceableSpeechLanguages.has(base) ? base : undefined;
}

// Voice ids are opaque API identifiers, not model ids. In particular, custom workspace ids do not
// have to follow MistralModelId's grammar. JSON encoding keeps them in the body, not a URL path.
const validVoiceId = (id: string) =>
  id.trim().length > 0 && id.length <= 160 && !/[\u0000-\u001f\u007f]/.test(id);

/** A preset uses its public slug; a saved workspace voice uses the id returned by the API. */
export function mistralVoiceChoices({ data }: MistralVoiceCatalog) {
  return data.flatMap((voice) => {
    const id = voice.type === "preset" ? voice.slug?.trim() || voice.id : voice.id;
    if (!validVoiceId(id)) return [];
    const languages = [
      ...new Set(
        (voice.languages ?? []).flatMap((language) => {
          const code = mistralSpeechLanguage(language);
          return code ? [code] : [];
        }),
      ),
    ];
    return [{ id, name: voice.name.trim() || id, languages }];
  });
}

const failure = () => new CloudSpeechError({ provider: "mistral", reason: "unavailable" });
const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decode = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      type: Schema.String,
      text: Schema.optional(Schema.String),
    }),
  ),
);

export const openMistralStream = Effect.fn("CloudSpeech.openMistralStream")(function* (
  key: string,
  model: string,
  options: SpeechTranscriptionOptions,
  partialText: boolean,
  connect: (
    url: string,
    headers: Record<string, string>,
  ) => Socket.WebSocketLike & { readonly bufferedAmount: number } = (url, headers) =>
    new WebSocket(url, { headers }),
) {
  const language = effectiveSpeechLanguage(
    cloudSpeechLanguagesFor("mistral"),
    options.speechLanguage,
  );
  const terms = speechRecognitionWords(
    options.speechHints,
    options.speechCustomWords.map(({ term }) => term),
  );
  const events = yield* Queue.bounded<ProviderVoiceTranscriptionEvent>(256);
  const ready = Promise.withResolvers<void>();
  const final = Promise.withResolvers<string>();
  void final.promise.catch(() => {});
  void ready.promise.catch(() => {});
  let failed = false;
  let revision = 0;
  let transcript = "";
  let sent = 0;
  let ending = false;
  let done = false;
  const socket = yield* Effect.acquireRelease(
    Effect.try({
      try: () =>
        connect(
          "wss://api.mistral.ai/v1/audio/transcriptions/realtime?model=" +
            encodeURIComponent(model),
          { Authorization: "Bearer " + key },
        ),
      catch: failure,
    }),
    (ws) => Effect.sync(() => ws.close()),
  );
  const reject = () => {
    if (failed || done) return;
    failed = true;
    Queue.offerUnsafe(events, { type: "error", message: failure().message });
    ready.reject(failure());
    final.reject(failure());
  };
  socket.addEventListener("error", reject);
  socket.addEventListener("close", reject);
  socket.addEventListener("message", ({ data }) => {
    try {
      const event = decode(data);
      switch (event.type) {
        case "session.created":
          socket.send(
            JSON.stringify({
              type: "session.update",
              session: {
                audio_format: { encoding: "pcm_s16le", sample_rate: 16000 },
                ...(language === "auto" ? {} : { language }),
                ...(terms.length ? { context_bias: terms } : {}),
              },
            }),
          );
          break;
        case "session.updated":
          ready.resolve();
          break;
        case "transcription.text.delta":
          transcript += event.text ?? "";
          if (transcript.length > 500000) return reject();
          if (
            partialText &&
            event.text &&
            !Queue.offerUnsafe(events, { type: "delta", text: event.text })
          )
            reject();
          break;
        case "transcription.done":
          if (!ending) return reject();
          done = true;
          final.resolve(event.text ?? transcript);
          break;
        case "error":
          reject();
          break;
      }
    } catch {
      reject();
    }
  });
  const wait = <A>(promise: Promise<A>, duration: "15 seconds" | "2 minutes") =>
    Effect.tryPromise({ try: () => promise, catch: failure }).pipe(
      Effect.timeoutOrElse({ duration, orElse: () => Effect.fail(failure()) }),
    );
  yield* wait(ready.promise, "15 seconds");
  const send = (payload: object) =>
    Effect.try({
      try: () => {
        if (failed || socket.readyState !== WebSocket.OPEN || socket.bufferedAmount > 512000)
          throw failure();
        socket.send(encode(payload));
      },
      catch: failure,
    });
  return {
    events: Stream.fromQueue(events),
    feed: Effect.fn("Mistral.feed")(function* (pcm: Uint8Array) {
      sent += pcm.length;
      if (!pcm.length || pcm.length % 2 || sent > 32000 * 3600) return yield* failure();
      yield* send({ type: "input_audio.append", audio: Buffer.from(pcm).toString("base64") });
      return { revision: ++revision, text: null };
    }),
    finish: Effect.gen(function* () {
      ending = true;
      yield* send({ type: "input_audio.end" });
      const text = applySpeechAliases(
        yield* wait(final.promise, "2 minutes"),
        options.speechCustomWords,
      );
      return (
        options.speechRemoveFillerWords
          ? removeSpeechFillerWords(text, language, options.speechCorrectionWord)
          : text
      ).trim();
    }),
  };
});
