// oxlint-disable effecttsgo/global-timers -- imperative WebSocket callbacks own and clear their response deadline.
import type * as Socket from "effect/socket/Socket";
import { throwIfVoiceTranscriptionAborted, type VoiceTranscriber } from "./transcription.ts";
import { msg } from "gt-i18n";
import { translatableError } from "../errors/translatable.ts";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
  PROVIDER_DICTATION_LIMIT_MS,
  SPEECH_STREAM_MAX_CHUNK_BYTES,
  SpeechStreamEvent,
  type SpeechAudioEncoding,
  type SpeechStreamText,
  type SpeechTranscriptionOptions,
} from "@t3tools/contracts/speech";
import * as Schema from "effect/Schema";
import { encodeSpeechPcm16 } from "@t3tools/shared/speech";

const decodeEvent = Schema.decodeUnknownSync(Schema.fromJsonString(SpeechStreamEvent));

/** Audio stays bounded while the environment acknowledges a small send window. */
export function openSpeechStream(input: {
  readonly url: string;
  readonly options: SpeechTranscriptionOptions;
  readonly mistralModel?: string;
  /** PCM16 only when the environment's speech status advertises `supportsStreamPcm16`. */
  readonly audioEncoding?: SpeechAudioEncoding;
  /** False asks the environment to acknowledge audio without transcript text. */
  readonly partialText?: boolean;
  readonly signal: AbortSignal;
  readonly canSend: () => boolean;
  readonly onText: (text: SpeechStreamText) => void;
  readonly onError: (error: Error) => void;
  readonly createSocket?: ((url: string) => Socket.WebSocketLike) | undefined;
}) {
  throwIfVoiceTranscriptionAborted(input.signal);
  const socket: Socket.WebSocketLike = (input.createSocket ?? ((url) => new WebSocket(url)))(
    input.url,
  );
  let resolveFinal!: (text: string) => void;
  let rejectFinal!: (error: Error) => void;
  const final = new Promise<string>((resolve, reject) => {
    resolveFinal = resolve;
    rejectFinal = reject;
  });
  // A capture failure can precede stop(), when nobody is awaiting the final result yet.
  void final.catch(() => undefined);
  // Buffer raw sub-chunks and coalesce once at send time to avoid O(n^2) tail reallocations.
  let pending: Uint8Array[] = [];
  let pendingBytes = 0;
  const inFlight: number[] = [];
  let finishing = false;
  let finishSent = false;
  let closed = false;
  let isReady = false;
  let transcript = "";
  let revision = -1;
  let timer: ReturnType<typeof setTimeout>;
  const cleanup = () => {
    clearTimeout(timer);
    input.signal.removeEventListener("abort", abort);
    pending = [];
    pendingBytes = 0;
  };
  const takeChunk = (): Uint8Array<ArrayBuffer> | undefined => {
    if (pendingBytes === 0) return undefined;
    const first = pending[0]!;
    if (pending.length === 1 && first.byteLength <= SPEECH_STREAM_MAX_CHUNK_BYTES) {
      pending.length = 0;
      pendingBytes = 0;
      return first.byteOffset === 0 &&
        first.byteLength === first.buffer.byteLength &&
        first.buffer instanceof ArrayBuffer
        ? (first as Uint8Array<ArrayBuffer>)
        : first.slice();
    }
    const size = Math.min(pendingBytes, SPEECH_STREAM_MAX_CHUNK_BYTES);
    const out = new Uint8Array(size);
    let written = 0;
    while (written < size && pending.length > 0) {
      const head = pending[0]!;
      const take = Math.min(head.byteLength, size - written);
      out.set(head.subarray(0, take), written);
      written += take;
      if (take === head.byteLength) pending.shift();
      else pending[0] = head.subarray(take);
    }
    pendingBytes -= written;
    return out;
  };
  const fail = (error: Error, notify = true) => {
    if (closed) return;
    closed = true;
    cleanup();
    rejectFinal(error);
    socket.close();
    if (notify) input.onError(error);
  };
  const armTimeout = () => {
    clearTimeout(timer);
    timer = setTimeout(
      () => fail(translatableError(msg("Live transcription stopped responding."))),
      120_000,
    );
  };
  const abort = () => fail(translatableError(msg("Voice transcription was cancelled.")), false);
  const pump = () => {
    if (!isReady || closed || finishSent) return;
    if (!input.canSend()) return fail(translatableError(msg("Voice consent was revoked.")));
    while (inFlight.length < 2 && pendingBytes > 0) {
      const chunk = takeChunk()!;
      inFlight.push(chunk.byteLength);
      socket.send(chunk);
      armTimeout();
    }
    // The environment handles frames in order, so finish follows the last audio at once
    // instead of a round trip later.
    if (finishing && pendingBytes === 0) {
      finishSent = true;
      socket.send(JSON.stringify({ type: "finish" }));
      armTimeout();
    }
  };
  socket.addEventListener("open", () => {
    if (!input.canSend()) return fail(translatableError(msg("Voice consent was revoked.")));
    if (!closed)
      socket.send(
        JSON.stringify({
          ...(input.mistralModel
            ? {
                type: "mistralStart",
                model: input.mistralModel,
                partialText: input.partialText ?? true,
              }
            : { type: "start" }),
          options: input.options,
          ...(input.audioEncoding === "pcm16" ? { audioEncoding: "pcm16" } : {}),
          ...(input.partialText === false ? { partialText: false } : {}),
        }),
      );
  });
  socket.addEventListener("message", (event) => {
    if (closed) return;
    if (!input.canSend()) return fail(translatableError(msg("Voice consent was revoked.")));
    try {
      const message = decodeEvent(event.data);
      switch (message.type) {
        case "ready":
          if (isReady) throw translatableError(msg("Unexpected speech stream response."));
          isReady = true;
          clearTimeout(timer);
          pump();
          break;
        case "providerDelta":
          if (!input.mistralModel || !isReady)
            throw translatableError(msg("Unexpected speech stream response."));
          transcript += message.text;
          input.onText({ committed: transcript, tentative: "" });
          break;
        case "update":
          if (!inFlight.length || message.revision < revision)
            throw translatableError(msg("Unexpected speech stream response."));
          revision = message.revision;
          inFlight.shift();
          clearTimeout(timer);
          if (message.text) input.onText(message.text);
          pump();
          if (inFlight.length || finishSent) armTimeout();
          break;
        case "finished":
          if (!finishSent) throw translatableError(msg("Unexpected speech stream response."));
          closed = true;
          cleanup();
          resolveFinal(message.text);
          socket.close();
          break;
        case "error":
          fail(new Error(message.message));
      }
    } catch (error) {
      fail(
        error instanceof Error ? error : translatableError(msg("Invalid speech stream response.")),
      );
    }
  });
  socket.addEventListener("close", () =>
    fail(translatableError(msg("The voice connection closed. Please record again."))),
  );
  socket.addEventListener("error", () =>
    fail(translatableError(msg("Could not connect to live transcription."))),
  );
  input.signal.addEventListener("abort", abort, { once: true });
  armTimeout();
  if (input.signal.aborted) abort();
  return {
    feed: (pcm: Float32Array | Uint8Array) => {
      if (closed || finishing) return;
      const bytes =
        pcm instanceof Uint8Array
          ? pcm
          : input.mistralModel || input.audioEncoding === "pcm16"
            ? encodeSpeechPcm16(pcm)
            : new Uint8Array(pcm.buffer, pcm.byteOffset, pcm.byteLength).slice();
      if (bytes.byteLength > 0) {
        pending.push(bytes);
        pendingBytes += bytes.byteLength;
      }
      try {
        pump();
      } catch {
        fail(translatableError(msg("Could not send microphone audio.")));
      }
    },
    finish: () => {
      finishing = true;
      try {
        pump();
      } catch {
        fail(translatableError(msg("Could not finish live transcription.")));
      }
      return final;
    },
    cancel: abort,
  };
}

export function realtimeVoiceTranscriber(
  model: string,
  canSend: () => boolean,
  getUrl: (signal: AbortSignal) => Promise<string>,
  createSocket?: (url: string) => Socket.WebSocketLike,
): VoiceTranscriber {
  return {
    async prepare({ signal, onPreview, onError }) {
      const url = await getUrl(signal);
      const stream = openSpeechStream({
        url,
        signal,
        canSend,
        createSocket,
        mistralModel: model,
        options: DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
        onText: ({ committed }) => onPreview?.(committed),
        onError: (error) => onError?.(error),
      });
      return { locale: "auto", feedPcm: stream.feed, streaming: stream, transcribe: stream.finish };
    },
  };
}

/** Provider-host capture: no audio frames travel through T3, only commands and transcript events. */
export function openProviderSpeechStream(input: {
  readonly url: string;
  readonly providerInstanceId: ProviderInstanceId;
  readonly language: string;
  readonly onLimit: () => void;
  readonly signal: AbortSignal;
  readonly canSend: () => boolean;
  readonly onText: (text: SpeechStreamText) => void;
  readonly onError: (error: Error) => void;
  readonly createSocket?: (url: string) => WebSocket;
}) {
  input.signal.throwIfAborted();
  const socket = (input.createSocket ?? ((url) => new WebSocket(url)))(input.url);
  let resolveReady!: () => void;
  let rejectReady!: (error: Error) => void;
  const ready = new Promise<void>((resolve, reject) => {
    resolveReady = resolve;
    rejectReady = reject;
  });
  let resolveFinal!: (text: string) => void;
  let rejectFinal!: (error: Error) => void;
  const final = new Promise<string>((resolve, reject) => {
    resolveFinal = resolve;
    rejectFinal = reject;
  });
  // Failures can precede the controller awaiting either promise.
  void ready.catch(() => undefined);
  void final.catch(() => undefined);
  let closed = false;
  let isReady = false;
  let finishSent = false;
  let transcript = "";
  let timer: ReturnType<typeof setTimeout>;
  const cleanup = () => {
    clearTimeout(timer);
    input.signal.removeEventListener("abort", abort);
  };
  const fail = (error: Error, notify = true) => {
    if (closed) return;
    closed = true;
    cleanup();
    rejectReady(error);
    rejectFinal(error);
    socket.close();
    if (notify) input.onError(error);
  };
  const armTimeout = () => {
    clearTimeout(timer);
    timer = setTimeout(
      () => fail(translatableError(msg("Live transcription stopped responding."))),
      120_000,
    );
  };
  const abort = () => fail(translatableError(msg("Voice transcription was cancelled.")), false);
  socket.addEventListener("open", () => {
    if (closed) return;
    if (!input.canSend()) return fail(translatableError(msg("Voice consent was revoked.")));
    socket.send(
      JSON.stringify({
        type: "providerStart",
        providerInstanceId: input.providerInstanceId,
        language: input.language,
      }),
    );
  });
  socket.addEventListener("message", (event) => {
    if (closed) return;
    if (!input.canSend()) return fail(translatableError(msg("Voice consent was revoked.")));
    try {
      const message = decodeEvent(event.data);
      switch (message.type) {
        case "ready":
          if (isReady) throw translatableError(msg("Unexpected speech stream response."));
          isReady = true;
          clearTimeout(timer);
          timer = setTimeout(input.onLimit, PROVIDER_DICTATION_LIMIT_MS);
          resolveReady();
          break;
        case "update":
          throw translatableError(msg("Unexpected speech stream response."));
        case "providerDelta":
          if (!isReady) throw translatableError(msg("Unexpected speech stream response."));
          transcript += message.text;
          input.onText({ committed: transcript, tentative: "" });
          break;
        case "finished":
          if (!finishSent) throw translatableError(msg("Unexpected speech stream response."));
          closed = true;
          cleanup();
          resolveFinal(message.text);
          socket.close();
          break;
        case "error":
          fail(new Error(message.message));
      }
    } catch (error) {
      fail(
        error instanceof Error ? error : translatableError(msg("Invalid speech stream response.")),
      );
    }
  });
  socket.addEventListener("close", () =>
    fail(translatableError(msg("The voice connection closed. Please record again."))),
  );
  socket.addEventListener("error", () =>
    fail(translatableError(msg("Could not connect to live transcription."))),
  );
  input.signal.addEventListener("abort", abort, { once: true });
  armTimeout();
  if (input.signal.aborted) abort();
  return {
    ready,
    finish: () => {
      const pending = (async () => {
        if (!isReady && !closed) await ready;
        if (closed) return final;
        if (!finishSent) {
          finishSent = true;
          try {
            socket.send(JSON.stringify({ type: "providerFinish" }));
            armTimeout();
          } catch {
            fail(translatableError(msg("Could not finish live transcription.")));
          }
        }
        return final;
      })();
      // Stop can fail before the controller reaches its await; keep that rejection handled.
      void pending.catch(() => undefined);
      return pending;
    },
    cancel: abort,
  };
}
