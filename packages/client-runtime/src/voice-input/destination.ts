import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { VoiceTranscriptionDestination } from "@t3tools/contracts/settings";
import {
  type CloudSpeechProvider,
  DEFAULT_MISTRAL_TRANSCRIPTION_MODEL,
  MISTRAL_TRANSCRIPTION_MODELS,
  type MistralSpeechModels,
  isMistralTranscriptionModel,
} from "@t3tools/contracts/speech";
import * as Schema from "effect/Schema";

type CloudDestination = Extract<VoiceTranscriptionDestination, { kind: "cloud" }>;

export function cloudVoiceDestination(
  environmentId: EnvironmentId,
  provider: CloudSpeechProvider,
  model?: string,
): CloudDestination | null {
  if (provider === "openrouter")
    return model ? { kind: "cloud", environmentId, provider, model } : null;
  if (provider === "mistral") {
    const selected = model ?? DEFAULT_MISTRAL_TRANSCRIPTION_MODEL;
    return isMistralTranscriptionModel(selected)
      ? { kind: "cloud", environmentId, provider, model: selected }
      : null;
  }
  return { kind: "cloud", environmentId, provider };
}

export function mistralRealtimeModel(model: string | undefined) {
  return model?.startsWith("realtime:") ? model.slice("realtime:".length) : undefined;
}

export function mistralModelChoices(
  catalog: MistralSpeechModels | null | undefined,
  model?: string,
) {
  const selected = model ?? DEFAULT_MISTRAL_TRANSCRIPTION_MODEL;
  const models = catalog?.models ?? MISTRAL_TRANSCRIPTION_MODELS;
  const unavailable = !models.some((entry) => entry.id === selected);
  return {
    selected,
    models,
    unavailable: unavailable ? (mistralRealtimeModel(selected) ?? selected) : null,
  };
}

export function cloudVoiceModel(cloud: CloudDestination | undefined) {
  if (cloud?.provider === "mistral") return cloud.model ?? DEFAULT_MISTRAL_TRANSCRIPTION_MODEL;
  return cloud?.provider === "openrouter" ? cloud.model : undefined;
}

/** Where this device's microphone audio may go: the consent grant every web client stores. */
export const VOICE_AUDIO_GRANT_STORAGE_KEY = "t3code:voice-audio-grant:v1";

/** A pending cloud choice counts once this key, for its grant id, holds `true`. */
export const voiceAudioGrantSavedKey = (id: string) =>
  `${VOICE_AUDIO_GRANT_STORAGE_KEY}:saved:${id}`;

/** A provider-host microphone on this client’s machine; offered only by local web/desktop clients. */
export const ProviderAudioDestination = Schema.Struct({
  kind: Schema.Literal("provider"),
  environmentId: EnvironmentId,
  providerInstanceId: ProviderInstanceId,
});

// Device-local destinations stay out of the mobile/shared destination contract.
export const AudioDestination = Schema.Union([
  VoiceTranscriptionDestination,
  ProviderAudioDestination,
  Schema.Struct({ kind: Schema.Literal("device") }),
]);
export type AudioDestination = typeof AudioDestination.Type;

export const AudioGrant = Schema.Struct({ id: Schema.String, destination: AudioDestination });
export type AudioGrant = typeof AudioGrant.Type;

/** Null until a destination is chosen; "off" once voice input was switched off. */
export const SavedAudioChoice = Schema.Union([Schema.NullOr(AudioGrant), Schema.Literal("off")]);
export type SavedAudioChoice = typeof SavedAudioChoice.Type;

/** A cloud choice waits as `pending` until its key is saved; `previous` applies meanwhile. */
export const AudioChoice = Schema.Union([
  SavedAudioChoice,
  Schema.Struct({ pending: AudioGrant, previous: SavedAudioChoice }),
]);
export type AudioChoice = typeof AudioChoice.Type;

export const pendingAudioGrant = (choice: AudioChoice): AudioGrant | null =>
  choice && choice !== "off" && "pending" in choice ? choice.pending : null;

/**
 * The choice in effect, given the pending grant's saved marker: `null` when it is confirmed
 * missing, `undefined` when it could not be read.
 */
export function activeAudioChoice(
  choice: AudioChoice,
  marker: string | null | undefined,
): SavedAudioChoice {
  if (!choice || choice === "off" || !("pending" in choice)) return choice;
  // Only a confirmed missing marker means the previous grant still applies.
  if (marker === null) return choice.previous;
  return marker === "true" ? choice.pending : "off";
}
