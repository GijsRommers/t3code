import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import type * as Stream from "effect/Stream";

export class ProviderVoiceNarrationError extends Schema.TaggedError<ProviderVoiceNarrationError>()(
  "ProviderVoiceNarrationError",
  {
    reason: Schema.Literals([
      "missing-key",
      "key-changed",
      "unreadable-key",
      "rejected-key",
      "rate-limit",
      "model-unavailable",
      "unavailable",
    ]),
    detail: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export type ProviderVoiceNarrationModel = {
  readonly alias: string;
  readonly name: string;
  readonly provider: string;
  readonly providerName: string;
  readonly voice: string;
  readonly responseFormat: string;
};

export type ProviderVoiceNarrationCatalog = {
  readonly activeModel: string;
  readonly models: ReadonlyArray<ProviderVoiceNarrationModel>;
};

export type ProviderVoiceNarrationEvent =
  | { readonly type: "prep" }
  | { readonly type: "done" }
  | { readonly type: "error"; readonly message: string };

export interface ProviderVoiceNarrationStream {
  /** Lifecycle notifications from the host. No audio payload exists in the public Vibe RPC. */
  readonly events: Stream.Stream<ProviderVoiceNarrationEvent, ProviderVoiceNarrationError>;
  readonly cancel: Effect.Effect<void, ProviderVoiceNarrationError>;
}

export interface ProviderVoiceNarration {
  /** Oldest host version whose public RPC and config projection this adapter verified. */
  readonly minimumVersion?: string | undefined;
  /** Reads the provider host's effective public config, with credentials redacted by Vibe. */
  readonly catalog: (input: {
    readonly cwd: string;
  }) => Effect.Effect<ProviderVoiceNarrationCatalog, ProviderVoiceNarrationError, Scope.Scope>;
  /** Starts host playback in an isolated ephemeral session, never in the user's global config. */
  readonly start: (input: {
    readonly cwd: string;
    readonly text: string;
    readonly userMessage?: string | undefined;
    readonly model?: string | undefined;
    readonly voice?: string | undefined;
  }) => Effect.Effect<ProviderVoiceNarrationStream, ProviderVoiceNarrationError, Scope.Scope>;
}
