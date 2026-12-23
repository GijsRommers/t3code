import {
  ProviderVoiceTranscriptionError,
  type ProviderVoiceTranscription,
  type ProviderVoiceTranscriptionEvent,
} from "@t3tools/provider-core/server/voiceTranscription";
import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as Effect from "effect/Effect";
import * as RcRef from "effect/RcRef";
import * as Semaphore from "effect/Semaphore";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { VibeSettings } from "../settings.ts";
import { spawnVibeAppServer } from "./appServerSupport.ts";

const isVoiceError = Schema.is(ProviderVoiceTranscriptionError);
const decodeDelta = Schema.decodeUnknownEffect(VibeAppServer.VoiceTranscriptionDelta);

const voiceError = (detail: string, cause?: unknown) =>
  new ProviderVoiceTranscriptionError({ detail, ...(cause === undefined ? {} : { cause }) });

const mapVoiceError = (cause: unknown) =>
  isVoiceError(cause)
    ? cause
    : voiceError("Vibe dictation failed. Check the Vibe app server and try again.", cause);

export const makeVibeVoiceTranscription = Effect.fn("VibeVoiceTranscription.make")(
  function* (input: {
    readonly cwd: string;
    readonly settings: VibeSettings;
    readonly environment: NodeJS.ProcessEnv;
    readonly spawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  }) {
    const { cwd } = input;
    const worker = yield* RcRef.make({
      idleTimeToLive: "1 minute",
      acquire: Effect.gen(function* () {
        const { client } = yield* spawnVibeAppServer({
          settings: input.settings,
          cwd,
          environment: {
            ...input.environment,
            VIBE_ENABLE_MCP: "false",
            VIBE_ENABLE_CONNECTORS: "false",
          },
          clientName: "t3-code-dictation",
          capabilities: { callbackKinds: [] },
        }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, input.spawner));
        const started = yield* client.sessionStart({
          kind: "ephemeral",
          agentConfig: {
            cwd,
            headless: true,
            agent: "ask",
            autoApprove: false,
            disabledTools: ["*"],
            trustWorkspace: false,
          },
          sessionOnly: true,
        });
        const sessionId = started.state.session.id;
        const terminated = yield* client.awaitTermination.pipe(Effect.ignore, Effect.forkScoped);
        return { client, sessionId, terminated };
      }),
    });
    // Vibe's microphone and delta notifications are process-wide, without recording IDs.
    const microphone = yield* Semaphore.make(1);
    const start = Effect.fn("VibeVoiceTranscription.start")(
      function* ({ language }: Parameters<ProviderVoiceTranscription["start"]>[0]) {
        const acquired = yield* Effect.acquireRelease(microphone.takeIfAvailable(1), (held) =>
          held ? microphone.release(1) : Effect.void,
        );
        if (!acquired) return yield* voiceError("Vibe is already recording.");
        let current = yield* RcRef.get(worker);
        if (current.terminated.pollUnsafe()) {
          yield* RcRef.invalidate(worker);
          current = yield* RcRef.get(worker);
        }
        const { client, sessionId } = current;
        let finished = false;
        yield* Effect.addFinalizer(() =>
          Effect.gen(function* () {
            yield* client.handleUnknownServerNotification(() => Effect.void);
            if (finished) return;
            // Never reuse a cancelled stream: late deltas could reach the next draft.
            yield* RcRef.invalidate(worker);
            yield* client
              .voiceTranscribeCancel({ sessionId })
              .pipe(Effect.timeoutOption("1 second"), Effect.ignore);
          }),
        );
        const events = yield* Queue.unbounded<ProviderVoiceTranscriptionEvent>();
        yield* Effect.addFinalizer(() => Queue.shutdown(events).pipe(Effect.asVoid));
        let transcript = "";
        let failure: string | undefined;

        yield* client.handleUnknownServerNotification((method, params) => {
          if (method !== "voice/transcriptionDelta") return Effect.void;
          return decodeDelta(params).pipe(
            Effect.flatMap((delta) => {
              if (delta.error) {
                const message = delta.error;
                return Effect.sync(() => {
                  failure ??= message;
                }).pipe(
                  Effect.andThen(Queue.offer(events, { type: "error", message })),
                  Effect.asVoid,
                );
              }
              const text = delta.text ?? "";
              if (!text) return Effect.void;
              return Effect.sync(() => {
                transcript += text;
              }).pipe(Effect.andThen(Queue.offer(events, { type: "delta", text })), Effect.asVoid);
            }),
            Effect.catch(() =>
              Queue.offer(events, {
                type: "error",
                message: "Vibe sent an invalid transcription update.",
              }).pipe(Effect.asVoid),
            ),
          );
        });

        const response = yield* client.voiceTranscribeStart({ sessionId, language });
        if (!response.ok) {
          return yield* voiceError(
            response.error ||
              "Vibe could not start dictation. Check microphone access and sign-in.",
          );
        }

        yield* client.awaitTermination.pipe(
          Effect.catch(() =>
            Queue.offer(events, { type: "error", message: "Vibe stopped during dictation." }),
          ),
          Effect.forkScoped,
        );

        const stop = Effect.suspend(() => {
          if (failure) return Effect.fail(voiceError(failure));
          return client.voiceTranscribeStop({ sessionId }).pipe(
            Effect.flatMap((stopped) => {
              if (!stopped.ok) {
                return Effect.fail(voiceError(stopped.error || "Vibe could not finish dictation."));
              }
              if (failure) return Effect.fail(voiceError(failure));
              finished = true;
              return Queue.offer(events, {
                type: "finished",
                text: stopped.text || transcript,
              }).pipe(Effect.asVoid);
            }),
          );
        }).pipe(Effect.mapError(mapVoiceError));

        return { events: Stream.fromQueue(events), stop };
      },
      (effect) => effect.pipe(Effect.mapError(mapVoiceError)),
    );

    return { start } satisfies ProviderVoiceTranscription;
  },
);
