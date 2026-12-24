import { mistralIssueMessage } from "@t3tools/contracts/speech";
import { mistralIssue } from "@t3tools/shared/mistral";
import {
  ProviderVoiceTranscriptionError,
  type ProviderVoiceTranscription,
  type ProviderVoiceTranscriptionEvent,
} from "@t3tools/provider-core/server/voiceTranscription";
import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import { VibeAppServerRequestError } from "@t3tools/vibe-app-server/errors";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as RcRef from "effect/RcRef";
import * as Semaphore from "effect/Semaphore";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { VibeSettings } from "../settings.ts";
import { spawnVibeAppServer } from "./appServerSupport.ts";
import { exhaustedVibeAllowance, accountViewToUsageLimits } from "./usageLimits.ts";
import { asRecord } from "./record.ts";

const isRequestError = Schema.is(VibeAppServerRequestError);
const isVoiceError = Schema.is(ProviderVoiceTranscriptionError);
const decodeDelta = Schema.decodeUnknownEffect(VibeAppServer.VoiceTranscriptionDelta);

const voiceError = (detail: string, cause?: unknown) =>
  new ProviderVoiceTranscriptionError({ detail, ...(cause === undefined ? {} : { cause }) });

const allowanceMessage =
  "Vibe dictation is unavailable because the usage limit was reached. Check Vibe usage or switch dictation providers in Settings → Voice.";
const throttleMessage = "Vibe dictation is rate limited. Try again shortly.";

const allowanceText =
  /\b(?:(?:usage|quota|spending|budget)[ _-]limit|(?:quota|credits?|budget|allowance)[ _-](?:exceeded|exhausted|depleted|reached)|insufficient[ _-](?:credits?|balance|funds|quota)|exceeded (?:your |the )?(?:monthly )?quota|payment required|billing blocked)/i;
const throttleText = /\b(?:rate[ _-]limit(?:ed|ing|s)?|too many requests|throttl(?:ed|ing))\b/i;

function dictationLimit(message: string) {
  if (allowanceText.test(message)) return allowanceMessage;
  const httpStatus =
    /\b(?:http(?:\/\d(?:\.\d)?)?(?:\s+(?:error|status|response))?|status(?:\s+code)?)\s*[:=]?\s*(402|429)\b/i.exec(
      message,
    )?.[1];
  if (httpStatus === "402") return allowanceMessage;
  if (httpStatus === "429" || throttleText.test(message)) return throttleMessage;
  return undefined;
}

function dictationLimitFromCode(code: string) {
  const normalized = code.trim().toLowerCase();
  if (normalized === "402" || normalized === "usage_limit") return allowanceMessage;
  if (normalized === "429" || normalized === "rate_limit") return throttleMessage;
  const issue = mistralIssue(undefined, normalized);
  if (issue === "throttle") return throttleMessage;
  if (issue === "vibe" || issue === "quota") return allowanceMessage;
  if (issue) return mistralIssueMessage(issue);
  if (normalized === "billing_error") return mistralIssueMessage("billing");
  return dictationLimit(normalized);
}

const mapVoiceError = (cause: unknown) => {
  if (isVoiceError(cause)) return cause;
  if (isRequestError(cause)) {
    const message = asRecord(cause.cause)?.["message"];
    const limit =
      dictationLimitFromCode(cause.code) ??
      (typeof message === "string" ? dictationLimit(message) : undefined);
    if (limit) return voiceError(limit, cause);
  }
  return voiceError("Vibe dictation failed. Check the Vibe app server and try again.", cause);
};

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
        // A realtime connection can close without a billing error. Read the allowance only on
        // failure, outside the JSON-RPC notification handler that also delivers account/read.
        const allowanceFailure = yield* Effect.cached(
          client.accountRead(sessionId).pipe(
            Effect.zipWith(DateTime.now, (account, now) => {
              const limits = accountViewToUsageLimits(account, DateTime.formatIso(now));
              const nowMs = DateTime.toEpochMillis(now);
              const allowance = exhaustedVibeAllowance(limits, nowMs);
              if (!allowance) return undefined;
              const reset = allowance.resetAt;
              return reset
                ? `Vibe dictation has reached its usage limit. Resets ${DateTime.toDateUtc(DateTime.makeUnsafe(reset)).toUTCString()}.`
                : allowanceMessage;
            }),
            Effect.timeout("2 seconds"),
            Effect.orElseSucceed(() => undefined),
          ),
        );
        const explain = (message: string) => {
          const limit = dictationLimit(message);
          if (!limit && !/connection closed|websocket|http 403/i.test(message))
            return Effect.succeed(message);
          return allowanceFailure.pipe(Effect.map((notice) => notice ?? limit ?? message));
        };
        const explainError = (error: unknown) => {
          const mapped = mapVoiceError(error);
          return explain(mapped.detail).pipe(
            Effect.flatMap((detail) =>
              Effect.fail(detail === mapped.detail ? mapped : voiceError(detail)),
            ),
          );
        };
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

        const response = yield* client
          .voiceTranscribeStart({ sessionId, language })
          .pipe(Effect.catch(explainError));
        if (!response.ok) {
          return yield* explainError(
            voiceError(
              response.error ||
                "Vibe could not start dictation. Check microphone access and sign-in.",
            ),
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
        }).pipe(Effect.catch(explainError));

        return {
          events: Stream.fromQueue(events).pipe(
            Stream.mapEffect((event): Effect.Effect<ProviderVoiceTranscriptionEvent> =>
              event.type === "error"
                ? explain(event.message).pipe(Effect.map((message) => ({ ...event, message })))
                : Effect.succeed(event),
            ),
          ),
          stop,
        };
      },
      (effect) => effect.pipe(Effect.mapError(mapVoiceError)),
    );

    return { start } satisfies ProviderVoiceTranscription;
  },
);
