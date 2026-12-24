import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { TextGenerationError } from "@t3tools/contracts/git";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import type { VibeSettings } from "../settings.ts";

import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { TERMINAL_TURN_STATUSES, type VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import {
  confirmVibeReadOnly,
  isUntrustedVibeFolder,
  VIBE_REVIEW_TOOLS,
  readVibeImageAttachments,
  resolveVibeModelId,
  withVibeAppServerClient,
} from "./appServerSupport.ts";
import { asRecord, entryText } from "./record.ts";
import { readVibeReviewChange } from "./reviewChange.ts";

const VIBE_TEXT_GEN_TIMEOUT_MS = 180_000;

const isTextGenerationError = Schema.is(TextGenerationError);

const waitForTurnTerminal = Effect.fn("VibeTextGeneration.waitForTurnTerminal")(function* (
  client: VibeAppServerClient,
  sessionId: string,
  turnId: string,
) {
  while (true) {
    const { state } = yield* client.sessionRead({ sessionId, history: null, turns: { limit: 1 } });
    const turn = state.turns?.at(-1);
    if (turn?.id === turnId && TERMINAL_TURN_STATUSES.some((status) => status === turn.status))
      return turn;
    yield* Effect.sleep("500 millis");
  }
});

export const makeVibeTextGeneration = Effect.fn("makeVibeTextGeneration")(function* (
  settings: VibeSettings,
  environment: NodeJS.ProcessEnv,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;
  const host = yield* ProviderHost.ProviderHost;

  const runVibeJson: TextGenerationOperations.Runner = Effect.fn("VibeTextGeneration.runVibeJson")(
    function* (request) {
      const { operation, cwd, prompt, modelSelection, investigate } = request;
      const images = yield* readVibeImageAttachments(
        request.attachments ?? [],
        host.resolveAttachmentPath,
      ).pipe(Effect.provideService(FileSystem.FileSystem, fileSystem));
      const change = investigate
        ? yield* readVibeReviewChange(cwd, investigate.baseCommit).pipe(
            Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
            Effect.mapError(
              (cause) =>
                new TextGenerationError({
                  operation,
                  detail: "Could not read the pull request's changes.",
                  cause,
                }),
            ),
          )
        : "";
      const output = yield* withVibeAppServerClient(
        {
          settings,
          cwd: investigate?.projectCwd ?? cwd,
          environment: {
            ...environment,
            VIBE_ENABLE_MCP: "false",
            VIBE_ENABLE_CONNECTORS: "false",
          },
          clientName: "t3-code-vibe-text",
        },
        (client) =>
          Effect.gen(function* () {
            const reasoningEffort = getModelSelectionStringOptionValue(modelSelection, "thinking");
            // Vibe trusts everything below a trusted folder, whatever trustWorkspace says, and would
            // then run the hooks the pull request itself brings.
            if (investigate && !(yield* isUntrustedVibeFolder(client, cwd))) {
              return yield* new TextGenerationError({
                operation,
                detail:
                  "Vibe trusts the folder T3 checks pull requests out in, so it could run the pull request's own hooks. Remove that trust in Vibe, or choose another review guide model.",
              });
            }
            const started = yield* client.sessionStart({
              kind: "ephemeral",
              agentConfig: {
                cwd,
                headless: true,
                agent: "ask",
                autoApprove: false,
                ...(investigate ? { enabledTools: VIBE_REVIEW_TOOLS } : { disabledTools: ["*"] }),
                trustWorkspace: false,
              },
              model: resolveVibeModelId(modelSelection.model),
              ...(reasoningEffort === undefined ? {} : { reasoningEffort }),
              sessionOnly: true,
            });
            const sessionId = started.state.session.id;
            yield* Effect.addFinalizer(() =>
              client
                .sessionDelete(sessionId)
                .pipe(Effect.interruptible, Effect.timeoutOption("2 seconds"), Effect.ignore),
            );
            if (
              investigate &&
              !(yield* confirmVibeReadOnly(client, sessionId, VIBE_REVIEW_TOOLS))
            ) {
              return yield* TextGenerationOperations.investigationUnsupported(operation, "Vibe");
            }
            const { turn } = yield* client.turnStart({
              sessionId,
              message: [{ type: "text", text: prompt + change }, ...images],
            });
            const terminalTurn = yield* waitForTurnTerminal(client, sessionId, turn.id);
            if (terminalTurn.status !== "completed") {
              return yield* new TextGenerationError({
                operation,
                detail: "Vibe did not complete the text generation turn.",
                cause: terminalTurn.error,
              });
            }
            const history = yield* client.sessionHistoryList({ sessionId, limit: 100 });
            // Only assistant messages are replies; the user's prompt must never be parsed as output.
            const reply = history.items
              .map(asRecord)
              .filter(
                (entry) =>
                  entry?.["type"] === "message" &&
                  entry["role"] === "assistant" &&
                  entry["turnId"] === turn.id,
              )
              .map((entry) => entryText(entry).trim())
              .findLast((text) => text.length > 0);
            return reply ?? "";
          }).pipe(Effect.scoped),
      ).pipe(
        // Scope the client so the app-server process is killed when the request ends.
        Effect.scoped,
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.timeoutOrElse({
          duration: investigate?.timeoutMs ?? VIBE_TEXT_GEN_TIMEOUT_MS,
          orElse: () =>
            Effect.fail(new TextGenerationError({ operation, detail: "Vibe request timed out." })),
        }),
        Effect.mapError((cause) =>
          isTextGenerationError(cause)
            ? cause
            : new TextGenerationError({
                operation,
                detail: "Vibe app server request failed.",
                cause,
              }),
        ),
      );

      if (!output) {
        return yield* new TextGenerationError({
          operation,
          detail: "Vibe returned empty output.",
        });
      }
      return yield* TextGenerationOperations.decodeJsonReply(request, "Vibe", output);
    },
    (effect, request) => {
      const { operation } = request;
      return effect.pipe(
        Effect.mapError((cause) =>
          isTextGenerationError(cause)
            ? cause
            : new TextGenerationError({
                operation,
                detail: "Vibe text generation failed.",
                cause,
              }),
        ),
      );
    },
  );

  return TextGenerationOperations.fromRunner("VibeTextGeneration", runVibeJson);
});
