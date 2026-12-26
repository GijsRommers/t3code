import * as Effect from "effect/Effect";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { VibeSettings } from "../settings.ts";
import { spawnVibeAppServer } from "./appServerSupport.ts";

export interface VibeVoiceInput {
  readonly cwd: string;
  readonly settings: VibeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly spawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
}

/** Starts a Vibe with an ephemeral session that can only speak or listen. */
export const startVibeVoiceWorker = Effect.fn("VibeVoiceWorker.start")(function* (
  { cwd, settings, environment, spawner }: VibeVoiceInput,
  clientName: string,
) {
  const { client } = yield* spawnVibeAppServer({
    settings,
    cwd,
    environment: { ...environment, VIBE_ENABLE_MCP: "false", VIBE_ENABLE_CONNECTORS: "false" },
    clientName,
    capabilities: { callbackKinds: [] },
  }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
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
  return { client, sessionId: started.state.session.id };
});
