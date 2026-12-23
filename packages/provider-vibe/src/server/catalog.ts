import type { ServerProviderSlashCommand } from "@t3tools/contracts/server";
import { IDLE_COMPACTION_TEXT, parseGoalCommand } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";

import {
  COMPACT_SLASH_COMMAND,
  resolveProviderProbeTimeoutMs,
} from "@t3tools/provider-core/server/snapshotProbe";
import {
  isClearComposerCommand,
  isForkComposerCommand,
  parseSideChatCommand,
} from "@t3tools/shared/composerTrigger";
import { isUsageLimitsCommand } from "@t3tools/shared/usageLimits";
import type { SkillSummary, VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import * as VibeError from "@t3tools/vibe-app-server/errors";

import type { VibeSettings } from "../settings.ts";
import { withVibeAppServerClient } from "./appServerSupport.ts";

export const VIBE_BUILTIN_COMMANDS = [
  COMPACT_SLASH_COMMAND,
  {
    name: "goal",
    description: "Set a goal for Vibe to work toward",
    input: { hint: "Objective, or pause, resume, clear" },
  },
] as const satisfies ReadonlyArray<ServerProviderSlashCommand>;

const CATALOG_DISCOVERY_TIMEOUT_MS = 30_000;

/**
 * Names a pick must not use: T3 intercepts these messages itself and Vibe's
 * /loop prompt skips skill resolution, so the pick would never invoke the
 * skill. Derived from the canonical parsers, case-insensitively; namespaced
 * names like vibe:compact collide with nothing and stay advertised.
 */
const isReservedCommandName = (rawName: string): boolean => {
  const text = `/${rawName.trim().toLowerCase()}`;
  return (
    isClearComposerCommand(text) ||
    isForkComposerCommand(text) ||
    parseSideChatCommand(text) !== null ||
    isUsageLimitsCommand(text) ||
    text === IDLE_COMPACTION_TEXT ||
    parseGoalCommand({ text }) !== null ||
    text.split(/\s+/u)[0] === "/loop"
  );
};

/**
 * User-invocable skills map to slash commands: T3 inserts `/name ` on a pick and
 * Vibe's turn/start resolves a leading `/name` natively. Not ServerProviderSkill —
 * skills/list never returns a `path` and `$name` picks stay literal text, and
 * commands/list builtins are data only, so neither is advertised.
 */
export function vibeSlashCommandsFromSkills(
  skills: ReadonlyArray<SkillSummary>,
): ReadonlyArray<ServerProviderSlashCommand> {
  const commands: ServerProviderSlashCommand[] = [...VIBE_BUILTIN_COMMANDS];
  const seen = new Set<string>();
  for (const skill of skills) {
    // Vibe's invocation resolver skips disabled and agent-only skills; offering
    // them as commands would advertise picks that invoke nothing.
    if (skill.enabled === false || skill.userInvocable === false) continue;
    const name = skill.name.trim();
    if (name.length === 0) continue;
    const key = name.toLowerCase();
    if (seen.has(key) || isReservedCommandName(name)) continue;
    seen.add(key);
    const description = skill.description?.trim();
    commands.push({ name, ...(description ? { description } : {}) });
  }
  return commands;
}

/** Reads one cwd's catalog through an already-connected client. */
export const readVibeWorkspaceSlashCommands = (
  client: Pick<VibeAppServerClient, "skillsList">,
  cwd: string,
): Effect.Effect<ReadonlyArray<ServerProviderSlashCommand>, VibeError.VibeAppServerError> =>
  client.skillsList({ cwd, trustWorkspace: false }).pipe(Effect.map(vibeSlashCommandsFromSkills));

/**
 * Discovers a cwd's catalog with a scoped, passive client: no session, no MCP
 * servers, no connectors, bounded by the probe timeout. Failures propagate so
 * a scan keeps its previous catalog instead of replacing it with an empty one.
 */
export const discoverVibeWorkspaceSlashCommands = Effect.fn(
  "VibeCatalog.discoverWorkspaceSlashCommands",
)(function* (settings: VibeSettings, environment: NodeJS.ProcessEnv, cwd: string) {
  const timeoutMs = resolveProviderProbeTimeoutMs(
    "vibe",
    CATALOG_DISCOVERY_TIMEOUT_MS,
    environment,
  );
  return yield* Effect.scoped(
    withVibeAppServerClient(
      {
        settings,
        cwd,
        environment: {
          ...environment,
          VIBE_ENABLE_MCP: "false",
          VIBE_ENABLE_CONNECTORS: "false",
        },
        clientName: "t3-code-catalog-probe",
      },
      (client) => readVibeWorkspaceSlashCommands(client, cwd),
    ),
  ).pipe(
    Effect.timeoutOrElse({
      duration: timeoutMs,
      orElse: () =>
        Effect.fail(
          new VibeError.VibeAppServerProtocolError({
            detail: `Vibe app server timed out listing workspace skills after ${timeoutMs}ms.`,
          }),
        ),
    }),
  );
});
