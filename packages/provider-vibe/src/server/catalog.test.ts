import { describe, expect, it } from "@effect/vitest";

import * as Effect from "effect/Effect";

import { COMPACT_SLASH_COMMAND } from "@t3tools/provider-core/server/snapshotProbe";
import type { SkillSummary } from "@t3tools/vibe-app-server/client";
import { VibeAppServerRequestError } from "@t3tools/vibe-app-server/errors";

import { readVibeWorkspaceSlashCommands, vibeSlashCommandsFromSkills } from "./catalog.ts";

const skill = (input: Partial<SkillSummary> & { name: string }): SkillSummary => input;

describe("vibeSlashCommandsFromSkills", () => {
  it("keeps T3's compact first and maps user-invocable skills to native slash commands", () => {
    const commands = vibeSlashCommandsFromSkills([
      skill({
        name: "demo-skill",
        description: "A demo skill",
        userInvocable: true,
        enabled: true,
      }),
      skill({ name: "vibe:worktree", description: "  Worktree help  ", userInvocable: true }),
    ]);
    expect(commands).toEqual([
      COMPACT_SLASH_COMMAND,
      { name: "demo-skill", description: "A demo skill" },
      { name: "vibe:worktree", description: "Worktree help" },
    ]);
  });

  it("skips disabled, agent-only, empty-named and duplicate skills", () => {
    const commands = vibeSlashCommandsFromSkills([
      skill({ name: "disabled", enabled: false }),
      skill({ name: "agent-only", userInvocable: false }),
      skill({ name: "   " }),
      skill({ name: "demo", description: "first" }),
      skill({ name: "Demo", description: "second" }),
      skill({ name: "compact" }),
      skill({ name: "Compact" }),
    ]);
    expect(commands).toEqual([COMPACT_SLASH_COMMAND, { name: "demo", description: "first" }]);
  });

  it("treats absent enabled and userInvocable as the protocol defaults", () => {
    expect(vibeSlashCommandsFromSkills([skill({ name: "demo" })])).toEqual([
      COMPACT_SLASH_COMMAND,
      { name: "demo" },
    ]);
  });

  it("omits empty descriptions", () => {
    expect(
      vibeSlashCommandsFromSkills([
        skill({ name: "demo", description: "   " }),
        skill({ name: "other", description: "" }),
      ]),
    ).toEqual([COMPACT_SLASH_COMMAND, { name: "demo" }, { name: "other" }]);
  });
});

describe("readVibeWorkspaceSlashCommands", () => {
  it.effect("lists with the cwd and without workspace trust", () =>
    Effect.gen(function* () {
      const seen: Array<unknown> = [];
      const commands = yield* readVibeWorkspaceSlashCommands(
        {
          skillsList: (input) => {
            seen.push(input);
            return Effect.succeed([skill({ name: "demo", description: "A demo" })]);
          },
        },
        "/workspace",
      );
      expect(seen).toEqual([{ cwd: "/workspace", trustWorkspace: false }]);
      expect(commands).toEqual([COMPACT_SLASH_COMMAND, { name: "demo", description: "A demo" }]);
    }),
  );

  it.effect(
    "propagates an older server's method_not_found so the scan keeps its previous catalog",
    () =>
      Effect.gen(function* () {
        const error = yield* Effect.flip(
          readVibeWorkspaceSlashCommands(
            {
              skillsList: () =>
                Effect.fail(
                  new VibeAppServerRequestError({
                    method: "skills/list",
                    code: "method_not_found",
                    detail: "Method not found: skills/list",
                  }),
                ),
            },
            "/workspace",
          ),
        );
        expect(error).toMatchObject({
          _tag: "VibeAppServerRequestError",
          code: "method_not_found",
        });
      }),
  );
});
