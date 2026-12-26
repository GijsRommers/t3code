import { describe, expect, it } from "@effect/vitest";

import { COMPACT_SLASH_COMMAND } from "@t3tools/provider-core/server/snapshotProbe";
import type { SkillSummary } from "@t3tools/vibe-app-server/client";

import { vibeSlashCommandsFromSkills } from "./catalog.ts";

const builtins = [
  COMPACT_SLASH_COMMAND,
  {
    name: "goal",
    description: "Set a goal for Vibe to work toward",
    input: { hint: "Objective, or pause, resume, clear" },
  },
];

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
      skill({ name: "no-description", description: "   " }),
      skill({ name: "empty-description", description: "" }),
    ]);
    expect(commands).toEqual([
      ...builtins,
      { name: "demo-skill", description: "A demo skill" },
      { name: "vibe:worktree", description: "Worktree help" },
      { name: "no-description" },
      { name: "empty-description" },
    ]);
  });

  it("skips disabled, agent-only, empty-named and duplicate skills", () => {
    const commands = vibeSlashCommandsFromSkills([
      skill({ name: "disabled", enabled: false }),
      skill({ name: "agent-only", userInvocable: false }),
      skill({ name: "   " }),
      skill({ name: "demo", description: "first" }),
      skill({ name: "Demo", description: "second" }),
    ]);
    expect(commands).toEqual([...builtins, { name: "demo", description: "first" }]);
  });

  it.each([
    ["loop", "Vibe skips skill resolution for a leading /loop prompt"],
    ["goal", "T3 parses /goal messages as goal commands"],
    ["usage-limits", "the composer opens the usage panel instead of sending"],
    ["Usage-Limits", "reserved case-insensitively"],
    ["compact", "T3 runs its own compaction for /compact"],
    ["clear", "the composer arms a fresh session for /clear"],
    ["fork", "the composer forks for /fork"],
    ["side", "the composer opens a side chat for /side"],
    ["btw", "the composer opens a side chat for /btw"],
  ])("reserves %s: %s", (name) => {
    expect(vibeSlashCommandsFromSkills([skill({ name })])).toEqual(builtins);
  });
});
