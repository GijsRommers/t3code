import { describe, expect, it } from "@effect/vitest";
import { vibeCallback } from "./callbacks.ts";

describe("native Vibe callbacks", () => {
  it("keeps actual approvals separate and rejects unsupported or malformed callbacks", () => {
    expect(
      vibeCallback({ callback: { callbackId: "approval-1", detail: { kind: "approval" } } }),
    ).toEqual({
      callbackId: "approval-1",
      kind: "permission",
      questions: [],
    });
    const offering = (choices: ReadonlyArray<string>) =>
      vibeCallback({
        callback: { callbackId: "approval-2", detail: { kind: "approval", choices } },
      })?.options?.map((option) => option.decision);
    expect(offering(["approve", "deny"])).toEqual(["accept", "decline"]);
    expect(offering(["approve", "unknown", "cancel_turn"])).toEqual(["accept", "cancel"]);
    expect(
      vibeCallback({ callback: { callbackId: "unknown", detail: { kind: "connector_auth" } } }),
    ).toBeUndefined();
    expect(
      vibeCallback({
        callback: { callbackId: "bad", detail: { kind: "user_input", request: { questions: [] } } },
      }),
    ).toBeUndefined();
  });

  const approval = (detail: Record<string, unknown>) =>
    vibeCallback({ callback: { callbackId: "a", detail: { kind: "approval", ...detail } } });

  it("says what a remembering answer covers", () => {
    const labels = approval({
      effect: { kind: "shell", input: { command: "rm old.txt" } },
      choices: ["approve", "approve_for_session", "approve_permanently"],
      grantScopes: {
        approve_for_session: [{ kind: "exact_command" }],
        approve_permanently: [{ kind: "command_prefix", subject: "rm" }],
      },
    })?.options?.map((option) => option.label);
    expect(labels).toEqual([
      "Allow once",
      "Allow for this session: this exact command",
      'Always allow, in every project: commands starting with "rm"',
    ]);
  });

  it("never hides a scope it cannot name", () => {
    for (const scopes of [undefined, [], [{ kind: "new_kind", subject: "x" }], [{ kind: "tool" }]])
      expect(
        approval({
          choices: ["approve_permanently"],
          grantScopes: { approve_permanently: scopes },
        })?.options?.[0]?.label,
      ).toContain("more than this request");
  });

  it("shows the arguments of calls that have no command or path", () => {
    const prompt = approval({
      effect: {
        kind: "generic",
        display: { message: "process ab12" },
        input: { processId: "ab12", input: "rm -rf build" },
      },
    })?.prompt;
    expect(prompt).toContain("process ab12");
    expect(prompt).toContain("rm -rf build");
    expect(
      approval({ effect: { toolName: "x", input: { text: "y".repeat(5_000) } } })?.prompt,
    ).toContain("more characters not shown");
  });
});
