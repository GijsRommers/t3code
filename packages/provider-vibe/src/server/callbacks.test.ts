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
});
