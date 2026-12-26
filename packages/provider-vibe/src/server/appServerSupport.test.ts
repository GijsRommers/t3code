import { describe, expect, it } from "@effect/vitest";

import { vibeAgentForRuntimeMode } from "./appServerSupport.ts";

describe("vibeAgentForRuntimeMode", () => {
  it("maps T3 runtime modes onto Vibe agents", () => {
    expect(vibeAgentForRuntimeMode("approval-required")).toEqual({
      agent: "ask",
      autoApprove: false,
    });
    expect(vibeAgentForRuntimeMode("auto-accept-edits")).toEqual({
      agent: "accept-edits",
      autoApprove: false,
    });
    expect(vibeAgentForRuntimeMode("auto")).toEqual({ agent: "smart-approve", autoApprove: false });
    expect(vibeAgentForRuntimeMode("full-access")).toEqual({
      agent: "accept-edits",
      autoApprove: true,
    });
  });
});
