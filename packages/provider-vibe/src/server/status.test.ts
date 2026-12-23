import { describe, expect, it } from "@effect/vitest";

import type { ConfigView } from "@t3tools/vibe-app-server/client";

import { vibeModelsFromConfig } from "./status.ts";
import { vibeTurnFailure } from "./adapter.ts";

describe("vibeModelsFromConfig", () => {
  it("maps the default model and its advertised thinking levels", () => {
    const config = {
      defaultModelAlias: "test-primary-latest",
      models: [
        {
          name: "test-primary",
          alias: "test-primary-latest",
          displayName: "Primary Model",
          thinkingLevels: ["low", "medium", "high"],
          thinking: "high",
        },
        { name: "test-secondary", alias: "test-secondary-latest", displayName: "Secondary Model" },
        { name: "test-upsell", requires: { kind: "higher_plan" } },
      ],
    } satisfies ConfigView;
    const models = vibeModelsFromConfig(config);
    expect(models.map((m) => m.slug)).toEqual(["test-primary-latest", "test-secondary-latest"]);
    expect(models[0]?.isDefault).toBe(true);
    expect(models[0]?.name).toBe("Primary Model");
    expect(models[1]?.isDefault).toBeUndefined();
    expect(models[0]?.capabilities?.optionDescriptors?.[0]).toMatchObject({
      type: "select",
      options: [{ id: "low" }, { id: "medium" }, { id: "high" }],
    });
    expect(models[1]?.capabilities?.optionDescriptors).toEqual([]);
  });
});

it("distinguishes Vibe throttling from billing failures", () => {
  expect(vibeTurnFailure({ code: "usage_limit" })).toMatchObject({
    class: "usage_limit",
    code: "vibe_usage_limit",
  });
  expect(vibeTurnFailure({ code: "backend_error", details: { httpStatus: 429 } })).toMatchObject({
    class: "usage_limit",
    code: "vibe_rate_limit",
  });
  expect(vibeTurnFailure({ code: "rate_limit" }).resetAt).toBeUndefined();
});
