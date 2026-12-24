import { describe, expect, it } from "@effect/vitest";

import type { AccountView } from "@t3tools/vibe-app-server/client";

import { exhaustedVibeAllowance, accountViewToUsageLimits } from "./usageLimits.ts";

const account = (budget: AccountView["budget"]): AccountView =>
  ({
    status: "ready",
    plan: { kind: "chat", name: "PRO", title: "Pro" },
    budget,
  }) as AccountView;

describe("accountViewToUsageLimits", () => {
  it("maps the monthly Vibe Code budget to a monthly window", () => {
    const limits = accountViewToUsageLimits(
      account({ usagePercentage: 42.5, resetAt: "2026-12-01T00:00:00Z", paygEnabled: false }),
      "2026-11-15T00:00:00.000Z",
    );
    expect(limits.unavailable).toBeUndefined();
    expect(limits.windows).toHaveLength(1);
    expect(limits.windows[0]).toMatchObject({
      id: "vibe-code-monthly",
      kind: "monthly",
      usedPercent: 42.5,
      resetsAt: "2026-12-01T00:00:00Z",
      // November has 30 days; the length lets the UI show pace.
      windowDurationMins: 30 * 24 * 60,
    });
  });
});

it("waits for all exhausted windows and ignores a monthly allowance with room", () => {
  const now = "2026-11-15T00:00:00Z";
  const week = "2026-11-17T00:00:00Z";
  const month = "2026-12-01T00:00:00Z";
  const reset = (usagePercentage: number, paygEnabled = false) =>
    exhaustedVibeAllowance(
      accountViewToUsageLimits(
        account({
          usagePercentage,
          resetAt: month,
          paygEnabled,
          windows: [{ name: "week", usagePercentage: 100, resetsAt: week }],
        }),
        now,
      ),
      Date.parse(now),
    );
  expect(reset(99.6)?.resetAt).toBe(week);
  expect(reset(100)?.resetAt).toBe(month);
  expect(reset(100, true)).toBeUndefined();
  expect(
    exhaustedVibeAllowance(
      accountViewToUsageLimits(account({ usagePercentage: 100, resetAt: now }), now),
      Date.parse(now),
    ),
  ).toBeUndefined();
});
