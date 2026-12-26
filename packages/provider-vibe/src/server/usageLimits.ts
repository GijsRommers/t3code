import type {
  ServerProviderUsageLimits,
  ServerProviderUsageWindow,
} from "@t3tools/contracts/providerUsageLimits";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type { AccountView } from "@t3tools/vibe-app-server/client";
import {
  clampPercent,
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { MISTRAL_USAGE_URL, VIBE_USAGE_LIMIT_CODE } from "@t3tools/shared/usageLimits";

// A retry needs every exhausted window to reopen. A missing reset still blocks usage.
export function exhaustedVibeAllowance(limits: ServerProviderUsageLimits | undefined, now: number) {
  let resetAt: string | undefined;
  for (const window of limits?.windows ?? []) {
    if (window.informational || window.usedPercent < 100) continue;
    if (!window.resetsAt || !Number.isFinite(Date.parse(window.resetsAt))) return { resetAt: null };
    const reset = Date.parse(window.resetsAt);
    if (reset > now && (!resetAt || reset > Date.parse(resetAt))) resetAt = window.resetsAt;
  }
  return resetAt ? { resetAt } : undefined;
}

/** The allowance renews monthly, so the window spans the calendar month before its reset. */
function monthlyWindowDuration(resetAt: string | null | undefined) {
  const end = resetAt ? DateTime.make(resetAt) : Option.none();
  if (Option.isNone(end)) return {};
  const start = DateTime.subtract(end.value, { months: 1 });
  return {
    windowDurationMins: Math.round(
      (DateTime.toEpochMillis(end.value) - DateTime.toEpochMillis(start)) / 60_000,
    ),
  };
}

/**
 * Maps the app server's `account/read` billing view to the native usage-limits
 * contract, including the optional weekly cap. Accounts without a budget report
 * unsupported plus a console link, like Codex's managed account.
 */
export function accountViewToUsageLimits(
  account: AccountView,
  checkedAt: string,
): ServerProviderUsageLimits {
  const budget = account.budget;
  if (budget === null || budget === undefined || !Number.isFinite(budget.usagePercentage)) {
    return {
      ...makeUnavailableUsageLimits({
        checkedAt,
        reason: "unsupported",
        message:
          "Vibe did not report an allowance. Check API usage and spending limits in Mistral.",
      }),
      externalUsage: { label: "Mistral usage", url: MISTRAL_USAGE_URL },
    };
  }
  const payAsYouGo = budget.paygEnabled === true;
  const overage =
    budget.usagePercentage > 100 ? `, ${Math.round(budget.usagePercentage)}% used` : "";
  const window: ServerProviderUsageWindow = {
    id: "vibe-code-monthly",
    kind: "monthly",
    label: payAsYouGo ? `Monthly (pay-as-you-go${overage})` : "Monthly",
    usedPercent: clampPercent(budget.usagePercentage),
    ...(payAsYouGo ? { informational: true as const } : {}),
    ...(budget.resetAt ? { resetsAt: budget.resetAt } : {}),
    ...monthlyWindowDuration(budget.resetAt),
  };
  const windows = [window];
  const week = budget.windows?.find((item) => item.name === "week");
  if (week)
    windows.push({
      id: "vibe-code-weekly",
      kind: "weekly",
      label: "Weekly",
      usedPercent: clampPercent(week.usagePercentage),
      windowDurationMins: 7 * 24 * 60,
      ...(payAsYouGo ? { informational: true as const } : {}),
      ...(week.resetsAt ? { resetsAt: week.resetsAt } : {}),
    });
  return makeUsageLimits({ checkedAt, windows });
}

/** Adds when the allowance renews to a turn that failed on a usage limit, if it is used up. */
export const withVibeAllowanceReset = (
  event: ProviderAdapter.ProviderAdapterEvent,
  refreshLimits: Effect.Effect<ServerProviderUsageLimits | undefined> | undefined,
): Effect.Effect<ProviderAdapter.ProviderAdapterEvent> => {
  if (
    event.type !== "turn.terminal" ||
    event.status !== "failed" ||
    event.failure.class !== "usage_limit" ||
    !refreshLimits
  )
    return Effect.succeed(event);
  return Effect.gen(function* () {
    const limits = yield* refreshLimits;
    const allowance = exhaustedVibeAllowance(limits, DateTime.toEpochMillis(yield* DateTime.now));
    if (!allowance) return event;
    return {
      ...event,
      failure: makeProviderFailure({
        class: "usage_limit",
        code: VIBE_USAGE_LIMIT_CODE,
        message: "Vibe usage limit reached.",
        resetAt: allowance.resetAt,
      }),
    };
  });
};
