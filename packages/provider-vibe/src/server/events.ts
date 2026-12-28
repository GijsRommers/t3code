import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as Effect from "effect/Effect";

import { VIBE_PROVIDER } from "./appServerSupport.ts";

type WithoutDriver<Event> = Event extends unknown ? Omit<Event, "driver"> : never;

/** An adapter event without its `driver`, which the session's `emit` adds. */
export type VibeEvent = WithoutDriver<ProviderAdapter.ProviderAdapterEvent>;
export type VibeEmit = (event: VibeEvent) => Effect.Effect<void>;

export const isTurnTerminalNotification = (method: string) =>
  method === "turn/completed" || method === "turn/interrupted" || method === "turn/failed";

export const nativeRef = (nativeId: string) => ({
  driver: VIBE_PROVIDER,
  nativeId,
  strength: "strong" as const,
});
