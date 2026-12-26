import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as VibeAppServerError from "@t3tools/vibe-app-server/errors";

import { VIBE_PROVIDER } from "./appServerSupport.ts";

export const adapterError = (
  detail: string,
  extra?: { readonly cause?: unknown; readonly outcomeUnknown?: true },
) => new ProviderAdapter.ProviderAdapterProtocolError({ driver: VIBE_PROVIDER, detail, ...extra });

// Fixed detail only: raw server text stays in `cause` and must not reach the UI.
export const protocolError = (cause: unknown) =>
  adapterError("Vibe app-server request failed.", { cause });

/** The request may have reached Vibe, so it must not be sent again. */
export const unconfirmed = (detail: string, cause?: unknown) =>
  adapterError(detail, { outcomeUnknown: true, ...(cause === undefined ? {} : { cause }) });

export const unconfirmedStart = (cause?: VibeAppServerError.VibeAppServerError) =>
  unconfirmed("Vibe did not confirm the turn start", cause);

export const unconfirmedRequest = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag !== "VibeAppServerRequestError" || cause.code === "terminated";

export const isCallbackClosed = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag === "VibeAppServerRequestError" && cause.code === "callback_closed";

/** Vibe answers `conflict` or `stale_turn` when the turn has already ended. */
export const isTurnGone = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag === "VibeAppServerRequestError" &&
  (cause.code === "conflict" || cause.code === "stale_turn");
