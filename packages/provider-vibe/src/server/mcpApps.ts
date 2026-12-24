import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderHost } from "@t3tools/provider-core/server/ProviderHost";
import {
  MCP_APP_OUTPUT_KEY,
  mcpAppToolResourceUri,
  type McpAppReference,
} from "@t3tools/shared/mcpApp";
import type * as VibeAppServer from "@t3tools/vibe-app-server/client";
import type * as VibeError from "@t3tools/vibe-app-server/errors";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import { asRecord, nonBlank } from "./record.ts";

type DynamicToolItem = Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>;

// The turn's end waits for this, so a server that never answers may hold it only this long.
const CAPTURE_TIMEOUT = "10 seconds";

// Vibe's own refusals, decided before it contacts the MCP server.
const REFUSED_TOOL_CODES = [
  "mcp_app_tool_not_app_visible",
  "mcp_app_unknown_tool",
  "mcp_app_tool_denied",
];

/**
 * The app Vibe names on a tool call. A connector's app is left out: Mistral's connector API serves
 * it, and `session/mcpApp/*` refuses its server.
 */
export function vibeMcpApp(entry: Record<string, unknown>) {
  const detail = asRecord(entry["detail"]);
  const app = asRecord(detail?.["mcpApp"]);
  if (app?.["kind"] !== "mcp_server" && app?.["kind"] !== "plugin") return undefined;
  const server = nonBlank(app["server"]);
  const resourceUri = mcpAppToolResourceUri({ ui: app });
  const tool = /^mcp_[^.]+\.(.+)$/.exec(nonBlank(detail?.["toolName"]) ?? "")?.[1];
  return server === undefined || resourceUri === undefined || tool === undefined
    ? undefined
    : { server, tool, resourceUri };
}

/** The MCP `tools/call` result an app receives, from a settled effect that has one. */
function callToolResult(entry: Record<string, unknown>) {
  const state = asRecord(entry["state"]);
  const output = asRecord(state?.["output"]);
  const failed = state?.["status"] === "failed";
  if (!output || !Array.isArray(output["content"])) return undefined;
  if (!failed && state?.["status"] !== "completed") return undefined;
  const structuredContent = output["structured_content"];
  // Vibe adds how the call was approved to the server's own `_meta`.
  const { approval: _approval, ...meta } = asRecord(output["_meta"]) ?? {};
  return {
    content: output["content"] as ReadonlyArray<unknown>,
    ...(structuredContent == null ? {} : { structuredContent }),
    ...(Object.keys(meta).length === 0 ? {} : { _meta: meta }),
    ...(failed ? { isError: true } : {}),
  };
}

/** Publishes tool calls, adding the app their MCP server supplies once its document is stored. */
export function makeVibeMcpAppCaptures(options: {
  readonly snapshotMcpApp: ProviderHost["Service"]["snapshotMcpApp"];
  readonly emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<void>;
  readonly onSettled: Effect.Effect<void>;
}) {
  const { snapshotMcpApp, emit, onSettled } = options;
  const references = new Map<DynamicToolItem["id"], McpAppReference>();
  const captures = new Map<DynamicToolItem["id"], { fiber?: Fiber.Fiber<void> }>();

  const publish = Effect.fnUntraced(function* (input: {
    readonly turnItem: DynamicToolItem;
    readonly entry: Record<string, unknown>;
    readonly client: VibeAppServer.VibeAppServerClient;
    readonly sessionId: string | undefined;
    readonly scope: Scope.Scope;
  }) {
    const { turnItem, client, sessionId } = input;
    const { id, threadId } = turnItem;
    const app = vibeMcpApp(input.entry);
    const result = app && callToolResult(input.entry);
    const emitItem = (reference: McpAppReference | undefined) =>
      emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: reference
          ? { ...turnItem, output: { [MCP_APP_OUTPUT_KEY]: reference, result } }
          : turnItem,
      });
    const stored = result && references.get(id);
    yield* emitItem(stored);
    if (!result || stored || captures.has(id) || !snapshotMcpApp || sessionId === undefined) return;

    const capture: { fiber?: Fiber.Fiber<void> } = {};
    captures.set(id, capture);
    // The notification reader also delivers this read's reply, so it cannot wait here.
    capture.fiber = yield* Effect.uninterruptibleMask((restore) =>
      restore(
        client
          .mcpAppReadResource({ sessionId, server: app.server, uri: app.resourceUri })
          .pipe(Effect.timeout(CAPTURE_TIMEOUT)),
      ).pipe(
        Effect.flatMap(({ contents }) => snapshotMcpApp({ ...app, threadId, contents })),
        Effect.flatMap((reference) => {
          if (reference === undefined) return Effect.void;
          references.set(id, reference);
          return emitItem(reference);
        }),
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterruptsOnly(cause),
          (cause) =>
            Effect.logWarning("Failed to capture an MCP app; showing a plain tool row.", {
              ...app,
              cause,
            }),
        ),
        Effect.orDie,
        Effect.ensuring(
          Effect.suspend(() => {
            captures.delete(id);
            return onSettled;
          }),
        ),
      ),
    ).pipe(Effect.forkIn(input.scope, { startImmediately: true }));
  });

  return {
    publish,
    pending: () => captures.size > 0,
    /** Leaves plain tool rows for the documents still being read. */
    cancel: Effect.suspend(() =>
      Effect.forEach(
        [...captures.values()],
        ({ fiber }) => (fiber ? Fiber.interrupt(fiber) : Effect.void),
        { discard: true },
      ),
    ),
  };
}

const refusedByVibe = (cause: VibeError.VibeAppServerError) => {
  if (cause._tag !== "VibeAppServerRequestError") return false;
  const code = asRecord(asRecord(cause.cause)?.["data"])?.["code"];
  return REFUSED_TOOL_CODES.some((refused) => refused === code);
};

/**
 * App requests, answered by the live session that ran the tool. `listTools` is left out: Vibe lists
 * a session's tools without their visibility and omits the ones only an app may call. It checks
 * visibility, deny rules and hooks on each call instead.
 */
export function makeVibeMcpAppRequests(
  liveSession: (
    providerThread: OrchestrationV2ProviderThread,
  ) =>
    | { readonly client: VibeAppServer.VibeAppServerClient; readonly sessionId: string }
    | undefined,
): ProviderAdapter.ProviderAdapterMcpApps {
  const requireSession = (providerThread: OrchestrationV2ProviderThread) =>
    Effect.suspend(() => {
      const session = liveSession(providerThread);
      return session
        ? Effect.succeed(session)
        : Effect.fail(
            new ProviderAdapter.ProviderAdapterSessionStoppedError({ driver: VIBE_PROVIDER }),
          );
    });
  const failed = (detail: string) => (cause: VibeError.VibeAppServerError) =>
    new ProviderAdapter.ProviderAdapterProtocolError({ driver: VIBE_PROVIDER, detail, cause });

  return {
    callTool: Effect.fn("VibeAdapter.callMcpTool")(function* (call) {
      const { client, sessionId } = yield* requireSession(call.providerThread);
      return yield* client
        .mcpAppCallTool({
          sessionId,
          server: call.server,
          toolName: call.tool,
          arguments: call.arguments,
        })
        .pipe(
          Effect.mapError((cause) =>
            refusedByVibe(cause)
              ? new ProviderAdapter.ProviderAdapterMcpToolRefusedError({
                  driver: VIBE_PROVIDER,
                  cause,
                })
              : failed("Vibe MCP tool call failed")(cause),
          ),
        );
    }),
    readResource: Effect.fn("VibeAdapter.readMcpResource")(function* (read) {
      const { client, sessionId } = yield* requireSession(read.providerThread);
      const { contents } = yield* client
        .mcpAppReadResource({ sessionId, server: read.server, uri: read.uri })
        .pipe(Effect.mapError(failed("Vibe MCP resource read failed")));
      return { contents };
    }),
  };
}
