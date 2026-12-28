import {
  resolveVibeInstanceEnvironment,
  spawnVibeAppServer,
  withoutVibeServers,
} from "./appServerSupport.ts";
import { stripT3PromptInstructions } from "@t3tools/provider-core/server/orchestrationInstructions";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { VibeSettings } from "../settings.ts";
import type { ProviderInstanceConfig } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

const PAGE_SIZE = 500;

export function repeatedCursor(seen: Set<string>, cursor: string | null) {
  if (cursor === null) return false;
  if (seen.has(cursor)) return true;
  seen.add(cursor);
  return false;
}

export interface VibeInstallation {
  readonly settings: VibeSettings;
  readonly homePath: string;
  readonly environment: NodeJS.ProcessEnv;
}

export interface VibeSession {
  readonly id: string;
  readonly cwd: string;
  readonly title: string | null;
  readonly createdAtMs: number | null;
  readonly updatedAtMs: number;
}

interface VibeSessionMessage {
  readonly role: "user" | "assistant";
  readonly text: string;
  readonly createdAtMs: number;
}

const decodeVibeSettings = Schema.decodeUnknownOption(VibeSettings);
const decodeMessageEntry = Schema.decodeUnknownOption(
  Schema.Struct({
    type: Schema.Literal("message"),
    role: Schema.Literals(["user", "assistant"]),
    createdAt: Schema.Number,
    content: Schema.Array(
      Schema.Struct({ type: Schema.String, text: Schema.optional(Schema.NullOr(Schema.String)) }),
    ),
    outcome: Schema.optional(Schema.NullOr(Schema.Struct({ type: Schema.String }))),
  }),
);

export const resolveVibeHome = Effect.fn("VibeSessions.resolveHome")(function* (
  environment: NodeJS.ProcessEnv,
) {
  const path = yield* Path.Path;
  const userHome =
    environment.HOME || environment.USERPROFILE || (yield* HostProcess.HomeDirectory);
  const configured = environment.VIBE_HOME?.trim();
  return configured
    ? path.resolve(yield* HostProcess.WorkingDirectory, expandHomePath(configured, userHome))
    : path.join(userHome, ".vibe");
});

export const resolveVibeInstallation = Effect.fn("VibeSessions.resolveInstallation")(function* (
  instance: ProviderInstanceConfig,
  hostEnvironment: NodeJS.ProcessEnv,
) {
  const settings = decodeVibeSettings(instance.config ?? {});
  if (Option.isNone(settings)) return null;
  const environment = yield* resolveVibeInstanceEnvironment(instance.environment, hostEnvironment);
  const homePath = yield* resolveVibeHome(environment);
  return {
    settings: settings.value,
    homePath,
    environment: { ...environment, VIBE_HOME: homePath },
  } satisfies VibeInstallation;
});

/**
 * Vibe keeps sessions in two on-disk stores, the current one private and chunked. Its app server
 * merges both, so sessions are read through it. Listing and reading never resume a session.
 */
export const connectVibe = Effect.fn("VibeSessions.connect")(function* (
  installation: VibeInstallation,
) {
  const { client } = yield* spawnVibeAppServer({
    settings: installation.settings,
    cwd: installation.homePath,
    environment: withoutVibeServers(installation.environment),
    clientName: "t3-code-import",
    capabilities: {},
  });
  return client;
});

/** Sessions that have a working directory, most recently updated first. Vibe leaves out subagents. */
export const listVibeSessions = Effect.fn("VibeSessions.list")(function* (
  client: VibeAppServer.VibeAppServerClient,
  maxSessions: number,
) {
  const sessions: Array<VibeSession> = [];
  const cursors = new Set<string>();
  let cursor: string | null = null;
  do {
    const page: Effect.Success<ReturnType<typeof client.sessionList>> = yield* client.sessionList({
      cursor,
      limit: PAGE_SIZE,
    });
    for (const session of page.items) {
      if (!session.cwd?.trim() || session.updatedAt === undefined) continue;
      if (sessions.length === maxSessions) return { sessions, truncated: true };
      sessions.push({
        id: session.id,
        cwd: session.cwd,
        title: session.title?.trim() || null,
        createdAtMs: session.createdAt ?? null,
        updatedAtMs: session.updatedAt,
      });
    }
    cursor = page.nextCursor ?? null;
    if (repeatedCursor(cursors, cursor)) return { sessions, truncated: true };
  } while (cursor !== null);
  return { sessions, truncated: false };
});

/** The first user message and the latest messages of a session, or "limit" when it is too large. */
export const readVibeSession = Effect.fn("VibeSessions.read")(function* (
  client: VibeAppServer.VibeAppServerClient,
  session: VibeSession,
  limits: {
    readonly messages: number;
    readonly records: number;
    readonly bytes: number;
  },
) {
  // Read before the history, so a session that changes meanwhile looks changed to the next scan.
  const { state } = yield* client.sessionRead({
    sessionId: session.id,
    history: null,
    turns: null,
  });
  // The older store reports a session's start here, not its last update.
  const updatedAtMs = Math.max(session.updatedAtMs, state.session.updatedAt ?? 0);
  const latest: Array<VibeSessionMessage> = [];
  const cursors = new Set<string>();
  let firstUser: VibeSessionMessage | undefined;
  let messageCount = 0;
  let recordCount = 0;
  let bytes = 0;
  let cursor: string | null = null;
  do {
    // Pages run newest to oldest; entries within a page run oldest to newest.
    const page: Effect.Success<ReturnType<typeof client.sessionHistoryList>> =
      yield* client.sessionHistoryList({ sessionId: session.id, limit: PAGE_SIZE, cursor });
    recordCount += page.items.length;
    if (recordCount > limits.records) return "limit" as const;
    for (const item of page.items.toReversed()) {
      const entry = decodeMessageEntry(item);
      if (Option.isNone(entry) || entry.value.outcome?.type === "discarded") continue;
      const { role, content, createdAt } = entry.value;
      const joined = content
        .flatMap((block) => (block.type === "text" && block.text ? [block.text] : []))
        .join("\n\n");
      const text = (role === "user" ? stripT3PromptInstructions(joined) : joined).trim();
      if (text.length === 0) continue;
      messageCount += 1;
      // The older store has no message times, so Vibe reports when it read them instead.
      const message = { role, text, createdAtMs: Math.min(createdAt, updatedAtMs) };
      if (role === "user") firstUser = message;
      if (latest.length < limits.messages) {
        bytes += Buffer.byteLength(text);
        if (bytes > limits.bytes) return "limit" as const;
        latest.push(message);
      }
    }
    cursor = page.nextCursor ?? null;
    if (repeatedCursor(cursors, cursor)) return "limit" as const;
  } while (cursor !== null);
  latest.reverse();
  const messages =
    firstUser === undefined || latest.includes(firstUser)
      ? latest
      : [firstUser, ...latest.slice(1)];
  if (
    messages !== latest &&
    bytes + Buffer.byteLength(messages[0]!.text) - Buffer.byteLength(latest[0]!.text) > limits.bytes
  )
    return "limit" as const;
  return {
    messages,
    hasUserMessage: firstUser !== undefined,
    omittedMessageCount: messageCount - messages.length,
    model: state.session.model?.trim() || null,
    updatedAtMs,
  };
});
