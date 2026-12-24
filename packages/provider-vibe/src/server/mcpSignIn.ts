import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import type { ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderMcpSignInError } from "@t3tools/contracts/provider";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { McpProviderSessions } from "@t3tools/provider-core/server/McpProviderSessions";
import {
  type PendingMcpSignIn,
  relayMcpOAuthCallback,
} from "@t3tools/provider-core/server/mcpOAuthCallback";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { McpState, type VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import type { VibeAppServerError } from "@t3tools/vibe-app-server/errors";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import { asRecord, nonEmpty } from "./record.ts";
import { vibeMcpServerName } from "./sessionTools.ts";

/** The Vibe session a thread is attached to now. */
interface VibeMcpSession {
  readonly client: VibeAppServerClient;
  readonly scope: Scope.Scope;
  readonly sessionId: string;
  readonly providerThreadId: ProviderThreadId;
}

/** One `mcp/login`, which Vibe answers only once its callback page was opened. */
interface VibeMcpLogin {
  readonly sessionId: string;
  readonly opened: Deferred.Deferred<void>;
  readonly succeeded: Deferred.Deferred<boolean>;
  page?: Pick<PendingMcpSignIn, "redirectUri" | "state"> & { readonly authorizationUrl: string };
  portInUse?: true;
}

const TURN_ENDS = new Set(["turn/completed", "turn/interrupted", "turn/failed"]);
const decodeMcpState = Schema.decodeUnknownOption(McpState);

const signInPage = (value: string | undefined): VibeMcpLogin["page"] => {
  const url = value === undefined ? null : URL.parse(value);
  const redirectUri = url?.searchParams.get("redirect_uri");
  const state = url?.searchParams.get("state");
  return value !== undefined &&
    (url?.protocol === "https:" || url?.protocol === "http:") &&
    redirectUri &&
    state
    ? { authorizationUrl: value, redirectUri, state }
    : undefined;
};

const vibeErrorOf = (error: VibeAppServerError) =>
  error._tag === "VibeAppServerRequestError" ? asRecord(error.cause) : undefined;

/** Vibe saves the sign-in first, then refuses to connect the server while a turn runs. */
const isTurnConflict = (error: VibeAppServerError) =>
  asRecord(vibeErrorOf(error)?.["data"])?.["harnessCode"] === "turn_conflict";

/** What Vibe says of a server that refused the headers it was given; it has no code for this. */
const REJECTED = "authentication was rejected";

/**
 * Signs the MCP servers of Vibe's own config in through its app server, and reports the T3
 * servers that T3 has to sign in. Vibe's error text can quote the OAuth state, so none of it is
 * shown or kept.
 */
export const makeVibeMcpSignIn = Effect.fn("makeVibeMcpSignIn")(function* (options: {
  readonly instanceId: ProviderInstanceId;
  readonly threadId: ThreadId;
  readonly reportStartup: McpProviderSessions["Service"]["reportStartup"];
  readonly session: () => VibeMcpSession | undefined;
  readonly mcpSession: Effect.Effect<McpProviderSessionConfig | undefined>;
  /** Vibe reads a server's headers once, so one T3 signed in needs a new process. */
  readonly reopenForNextTurn: () => void;
}) {
  const logins = new Map<string, VibeMcpLogin>();
  // Reports and reconnects run in the order they were asked for.
  const lock = yield* Semaphore.make(1);
  let reconnectSessionId: string | undefined;

  /** Runs beside the protocol reader, which has to stay free to deliver the replies this awaits. */
  const inSession = (
    work: (session: VibeMcpSession) => Effect.Effect<void, VibeAppServerError>,
  ): Effect.Effect<void> =>
    Effect.suspend(() => {
      const session = options.session();
      if (session === undefined) return Effect.void;
      return Effect.suspend(() =>
        options.session()?.sessionId === session.sessionId ? work(session) : Effect.void,
      ).pipe(
        lock.withPermits(1),
        Effect.timeoutOption("60 seconds"),
        Effect.ignore,
        Effect.forkIn(session.scope, { startImmediately: true }),
        Effect.asVoid,
      );
    });

  /** The thread's T3 servers by the name Vibe gives them. One replaces Vibe's own of that name. */
  const t3Servers = Effect.map(
    options.mcpSession,
    (session) =>
      new Map(
        session?.tools?.servers.map((server) => [vibeMcpServerName(server.name), server] as const),
      ),
  );

  /** Whether T3 can help a server that refused Vibe: with a sign-in, not a new API key. */
  const needsT3SignIn = Effect.fn("VibeMcpSignIn.needsT3SignIn")(function* ({
    name,
    transport,
  }: ResolvedMcpServer) {
    if (transport.type !== "http") return false;
    if (!transport.headers.some((header) => header.name.toLowerCase() === "authorization"))
      return true;
    const required = (yield* options.mcpSession)?.gatewaySignInRequired;
    return required !== undefined && (yield* required(name));
  });

  const report = Effect.fn("VibeMcpSignIn.report")(function* (
    session: VibeMcpSession,
    { sources, discoveryErrors }: typeof McpState.Type,
  ) {
    const supplied = yield* t3Servers;
    const signIn = { threadId: options.threadId, providerThreadId: session.providerThreadId };
    const servers = sources.filter(
      (source) => source.kind === "server" && !supplied.has(source.name),
    );
    for (const { name, status } of sources) {
      const server = supplied.get(name);
      if (server === undefined) continue;
      const refused = status === "needs_auth" || discoveryErrors?.[name] === REJECTED;
      yield* options.reportStartup(
        options.threadId,
        options.instanceId,
        server.name,
        refused && (yield* needsT3SignIn(server)) ? { canDisable: true, signIn } : null,
      );
    }
    const waiting = servers.filter((source) => source.status === "needs_auth");
    // A rejected API key reads as `needs_auth` too, but Vibe only signs in to OAuth servers. A
    // plugin's servers are not in the config, and Vibe signs in to any of them.
    const configured = waiting.some((source) => source.pluginName == null)
      ? yield* session.client.configEffectiveRead(session.sessionId).pipe(
          Effect.map((config) => config.mcp_servers ?? []),
          Effect.orElseSucceed(() => []),
        )
      : [];
    const oauth = new Set(
      configured.flatMap(({ name, auth }) => (auth?.type === "oauth" ? [name] : [])),
    );
    for (const source of servers) {
      const needsSignIn =
        waiting.includes(source) && (source.pluginName != null || oauth.has(source.name));
      yield* options.reportStartup(
        options.threadId,
        options.instanceId,
        source.name,
        needsSignIn ? { canDisable: true, signIn } : null,
      );
    }
  });

  /**
   * Reads where the servers stand, after connecting any that signed in during a turn. Vibe does
   * not announce a token a server rejected mid-session, nor connect a server once the turn ends.
   */
  const sync = inSession(
    Effect.fnUntraced(function* (session) {
      const { client, sessionId } = session;
      if (reconnectSessionId === sessionId) {
        const refreshed = yield* Effect.result(client.mcpRefresh(sessionId));
        // A turn that started meanwhile ends with another try.
        if (refreshed._tag === "Success" || !isTurnConflict(refreshed.failure))
          reconnectSessionId = undefined;
      }
      yield* report(session, yield* client.mcpRead(sessionId));
    }),
  );

  const currentSession = (nativeId: string | null | undefined) =>
    Effect.suspend(() => {
      const session = options.session();
      return session !== undefined && session.sessionId === nativeId
        ? Effect.succeed(session)
        : Effect.fail(
            new ProviderAdapter.ProviderAdapterSessionStoppedError({ driver: VIBE_PROVIDER }),
          );
    });

  const openLogin = Effect.fn("VibeMcpSignIn.openLogin")(function* (
    { client, scope, sessionId }: VibeMcpSession,
    server: string,
  ) {
    const login: VibeMcpLogin = {
      sessionId,
      opened: yield* Deferred.make<void>(),
      succeeded: yield* Deferred.make<boolean>(),
    };
    logins.set(server, login);
    yield* client.mcpLogin({ sessionId, name: server }).pipe(
      Effect.as(true),
      Effect.catch((error) => {
        if (isTurnConflict(error)) {
          reconnectSessionId = sessionId;
          return Effect.as(sync, true);
        }
        // Vibe has no code for this, only the sentence.
        if (nonEmpty(vibeErrorOf(error)?.["message"])?.includes("is already in use"))
          login.portInUse = true;
        return Effect.succeed(false);
      }),
      Effect.flatMap((succeeded) => Deferred.succeed(login.succeeded, succeeded)),
      // The login ends with its process.
      Effect.onInterrupt(() => Deferred.succeed(login.succeeded, false)),
      Effect.forkIn(scope, { startImmediately: true }),
    );
    return login;
  });

  const start = Effect.fn("VibeMcpSignIn.start")(function* ({
    providerThread,
    server,
  }: Parameters<ProviderAdapter.ProviderAdapterMcpSignIn["start"]>[0]) {
    const session = yield* currentSession(providerThread.nativeThreadRef?.nativeId);
    const { client, sessionId } = session;
    const fail = (detail: string) => new ProviderMcpSignInError({ server, detail });
    if ((yield* t3Servers).has(vibeMcpServerName(server)))
      return yield* fail(
        `T3 Code couldn't sign in to ${server}, and Vibe can't sign in to servers added in T3 Code.`,
      );
    // A notice can outlive its problem, as when another client signed the server in.
    const state = yield* client
      .mcpRead(sessionId)
      .pipe(Effect.timeoutOption("10 seconds"), Effect.orElseSucceed(Option.none));
    if (
      Option.isSome(state) &&
      state.value.sources.some(
        ({ name, kind, status }) => kind === "server" && name === server && status === "connected",
      )
    )
      return { authorizationUrl: null };
    // Vibe runs one login per server and keeps a second waiting, so an open one is offered again.
    const open = logins.get(server);
    const login =
      open !== undefined &&
      open.sessionId === sessionId &&
      !(yield* Deferred.isDone(open.succeeded))
        ? open
        : yield* openLogin(session, server);
    yield* Effect.raceFirst(Deferred.await(login.opened), Deferred.await(login.succeeded)).pipe(
      Effect.timeoutOption("60 seconds"),
    );
    // Vibe sends the page before it opens the callback port. Another round trip lets a taken port
    // fail the login before anyone is sent to the page.
    if (login.page !== undefined) yield* Effect.ignore(client.mcpRead(sessionId));
    if (yield* Deferred.isDone(login.succeeded)) {
      if (yield* Deferred.await(login.succeeded)) return { authorizationUrl: null };
      return yield* fail(
        login.portInUse
          ? `Vibe can't take the sign-in to ${server} because its callback port is in use, often by another Vibe sign-in. Finish that one or wait 10 minutes, then try again.`
          : `Vibe couldn't start the sign-in to ${server}.`,
      );
    }
    if (login.page === undefined)
      return yield* fail(`Vibe didn't open a sign-in page for ${server}. Try again.`);
    return { authorizationUrl: login.page.authorizationUrl };
  });

  const complete = Effect.fn("VibeMcpSignIn.complete")(function* ({
    providerThread,
    server,
    callbackUrl,
  }: Parameters<ProviderAdapter.ProviderAdapterMcpSignIn["complete"]>[0]) {
    const { sessionId } = yield* currentSession(providerThread.nativeThreadRef?.nativeId);
    const fail = (detail: string) => new ProviderMcpSignInError({ server, detail });
    const login = logins.get(server);
    if (login?.page === undefined || login.sessionId !== sessionId)
      return yield* fail(`Start the sign-in to ${server} again.`);
    const succeeded = yield* relayMcpOAuthCallback({
      agent: "Vibe",
      server,
      callbackUrl,
      signIn: { ...login.page, succeeded: login.succeeded },
    });
    if (!succeeded) return yield* fail(`${server} didn't accept the sign-in. Start again.`);
  });

  return {
    /** Handles the notifications a sign-in depends on. */
    onNotification: (method: string, record: Record<string, unknown>): Effect.Effect<void> =>
      Effect.suspend(() => {
        if (method === "mcp/authUrl") {
          const login = logins.get(nonEmpty(record["name"]) ?? "");
          const page = signInPage(nonEmpty(record["url"]));
          if (login === undefined || page === undefined) return Effect.void;
          login.page = page;
          return Effect.asVoid(Deferred.succeed(login.opened, undefined));
        }
        if (options.session()?.sessionId !== record["sessionId"]) return Effect.void;
        if (method === "runtime/updated") {
          const state = decodeMcpState(asRecord(record["runtime"])?.["mcp"]);
          return Option.isNone(state)
            ? Effect.void
            : inSession((session) => report(session, state.value));
        }
        return TURN_ENDS.has(method) ? sync : Effect.void;
      }),
    /** Versions without `mcp/read` have no sign-in either, so they report nothing. */
    onAttached: sync,
    signIn: {
      start,
      complete,
      reconnect: () => Effect.sync(options.reopenForNextTurn),
    } satisfies ProviderAdapter.ProviderAdapterMcpSignIn,
  };
});
