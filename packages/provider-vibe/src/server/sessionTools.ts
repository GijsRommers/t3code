import { type ResolvedMcpServer, mcpServerVariableRecord } from "@t3tools/contracts/agentTools";
import type {
  McpProviderSessionConfig,
  McpProviderSessionTools,
} from "@t3tools/provider-core/server/mcpSession";
import * as Effect from "effect/Effect";

import { asRecord } from "./record.ts";

/** Vibe drops trailing separators from a server's name, and reports it that way. */
export const vibeMcpServerName = (name: string) => name.replace(/[_-]+$/, "");

const HEADER_NAME = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;

/** Vibe refuses the whole session, not just the server, over a header name it can't send. */
const hasUsableHeaders = (headers: Record<string, string>) => {
  const names = Object.keys(headers);
  return (
    names.every((name) => HEADER_NAME.test(name)) &&
    new Set(names.map((name) => name.toLowerCase())).size === names.length
  );
};

const sessionMcpServer = ({ name, transport }: ResolvedMcpServer) =>
  transport.type === "stdio"
    ? {
        transport: "stdio" as const,
        name,
        command: transport.command,
        args: transport.args,
        env: mcpServerVariableRecord(transport.env),
      }
    : {
        transport: "streamable-http" as const,
        name,
        url: transport.url,
        headers: mcpServerVariableRecord(transport.headers),
      };

/**
 * The thread's T3 endpoint and the user's T3 servers, as servers of one Vibe session. Vibe puts
 * them over its own config by name, so one here replaces a server of that name there.
 */
export const vibeMcpServers = Effect.fn("vibeMcpServers")(function* (
  session: Pick<McpProviderSessionConfig, "endpoint" | "authorizationHeader" | "tools"> | undefined,
) {
  if (session === undefined) return [];
  const servers = (session.tools?.servers ?? []).map(sessionMcpServer);
  const usable = servers.filter(
    (server) => server.transport === "stdio" || hasUsableHeaders(server.headers),
  );
  for (const { name } of servers.filter((server) => !usable.includes(server))) {
    yield* Effect.logWarning("Left an MCP server out of Vibe: it has an unusable header name.", {
      server: name,
    });
  }
  return [
    {
      transport: "streamable-http" as const,
      name: "t3-code",
      url: session.endpoint,
      headers: { Authorization: session.authorizationHeader },
    },
    ...usable,
  ];
});

/** Takes a JSON list setting out of `environment`; Vibe reads its names in any case. */
const takeListSetting = (
  environment: NodeJS.ProcessEnv,
  setting: string,
): ReadonlyArray<unknown> => {
  let list: ReadonlyArray<unknown> = [];
  for (const name of Object.keys(environment)
    .filter((key) => key.toUpperCase() === setting)
    .toSorted()) {
    try {
      const value: unknown = JSON.parse(environment[name] ?? "");
      list = Array.isArray(value) ? value : [];
    } catch {
      list = [];
    }
    delete environment[name];
  }
  return list;
};

/**
 * Switches skills and servers of Vibe's own config off for one process. `agentConfig` has no
 * field for either, and Vibe's own switches, such as `mcp/toggle`, save to the user's config file.
 */
export function vibeToolsEnvironment(
  base: NodeJS.ProcessEnv,
  tools: McpProviderSessionTools | undefined,
): NodeJS.ProcessEnv {
  const skillsOff = tools?.disabledSkills ?? [];
  const serversOff = (tools?.disabledAgentMcpServers ?? []).map(vibeMcpServerName);
  const environment = { ...base };
  if (skillsOff.length > 0) {
    environment["VIBE_DISABLED_SKILLS"] = JSON.stringify([
      ...takeListSetting(environment, "VIBE_DISABLED_SKILLS"),
      ...skillsOff,
    ]);
  }
  if (serversOff.length > 0) {
    const kept = takeListSetting(environment, "VIBE_MCP_SERVERS").filter(
      (server) => !serversOff.some((name) => name === asRecord(server)?.["name"]),
    );
    environment["VIBE_MCP_SERVERS"] = JSON.stringify([
      ...kept,
      // Replaces the config's entry whole, so it needs a command even though it never runs.
      ...serversOff.map((name) => ({
        name,
        transport: "stdio",
        command: "disabled",
        disabled: true,
      })),
    ]);
  }
  return environment;
}
