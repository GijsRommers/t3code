import type { AgentFeedbackMode } from "@t3tools/contracts/settings";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";
import { t3OrchestrationPrompt } from "@t3tools/provider-core/server/orchestrationInstructions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";

import { VIBE_BACKGROUND_WAIT_INSTRUCTIONS } from "./backgroundProcesses.ts";

const NONE_DELIVERED: {
  readonly orchestration: boolean;
  readonly device: boolean;
  readonly browser: boolean;
  readonly runtime?: string;
} = { orchestration: false, device: false, browser: false };

/** T3 instructions ride on the prompt, so each block is sent once per app-server session. */
export function makeVibeTurnInstructions() {
  let delivered = NONE_DELIVERED;
  /** Resumed turns carry no feedback mode, so they reuse the last one sent. */
  let lastAgentFeedback: AgentFeedbackMode = "off";

  return {
    /** Vibe's context no longer holds them: it was compacted or rewound, or is another session's. */
    forget: () => {
      delivered = NONE_DELIVERED;
    },
    /** The prompt to send, and what to call once Vibe has taken it. */
    prompt: (
      text: string,
      turnInput: ProviderAdapter.ProviderAdapterTurnInput,
      mcpSession: McpProviderSessionConfig | undefined,
      goalCommand: boolean,
    ) => {
      const hasDeviceTools = mcpSession?.capabilities?.has("device") === true;
      const hasBrowserTools = mcpSession?.capabilities?.has("preview") === true;
      const agentFeedback = turnInput.agentFeedback ?? lastAgentFeedback;
      // Leave out the model, which can change between turns; resend when the feedback mode changes.
      const runtime = [
        buildRuntimeInstructions({
          harness: "Mistral Vibe",
          agentFeedback,
          runtimePolicy: turnInput.runtimePolicy,
        }),
        ...(mcpSession?.capabilities?.has("background-wait")
          ? [VIBE_BACKGROUND_WAIT_INSTRUCTIONS]
          : []),
      ].join("\n\n");
      return {
        text: t3OrchestrationPrompt({
          prompt: goalCommand ? "" : text,
          nativeSubagents: false,
          hasT3Mcp: mcpSession !== undefined,
          hasDeviceTools,
          hasBrowserTools,
          orchestrationDelivered: delivered.orchestration,
          deviceInstructionsDelivered: delivered.device,
          browserInstructionsDelivered: delivered.browser,
          providerInstructions: runtime,
          providerInstructionsDelivered: delivered.runtime === runtime,
        }),
        sent: () => {
          lastAgentFeedback = agentFeedback;
          if (mcpSession === undefined) return;
          delivered = {
            orchestration: true,
            device: delivered.device || hasDeviceTools,
            browser: delivered.browser || hasBrowserTools,
            runtime,
          };
        },
      };
    },
  };
}
