import type { MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import { VIBE_PROVIDER } from "./appServerSupport.ts";

type SteerUpdate = Extract<
  ProviderAdapter.ProviderAdapterEvent,
  { readonly type: "steer.updated" }
>;

interface SentSteer {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly messageId: MessageId;
  readonly nativeTurnId: string;
  /** Vibe answered `turn/steer`, so the running turn holds the message. */
  accepted: boolean;
}

/**
 * Vibe reports a turn again with a newer `inputEntryId` once the model takes a steer in. Two steers
 * read together are reported once, by the later one.
 */
export function makeVibeSteerReceipts() {
  const waiting = new Map<string, SentSteer>();
  const claimed = new Set<string>();

  const settle = (
    { threadId, runId, messageId }: SentSteer,
    status: SteerUpdate["status"],
  ): SteerUpdate => {
    waiting.delete(messageId);
    return { type: "steer.updated", driver: VIBE_PROVIDER, threadId, runId, messageId, status };
  };

  const read = (nativeTurnId: string, inputEntryId: string | undefined) => {
    const latest = inputEntryId === undefined ? undefined : waiting.get(inputEntryId);
    if (latest?.nativeTurnId !== nativeTurnId) return [];
    const steers = [...waiting.values()].filter((steer) => steer.nativeTurnId === nativeTurnId);
    return steers
      .slice(0, steers.indexOf(latest) + 1)
      .filter((steer) => steer === latest || steer.accepted)
      .map((steer) => settle(steer, "completed"));
  };

  return {
    /** Register before sending: Vibe can read the steer before its answer is handled. */
    sent: (steer: Omit<SentSteer, "accepted">) => {
      claimed.add(steer.messageId);
      waiting.set(steer.messageId, { ...steer, accepted: false });
    },
    accepted: (messageId: MessageId) => {
      const steer = waiting.get(messageId);
      if (steer) steer.accepted = true;
    },
    /** Vibe cannot take the steer any more. Its item stays pending, so T3 sends it as the next turn. */
    declined: (messageId: MessageId) => {
      waiting.delete(messageId);
    },
    /** The caller reports the failure, unless T3 sends the message again by itself. */
    refused: (messageId: MessageId, requeued: boolean) => {
      const steer = waiting.get(messageId);
      return steer ? [settle(steer, requeued ? "cancelled" : "completed")] : [];
    },
    /** The model is about to answer these steers, so they belong at the end of the timeline. */
    read: (nativeTurnId: string, inputEntryId: string | undefined) =>
      read(nativeTurnId, inputEntryId).map((update) => ({
        ...update,
        atPromptStart: true as const,
      })),
    /**
     * Vibe does not complete a turn before the model has read every steer it accepted. A steer left
     * over here stays pending: T3 sends it as the next turn, or reports it unread after a Stop.
     */
    ended: (nativeTurnId: string, inputEntryId: string | undefined, completed: boolean) => {
      const updates = read(nativeTurnId, inputEntryId);
      for (const steer of waiting.values()) {
        if (steer.nativeTurnId !== nativeTurnId) continue;
        if (completed && steer.accepted) updates.push(settle(steer, "completed"));
        else waiting.delete(steer.messageId);
      }
      return updates;
    },
    /** Vibe keeps an unread steer in its history and refuses a new prompt that reuses its id. */
    claimed: (messageId: MessageId) => claimed.has(messageId),
  };
}
