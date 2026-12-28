import type { OrchestrationV2UserInputQuestion } from "@t3tools/contracts/orchestrationV2";
import type {
  ProviderApprovalDecision,
  ProviderApprovalOption,
  ProviderRequestKind,
  ProviderUserInputAnswers,
} from "@t3tools/contracts/providerPolicy";

import { asRecord, nonBlank } from "./record.ts";

const approvalChoices = new Map<string, ProviderApprovalOption>([
  ["approve", { decision: "accept", label: "Allow once" }],
  ["approve_for_session", { decision: "acceptForSession", label: "Allow for this session" }],
  ["approve_permanently", { decision: "acceptAlways", label: "Always allow" }],
  ["deny", { decision: "decline", label: "Deny" }],
  ["cancel_turn", { decision: "cancel", label: "Cancel turn" }],
]);

const grantScopeText: Record<string, (subject: string) => string> = {
  reads_under: (subject) => `reading files under ${subject}`,
  paths_under: (subject) => `files under ${subject}`,
  path: (subject) => subject,
  command_prefix: (subject) => `commands starting with "${subject}"`,
  exact_call: (subject) => `this exact change to ${subject}`,
  tool: (subject) => `every ${subject} call`,
  permission: (subject) => subject,
};

/** What a remembering answer covers, in Vibe's own terms. Undefined when Vibe does not say all of it. */
function grantText(scopes: unknown): string | undefined {
  if (!Array.isArray(scopes) || scopes.length === 0) return undefined;
  const parts: string[] = [];
  for (const value of scopes) {
    const scope = asRecord(value);
    const kind = nonBlank(scope?.["kind"]);
    const subject = nonBlank(scope?.["subject"]);
    if (kind === "exact_command") parts.push("this exact command");
    else if (kind === "workspace_edits") parts.push("all edits inside this workspace");
    else {
      const text = kind !== undefined && subject ? grantScopeText[kind]?.(subject) : undefined;
      if (text === undefined) return undefined;
      parts.push(text);
    }
  }
  return parts.join(", ");
}

/** Names the scope in the label itself: phones have no tooltip to show a warning in. */
function withGrantScope(option: ProviderApprovalOption, scopes: unknown): ProviderApprovalOption {
  if (option.decision !== "acceptForSession" && option.decision !== "acceptAlways") return option;
  const covered = grantText(scopes) ?? "more than this request (Vibe did not say what)";
  return {
    ...option,
    label:
      option.decision === "acceptAlways"
        ? `Always allow, in every project: ${covered}`
        : `Allow for this session: ${covered}`,
  };
}

const MAX_INPUT_CHARS = 4_000;

/** The arguments of a call whose card would otherwise only name the tool. */
function inputText(input: unknown): string | undefined {
  const record = asRecord(input);
  if (!record || Object.keys(record).length === 0) return undefined;
  const text = JSON.stringify(record, null, 2);
  return text.length <= MAX_INPUT_CHARS
    ? text
    : `${text.slice(0, MAX_INPUT_CHARS)}\n[cut: ${text.length - MAX_INPUT_CHARS} more characters not shown]`;
}

/** Vibe's approval result for a T3 decision. A decision Vibe does not know cancels the turn. */
export function vibeApprovalResult(
  decision: ProviderApprovalDecision | undefined,
  feedback?: string,
) {
  const type =
    [...approvalChoices].find(([, option]) => option.decision === decision)?.[0] ?? "cancel_turn";
  return { type: "approval" as const, decision: { type }, ...(feedback ? { feedback } : {}) };
}

export function refuseVibeCallback(params: unknown) {
  const callbackId = nonBlank(asRecord(asRecord(params)?.["callback"])?.["callbackId"]);
  return callbackId === undefined ? { accepted: false } : { callbackId, accepted: false };
}

export function vibeCallback(params: unknown) {
  const request = asRecord(params);
  const callback = asRecord(request?.["callback"]);
  const callbackId = nonBlank(callback?.["callbackId"]);
  const detail = asRecord(callback?.["detail"]);
  const kind = detail?.["kind"];
  if (!callbackId || (kind !== "approval" && kind !== "user_input")) return undefined;
  const questions: OrchestrationV2UserInputQuestion[] = [];
  if (kind === "user_input") {
    const request = asRecord(detail?.["request"]);
    if (!Array.isArray(request?.["questions"])) return undefined;
    for (const [index, value] of request["questions"].entries()) {
      const question = asRecord(value);
      const prompt = nonBlank(question?.["question"]);
      if (!prompt || !Array.isArray(question?.["options"])) return undefined;
      const options: OrchestrationV2UserInputQuestion["options"][number][] = [];
      for (const value of question["options"]) {
        const option = asRecord(value);
        const label = nonBlank(option?.["label"]);
        if (!label) return undefined;
        options.push({ label, description: nonBlank(option?.["description"]) ?? label });
      }
      questions.push({
        id: `question-${index}`,
        header: nonBlank(question?.["header"]) ?? `Question ${index + 1}`,
        question: prompt,
        options,
        multiSelect: question["multiSelect"] === true,
        allowCustomAnswer: question["hideOther"] !== true,
      });
    }
    if (questions.length === 0) return undefined;
  }
  const sessionId = nonBlank(callback?.["sessionId"]) ?? nonBlank(request?.["sessionId"]);
  const turnId = nonBlank(callback?.["turnId"]);
  const effect = asRecord(detail?.["effect"]);
  const input = asRecord(effect?.["input"]);
  const command = nonBlank(input?.["command"]);
  const filePath = nonBlank(input?.["filePath"]);
  const approvalKind: ProviderRequestKind =
    effect?.["kind"] === "shell"
      ? "command"
      : effect?.["kind"] === "file_read"
        ? "file-read"
        : effect?.["kind"] === "file_edit" || effect?.["kind"] === "file_write"
          ? "file-change"
          : "permission";
  const display = asRecord(effect?.["display"]);
  const named = nonBlank(display?.["message"]) ?? nonBlank(effect?.["toolName"]);
  const prompt =
    command ??
    filePath ??
    ([named, inputText(effect?.["input"])].filter((part) => part !== undefined).join("\n") ||
      undefined);
  const reason = nonBlank(detail?.["reason"]);
  const choices = detail?.["choices"];
  const grantScopes = asRecord(detail?.["grantScopes"]);
  const options = Array.isArray(choices)
    ? choices.flatMap((choice: unknown) => {
        const option = typeof choice === "string" ? approvalChoices.get(choice) : undefined;
        return option ? [withGrantScope(option, grantScopes?.[choice as string])] : [];
      })
    : undefined;
  return {
    callbackId,
    ...(sessionId === undefined ? {} : { sessionId }),
    ...(turnId === undefined ? {} : { turnId }),
    kind: kind === "user_input" ? ("user_input" as const) : approvalKind,
    questions,
    ...(kind === "approval" && prompt !== undefined ? { prompt } : {}),
    ...(kind === "approval" && reason !== undefined ? { reason } : {}),
    ...(kind === "approval" && options !== undefined ? { options } : {}),
  };
}

export function vibeQuestionResult(
  questions: ReadonlyArray<OrchestrationV2UserInputQuestion>,
  answers: ProviderUserInputAnswers,
  cancelled: boolean,
) {
  return {
    type: "user_input" as const,
    result: {
      answers: cancelled
        ? []
        : questions.map((question) => {
            const value = answers[question.id];
            const answer = Array.isArray(value) ? value.join(", ") : String(value ?? "");
            return {
              question: question.question,
              answer,
              isOther:
                !question.options.some((option) => option.label === answer) &&
                !Array.isArray(value),
            };
          }),
      cancelled,
    },
  };
}
