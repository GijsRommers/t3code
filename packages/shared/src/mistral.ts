import type { MistralIssue } from "@t3tools/contracts/speech";

// https://docs.mistral.ai/resources/error-glossary
export function mistralIssue(status: unknown, code: unknown): MistralIssue | undefined {
  if (status === 401 || status === 403 || code === "invalid_api_key") return "auth";
  switch (typeof code === "number" ? String(code) : code) {
    case "2304":
      return "vibe";
    case "2303":
    case "insufficient_quota":
    case "quota_exceeded":
      return "quota";
    case "2300":
    case "2309":
    case "2310":
    case "2311":
    case "2312":
    case "2313":
      return "spending";
    case "2308":
      return "credits";
    case "2306":
    case "2314":
      return "plan";
    case "2302":
      return "invoice";
    case "model_billing_denied":
    case "completion_billing_denied":
      return "billing";
    case "3505":
    case "3801":
      return "capacity";
    case "1300":
    case "rate_limit_exceeded":
      return "throttle";
  }
  return status === 402 ? "billing" : status === 429 ? "throttle" : undefined;
}
