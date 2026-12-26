import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { defineProviderClient } from "@t3tools/provider-core/client";

import { VibeSettings } from "./settings.ts";

export const vibeClient = defineProviderClient({
  driverKind: ProviderDriverKind.make("vibe"),
  label: "Vibe",
  featured: false,
  modelFamilies: ["Mistral ", "Devstral"],
  acpRegistryAgentIds: ["mistral-vibe"],
  settingsSchema: VibeSettings,
  badgeLabel: "Early Access",
  signInKey: {
    name: "MISTRAL_API_KEY",
    label: "API key",
    placeholder: "Paste API key",
    action: "Use API key",
    choice: "Sign in, or use an API key.",
  },
  icon: {
    viewBox: "0 0 32 32",
    fill: { light: "#FA500F", dark: "#FA500F" },
    paths: [
      {
        d: "M6 6h4v4h4v4h4v-4h4V6h4v16h4v4H18v-4h4v-4h-4v4h-4v-4h-4v4h4v4H2v-4h4V6Z",
      },
    ],
  },
});
