import { useAtomValue } from "@effect/atom-react";

import { preferencesAtom } from "../../state/preferences.ts";

export function useReadAloudSettings() {
  return useAtomValue(preferencesAtom, (preferences) => preferences.readAloud);
}
