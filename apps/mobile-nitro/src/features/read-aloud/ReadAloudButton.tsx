import { readAloudButtonAction } from "@t3tools/client-runtime/read-aloud";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { msg } from "gt-i18n";
import { useEffect, useSyncExternalStore } from "react";

import { useMessages } from "../../i18n/messages.ts";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { showAlert } from "../../ui/uikit.ts";
import { readAloudController, warmReadAloud } from "./playback.ts";
import { useReadAloudSettings } from "./useReadAloudSettings.ts";

export function ReadAloudButton(props: {
  readonly id: string;
  readonly text: string;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly windowsDrivePaths?: boolean | undefined;
}) {
  const m = useMessages();
  const theme = useTheme();
  const settings = useReadAloudSettings();
  const id = `${props.environmentId}:${props.threadId}:${props.id}`;
  const action = useSyncExternalStore(readAloudController.subscribe, () =>
    readAloudButtonAction(readAloudController.getSnapshot(), id),
  );
  useEffect(() => warmReadAloud(settings), [settings]);
  if (settings.provider === "off") return null;

  const hostAudio = settings.provider === "vibe";
  const reading = action !== "read";
  const label = hostAudio
    ? action === "stop" || action === "cancel"
      ? m(msg`Stop narration on the selected environment`)
      : m(msg`Narrate on the selected environment`)
    : action === "stop" || action === "cancel"
      ? m(msg`Stop reading`)
      : action === "resume"
        ? m(msg`Resume reading`)
        : m(msg`Read aloud`);
  return (
    <Pressable
      accessibilityTitle={label}
      onPress={() => {
        void readAloudController
          .toggle(id, props.text, settings, { windowsDrivePaths: props.windowsDrivePaths })
          .then(() => {
            const state = readAloudController.getSnapshot();
            if (state.id === id && state.status === "error")
              void showAlert(m(msg("Could not read aloud")), state.error ?? label);
          });
      }}
      layout={{ width: 30, height: 30, alignItems: "center", justifyContent: "center" }}
    >
      <Icon name="speaker.wave.2" size={13} color={reading ? theme.foreground : theme.iconSubtle} />
    </Pressable>
  );
}
