import { readAloudProviderCapabilities } from "@t3tools/client-runtime/read-aloud";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { READ_ALOUD_SPEEDS } from "@t3tools/contracts/readAloud";
import { msg } from "gt-i18n";
import { useEffect, useSyncExternalStore } from "react";
import { Text, View } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import { savePreferences } from "../../state/preferences.ts";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { chooseOption, showAlert } from "../../ui/uikit.ts";
import { readAloudController } from "./playback.ts";
import { useReadAloudSettings } from "./useReadAloudSettings.ts";

export function ReadAloudBar(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const m = useMessages();
  const theme = useTheme();
  const settings = useReadAloudSettings();
  const capabilities = readAloudProviderCapabilities(settings.provider);
  const state = useSyncExternalStore(
    readAloudController.subscribe,
    readAloudController.getSnapshot,
  );
  const highlight = useSyncExternalStore(
    readAloudController.subscribeHighlight,
    readAloudController.getHighlight,
  );
  const prefix = `${props.environmentId}:${props.threadId}:`;
  useEffect(
    () => () => {
      if (readAloudController.getSnapshot().id?.startsWith(prefix)) readAloudController.stop();
    },
    [prefix],
  );
  const id = state.id;
  if (
    !id?.startsWith(prefix) ||
    (state.status !== "loading" && state.status !== "playing" && state.status !== "paused")
  )
    return null;

  const hostAudio = capabilities.audioLocation === "environment";
  const word =
    capabilities.wordHighlighting && highlight?.id === id ? highlight.word.cue?.text : undefined;
  const status =
    state.status === "loading"
      ? hostAudio
        ? m(msg`Starting on the selected environment`)
        : m(msg`Preparing to read`)
      : hostAudio
        ? m(msg`Playing on the selected environment, not this device`)
        : state.status === "paused"
          ? m(msg`Paused`)
          : word
            ? m(msg`Current word: ${{ word }}`)
            : m(msg`Reading aloud`);
  const chooseSpeed = async () => {
    const index = await chooseOption(
      m(msg`Playback speed`),
      READ_ALOUD_SPEEDS.map((speed) => ({
        title: `${speed}×`,
        selected: speed === settings.speed,
      })),
    );
    const speed = READ_ALOUD_SPEEDS[index];
    if (speed === undefined || speed === settings.speed) return;
    await savePreferences({ readAloud: { ...settings, speed } });
    void readAloudController.setSpeed(speed)?.catch((error: unknown) => {
      void showAlert(m(msg("Could not change playback speed")), String(error));
    });
  };

  return (
    <View
      layout={{
        minHeight: 48,
        flexDirection: "row",
        alignItems: "center",
        gap: 4,
        paddingLeft: 12,
        paddingRight: 4,
        paddingTop: 4,
        paddingBottom: 4,
      }}
      style={{ background: theme.groupedCard, cornerRadius: 16 }}
    >
      <Text
        fontSize={14}
        fontWeight={word ? "medium" : "regular"}
        color={word ? theme.primaryText : theme.foreground}
        numberOfLines={2}
        layout={{ flex: 1, flexShrink: 1 }}
      >
        {status}
      </Text>
      {capabilities.pause && state.status !== "loading" ? (
        <BarButton
          label={state.status === "paused" ? m(msg`Resume`) : m(msg`Pause`)}
          onPress={() => {
            if (state.status === "paused") void readAloudController.resume();
            else readAloudController.pause();
          }}
        />
      ) : null}
      {capabilities.speed ? (
        <BarButton label={`${settings.speed}×`} onPress={() => void chooseSpeed()} />
      ) : null}
      <BarButton label={m(msg`Stop`)} onPress={readAloudController.stop} />
    </View>
  );
}

function BarButton(props: { readonly label: string; readonly onPress: () => void }) {
  const theme = useTheme();
  return (
    <Pressable
      onPress={props.onPress}
      layout={{
        minWidth: 44,
        minHeight: 40,
        alignItems: "center",
        justifyContent: "center",
        paddingLeft: 8,
        paddingRight: 8,
      }}
    >
      <Text fontSize={14} fontWeight="medium" color={theme.primaryText} numberOfLines={1}>
        {props.label}
      </Text>
    </Pressable>
  );
}
