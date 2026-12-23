import { useAtomValue } from "@effect/atom-react";
import {
  readAloudSelectionUnavailable,
  readAloudCatalogKey,
  vibeNarrationProviders,
} from "@t3tools/client-runtime/read-aloud";
import {
  getSpeechSynthesisModels,
  getVibeNarrationModels,
} from "@t3tools/client-runtime/voice-input";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  CloudSpeechSynthesisProvider,
  READ_ALOUD_LABELS,
  type ReadAloudSettings,
  type SpeechSynthesisCatalog,
} from "@t3tools/contracts/readAloud";
import * as Option from "effect/Option";
import { msg } from "gt-i18n";
import { useEffect, useState } from "react";
import { useMessages } from "../../i18n/messages.ts";
import { environmentPresentations } from "../../state/environments.ts";
import { savePreferences } from "../../state/preferences.ts";
import { environmentSession } from "../../state/server.ts";
import { runSpeech } from "../../state/voice.ts";
import { GroupedRow, GroupedSection } from "../../ui/Grouped.tsx";
import { alert, chooseOption, confirmAlert } from "../../ui/uikit.ts";
import { readAloudController } from "../read-aloud/playback.ts";
import { useReadAloudSettings } from "../read-aloud/useReadAloudSettings.ts";

type Source = Pick<ReadAloudSettings, "provider" | "environmentId" | "providerInstanceId"> & {
  title: string;
};

export function ReadAloudSection(props: { openCloud: (id: EnvironmentId) => void }) {
  const m = useMessages();
  const settings = useReadAloudSettings();
  const environments = useAtomValue(environmentPresentations.presentationsAtom);
  const providers = useAtomValue(environmentPresentations.providersByEnvironmentAtom);
  const sources: Source[] = [{ provider: "off", environmentId: null, title: m(msg("Off")) }];
  for (const {
    entry: {
      target: { environmentId, label },
    },
  } of environments.values()) {
    for (const provider of CloudSpeechSynthesisProvider.literals) {
      sources.push({ provider, environmentId, title: READ_ALOUD_LABELS[provider] + " · " + label });
    }
    for (const instance of vibeNarrationProviders(providers.get(environmentId) ?? [])) {
      sources.push({
        provider: "vibe",
        environmentId,
        providerInstanceId: instance.instanceId,
        title: "Vibe · " + (instance.displayName ?? instance.driver) + " · " + label,
      });
    }
  }
  const selected = (source: Source) =>
    source.provider === settings.provider &&
    source.environmentId === settings.environmentId &&
    (source.providerInstanceId ?? null) === (settings.providerInstanceId ?? null);
  const change = (patch: Partial<ReadAloudSettings>) => {
    readAloudController.stop();
    void savePreferences({ readAloud: { ...settings, ...patch } }).catch(() =>
      alert(m(msg("Could not save settings")), m(msg("Read aloud"))),
    );
  };
  const choose = async () => {
    const source =
      sources[
        await chooseOption(
          m(msg("Read aloud")),
          sources.map((s) => ({ title: s.title, selected: selected(s) })),
        )
      ];
    if (!source || selected(source)) return;
    const { provider, environmentId, providerInstanceId } = source;
    if (
      provider !== "off" &&
      !(await confirmAlert({
        title: source.title,
        message:
          provider === "vibe"
            ? m(
                msg(
                  "Vibe summarizes the reply and plays audio on the selected environment. Anyone nearby can hear it.",
                ),
              )
            : m(
                msg(
                  "Replies you play are sent to this provider and billed to the environment’s dictation API key.",
                ),
              ),
        confirmTitle: m(msg("Continue")),
      }))
    )
      return;
    change({
      provider,
      environmentId,
      providerInstanceId: providerInstanceId ?? null,
      model: "",
      voice: "",
    });
  };
  const id = settings.environmentId;
  return (
    <GroupedSection
      title={m(msg("Read aloud"))}
      footer={
        settings.provider === "vibe"
          ? m(msg("Audio plays on the selected environment, not this phone"))
          : undefined
      }
    >
      <GroupedRow
        title={m(msg("Provider"))}
        subtitle={sources.find(selected)?.title ?? m(msg("Unavailable"))}
        onPress={() => void choose()}
        chevron
      />
      {id && settings.provider !== "off" && settings.provider !== "system" ? (
        <>
          <Catalog
            key={readAloudCatalogKey(settings)}
            environmentId={id}
            settings={settings}
            change={change}
          />
          {settings.provider !== "vibe" && settings.provider !== "local" ? (
            <GroupedRow title={m(msg("API key"))} onPress={() => props.openCloud(id)} chevron />
          ) : null}
        </>
      ) : null}
    </GroupedSection>
  );
}

function Catalog(props: {
  environmentId: EnvironmentId;
  settings: ReadAloudSettings;
  change: (patch: Partial<ReadAloudSettings>) => void;
}) {
  const m = useMessages();
  const {
    settings: { provider, providerInstanceId, model, voice },
    change,
  } = props;
  const connection = Option.getOrNull(
    useAtomValue(environmentSession.preparedConnectionValueAtom(props.environmentId)),
  );
  const [version, refresh] = useState(0);
  const [result, setResult] = useState<{
    version: number;
    connection: typeof connection;
    catalog: SpeechSynthesisCatalog | null;
  }>();
  useEffect(() => {
    if (!connection || provider === "off" || provider === "system") return;
    const abort = new AbortController();
    const finish = (catalog: SpeechSynthesisCatalog | null) => {
      if (!abort.signal.aborted) setResult({ version, connection, catalog });
    };
    const request =
      provider === "vibe"
        ? providerInstanceId
          ? runSpeech(getVibeNarrationModels(connection, providerInstanceId), abort.signal)
          : Promise.resolve(null)
        : runSpeech(getSpeechSynthesisModels(connection, provider), abort.signal);
    void request.then(finish, () => finish(null));
    return () => abort.abort();
  }, [provider, providerInstanceId, connection, version]);
  const catalog =
    result?.connection === connection && result.version === version ? result.catalog : undefined;
  const models = catalog?.models ?? [];
  const current = models.find((item) => item.id === (model || catalog?.defaultModel));
  const voices = current?.voices ?? [];
  const status = !connection
    ? m(msg("Not connected"))
    : catalog === undefined
      ? m(msg("Loading speech models…"))
      : !catalog
        ? m(msg("Could not load speech models."))
        : catalog.error ||
          (!models.length
            ? m(
                msg(
                  "No speech models are available. Check the provider configuration or refresh the catalog.",
                ),
              )
            : readAloudSelectionUnavailable(props.settings, catalog)
              ? m(msg("Choose a new model or voice."))
              : "");
  const pickModel = async () => {
    const next =
      models[
        await chooseOption(
          m(msg("Model")),
          models.map((item) => ({ title: item.name, selected: item === current })),
        )
      ];
    if (next) change({ model: next.id, voice: "" });
  };
  const name = (id: string) => current?.voiceNames?.[id] ?? id;
  const pickVoice = async () => {
    const next =
      voices[
        await chooseOption(
          m(msg("Voice")),
          voices.map((id) => ({ title: name(id), selected: id === (voice || voices[0]) })),
        )
      ];
    if (next) change({ voice: next });
  };
  return (
    <>
      <GroupedRow
        title={m(msg("Model"))}
        subtitle={current?.name || model || undefined}
        disabled={!models.length}
        onPress={() => void pickModel()}
        chevron
      />
      {voices.length && catalog?.supportsVoiceSelection ? (
        <GroupedRow
          title={m(msg("Voice"))}
          subtitle={name(voice || voices[0] || "")}
          onPress={() => void pickVoice()}
          chevron
        />
      ) : null}
      <GroupedRow
        title={m(msg("Refresh speech models"))}
        subtitle={status || undefined}
        disabled={!connection || catalog === undefined}
        onPress={() => refresh((v) => v + 1)}
      />
    </>
  );
}
