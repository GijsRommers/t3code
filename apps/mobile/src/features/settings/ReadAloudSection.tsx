import { resolveEnvironmentMachineKind } from "@t3tools/contracts/server";
import { EnvironmentMachineSymbol } from "../../components/EnvironmentMachineSymbol";
import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import * as Speech from "expo-speech";
import { plural, part, T, useGT } from "gt-react-native";
import { ScrollView, TextInput, View } from "react-native";
import { AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  CloudSpeechSynthesisProvider,
  READ_ALOUD_LABELS,
  READ_ALOUD_SPEEDS,
  EMPTY_SPEECH_SYNTHESIS_CATALOG,
  WORD_TIMING_MODEL_ID,
  type ReadAloudSettings,
  type SpeechSynthesisCatalog,
} from "@t3tools/contracts/readAloud";
import { CLOUD_SPEECH_PROVIDER_NAMES, type CloudSpeechKeys } from "@t3tools/contracts/speech";
import {
  cancelSpeechSynthesisModelDownload,
  downloadSpeechSynthesisModel,
  getCloudSpeechKeys,
  getSpeechSynthesisModels,
  getVibeNarrationModels,
  isSpeechModelBusyError,
  removeSpeechSynthesisModel,
  setCloudSpeechKey,
  speechModelDownloadErrorDetail,
} from "@t3tools/client-runtime/voice-input";
import {
  readAloudSelectionUnavailable,
  readAloudCatalogKey,
  vibeNarrationProviders,
} from "@t3tools/client-runtime/read-aloud";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { saveMobilePreferences } from "../../state/preferences";
import { useAtomCommand } from "../../state/use-atom-command";
import { useEnvironments } from "../../state/environments";
import { environmentPresentations } from "../../state/presentation";
import { useEnvironmentScope, usePreparedConnection } from "../../state/session";
import { AppText as Text } from "../../components/ui/AppText";
import { ListSection } from "../../components/ui/ListSection";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../components/ui/ListChoiceRow";
import { ListToggleRow } from "../../components/ui/ListToggleRow";
import { Sheet } from "../../components/ui/Sheet";
import { Button } from "../../components/ui/Button";
import * as Dialog from "../../components/ui/Dialog";
import { OpenRouterSignIn } from "./OpenRouterSignIn";
import { CatalogPicker } from "./CatalogPicker";
import { runSpeech } from "../voice-input/voiceDestination";
import { readAloudController } from "../read-aloud/playback";
import { useReadAloudSettings } from "../read-aloud/useReadAloudSettings";

export function ReadAloudSection() {
  const gt = useGT();
  const speedFormat = new Intl.NumberFormat(useFormattingLocale());
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const settings = useReadAloudSettings();
  const prepared = Option.getOrNull(usePreparedConnection(settings.environmentId));
  const canManage = useEnvironmentScope(settings.environmentId, AuthSettingsWriteScope);
  const { environments } = useEnvironments();
  const providersByEnvironment = useAtomValue(environmentPresentations.providersByEnvironmentAtom);

  const [sheet, setSheet] = useState<"source" | "model" | "voice" | "speed" | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- The preview belongs to this screen, so leaving it stops the sample.
  useEffect(
    () => () => {
      if (readAloudController.getSnapshot().id === "preview") readAloudController.stop();
    },
    [],
  );
  const [catalogVersion, setCatalogVersion] = useState(0);
  const catalogKey = readAloudCatalogKey(settings);
  const [catalogState, setCatalogState] = useState<{
    key: string;
    version: number;
    catalog: SpeechSynthesisCatalog;
    failed: boolean;
    /** Which hosted providers have a key on the environment, for a hosted provider. */
    keys: CloudSpeechKeys | null;
  }>({
    key: "",
    version: -1,
    catalog: EMPTY_SPEECH_SYNTHESIS_CATALOG,
    failed: false,
    keys: null,
  });
  const catalog =
    catalogState.key === catalogKey ? catalogState.catalog : EMPTY_SPEECH_SYNTHESIS_CATALOG;
  const catalogRefreshing =
    catalogState.key !== catalogKey || catalogState.version !== catalogVersion;
  const catalogError =
    catalogState.key === catalogKey && catalogState.version === catalogVersion
      ? catalogState.failed
        ? gt`Could not load speech models. Check the environment connection and speech server setup.`
        : catalog.error ||
          (catalog.models.length && readAloudSelectionUnavailable(settings, catalog)
            ? gt`Choose a new model or voice.`
            : "")
      : "";
  const model = settings.model || catalog.defaultModel;
  const [voices, setVoices] = useState<Speech.Voice[]>([]);
  const [error, setError] = useState("");
  const [key, setKey] = useState("");
  const keyRequestVersion = useRef(0);
  const installSourceVersion = useRef(0);
  const state = useSyncExternalStore(
    readAloudController.subscribe,
    readAloudController.getSnapshot,
  );
  const change = (patch: Partial<ReadAloudSettings>) => {
    readAloudController.stop();
    const readAloud = { ...settings, ...patch };
    if (readAloud.provider !== "vibe") readAloud.providerInstanceId = null;
    if (
      readAloud.provider !== settings.provider ||
      readAloud.environmentId !== settings.environmentId ||
      readAloud.providerInstanceId !== settings.providerInstanceId
    ) {
      keyRequestVersion.current++;
      installSourceVersion.current++;
      setKey("");
      setError("");
    }
    void savePreferences({ readAloud });
  };
  const cloud = catalog.apiKeyProvider !== null;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Read installed system voices from the native speech engine.
  useEffect(() => {
    let mounted = true;
    void Speech.getAvailableVoicesAsync().then(
      (value) => {
        if (mounted) setVoices(value);
      },
      () => {},
    );
    return () => {
      mounted = false;
    };
  }, []);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Load models and invalidate speech requests when their environment or provider changes.
  useEffect(() => {
    if (!prepared || settings.provider === "system" || settings.provider === "off") return;
    const abort = new AbortController();
    const keys =
      settings.provider === "local" || settings.provider === "vibe"
        ? null
        : runSpeech(getCloudSpeechKeys(prepared), abort.signal).catch(() => null);
    const catalogRequest =
      settings.provider === "vibe"
        ? settings.providerInstanceId
          ? runSpeech(getVibeNarrationModels(prepared, settings.providerInstanceId), abort.signal)
          : Promise.reject(new Error("Choose a Vibe provider for host narration."))
        : runSpeech(getSpeechSynthesisModels(prepared, settings.provider), abort.signal);
    void Promise.all([catalogRequest, keys]).then(
      ([value, keys]) => {
        if (!abort.signal.aborted)
          setCatalogState({
            key: catalogKey,
            version: catalogVersion,
            catalog: value,
            failed: false,
            keys,
          });
      },
      () => {
        if (!abort.signal.aborted)
          setCatalogState({
            key: catalogKey,
            version: catalogVersion,
            catalog: EMPTY_SPEECH_SYNTHESIS_CATALOG,
            failed: true,
            keys: null,
          });
      },
    );
    return () => {
      abort.abort();
      keyRequestVersion.current++;
    };
  }, [prepared, settings.provider, settings.providerInstanceId, catalogKey, catalogVersion]);
  const selectedModel = catalog.models.find((entry) => entry.id === model);
  const install = settings.provider === "local" ? selectedModel?.install : undefined;
  // Keyed by environment and model, so switching models mid-download doesn't move the spinner.
  const installKey = JSON.stringify([settings.environmentId, selectedModel?.id]);
  const [installing, setInstalling] = useState<string | null>(null);
  const downloading =
    installing === installKey || install?.state === "downloading" || install?.state === "verifying";
  const wordTiming = catalog.wordTimingModel;
  const wordTimingKey = JSON.stringify([settings.environmentId, WORD_TIMING_MODEL_ID]);
  const timingDownloading =
    installing === wordTimingKey ||
    wordTiming?.state === "downloading" ||
    wordTiming?.state === "verifying";
  // Waits for the catalog request in flight; refreshing again would abort it.
  const refreshing = catalogRefreshing;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Poll the environment's download progress while it runs.
  useEffect(() => {
    if ((!downloading && !timingDownloading) || refreshing) return;
    const timer = setTimeout(() => setCatalogVersion((value) => value + 1), 1_000);
    return () => clearTimeout(timer);
  }, [downloading, timingDownloading, refreshing]);
  const selectedTarget = selectedModel ? { id: selectedModel.id, key: installKey } : undefined;
  const changeInstall = (action: "download" | "cancel" | "remove", target = selectedTarget) => {
    if (!prepared || !target) return;
    const requestKey = target.key;
    const sourceVersion = installSourceVersion.current;
    if (action === "download") setInstalling(requestKey);
    setError("");
    void runSpeech(
      action === "download"
        ? downloadSpeechSynthesisModel(prepared, target.id)
        : action === "cancel"
          ? cancelSpeechSynthesisModelDownload(prepared, target.id)
          : removeSpeechSynthesisModel(prepared, target.id),
    )
      .catch((cause) => {
        if (sourceVersion !== installSourceVersion.current) return;
        if (isSpeechModelBusyError(cause)) {
          const busy = gt`Only one model can be downloaded or changed at a time. Wait for the current one to finish, then try again.`;
          setError((current) => current || busy);
          return;
        }
        setError(
          action === "download"
            ? (speechModelDownloadErrorDetail(cause) ??
                gt`Could not download the model. Check the environment’s connection and disk space.`)
            : gt`Could not change the model. Try again.`,
        );
      })
      .finally(() => {
        if (action === "download")
          setInstalling((current) => (current === requestKey ? null : current));
        setCatalogVersion((value) => value + 1);
      });
  };
  const installProgress =
    install?.downloaded === undefined ? 0 : Math.round((install.downloaded / install.size) * 100);
  const voiceChoices =
    settings.provider === "system"
      ? voices.map((voice) => ({ id: voice.identifier, name: voice.name }))
      : (selectedModel?.voices ?? []).map((voice) => ({
          id: voice,
          name: selectedModel?.voiceNames?.[voice] ?? voice,
        }));
  const providerEnvironment = environments.find(
    (environment) => environment.environmentId === settings.environmentId,
  );
  const selectedNativeProvider =
    settings.provider === "vibe" && settings.environmentId
      ? providersByEnvironment
          .get(settings.environmentId)
          ?.find((provider) => provider.instanceId === settings.providerInstanceId)
      : undefined;
  const nativeNarrationProviders = (environmentId: EnvironmentId) =>
    vibeNarrationProviders(providersByEnvironment.get(environmentId) ?? []);
  const remote = settings.provider !== "off" && settings.provider !== "system";
  const catalogStatus =
    prepared && remote && !catalogError
      ? catalogRefreshing
        ? gt`Loading speech models…`
        : catalog.models.length === 0
          ? settings.provider === "vibe"
            ? gt`No WAV narration models are configured. Refresh after changing the Vibe speech configuration.`
            : gt`No speech models are available. Check the provider configuration or refresh the catalog.`
          : ""
      : "";
  const previewUnavailable =
    remote &&
    (!prepared || catalogRefreshing || catalog.models.length === 0 || Boolean(catalogError));
  const keyProvider = catalogState.key === catalogKey ? catalog.apiKeyProvider : null;
  const keySaved = keyProvider ? catalogState.keys?.[keyProvider] : undefined;
  const keyWarning =
    keyProvider && keySaved === false
      ? canManage
        ? gt`${{ environment: providerEnvironment?.label ?? gt`This environment` }} has no ${{ company: CLOUD_SPEECH_PROVIDER_NAMES[keyProvider] }} API key. Add one under Speech API key.`
        : gt`${{ environment: providerEnvironment?.label ?? gt`This environment` }} has no ${{ company: CLOUD_SPEECH_PROVIDER_NAMES[keyProvider] }} API key. Ask an administrator there to add one.`
      : "";
  // Only the preview's failure belongs here; a reply's shows where it was read.
  const previewError = state.id === "preview" ? state.error : undefined;
  const chooseCloud = (provider: CloudSpeechSynthesisProvider, environmentId: EnvironmentId) => {
    const label = environments.find((entry) => entry.environmentId === environmentId)?.label;
    setSheet(null);
    if (settings.provider === provider && settings.environmentId === environmentId) return;
    Dialog.confirm({
      title: gt`Read replies aloud with ${{ name: READ_ALOUD_LABELS[provider] }}?`,
      message: gt`Replies you play are sent to ${{ company: CLOUD_SPEECH_PROVIDER_NAMES[provider] }} through ${{ environment: label ?? gt`this environment` }}, which bills its API key. The key is shared with dictation.`,
      confirmText: gt`Use ${{ provider: READ_ALOUD_LABELS[provider] }}`,
      onConfirm: () => change({ provider, environmentId, model: "", voice: "" }),
    });
  };
  const chooseNative = (
    environmentId: EnvironmentId,
    providerInstanceId: ProviderInstanceId,
    providerName: string,
  ) => {
    const label = environments.find((entry) => entry.environmentId === environmentId)?.label;
    setSheet(null);
    if (
      settings.provider === "vibe" &&
      settings.environmentId === environmentId &&
      settings.providerInstanceId === providerInstanceId
    )
      return;
    Dialog.confirm({
      title: gt`Narrate on ${{ environment: label ?? gt`the selected environment` }}?`,
      message: gt`Audio plays on ${{ environment: label ?? gt`the selected environment` }}, not this phone. Vibe summarizes the response before host narration.`,
      confirmText: gt`Use ${{ provider: providerName }}`,
      onConfirm: () =>
        change({
          provider: "vibe",
          environmentId,
          providerInstanceId,
          model: "",
          voice: "",
        }),
    });
  };
  const removeKey = () => {
    if (!prepared || !keyProvider) return;
    const requestVersion = ++keyRequestVersion.current;
    setError("");
    void runSpeech(setCloudSpeechKey(prepared, keyProvider, null)).then(
      () => {
        if (requestVersion !== keyRequestVersion.current) return;
        setError("");
        setKey("");
        setCatalogVersion((value) => value + 1);
      },
      () => {
        if (requestVersion === keyRequestVersion.current)
          setError(gt`Could not remove the API key.`);
      },
    );
  };
  return (
    <>
      <ListSection
        title={gt`Read aloud`}
        footer={
          settings.provider === "vibe"
            ? gt`Audio plays on ${{ environment: providerEnvironment?.label ?? gt`the selected environment` }}, not this phone. Vibe summarizes the response before host narration.`
            : gt`Hosted providers receive response text through your selected environment, use API billing, and share keys with dictation. A local model runs on that environment. Playback stops when you leave the thread.`
        }
      >
        <ListActionRow
          label={gt`Speech provider`}
          detail={
            settings.provider === "vibe"
              ? gt`${{ provider: selectedNativeProvider?.displayName ?? READ_ALOUD_LABELS.vibe }} on ${{ environment: providerEnvironment?.label ?? gt`unavailable environment` }} (host audio)`
              : settings.provider === "local"
                ? (providerEnvironment?.label ?? gt`Unavailable environment`)
                : settings.provider === "off"
                  ? gt({ context: "read aloud disabled" })`Off`
                  : settings.provider === "system"
                    ? gt`System voices`
                    : gt`${{ provider: READ_ALOUD_LABELS[settings.provider] }} via ${{ environment: providerEnvironment?.label ?? gt`unavailable environment` }}`
          }
          onPress={() => {
            setSheet("source");
          }}
        />
        {remote && prepared ? (
          <ListActionRow
            label={
              settings.provider === "vibe"
                ? gt`Refresh Vibe narration models`
                : gt`Refresh speech models`
            }
            detail={catalogRefreshing ? gt`Loading…` : undefined}
            disabled={catalogRefreshing}
            onPress={() => setCatalogVersion((value) => value + 1)}
          />
        ) : null}
        {settings.provider !== "off" && (
          <>
            {settings.provider !== "system" &&
              catalog.supportsModelSelection &&
              catalog.models.length > 0 && (
                <ListActionRow
                  label={gt({ context: "text-to-speech model setting" })`Model`}
                  detail={selectedModel?.name || model || gt`Choose a model`}
                  onPress={() => setSheet("model")}
                />
              )}
            {(settings.provider === "system" ||
              (catalog.supportsVoiceSelection && catalog.models.length > 0)) && (
              <ListActionRow
                label={gt({ context: "the speaker voice used to read text aloud" })`Voice`}
                detail={
                  voiceChoices.find((voice) => voice.id === settings.voice)?.name ||
                  settings.voice ||
                  gt({ context: "default voice" })`Default`
                }
                onPress={() => setSheet("voice")}
              />
            )}
            {settings.provider !== "vibe" && catalog.supportsSpeed !== false ? (
              <ListActionRow
                label={gt`Speed`}
                detail={gt`${{ speed: speedFormat.format(settings.speed) }}×`}
                onPress={() => setSheet("speed")}
              />
            ) : null}
            {settings.provider !== "vibe" ? (
              <ListToggleRow
                label={gt`Background playback`}
                value={settings.backgroundPlayback}
                onValueChange={(backgroundPlayback) => change({ backgroundPlayback })}
              />
            ) : null}
            <ListToggleRow
              label={gt`Skip code blocks`}
              value={settings.skipCodeBlocks}
              onValueChange={(skipCodeBlocks) => change({ skipCodeBlocks })}
            />
            <ListActionRow
              label={
                state.id === "preview" && state.status !== "error"
                  ? settings.provider === "vibe"
                    ? gt`Stop host preview`
                    : gt`Stop preview`
                  : settings.provider === "vibe"
                    ? gt`Play host preview`
                    : gt`Play preview`
              }
              detail={
                settings.provider === "vibe"
                  ? gt`Audio plays on the selected environment, not this phone`
                  : undefined
              }
              disabled={previewUnavailable}
              onPress={() =>
                state.id === "preview" && state.status !== "error"
                  ? readAloudController.stop()
                  : void readAloudController.start(
                      "preview",
                      gt`This is T3 Code. Your agent’s response is ready to read aloud.`,
                      settings,
                    )
              }
            />
          </>
        )}
      </ListSection>
      {install && prepared && selectedModel && (
        <ListSection
          title={gt`Local model`}
          footer={gt`Runs on the selected environment, so replies are read without leaving it.`}
        >
          {downloading ? (
            <ListActionRow
              label={gt`Cancel ${{ name: selectedModel.name }} download`}
              detail={
                install.state === "verifying"
                  ? gt`Verifying…`
                  : gt`${{ percent: installProgress }}% downloaded`
              }
              disabled={!canManage}
              onPress={() => changeInstall("cancel")}
            />
          ) : install.state === "installed" ? (
            <ListActionRow
              label={gt`Remove ${{ name: selectedModel.name }}`}
              detail={gt`Installed`}
              tone="danger"
              disabled={!canManage}
              onPress={() => changeInstall("remove")}
            />
          ) : (
            <ListActionRow
              label={gt`Download ${{ name: selectedModel.name }}`}
              detail={gt`${{ size: Math.round(install.size / 1024 / 1024) }} MB`}
              disabled={!canManage}
              onPress={() => changeInstall("download")}
            />
          )}
        </ListSection>
      )}
      {wordTiming && prepared && settings.provider !== "off" && (
        <ListSection
          title={gt`Word timing`}
          footer={gt`Follows each spoken word exactly and starts reading right at the word you pick. Without it, the highlight is estimated. The model is for non-commercial use only.`}
        >
          {timingDownloading ? (
            <ListActionRow
              label={gt`Cancel word timing download`}
              detail={
                wordTiming.state === "verifying"
                  ? gt`Verifying…`
                  : gt`${{
                      percent:
                        wordTiming.downloaded === undefined
                          ? 0
                          : Math.round((wordTiming.downloaded / wordTiming.size) * 100),
                    }}% downloaded`
              }
              disabled={!canManage}
              onPress={() =>
                changeInstall("cancel", { id: WORD_TIMING_MODEL_ID, key: wordTimingKey })
              }
            />
          ) : wordTiming.state === "installed" ? (
            <ListActionRow
              label={gt`Delete the word timing model`}
              detail={gt`Installed`}
              tone="danger"
              disabled={!canManage}
              onPress={() =>
                changeInstall("remove", { id: WORD_TIMING_MODEL_ID, key: wordTimingKey })
              }
            />
          ) : (
            <ListActionRow
              label={gt`Download the word timing model`}
              detail={gt`${{ size: Math.round(wordTiming.size / 1024 / 1024) }} MB`}
              disabled={!canManage}
              onPress={() =>
                changeInstall("download", { id: WORD_TIMING_MODEL_ID, key: wordTimingKey })
              }
            />
          )}
        </ListSection>
      )}
      {cloud && prepared && canManage && (
        <ListSection
          title={gt`Speech API key`}
          footer={
            keySaved
              ? gt`Leave this empty to keep using the key already saved for dictation.`
              : undefined
          }
        >
          <View className="gap-3 p-4">
            {catalog.apiKeyProvider === "openrouter" && (
              <OpenRouterSignIn
                prepared={prepared}
                onSignedIn={() => setCatalogVersion((value) => value + 1)}
              />
            )}
            <TextInput
              accessibilityLabel={gt`Read-aloud API key`}
              secureTextEntry
              autoCapitalize="none"
              autoCorrect={false}
              autoComplete="off"
              textContentType="none"
              importantForAutofill="no"
              className="rounded-lg border border-border-subtle px-3 py-2 text-foreground"
              value={key}
              onChangeText={setKey}
            />
            <Button
              label={gt`Save key`}
              size="compact"
              disabled={!key.trim()}
              onPress={() => {
                if (!catalog.apiKeyProvider) return;
                const requestVersion = ++keyRequestVersion.current;
                setError("");
                void runSpeech(
                  setCloudSpeechKey(prepared, catalog.apiKeyProvider, key.trim()),
                ).then(
                  () => {
                    if (requestVersion !== keyRequestVersion.current) return;
                    setError("");
                    setKey("");
                    setCatalogVersion((value) => value + 1);
                  },
                  () => {
                    if (requestVersion === keyRequestVersion.current)
                      setError(gt`Could not save the API key.`);
                  },
                );
              }}
            />
            {keySaved && keyProvider && (
              <Button
                label={gt`Remove shared API key`}
                size="compact"
                onPress={() =>
                  Dialog.confirm({
                    title: gt`Remove the ${{ company: CLOUD_SPEECH_PROVIDER_NAMES[keyProvider] }} key?`,
                    message: gt`Everyone using ${{ company: CLOUD_SPEECH_PROVIDER_NAMES[keyProvider] }} for dictation or read aloud on ${{ environment: providerEnvironment?.label ?? gt`this environment` }} will lose access.`,
                    confirmText: gt`Remove key`,
                    destructive: true,
                    onConfirm: removeKey,
                  })
                }
              />
            )}
          </View>
        </ListSection>
      )}
      {catalogStatus ? (
        <Text className="text-sm text-foreground-secondary">{catalogStatus}</Text>
      ) : null}
      {(error || keyWarning || catalogError || previewError) && (
        <Text accessibilityRole="alert" className="text-sm text-danger-foreground">
          {error || keyWarning || catalogError || previewError}
        </Text>
      )}
      {sheet && (
        <Sheet
          title={
            sheet === "source"
              ? gt`Speech provider`
              : sheet === "model"
                ? gt({ context: "text-to-speech model setting" })`Model`
                : sheet === "speed"
                  ? gt`Speed`
                  : gt({ context: "the speaker voice used to read text aloud" })`Voice`
          }
          onClose={() => setSheet(null)}
        >
          {/* Starts below the sheet's translucent header, which otherwise covers the first row. */}
          <ScrollView
            contentInsetAdjustmentBehavior="automatic"
            keyboardShouldPersistTaps="handled"
            contentContainerClassName="gap-3 px-5 pt-2 pb-8"
          >
            {sheet === "source" ? (
              <>
                <ListSection>
                  {(["off", "system"] as const).map((provider) => (
                    <ListChoiceRow
                      key={provider}
                      label={
                        provider === "off"
                          ? gt({ context: "read aloud disabled" })`Off`
                          : gt`System voices`
                      }
                      selected={settings.provider === provider}
                      onPress={() => {
                        change({ provider, model: "", voice: "", environmentId: null });
                        setSheet(null);
                      }}
                    />
                  ))}
                </ListSection>
                {environments.length > 0 && (
                  <ListSection title={gt`On an environment`}>
                    {environments.map((environment) => (
                      <ListChoiceRow
                        key={environment.environmentId}
                        leading={
                          <EnvironmentMachineSymbol
                            kind={resolveEnvironmentMachineKind(environment.serverConfig)}
                            size={22}
                            tintColorClassName="accent-icon-muted"
                          />
                        }
                        label={environment.label}
                        selected={
                          settings.provider === "local" &&
                          settings.environmentId === environment.environmentId
                        }
                        onPress={() => {
                          change({
                            provider: "local",
                            environmentId: environment.environmentId,
                            model: "",
                            voice: "",
                          });
                          setSheet(null);
                        }}
                      />
                    ))}
                  </ListSection>
                )}
                {environments.map((environment) => (
                  <ListSection
                    key={environment.environmentId}
                    title={gt`Cloud via ${{ environment: environment.label }}`}
                  >
                    {CloudSpeechSynthesisProvider.literals.map((provider) => (
                      <ListChoiceRow
                        key={provider}
                        label={READ_ALOUD_LABELS[provider]}
                        selected={
                          settings.provider === provider &&
                          settings.environmentId === environment.environmentId
                        }
                        onPress={() => chooseCloud(provider, environment.environmentId)}
                      />
                    ))}
                  </ListSection>
                ))}
                {environments.map((environment) => {
                  const providers = nativeNarrationProviders(environment.environmentId);
                  if (providers.length === 0) return null;
                  return (
                    <ListSection
                      key={`narration:${environment.environmentId}`}
                      title={gt`Host narration on ${{ environment: environment.label }} (audio plays there)`}
                    >
                      {providers.map((provider) => (
                        <ListChoiceRow
                          key={provider.instanceId}
                          label={provider.displayName ?? provider.driver}
                          selected={
                            settings.provider === "vibe" &&
                            settings.environmentId === environment.environmentId &&
                            settings.providerInstanceId === provider.instanceId
                          }
                          onPress={() =>
                            chooseNative(
                              environment.environmentId,
                              provider.instanceId,
                              provider.displayName ?? provider.driver,
                            )
                          }
                        />
                      ))}
                    </ListSection>
                  );
                })}
              </>
            ) : sheet === "speed" ? (
              <ListSection>
                {READ_ALOUD_SPEEDS.map((speed) => (
                  <ListChoiceRow
                    key={speed}
                    label={gt`${{ speed: speedFormat.format(speed) }}×`}
                    selected={settings.speed === speed}
                    onPress={() => {
                      change({ speed });
                      setSheet(null);
                    }}
                  />
                ))}
              </ListSection>
            ) : sheet === "model" ? (
              <CatalogPicker
                items={catalog.models}
                value={settings.model || catalog.defaultModel}
                onChange={(model) => {
                  change({ model: model.id, voice: "" });
                  setSheet(null);
                }}
                searchLabel={gt`Search speech models`}
                placeholder={gt`Search speech models`}
                empty={<T>No speech model matches.</T>}
                showAllLabel={(count) =>
                  gt`${plural({ count }, { one: part`Show all ${{ count }} models`, other: part`Show all ${{ count }} models` })}`
                }
                describe={(model) =>
                  model.install ? (model.recommended ? gt`Recommended` : undefined) : model.id
                }
              />
            ) : voiceChoices.length === 0 ? (
              <ListSection>
                <View className="p-4">
                  <TextInput
                    accessibilityLabel={gt`Read-aloud voice`}
                    placeholder={gt`Default voice`}
                    value={settings.voice}
                    onChangeText={(voice) => change({ voice })}
                    autoCapitalize="none"
                    autoCorrect={false}
                    className="rounded-lg border border-border-subtle px-3 py-2 text-foreground"
                  />
                </View>
                <ListChoiceRow
                  label={gt({ context: "default voice" })`Default`}
                  selected={!settings.voice}
                  onPress={() => {
                    change({ voice: "" });
                    setSheet(null);
                  }}
                />
              </ListSection>
            ) : (
              <CatalogPicker
                items={[
                  { id: "", name: gt({ context: "default voice" })`Default` },
                  ...voiceChoices,
                ]}
                value={settings.voice}
                onChange={(voice) => {
                  change({ voice: voice.id });
                  setSheet(null);
                }}
                searchLabel={gt`Search voices`}
                placeholder={gt`Search voices`}
                empty={<T>No voice matches.</T>}
                showAllLabel={(count) =>
                  gt`${plural({ count }, { one: part`Show all ${{ count }} voices`, other: part`Show all ${{ count }} voices` })}`
                }
                describe={() => undefined}
              />
            )}
          </ScrollView>
        </Sheet>
      )}
    </>
  );
}
