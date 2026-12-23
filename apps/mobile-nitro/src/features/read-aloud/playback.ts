import {
  createEnvironmentReadAloud,
  createEnvironmentVibeNarration,
  createReadAloudController,
  type SpeechPlayback,
} from "@t3tools/client-runtime/read-aloud";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ReadAloudSettings } from "@t3tools/contracts/readAloud";
import * as Option from "effect/Option";
import { Platform } from "nitro-ui-core";

import { currentAppState, onAppStateChange } from "../../platform/deviceSignals.ts";
import { platformFetch } from "../../platform/globals.ts";
import { randomUUID, t3Platform } from "../../platform/native.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { environmentSession } from "../../state/server.ts";
import { runSpeech } from "../../state/voice.ts";
import { createAudioPlayer, type AudioPlayerStatus } from "../../ui/AudioPlayer.ts";

const MAX_AUDIO_BYTES = 32 * 1024 * 1024;
const INITIAL_STATUS: AudioPlayerStatus = {
  isLoaded: false,
  playing: false,
  currentTime: 0,
  duration: 0,
  didJustFinish: false,
  error: "",
};

type DownloadedSpeech = { readonly url: string; readonly dispose: () => void };

/** iOS AVPlayer changes rate reliably only after a streamed MP3 has a known length. */
async function downloadSpeech(url: string, signal: AbortSignal): Promise<DownloadedSpeech> {
  const response = await platformFetch(url, { signal, redirect: "error" });
  if (!response.ok) throw new Error("Could not download the generated speech.");
  const bytes = await response.arrayBuffer();
  if (bytes.byteLength === 0 || bytes.byteLength > MAX_AUDIO_BYTES)
    throw new Error("The generated speech was empty or too large to play.");
  const id = randomUUID();
  const source = `read-aloud-${id}.mp3`;
  const destination = `read-aloud-${id}-playback.mp3`;
  const platform = t3Platform();
  await platform.writeCacheFileBytes(source, bytes);
  try {
    const fileUrl = await platform.copyCacheFile(source, destination);
    await platform.removeCacheFiles(source);
    signal.throwIfAborted();
    let disposed = false;
    return {
      url: fileUrl,
      dispose: () => {
        if (disposed) return;
        disposed = true;
        void platform.removeCacheFiles(destination).catch(() => {});
      },
    };
  } catch (error) {
    await platform.removeCacheFiles(source).catch(() => {});
    await platform.removeCacheFiles(destination).catch(() => {});
    throw error;
  }
}

function connection(environmentId: EnvironmentId) {
  return Option.getOrNull(
    appAtomRegistry.get(environmentSession.preparedConnectionValueAtom(environmentId)),
  );
}

const environmentReadAloud = createEnvironmentReadAloud({ connection, run: runSpeech });
const environmentVibeNarration = createEnvironmentVibeNarration({
  connection,
  run: runSpeech,
});

export const warmReadAloud = environmentReadAloud.warm;

export const readAloudController = createReadAloudController(
  async (text, settings: ReadAloudSettings, signal, from): Promise<SpeechPlayback> => {
    if (settings.provider === "system")
      throw new Error("System voices are not available in this client.");
    if (settings.provider === "vibe")
      return environmentVibeNarration.start(text, settings, signal, from);

    const speech = await environmentReadAloud.start(text, settings, signal, from);
    const initialRate = speech.rate(settings.speed);
    const downloaded =
      Platform.OS === "ios" && initialRate !== 1 ? await downloadSpeech(speech.url, signal) : null;
    if (signal.aborted) {
      downloaded?.dispose();
      signal.throwIfAborted();
    }

    const player = createAudioPlayer();
    let status = INITIAL_STATUS;
    let rate = initialRate;
    let stopped = false;
    let requested = false;
    let done: () => void = () => {};
    let fail: (error: Error) => void = () => {};
    const finished = new Promise<void>((resolve, reject) => {
      done = resolve;
      fail = reject;
    });
    let timed: ReturnType<typeof speech.timedWords> | null = null;
    const timedWords = () =>
      (timed ??= speech.timedWords(
        () => ({
          seconds: status.currentTime,
          rate,
          playing: status.playing,
        }),
        true,
      ));
    player.setOnStatus((next) => {
      if (stopped) return;
      const ready = !status.isLoaded && next.isLoaded;
      status = next;
      if (ready && requested) player.play();
      timed?.refresh();
      if (next.didJustFinish) done();
      else if (next.error) fail(new Error("Could not play the generated speech."));
    });
    player.setRate(rate);
    player.load(downloaded?.url ?? speech.url);
    const stopWatching = settings.backgroundPlayback
      ? () => {}
      : onAppStateChange((state) => {
          if (state !== "active") readAloudController.pause();
        });

    return {
      play: async () => {
        if (stopped) return;
        if (!settings.backgroundPlayback && currentAppState() !== "active") {
          readAloudController.pause();
          return;
        }
        requested = true;
        if (status.isLoaded) player.play();
      },
      pause: () => {
        requested = false;
        player.pause();
      },
      stop: () => {
        if (stopped) return;
        stopped = true;
        player.setOnStatus(undefined);
        player.pause();
        player.release();
        timed?.stop();
        stopWatching();
        downloaded?.dispose();
        done();
      },
      finished,
      words: (listener) => timedWords().subscribe(listener),
      seek: (at) => {
        const seconds = timed?.secondsAt(at);
        if (seconds === undefined || status.duration <= 0) return false;
        player.seek(seconds);
        timed?.refresh();
        return true;
      },
      ...(Platform.OS === "android" || downloaded !== null
        ? {
            setSpeed: (speed: number) => {
              rate = speech.rate(speed);
              player.setRate(rate);
              timed?.refresh();
            },
          }
        : {}),
      levels: (listener) => timedWords().followLevels(listener),
    };
  },
);
