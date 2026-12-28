#!/usr/bin/env node
// Rebrands a checkout as Vibe3 before a release build. T3's trademark policy bars forks from
// shipping its name and logo; doing it here keeps upstream merges free of rename conflicts.
// The storage names (~/.t3, the t3code-v2 profile, t3code://) stay, so Vibe3 shares T3 Code's data.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

const NAME = "Vibe3";
const REPOSITORY = "GijsRommers/vibe3";
const APP_ID = "io.github.gijsrommers.vibe3";
const RELEASES = `https://github.com/${REPOSITORY}/releases`;

const root = NodePath.resolve(NodePath.dirname(NodeURL.fileURLToPath(import.meta.url)), "../..");
const git = (...args) =>
  NodeChildProcess.execFileSync("git", args, { cwd: root, encoding: "utf8" }).trim();
const at = (file) => NodePath.join(root, file);
const read = (file) => NodeFS.readFileSync(at(file), "utf8");
const write = (file, text) => NodeFS.writeFileSync(at(file), text);

if (git("status", "--porcelain", "--untracked-files=no") !== "")
  throw new Error("Commit or stash your changes first: undoing the rebrand resets this checkout.");

// Stored data, other machines and agents recognize these by T3 Code's name. The phone app is T3's.
const KEEP_LINE =
  /(?<!\p{L} )T3 Code · |T3 Code link"|\(background compaction\)|CODEX_CLIENT_NAME|GIT_(AUTHOR|COMMITTER)_NAME|T3 Code (on your phone|app for iPhone)/u;
const rename = (text) =>
  text
    .split("\n")
    .map((line) => (KEEP_LINE.test(line) ? line : line.replace(/T3[ -]Code/g, NAME)))
    .join("\n");
const renameTree = (value) =>
  typeof value === "string"
    ? rename(value)
    : Array.isArray(value)
      ? value.map(renameTree)
      : value !== null && typeof value === "object"
        ? Object.fromEntries(Object.entries(value).map(([key, item]) => [key, renameTree(item)]))
        : value;

/** Fails when upstream moved the text, so a merge cannot quietly bring T3's identity back. */
const replace = (file, ...edits) => {
  let text = read(file);
  for (const [from, to] of edits) {
    if (!text.includes(from)) throw new Error(`${file} no longer contains: ${from}`);
    text = text.replaceAll(from, to);
  }
  write(file, text);
};

// Catalogs are keyed by a hash of the English text, so they are rebuilt after the rename.
const I18N_APPS = ["apps/web", "apps/desktop"];
const catalogs = I18N_APPS.map((app) => {
  const directory = `${app}/src/i18n/translations`;
  const files = NodeFS.readdirSync(at(directory)).map((name) => `${directory}/${name}`);
  return { app, files, before: new Map(files.map((file) => [file, JSON.parse(read(file))])) };
});

// These read or write files and policies that T3 Code shares.
const KEEP = new Set([
  "apps/desktop/src/app/DesktopCliShim.ts",
  "apps/desktop/src/app/DesktopLegacyLocalStorage.ts",
  "apps/desktop/src/app/DesktopUserData.ts",
  "apps/server/src/mcp/McpHttpServer.ts",
  "apps/server/src/peer/handoff/HandoffGit.ts",
  "apps/server/src/policy/policyTemplates.ts",
]);
const sources = git(
  "ls-files",
  "apps/web",
  "apps/desktop",
  "apps/server/src",
  ":(glob)packages/*/src/**",
  "scripts/build-desktop-artifact.ts",
)
  .split("\n")
  .filter(
    (file) =>
      /\.(tsx?|mjs|js|json|html|webmanifest|nsh|xml|svg)$/.test(file) &&
      !/\.test\.tsx?$|\/i18n\/translations\//.test(file) &&
      !KEEP.has(file),
  );
for (const file of sources) {
  const text = read(file);
  const renamed = rename(text);
  if (renamed !== text) write(file, renamed);
}

replace(
  "scripts/build-desktop-artifact.ts",
  ['"com.t3tools.t3code"', `"${APP_ID}"`],
  ['"com.t3tools.T3Code"', `"${APP_ID}"`],
  // The package name picks the Windows install folder and the update cache, which must not be
  // T3 Code's. Electron's own name must be: it finds the key to the saved connections.
  ['    name: "t3code",', '    name: "vibe3",\n    productName: "t3code",'],
  ['homepage: "https://t3.codes"', `homepage: "https://github.com/${REPOSITORY}"`],
  ['author: "T3 Tools"', `author: "${NAME} contributors"`],
  ['"T3 Tools <hello@t3.codes>"', `"${NAME} contributors"`],
  [
    '...(signed ? { sign: path.join(repoRoot, "scripts/sign-macos.ts") } : {}),',
    '...(process.env.VIBE3_MAC_KEYCHAIN ? { identity: "-", sign: path.join(repoRoot, "scripts/vibe3/sign-mac.mjs") } : {}),',
  ],
  // The .deb would replace T3 Code's own t3code package.
  ['target === "AppImage" ? [target, "deb"] : [target]', "[target]"],
);
// T3 builds its Windows app on Linux, which skips these hundreds of loose files. They slow the install.
replace("scripts/prepare-server-compile-cache.cjs", [
  '["darwin", "win32", "linux"]',
  '["darwin", "linux"]',
]);
replace("apps/desktop/src/app/DesktopEnvironment.ts", ['"com.t3tools.t3code"', `"${APP_ID}"`]);
replace("apps/desktop/src/app/DesktopEarlyElectronStartup.ts", [
  '"com.t3tools.T3Code.desktop"',
  `"${APP_ID}.desktop"`,
]);
// Remote machines run T3's published server; Vibe3 publishes none.
replace("apps/desktop/src/ssh/DesktopSshEnvironment.ts", [
  "archiveVersion: environment.appVersion,",
  'archiveVersion: environment.appVersion.replace(/-vibe\\..*$/, ""),',
]);
// Vibe3 users did not choose to send T3 usage data or feedback.
replace(
  "packages/contracts/src/settings.ts",
  [
    'DEFAULT_TELEMETRY_TIER: TelemetryTier = "minimal"',
    'DEFAULT_TELEMETRY_TIER: TelemetryTier = "off"',
  ],
  ['Effect.succeed("on-request" as const)', 'Effect.succeed("off" as const)'],
);
replace("apps/web/src/components/onboarding/WelcomePage.tsx", [
  `${NAME} collects pseudonymous product usage data to improve the app. To change the level
          or turn it off, open Settings.`,
  `${NAME} doesn't send usage data to T3 unless you turn that on in Settings.`,
]);
// The sign-in is T3's own account service, not one Vibe3 runs.
replace("apps/web/src/components/onboarding/DesktopSignInStep.tsx", [
  "Sign in below for the best experience",
  "Optional: sign in with a T3 account to use T3 Connect, T3's remote access service",
]);
// Problems with this build belong in its own repository.
for (const file of [
  "apps/desktop/src/app/DesktopStartupRecovery.ts",
  "apps/server/src/triage/TriageService.ts",
  "apps/server/src/triage/triagePrompt.ts",
  "apps/web/src/components/desktopUpdate.logic.ts",
  "apps/web/src/lib/bootError.ts",
])
  replace(file, ["pingdotgg/t3code", REPOSITORY]);
for (const file of [
  "apps/web/src/branding.ts",
  "apps/web/src/lib/bootError.ts",
  "packages/shared/src/cliRelease.ts",
])
  replace(file, ["https://t3.codes/download", `${RELEASES}/latest`]);
replace("apps/server/src/project/ManagedProjectFolders.ts", [
  "https://t3.codes",
  `https://github.com/${REPOSITORY}`,
]);

const mark = [...read("assets/vibe3/mark.svg").matchAll(/ d="([^"]+)"/g)].map(([, d]) => d);
const t3Path = read("apps/web/src/components/t3WordmarkPath.ts").match(/"(M33\.[^"]+)"/)?.[1];
if (mark.length !== 3 || t3Path === undefined) throw new Error("A logo path moved.");
replace(
  "apps/web/src/components/t3WordmarkPath.ts",
  [t3Path, mark.join("")],
  [
    "x: 15.5309,\n  y: 37,\n  width: 94.3941,\n  height: 56.96,",
    "x: 0, y: 0, width: 656, height: 578,",
  ],
);
replace("apps/web/src/components/T3Wordmark.tsx", ["15.5309 37 94.3941 56.96", "0 0 656 578"]);
const dmgBackground = "apps/desktop/resources/dmg/dmg-background-latest.svg";
const dmgPath = read(dmgBackground).match(/"(M33\.[^"]+)"/)?.[1];
if (dmgPath === undefined) throw new Error("The installer artwork moved.");
replace(dmgBackground, [dmgPath, mark.join("")], ["15.5309 37 94.3941 56.96", "0 0 656 578"]);
replace(
  "apps/web/src/components/sidebar/SidebarChrome.tsx",
  ['aria-label="T3"', "aria-hidden"],
  ['{"Code"}', `{"${NAME}"}`],
);
replace("apps/web/src/components/ui/standalone-page.tsx", [">Code</span>", `>${NAME}</span>`]);
for (const name of NodeFS.readdirSync(at("assets/vibe3"))) {
  if (name === "mark.svg") continue;
  if (!NodeFS.existsSync(at(`assets/prod/${name}`))) throw new Error(`assets/prod/${name} moved.`);
  NodeFS.copyFileSync(at(`assets/vibe3/${name}`), at(`assets/prod/${name}`));
}

for (const { app, files, before } of catalogs) {
  NodeChildProcess.execFileSync("node", ["node_modules/gt/bin/main.js", "generate"], {
    cwd: at(app),
    stdio: "ignore",
  });
  const english = files.find((file) => file.endsWith("/en.json"));
  const oldKeys = new Map(
    Object.entries(before.get(english)).map(([key, value]) => [
      JSON.stringify(renameTree(value)),
      key,
    ]),
  );
  const current = JSON.parse(read(english));
  for (const file of files) {
    const old = before.get(file);
    const renamed = Object.entries(current).map(([key, value]) => [
      key,
      renameTree(old[key] ?? old[oldKeys.get(JSON.stringify(value))] ?? value),
    ]);
    write(file, `${JSON.stringify(Object.fromEntries(renamed), null, 2)}\n`);
  }
}
