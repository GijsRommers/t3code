// Signs Vibe3 with its own certificate, which Apple does not know. macOS installs an update only
// when its signature matches the installed app's, so losing this certificate ends Mac updates.
import * as NodeChildProcess from "node:child_process";

import sign from "../sign-macos.ts";

const CERTIFICATE_SHA1 = "77ac549fd90535d10cd7e6c682436c24dd9d6072";

export default async function signVibe3(options) {
  const { optionsForFile } = options;
  await sign({
    ...options,
    identity: CERTIFICATE_SHA1,
    // Apple's tools list only certificates that lead to a trusted authority.
    identityValidation: false,
    keychain: process.env.VIBE3_MAC_KEYCHAIN,
    optionsForFile: (file) => ({ ...optionsForFile?.(file), timestamp: "none" }),
  });
  const requirement = NodeChildProcess.execFileSync("codesign", ["-d", "-r-", options.app], {
    encoding: "utf8",
  });
  if (!requirement.toLowerCase().includes(`certificate leaf = h"${CERTIFICATE_SHA1}"`))
    throw new Error(`The app is not signed with Vibe3's certificate: ${requirement}`);
}
