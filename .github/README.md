<p align="center">
  <img src="../assets/vibe3/t3-black-web-icon-192x192.png" width="80" height="80" alt="" />
</p>

<h1 align="center">Vibe3</h1>

<p align="center">A desktop app for coding agents, with support for Mistral Vibe.</p>

<p align="center">
  <a href="https://github.com/GijsRommers/vibe3/releases/latest"><strong>Download</strong></a> ·
  <a href="https://github.com/GijsRommers/vibe3/issues">Issues</a>
</p>

> **Vibe3 is an unofficial fork based on the T3 Code source code.** It is not affiliated with, endorsed by, or maintained by T3 Tools, Inc. or Mistral AI. Get the official app at [pingdotgg/t3code](https://github.com/pingdotgg/t3code).

## What is different

Vibe3 follows T3 Code's `main` branch and adds [Mistral Vibe](../docs/user/providers-vibe.md) next to the agents T3 Code already supports. It does not send usage data or feedback to T3 unless you turn that on.

## Install

Linux: download the AppImage from the [latest release](https://github.com/GijsRommers/vibe3/releases/latest), make it executable and open it. It needs glibc 2.39 or newer, such as Ubuntu 24.04. The app tells you when an update is ready.

Mac with Apple silicon: download the `.dmg` from the same page. It isn't signed with an Apple certificate, so macOS blocks it the first time. Open it once, then choose **Open Anyway** in **System Settings → Privacy & Security**. The Mac app can't update itself: download new versions here.

Windows: download and run the `.exe`. It isn't signed, so SmartScreen warns you the first time: choose **More info**, then **Run anyway**. The app tells you when an update is ready.

Signing in when the app starts is optional. It uses a T3 account, for [T3 Connect](../docs/user/remote-access.md), T3's own remote access service.

## If you also use T3 Code

Vibe3 uses the same folder as T3 Code (`~/.t3`), so your chats and settings are already there. Only one of the two apps can be open at a time. Vibe3 can be ahead of T3 Code's stable release, and an older T3 Code may refuse to open the chats until it catches up. Copy `~/.t3` first if you want to be able to go back.

Machines you connect to over SSH run T3 Code's official server, which does not include Mistral Vibe.

## Contributing

Bug reports and pull requests are welcome. Open pull requests against `main`. The [T3 Code readme](../README.md) and [docs](../docs/README.md) describe the code.

The source code is [MIT licensed](../LICENSE). T3 Code's name and logo belong to T3 Tools, Inc. ([policy](../TRADEMARK.md)), so releases are built with `scripts/vibe3/brand.mjs`, which replaces them.
