# Mistral Vibe

1. Install Mistral Vibe on the computer running your T3 Code environment. For example, run `uv tool install mistral-vibe`.
2. Enable **Vibe** in **Settings → Providers**. If T3 Code can't find it, set **Binary path** to the installed `vibe-app-server` executable.
3. Sign in from the same page. You can finish in a browser on any device. If you already signed in with `vibe` in a terminal, T3 Code uses that login. To use an API key instead, set `MISTRAL_API_KEY` in the Vibe provider's environment variables.
4. Choose a Vibe model in the composer. Models that offer different thinking levels also show a **Thinking** control.

To use a local model, enable **Use a local model** and enter the OpenAI-compatible API URL and model ID. On a remote environment, `localhost` means the remote computer.

## Working in a thread

In **Plan** mode, Vibe can only read files, search and ask you questions. It has no shell, edit or MCP tools until you switch back to implement the plan. Goals can't start in Plan mode.

If `bypass_tool_permissions` is on in your Vibe settings, Vibe never asks for approval. T3 Code then only runs Vibe with **Full access**, because the other modes and Plan mode would not hold.

You can change the permission mode while Vibe works, and it applies to the current turn and its subagents. A question that is already open still needs your answer. If Vibe can't confirm a stricter mode, T3 Code ends the session so work never continues with more access than you chose.

A message you send while Vibe works stays pending until Vibe reads it. If the turn fails first, T3 Code sends the message as the next turn. If you press Stop first, it asks you to send it again if you still need it.

Type `/` to find workspace skills. Use `/compact` to shorten context or `/goal` followed by an objective to start a goal on versions that support it. Use `/goal pause`, `/goal resume`, or `/goal clear` to manage it.

When T3 tools are available, Vibe is instructed to use [T3 delegation](./subagents.md) for subagents. If Vibe starts its own subagents instead, open one to follow its work or stop it without stopping the rest. When one finishes after Vibe's turn has ended, the thread continues with its result. Forks copy the native Vibe conversation up to the message you fork from. Versions that can't do this use a [portable handoff](./portable-handoffs.md).

Vibe can start a command in the background, such as a test run, and wait for it. The thread shows **Working** until the command ends, then Vibe continues with the result. Commands that Vibe leaves running without waiting, such as a dev server, don't continue the thread when they end. **Stop** ends both kinds. Vibe's own subagents can't wait this way.

## MCP servers

Vibe uses the MCP servers in its own config, not the ones you add in T3 Code. When one that uses OAuth needs you to sign in, open **Settings → Tools**, select **Sign in** next to it, and approve in your browser. If the browser can't open the last page, which is normal on a remote environment, paste that page's address into **Finish sign-in**.

If you sign in while Vibe is working, the server connects when the turn ends. Finish one sign-in before you start another. Vibe receives them all on the same port unless you give a server its own `redirect_port`, and a sign-in you abandon keeps that port for up to 10 minutes.

On Vibe 3.2.0 or later, [MCP apps](./html-renders.md#mcp-apps) from the MCP servers in your Vibe configuration appear below their tool calls. T3 Code asks before each tool an app runs, because Vibe doesn't say which ones only read. Apps from Mistral connectors, and from tools a Vibe subagent calls, show as ordinary tool calls.

## Usage and voice

Use `/usage` to check your monthly allowance and any weekly cap. If both are exhausted, the later reset determines when work can resume. If Vibe reports a limit and a future reset time, choose **Resume at reset** to retry automatically or **Snooze until reset** to hide the thread until then. A temporary rate limit usually clears sooner. Wait briefly and try again.

[Native dictation](./voice-input.md) uses Vibe's account and the microphone on the computer running Vibe. If the allowance runs out, choose another provider in **Settings → Voice**. Mistral cloud dictation uses a separately configured API key. For spoken replies, see [Read replies aloud](./composer.md#read-replies-aloud).
