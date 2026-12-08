# oc-watches

See active event watches and their expiration in the OpenCode session sidebar.
The section appears by default when the sidebar is visible and the session or
one of its subagent sessions has active watches.

## Install

Install the plugin to enable it in your terminal UI:

```sh
opencode plugin add 'github:LuckUVeryX/oc-plugins#main::path:packages/oc-watches'
```

Replace `main` with a Git commit SHA to pin a revision.

For a local checkout, run `bun install --frozen-lockfile` at the repository root
and add the absolute path to `packages/oc-watches` to `plugins` in
`~/.config/opencode/cli.json`.

## How it works with events-mcp

Configure [events-mcp](../events-mcp/README.md#opencode) on the OpenCode server
and install `oc-watches` in the terminal. Ask the agent to watch a GitLab merge
request or Lark thread. The agent creates an OpenCode event automation, which
then appears in the sidebar of the session that created it and of every session
above it in the subagent tree.

```text
events-mcp delivers events to OpenCode
  OpenCode owns the automation and decides whether to wake the session
  oc-watches reads the automation through the connected OpenCode server
```

The TUI plugin reads the watch list when an agent run in the session tree ends,
and every 30 seconds.
OpenCode keeps running the automation after the view closes. The plugin also
shows event automations backed by other MCP servers on the same OpenCode server.
**Active** is the automation status. It does not indicate whether the event
stream is currently connected.

A slow refresh is retried before the section hides. If OpenCode returns watches
in a shape this version cannot read, the plugin stops refreshing and the sidebar
asks you to update the plugin.
