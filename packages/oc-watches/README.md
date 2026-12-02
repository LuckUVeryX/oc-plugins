# oc-watches

See active event watches and their expiration in the OpenCode session sidebar.
The section appears by default when the sidebar is visible and the session has
active watches.

Open `/watches` to see active and paused watches. It starts on **This session**
inside a session and on **All sessions** from Home. Use **All sessions** to see
watches across projects on the connected server.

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
then appears in the sidebar of the session that created it.

```text
events-mcp delivers events to OpenCode
  OpenCode owns the automation and decides whether to wake the session
  oc-watches reads the automation through the connected OpenCode server
```

The TUI plugin uses Effect to refresh the watch list while a view is open.
OpenCode keeps running the automation after the view closes. The plugin also
shows event automations backed by other MCP servers on the same OpenCode server.
**Active** is the automation status. It does not indicate whether the event
stream is currently connected.

A slow refresh is retried before the list shows as unavailable. If OpenCode
returns watches in a shape this version cannot read, the plugin stops
refreshing, the sidebar points to `/watches`, and the dialog shows the error.
Update the plugin to fix it.
