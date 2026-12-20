import { existsSync } from "node:fs";
import { join } from "node:path";

import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";

export const environment = (root: string) => ({
  EVENTS_MCP_HUB_DIR: root,
  LARK_APP_ID: "",
  LARK_APP_SECRET: "",
  GITLAB_HOST: "gitlab.invalid",
  GITLAB_TOKEN: "offline",
});

export const waitFor = async (check: () => boolean, timeoutMs = 10_000) => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return true;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return check();
};

export const socketExists = (root: string) => existsSync(join(root, "run", "hub.sock"));

export const session = async (
  main: string,
  root: string,
  harness: string,
  stderr: "ignore" | "pipe" = "ignore",
) => {
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [main, harness],
    env: environment(root),
    stderr,
  });
  let diagnostics = "";
  transport.stderr?.on("data", (chunk) => {
    diagnostics += String(chunk);
  });
  const client = new Client({ name: "hub-test", version: "0" });
  await client.connect(transport);
  return { client, transport, diagnostics: () => diagnostics };
};

export const toolNames = async (client: Client) =>
  (await client.listTools()).tools.map((tool) => tool.name);
