import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";

import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { $ } from "bun";
import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";

export const timedMain = fileURLToPath(new URL("timed-main.ts", import.meta.url));

export const main = fileURLToPath(new URL("../../src/main.ts", import.meta.url));

const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Json));

export const encode = (input: Schema.Json) => encodeJson(input);

export const initialize = (name: string) =>
  encode({
    jsonrpc: "2.0",
    id: 1,
    method: "initialize",
    params: { protocolVersion: "2025-11-25", capabilities: {}, clientInfo: { name, version: "0" } },
  });

export const environment = (root: string) => ({
  EVENTS_MCP_HUB_DIR: root,
  LARK_APP_ID: "",
  LARK_APP_SECRET: "",
  GITLAB_HOST: "gitlab.invalid",
  GITLAB_TOKEN: "offline",
});

export const socketPath = (root: string) => `${root}/run/hub.sock`;

export const waitFor =
  <E, R>(check: Effect.Effect<boolean, E, R>) =>
  (ms = 10_000) =>
    check.pipe(
      Effect.repeat({ until: Boolean, schedule: Schedule.spaced("100 millis") }),
      Effect.timeoutOrElse({ duration: ms, orElse: () => check }),
    );

export const socketExists = Effect.fn("socketExists")(function* socketExists(root: string) {
  const result = yield* Effect.promise(() => $`test -S ${socketPath(root)}`.quiet().nothrow());

  return result.exitCode === 0;
});

export const closed = (root: string) =>
  waitFor(Effect.map(socketExists(root), (exists) => !exists));

export const tempRoot = Effect.fn("tempRoot")(function* tempRoot() {
  const root = yield* directory;
  yield* Effect.addFinalizer(() => closed(root)());

  return root;
});

export const listening = Effect.fn("listening")(function* listening(root: string) {
  const log = yield* Effect.promise(() => Bun.file(`${root}/state/hub.log`).text());

  return Arr.filter(Str.split(log, "\n"), Str.includes(": listening at ")).length;
});

interface SessionOptions {
  readonly main: string;
  readonly root: string;
  readonly harness: "opencode" | "claude";
  readonly stderr?: "ignore" | "pipe";
}

export const session = Effect.fn("session")(function* session(options: SessionOptions) {
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [options.main, options.harness],
    env: environment(options.root),
    stderr: options.stderr ?? "ignore",
  });

  let diagnostics = "";
  transport.stderr?.on("data", (chunk: Buffer) => {
    diagnostics += chunk.toString();
  });
  const client = new Client({ name: "hub-test", version: "0" });
  yield* Effect.addFinalizer(() => Effect.promise(() => client.close()));
  yield* Effect.promise(() => client.connect(transport));

  return { client, diagnostics: () => diagnostics };
});

export const toolNames = Effect.fn("toolNames")(function* toolNames(client: Client) {
  const { tools } = yield* Effect.promise(() => client.listTools());

  return pipe(
    tools,
    Arr.map((tool) => tool.name),
  );
});

export const directory = Effect.acquireRelease(
  Effect.promise(() => $`mktemp -d ${tmpdir()}/events-hub-XXXXXX`.text()).pipe(
    Effect.map(Str.trim),
  ),
  (root) => Effect.promise(() => $`rm -rf ${root}`.quiet()),
);

export const stop = (child: Bun.Subprocess) =>
  Effect.promise(() => {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
    }

    return child.exited;
  });
