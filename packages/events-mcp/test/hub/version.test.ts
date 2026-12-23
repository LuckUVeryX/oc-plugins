import net from "node:net";
import { fileURLToPath } from "node:url";

import { expect, it } from "@effect/vitest";
import { $ } from "bun";
import * as Effect from "effect/Effect";
import * as Str from "effect/String";

import {
  closed,
  timedMain,
  directory,
  stop,
  encode,
  environment,
  listening,
  session,
  socketExists,
  socketPath,
  toolNames,
  waitFor,
} from "./support.ts";

const packageRoot = fileURLToPath(new URL("../..", import.meta.url));

const nodeModules = fileURLToPath(new URL("../../../../node_modules", import.meta.url));

const copyPackage = Effect.fn("copyPackage")(function* copyPackage(root: string, version: string) {
  const target = `${root}/events-mcp-${version}`;
  yield* Effect.promise(() => $`mkdir ${target} && cp -R ${packageRoot}/src ${target}/src`.quiet());
  const manifest = yield* encode({ version });
  yield* Effect.promise(() => Bun.write(`${target}/package.json`, manifest));
  yield* Effect.promise(() => $`ln -s ${nodeModules} ${target}/node_modules`.quiet());

  return `${target}/src/main.ts`;
});

const startHub = Effect.fn("startHub")(function* startHub(version: "0.0.0" | "9.9.9", ms?: number) {
  const root = yield* directory;
  const oldMain = yield* copyPackage(root, "0.0.0");
  const newMain = yield* copyPackage(root, "9.9.9");
  yield* Effect.promise(() => $`mkdir ${root}/run ${root}/state`.quiet());
  const main = version === "0.0.0" ? oldMain : newMain;

  const hub = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.spawn(
        [
          "/bin/sh",
          "-c",
          'umask 077; exec "$1" "$2" hub >>"$3" 2>&1',
          "hub",
          process.execPath,
          main,
          `${root}/state/hub.log`,
        ],
        { env: environment(root), stdin: "ignore", stdout: "ignore", stderr: "ignore" },
      ),
    ),
    stop,
  );

  const started = yield* waitFor(socketExists(root))();
  expect(started).toBe(true);
  yield* Effect.addFinalizer(() => closed(root)(ms));

  return { root, oldMain, newMain, hub };
});

it.live("a newer proxy replaces an older hub when no OpenCode session is connected", () =>
  Effect.gen(function* replace() {
    const { root, oldMain, newMain, hub } = yield* startHub("0.0.0");
    const old = yield* session({ main: oldMain, root, harness: "claude" });
    const oldTools = yield* toolNames(old.client);
    expect(oldTools).toContain("watch");
    const newer = yield* session({ main: newMain, root, harness: "claude" });
    yield* Effect.promise(() => hub.exited);
    const newTools = yield* toolNames(newer.client);
    expect(newTools).toContain("watch");
    const count = yield* listening(root);
    expect(count).toBe(2);
  }),
);

it.live("a newer proxy joins a hub while an OpenCode session is connected", () =>
  Effect.gen(function* joinHub() {
    const { root, oldMain, newMain } = yield* startHub("0.0.0");
    const opencode = yield* session({ main: oldMain, root, harness: "opencode" });
    const before = yield* toolNames(opencode.client);
    expect(before).not.toContain("watch");
    const newer = yield* session({ main: newMain, root, harness: "claude", stderr: "pipe" });
    const tools = yield* toolNames(newer.client);
    expect(tools).toContain("watch");
    const after = yield* toolNames(opencode.client);
    expect(after).not.toContain("watch");

    const warned = yield* waitFor(
      Effect.sync(() => Str.includes("restart OpenCode to update the hub")(newer.diagnostics())),
    )();

    expect(warned).toBe(true);
    expect(newer.diagnostics()).toContain("0.0.0");
    expect(newer.diagnostics()).toContain("9.9.9");
    const count = yield* listening(root);
    expect(count).toBe(1);
  }),
);

it.live("an older proxy works with a newer hub", () =>
  Effect.gen(function* olderProxy() {
    const { root, oldMain } = yield* startHub("9.9.9");
    const older = yield* session({ main: oldMain, root, harness: "claude" });
    const tools = yield* toolNames(older.client);
    expect(tools).toContain("watch");
    const count = yield* listening(root);
    expect(count).toBe(1);
  }),
);

it.live("two newer proxies started together end up on one hub", () =>
  Effect.gen(function* parallelProxies() {
    const { root, newMain } = yield* startHub("0.0.0", 15_000);
    const proxy = session({ main: newMain, root, harness: "claude" });
    const sessions = yield* Effect.all([proxy, proxy], { concurrency: "unbounded" });

    for (const { client } of sessions) {
      const tools = yield* toolNames(client);
      expect(tools).toContain("watch");
    }

    const count = yield* listening(root);
    expect(count).toBe(2);
  }),
);

it.live("a proxy exits when the hub never replies", () =>
  Effect.gen(function* noReply() {
    const root = yield* directory;
    yield* Effect.promise(() => $`mkdir ${root}/run`.quiet());
    const sockets: net.Socket[] = [];

    const server = net.createServer((socket) => {
      sockets.push(socket);
    });

    yield* Effect.callback<undefined, Error>((resume) => {
      server.once("error", (error) => {
        resume(Effect.fail(error));
      });
      server.listen(socketPath(root), () => {
        resume(Effect.undefined);
      });
    });
    yield* Effect.addFinalizer(() =>
      Effect.callback<undefined>((resume) => {
        for (const socket of sockets) {
          socket.destroy();
        }

        server.close(() => {
          resume(Effect.undefined);
        });
      }),
    );

    const child = yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bun.spawn([process.execPath, timedMain, "claude"], {
          env: environment(root),
          stdin: "pipe",
          stdout: "ignore",
          stderr: "pipe",
        }),
      ),
      stop,
    );

    const [code, diagnostics] = yield* Effect.all(
      [Effect.promise(() => child.exited), Effect.promise(() => new Response(child.stderr).text())],
      { concurrency: "unbounded" },
    ).pipe(Effect.timeout("12 seconds"));

    expect(code).toBe(1);
    expect(diagnostics).toContain("the hub did not answer");
  }),
);
