import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { directory, stop, encode, initialize, main } from "./support.ts";

it.live("a broken stdout ends the connection while stdin stays open", () =>
  Effect.gen(function* brokenPipe() {
    const dir = yield* directory;

    const child = yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bun.spawn([process.execPath, main, "claude"], {
          stdin: "pipe",
          stdout: "pipe",
          stderr: "pipe",
          env: { ...process.env, EVENTS_MCP_HUB_DIR: dir },
        }),
      ),
      stop,
    );

    const reader = child.stdout.getReader();
    const request = yield* initialize("broken-pipe");
    yield* Effect.promise(() => Promise.resolve(child.stdin.write(`${request}\n`)));
    yield* Effect.promise(() => Promise.resolve(child.stdin.flush()));
    const response = yield* Effect.promise(() => reader.read()).pipe(Effect.timeout("5 seconds"));
    expect(response.done).toBe(false);
    yield* Effect.promise(() => reader.cancel());
    const list = yield* encode({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
    yield* Effect.promise(() => Promise.resolve(child.stdin.write(`${list}\n`)));
    yield* Effect.promise(() => Promise.resolve(child.stdin.flush()));

    const [exited, stderr] = yield* Effect.all(
      [Effect.promise(() => child.exited), Effect.promise(() => new Response(child.stderr).text())],
      { concurrency: "unbounded" },
    ).pipe(Effect.timeout("5 seconds"));

    expect(stderr).toContain("EPIPE");
    expect(exited).toBeTypeOf("number");
  }),
);
