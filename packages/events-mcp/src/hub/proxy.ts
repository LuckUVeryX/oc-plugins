import { spawn } from "node:child_process";
import { closeSync, openSync } from "node:fs";
import net from "node:net";
import { PassThrough } from "node:stream";

import { Cause, Effect, Schedule } from "effect";

import type { Name } from "../harness/catalog.ts";
import { version } from "../version.ts";
import { directories, ensureDirectory, logPath, socketPath } from "./paths.ts";
import { HANDSHAKE_MS, readReply } from "./protocol.ts";

const CONNECT_TIMEOUT_MS = 60_000;
// Lark allows one consumer per app, so give the old hub time to disconnect. A hub
// that stalls while exiting must not keep the client from starting a new one.
const EXIT_TIMEOUT_MS = 5_000;
const retry = Schedule.spaced("50 millis").pipe(
  Schedule.jittered,
  Schedule.upTo({ duration: CONNECT_TIMEOUT_MS }),
);

const spawnHub = (entry: string, state: string) => {
  ensureDirectory(state);
  const log = openSync(logPath(state), "a", 0o600);
  try {
    const child = spawn(process.execPath, [entry, "hub"], {
      detached: true,
      stdio: ["ignore", log, log],
      env: process.env,
    });
    child.unref();
  } finally {
    closeSync(log);
  }
};

const connect = (path: string) =>
  Effect.callback<net.Socket, "unreachable">((resume) => {
    const socket = net.connect({ path });
    const fail = () => {
      socket.destroy();
      resume(Effect.fail("unreachable"));
    };
    socket.once("error", fail);
    socket.once("connect", () => {
      socket.off("error", fail);
      socket.on("error", () => socket.destroy());
      resume(Effect.succeed(socket));
    });
    return Effect.sync(() => socket.destroy());
  });

const waitClosed = (socket: net.Socket) =>
  Effect.callback<void, Error>((resume) => {
    if (socket.destroyed) return resume(Effect.void);
    const closed = () => resume(Effect.void);
    const failed = (error: Error) => resume(Effect.fail(error));
    socket.once("close", closed);
    socket.once("error", failed);
    return Effect.sync(() => {
      socket.off("close", closed);
      socket.off("error", failed);
    });
  });

function exit(message: string): never {
  console.error(message);
  process.exit(1);
}

const proxy = Effect.fnUntraced(function* (name: Name) {
  const entry = process.argv[1];
  if (entry === undefined) exit("events-mcp: cannot find the entry script to start the hub");
  const { runtime, state } = yield* directories;
  ensureDirectory(runtime);

  // Preserve early requests and EOF across retries, with stream backpressure.
  const input = process.stdin.pipe(new PassThrough());
  const path = socketPath(runtime);
  let starting = false;
  const attempt = Effect.gen(function* () {
    const socket = yield* Effect.acquireRelease(
      connect(path),
      (socket) => Effect.sync(() => socket.destroy()),
      { interruptible: true },
    );
    starting = false;
    socket.write(`${JSON.stringify({ harness: name, version })}\n`);
    const { frame, rest } = yield* readReply(socket);
    if (frame.status === "replaced") {
      yield* waitClosed(socket).pipe(Effect.timeoutOption(EXIT_TIMEOUT_MS), Effect.ignore);
      return yield* Effect.fail("closed" as const);
    }

    if (Bun.semver.order(version, frame.version) > 0)
      console.error(
        `events-mcp: proxy ${version} joined an older hub ${frame.version}; restart OpenCode to update the hub.`,
      );

    // The client can close stdout while keeping stdin open.
    process.stdout.once("error", (error) => socket.destroy(error));
    if (rest.length > 0) process.stdout.write(rest);
    input.pipe(socket);
    socket.pipe(process.stdout);
    yield* waitClosed(socket);
  });
  yield* attempt.pipe(
    Effect.scoped,
    Effect.tapError((error) =>
      Effect.sync(() => {
        if (error === "unreachable" && !starting) {
          spawnHub(entry, state);
          starting = true;
        }
      }),
    ),
    Effect.retry({
      schedule: retry,
      while: (error) => error === "unreachable" || error === "closed",
    }),
    Effect.mapError((error) => {
      if (Cause.isTimeoutError(error)) return `the hub did not answer within ${HANDSHAKE_MS} ms`;
      if (error === "invalid") return "the hub sent an unexpected handshake reply";
      if (error === "closed" || error === "unreachable")
        return `no hub answered at ${path} within ${CONNECT_TIMEOUT_MS} ms`;
      return `lost the hub connection: ${error.message}`;
    }),
  );
});

export const main = (name: Name) =>
  Effect.runPromise(
    proxy(name).pipe(
      Effect.match({
        onFailure: (message) => exit(`events-mcp: ${message}`),
        onSuccess: () => process.exit(0),
      }),
    ),
  );
