import net from "node:net";

import * as Cause from "effect/Cause";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

import type { Name } from "../harness/catalog.ts";
import { version } from "../version.ts";
import { hubPaths } from "./paths.ts";
import type { HubPaths } from "./paths.ts";
import { encodeHello, HANDSHAKE_MS, readReply } from "./protocol.ts";

const CONNECT_TIMEOUT_MS = 60_000;

const EXIT_TIMEOUT_MS = 5000;

const retry = Schedule.spaced("50 millis").pipe(
  Schedule.jittered,
  Schedule.upTo({ duration: CONNECT_TIMEOUT_MS }),
);

const spawnHub = Effect.fnUntraced(function* spawnHub(entry: string, paths: HubPaths) {
  const { fd } = yield* paths.openLog;

  const child = Bun.spawn([process.execPath, entry, "hub"], {
    detached: true,
    stdio: ["ignore", fd, fd],
  });

  child.unref();
}, Effect.scoped);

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
      socket.on("error", () => {
        socket.destroy();
      });
      resume(Effect.succeed(socket));
    });

    return Effect.sync(() => socket.destroy());
  });

const waitClosed = (socket: net.Socket) =>
  Effect.callback<undefined, Error>((resume) => {
    if (socket.destroyed) {
      resume(Effect.undefined);

      return Effect.void;
    }

    const closed = () => {
      resume(Effect.undefined);
    };

    const failed = (error: Error) => {
      resume(Effect.fail(error));
    };

    socket.once("close", closed);
    socket.once("error", failed);

    return Effect.sync(() => {
      socket.off("close", closed);
      socket.off("error", failed);
    });
  });

const proxy = Effect.fnUntraced(function* proxy(name: Name) {
  const [, entry] = process.argv;

  if (entry === undefined) {
    return yield* Effect.fail("cannot find the entry script to start the hub");
  }

  const paths = yield* hubPaths;
  const input = process.stdin.pause();
  const { socket: path } = paths;
  let starting = false;

  const attempt = Effect.gen(function* attempt() {
    const socket = yield* Effect.acquireRelease(
      connect(path),
      (connection) => Effect.sync(() => connection.destroy()),
      { interruptible: true },
    );

    starting = false;
    socket.write(encodeHello({ harness: name, version }));
    const { frame, rest } = yield* readReply(socket);

    if (frame.status === "replaced") {
      yield* waitClosed(socket).pipe(Effect.timeoutOption(EXIT_TIMEOUT_MS), Effect.ignore);

      return yield* Effect.fail("closed" as const);
    }

    if (Bun.semver.order(version, frame.version) > 0) {
      yield* Console.error(
        `events-mcp: proxy ${version} joined an older hub ${frame.version}; restart OpenCode to update the hub.`,
      );
    }

    process.stdout.once("error", (error) => {
      socket.destroy(error);
    });

    if (rest.length > 0) {
      process.stdout.write(rest);
    }

    input.pipe(socket);
    socket.pipe(process.stdout);

    return yield* waitClosed(socket);
  });

  return yield* attempt.pipe(
    Effect.scoped,
    Effect.tapError((error) =>
      Effect.gen(function* startIfNeeded() {
        if (error === "unreachable" && !starting) {
          yield* spawnHub(entry, paths);
          starting = true;
        }
      }),
    ),
    Effect.retry({
      schedule: retry,
      while: (error) => error === "unreachable" || error === "closed",
    }),
    Effect.mapError((error) => {
      if (Cause.isTimeoutError(error)) {
        return `the hub did not answer within ${HANDSHAKE_MS} ms`;
      }

      if (error === "invalid") {
        return "the hub sent an unexpected handshake reply";
      }

      if (error === "closed" || error === "unreachable") {
        return `no hub answered at ${path} within ${CONNECT_TIMEOUT_MS} ms`;
      }

      return `lost the hub connection: ${error.message}`;
    }),
  );
});

export const program = (name: Name) =>
  proxy(name).pipe(
    Effect.scoped,
    Effect.matchEffect({
      onFailure: (message) => Console.error(`events-mcp: ${message}`).pipe(Effect.as(1)),
      onSuccess: () => Effect.succeed(0),
    }),
    Effect.map((code) => process.exit(code)),
  );

export const main = (name: Name) => Effect.runPromise(program(name));
