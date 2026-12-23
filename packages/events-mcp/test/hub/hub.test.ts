import net from "node:net";

import { expect, it } from "@effect/vitest";
import { $ } from "bun";
import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";

import {
  directory,
  stop,
  closed,
  environment,
  initialize,
  listening,
  main,
  timedMain,
  session,
  socketExists,
  socketPath,
  tempRoot,
  toolNames,
  waitFor,
} from "./support.ts";

const Events = Schema.toStandardSchemaV1(
  Schema.Struct({ events: Schema.Array(Schema.Struct({ name: Schema.String })) }),
);

const hello = '{"harness":"opencode","version":"0.0.0"}';

const connect = (root: string) =>
  Effect.acquireRelease(
    Effect.callback<net.Socket, Error>((resume) => {
      const socket = net.connect({ path: socketPath(root) });
      socket.once("connect", () => {
        resume(Effect.succeed(socket));
      });
      socket.once("error", (error) => {
        socket.destroy();
        resume(Effect.fail(error));
      });

      return Effect.sync(() => {
        socket.destroy();
      });
    }),
    (socket) =>
      Effect.sync(() => {
        socket.destroy();
      }),
    { interruptible: true },
  );

const initializeOnArrival = Effect.fn("initializeOnArrival")(function* initializeOnArrival(
  root: string,
) {
  const request = yield* initialize("cold-start");

  const socket = yield* connect(root).pipe(
    Effect.retry({ schedule: Schedule.spaced("0 millis") }),
    Effect.timeout("10 seconds"),
  );

  const [first, second] = yield* Effect.callback<readonly [string, string], Error>((resume) => {
    let buffered = "";
    socket.setEncoding("utf-8");
    socket.on("data", (chunk: string) => {
      buffered += chunk;
      const [reply, message, tail] = Str.split(buffered, "\n");

      if (message !== undefined && tail !== undefined) {
        resume(Effect.succeed([reply, message] as const));
      }
    });
    socket.once("error", (error) => {
      resume(Effect.fail(error));
    });
    socket.write(`${Str.padEnd(512)(hello)}\n${request}\n`);
  }).pipe(Effect.timeout("5 seconds"));

  const parse = Schema.decodeEffect(Schema.fromJsonString(Schema.Json));

  return { reply: yield* parse(first), message: yield* parse(second) };
});

it.live("concurrent proxies share one private hub until both clients close", () =>
  Effect.gen(function* shareHub() {
    const root = yield* tempRoot();
    yield* Effect.scoped(
      Effect.gen(function* checkClients() {
        const [{ client: opencode }, { client: claude }] = yield* Effect.all(
          [
            session({ main, root, harness: "opencode" }),
            session({ main, root, harness: "claude" }),
          ],
          { concurrency: "unbounded" },
        );

        const exists = yield* socketExists(root);
        expect(exists).toBe(true);
        const stat = yield* Effect.promise(() => Bun.file(`${root}/run`).stat());
        expect(stat.mode % 0o1000).toBe(0o700);
        const count = yield* listening(root);
        expect(count).toBe(1);
        const native = yield* toolNames(opencode);
        expect(native).not.toContain("watch");
        expect(native).not.toContain("list_events");
        expect(native).toContain("gitlab_get");
        expect(native).not.toContainEqual(expect.stringMatching(/^(?:lark|codemagic)_/u));
        const tools = yield* toolNames(claude);
        expect(tools).toEqual(expect.arrayContaining(["watch", "list_events"]));

        const events = yield* Effect.promise(() =>
          opencode.request({ method: "events/list", params: {} }, Events),
        );

        const names = pipe(
          events.events,
          Arr.map((event) => event.name),
        );

        expect(names).toContain("gitlab.ciPipelineStatusesUpdated");
        expect(names).not.toContainEqual(expect.stringMatching(/^(?:lark|codemagic)\./u));
      }),
    );
    const stopped = yield* closed(root)();
    expect(stopped).toBe(true);
  }),
);

it.live("an oversized hello closes only the offending connection", () =>
  Effect.gen(function* oversized() {
    const root = yield* tempRoot();
    const { client } = yield* session({ main, root, harness: "claude" });
    const socket = yield* connect(root);
    yield* Effect.callback<undefined, Error>((resume) => {
      socket.once("error", (error) => {
        resume(Effect.fail(error));
      });
      socket.once("data", () => {
        resume(Effect.die("hub replied to an oversized hello"));
      });
      socket.once("close", () => {
        resume(Effect.undefined);
      });
      socket.write(`${Str.padEnd(513)(hello)}\n`);
    });
    const names = yield* toolNames(client);
    expect(names).toContain("watch");
  }),
);

it.live("a hello-less connection does not keep an unserved hub alive", () =>
  Effect.gen(function* idle() {
    const root = yield* tempRoot();

    const proxy = yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bun.spawn([process.execPath, timedMain, "opencode"], {
          env: environment(root),
          stdin: "pipe",
          stdout: "ignore",
          stderr: "ignore",
        }),
      ),
      stop,
    );

    const started = yield* waitFor(socketExists(root))();
    expect(started).toBe(true);
    yield* connect(root);
    proxy.kill("SIGKILL");
    const gone = yield* closed(root)(15_000);
    expect(gone).toBe(true);
  }),
);

it.live("a connection on startup sees GitLab with only a glab login", () =>
  Effect.gen(function* startup() {
    const root = yield* directory;
    yield* Effect.promise(() => Bun.write(`${root}/glab`, "#!/bin/sh\necho offline\n"));
    yield* Effect.promise(() => $`chmod 700 ${root}/glab`.quiet());
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bun.spawn([process.execPath, main, "hub"], {
          env: { ...environment(root), GITLAB_TOKEN: "", PATH: root },
          stdin: "ignore",
          stdout: "ignore",
          stderr: "ignore",
        }),
      ),
      stop,
    );
    const { reply, message } = yield* initializeOnArrival(root);
    expect(reply).toMatchObject({ status: "accepted" });
    expect(message).toHaveProperty("result.protocolVersion", "2025-11-25");
    expect(message).toHaveProperty("result.instructions", expect.stringContaining("gitlab_get"));
    expect(message).toHaveProperty(
      "result.instructions",
      expect.not.stringMatching(/lark|codemagic/iu),
    );
  }),
);
