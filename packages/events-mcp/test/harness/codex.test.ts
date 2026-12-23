import { createServer } from "node:net";
import type { Socket } from "node:net";
import { tmpdir } from "node:os";

import { expect, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Latch from "effect/Latch";
import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";
import { vi } from "vitest";

import { scopedConnection } from "../support.ts";

const Frame = Schema.Struct({
  id: Schema.optionalKey(Schema.Finite),
  method: Schema.String,
  params: Schema.optionalKey(
    Schema.Struct({
      threadId: Schema.optionalKey(Schema.String),
      input: Schema.Struct({ text: Schema.String }).pipe(Schema.Array, Schema.optionalKey),
      clientUserMessageId: Schema.optionalKey(Schema.String),
    }),
  ),
});

const decodeFrame = Frame.pipe(Schema.fromJsonString, Schema.decodeResult);

const encodeReply = Schema.encodeResult(Schema.fromJsonString(Schema.Unknown));

interface Add {
  readonly threadId: string;
  readonly text: string;
  readonly clientUserMessageId: string;
}

const watchParams = {
  event: "lark.im.message.receive_v1",
  id: "pipeline",
  code: "return 'wake'",
};

const codexHome = Effect.gen(function* codexHome() {
  const home = yield* Effect.acquireRelease(
    Effect.promise(() => Bun.$`mktemp -d ${tmpdir()}/cx.XXXXXX`.text()).pipe(
      Effect.map(Str.trimEnd),
    ),
    (directory) => Effect.promise(() => Bun.$`rm -rf ${directory}`.quiet()),
  );

  const control = `${home}/app-server-control`;
  yield* Effect.promise(() => Bun.$`mkdir ${control}`.quiet());

  return { home, unix: `${control}/app-server-control.sock` };
});

const codexConnect = (home: string) =>
  scopedConnection({ harness: "codex", config: ConfigProvider.fromUnknown({ CODEX_HOME: home }) });

const fakeCodex = Effect.fn("fakeCodex")(function* fakeCodex(
  options: { failFirstAdd?: boolean } = {},
) {
  const { home, unix } = yield* codexHome;
  const adds: Add[] = [];
  const resumes: string[] = [];
  let addCount = 0;

  const respond = (frame: typeof Frame.Type) => {
    const threadId = String(frame.params?.threadId);

    switch (frame.method) {
      case "initialize": {
        return { result: { userAgent: "fake-codex" } };
      }

      case "thread/read": {
        if (threadId !== "thread-1" && threadId !== "thread-notloaded") {
          return {
            error: { code: -32_600, message: `no rollout found for thread id ${threadId}` },
          };
        }

        return {
          result: {
            thread: {
              id: threadId,
              status: { type: threadId === "thread-notloaded" ? "notLoaded" : "idle" },
            },
          },
        };
      }

      case "thread/queue/add": {
        addCount += 1;

        if (options.failFirstAdd === true && addCount === 1) {
          return { error: { code: -32_600, message: "no rollout found for thread id thread-1" } };
        }

        adds.push({
          threadId,
          text: frame.params?.input?.[0]?.text ?? "",
          clientUserMessageId: String(frame.params?.clientUserMessageId),
        });

        return { result: { queuedSubmission: {} } };
      }

      case "thread/resume": {
        resumes.push(threadId);

        return { result: { thread: { id: threadId, status: { type: "idle" } } } };
      }

      default: {
        return { error: { code: -32_601, message: "unknown method" } };
      }
    }
  };

  yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.serve({
        unix,
        fetch(request, server) {
          return server.upgrade(request)
            ? undefined
            : new Response("Upgrade required", { status: 426 });
        },
        websocket: {
          message(socket, data) {
            const frame = decodeFrame(
              Predicate.isString(data) ? data : new TextDecoder().decode(data),
            );

            if (Result.isFailure(frame)) {
              socket.close(1007, "Invalid frame");

              return;
            }

            const reply = encodeReply({
              jsonrpc: "2.0",
              id: frame.success.id,
              ...respond(frame.success),
            });

            if (Result.isFailure(reply)) {
              socket.close(1011, "Invalid reply");

              return;
            }

            socket.send(reply.success);
          },
        },
      }),
    ),
    (server) => Effect.promise(() => server.stop(true)),
  );
  const h = yield* codexConnect(home);

  return { h, adds, resumes };
});

it.live("a watch wakes the given Codex thread with one queue add carrying the code result", () =>
  Effect.gen(function* queueWake() {
    const { h, adds } = yield* fakeCodex();

    const armed = yield* h.call("watch", {
      ...watchParams,
      threadId: "thread-1",
      code: "return 'wake: ' + input.event.data.message.chat_id",
    });

    expect(armed).toHaveProperty("id", "pipeline");
    h.publish({ eventId: "one", payload: { message: { chat_id: "oc_one" } } });
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(adds).toHaveLength(1);
      }),
    );
    expect(adds[0]).toMatchObject({ threadId: "thread-1", text: "wake: oc_one" });
    expect(adds[0]?.clientUserMessageId).toMatch(/^pipeline:/u);
  }),
);

it.live("a notLoaded thread gets the queued message and a resume", () =>
  Effect.gen(function* resumeThread() {
    const { h, adds, resumes } = yield* fakeCodex();
    yield* h.call("watch", { ...watchParams, threadId: "thread-notloaded" });
    h.publish({ eventId: "one", payload: { message: { chat_id: "oc_one" } } });
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(adds).toHaveLength(1);
        expect(resumes).toEqual(["thread-notloaded"]);
      }),
    );
  }),
);

it.live("a watch with an unknown threadId fails before it arms", () =>
  Effect.gen(function* rejectUnknownThread() {
    const { h, adds } = yield* fakeCodex();

    const result = yield* h.callRaw("watch", { ...watchParams, threadId: "thread-2" });

    expect(result.isError).toBe(true);
    expect(result.text).toContain("CODEX_THREAD_ID");
    expect(adds).toHaveLength(0);
  }),
);

it.live("a failed wake ends the watch with a terminated notice", () =>
  Effect.gen(function* terminateWatch() {
    const { h, adds } = yield* fakeCodex({ failFirstAdd: true });
    yield* h.call("watch", { ...watchParams, threadId: "thread-1" });
    h.publish({ eventId: "one", payload: { message: { chat_id: "oc_one" } } });
    yield* Effect.promise(() =>
      vi.waitFor(
        () => {
          expect(adds).toHaveLength(1);
        },
        { timeout: 5000 },
      ),
    );
    expect(adds[0]?.text).toContain("pipeline ended: Wake failed");

    const ids = yield* h.watchIds.pipe(
      Effect.repeat({
        while: (values) => values.length > 0,
        schedule: Schedule.spaced("50 millis"),
      }),
      Effect.timeout("1 second"),
    );

    expect(ids).toHaveLength(0);
  }),
);

it.live("a socket that accepts but never upgrades fails the watch within the bound", () =>
  Effect.gen(function* boundUpgrade() {
    const { home, unix } = yield* codexHome;
    const connected = yield* Latch.make();
    const accepted = new Set<Socket>();
    yield* Effect.acquireRelease(
      Effect.callback<ReturnType<typeof createServer>, Error>((resume) => {
        const server = createServer((socket) => {
          accepted.add(socket);
          connected.openUnsafe();
          socket.on("close", () => {
            accepted.delete(socket);
          });
        });

        server.once("error", (error) => {
          resume(Effect.fail(error));
        });
        server.listen(unix, () => {
          resume(Effect.succeed(server));
        });
      }),
      (server) =>
        Effect.callback<undefined>((resume) => {
          for (const socket of accepted) {
            socket.destroy();
          }

          server.close(() => {
            resume(Effect.undefined);
          });
        }),
    );
    const h = yield* codexConnect(home);

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        vi.useRealTimers();
      }),
    );
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });

    const request = yield* Effect.forkScoped(
      h.callRaw("watch", { ...watchParams, threadId: "thread-1" }),
    );

    yield* connected.await;
    yield* Effect.promise(() => vi.advanceTimersByTimeAsync(10_000));
    const result = yield* Fiber.join(request);

    expect(result.isError).toBe(true);
    expect(result.text).toContain("10 seconds");
  }),
);
