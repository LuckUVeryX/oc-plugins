import { expect, it } from "@effect/vitest";
import { Effect, Fiber, Queue, Schedule, Schema, Stream } from "effect";
import { vi } from "vitest";

import { GitlabSocket, type Json, makeGitlabSocket } from "../../src/gitlab/socket.ts";
import type { Health } from "../../src/source/contract.ts";

const WireFrame = Schema.Record(Schema.String, Schema.Unknown);

type Frame = typeof WireFrame.Type;

const decodeFrame = Schema.decodeUnknownSync(WireFrame);

const frameIdentifier = (frame: Frame | undefined): string => {
  if (frame === undefined) throw new Error("missing frame");
  if (typeof frame.identifier !== "string") throw new Error("missing identifier");
  return frame.identifier;
};

const startServer = Effect.fnUntraced(function* (
  options: {
    readonly reject?: (identifier: string, connection: number) => boolean;
    readonly welcome?: "welcome" | "disconnect";
    readonly ping?: number;
    readonly pingFrom?: number;
  } = {},
) {
  const frames: Array<Frame> = [];
  const sockets = new Set<Bun.ServerWebSocket<unknown>>();
  const timers = new Map<Bun.ServerWebSocket<unknown>, ReturnType<typeof setInterval>>();
  const waiters = new Set<() => void>();
  let connections = 0;
  const notify = () => {
    for (const waiter of waiters) waiter();
  };
  const waitFor = (predicate: () => boolean) =>
    Effect.callback<void>((resume) => {
      if (predicate()) return resume(Effect.void);
      const waiter = () => {
        if (!predicate()) return;
        waiters.delete(waiter);
        resume(Effect.void);
      };
      waiters.add(waiter);
      return Effect.sync(() => waiters.delete(waiter));
    });
  const server = Bun.serve({
    port: 0,
    fetch(request, server) {
      if (server.upgrade(request)) return undefined;
      return new Response("upgrade required", { status: 400 });
    },
    websocket: {
      open(socket) {
        connections += 1;
        sockets.add(socket);
        if (options.welcome === "disconnect")
          socket.send(
            JSON.stringify({ type: "disconnect", reconnect: false, reason: "unauthorized" }),
          );
        else socket.send(JSON.stringify({ type: "welcome" }));
        if (options.ping !== undefined && connections >= (options.pingFrom ?? 1)) {
          timers.set(
            socket,
            setInterval(
              () => socket.send(JSON.stringify({ type: "ping", message: {} })),
              options.ping,
            ),
          );
        }
        notify();
      },
      message(socket, data) {
        const parsed: unknown = JSON.parse(String(data));
        const frame = decodeFrame(parsed);
        frames.push(frame);
        if (frame.command === "subscribe")
          socket.send(
            JSON.stringify({
              identifier: frame.identifier,
              type: options.reject?.(frameIdentifier(frame), connections)
                ? "reject_subscription"
                : "confirm_subscription",
            }),
          );
        notify();
      },
      close(socket) {
        sockets.delete(socket);
        const timer = timers.get(socket);
        if (timer !== undefined) clearInterval(timer);
        timers.delete(socket);
        notify();
      },
    },
  });
  yield* Effect.addFinalizer(() =>
    Effect.promise(() => {
      for (const timer of timers.values()) clearInterval(timer);
      return server.stop(true);
    }),
  );
  const broadcast = (frame: Frame) => {
    for (const socket of sockets) socket.send(JSON.stringify(frame));
  };
  return {
    url: `ws://localhost:${server.port}/`,
    waitFor,
    connections: () => connections,
    subscribes: () => frames.filter((frame) => frame.command === "subscribe"),
    unsubscribes: () => frames.filter((frame) => frame.command === "unsubscribe"),
    message: (identifier: string, message: Json) => broadcast({ identifier, message }),
    disconnect: (reconnect: boolean, reason: string) =>
      broadcast({ type: "disconnect", reconnect, reason }),
    drop: () => {
      for (const socket of sockets) socket.terminate();
    },
  };
});

const startCable = (
  url: string,
  options: { readonly pingTimeout?: number; readonly backoff?: Schedule.Schedule<unknown> } = {},
) =>
  makeGitlabSocket({
    url,
    headers: Effect.succeed({}),
    pingTimeout: options.pingTimeout,
    backoff: options.backoff ?? Schedule.spaced("10 millis"),
  });
const healthLog = Effect.fnUntraced(function* (socket: GitlabSocket.Interface) {
  const tags: Array<string> = [];
  const values = yield* socket.health.pipe(
    Stream.tap((value) => Effect.sync(() => tags.push(value._tag))),
    Stream.toQueue({ capacity: "unbounded" }),
  );
  return {
    tags,
    next: (tag: Health["_tag"]) =>
      Queue.take(values).pipe(Effect.repeat({ until: (value) => value._tag === tag })),
  };
});

const identifier = (nonce: string) => ({
  channel: "GraphqlChannel",
  query: "subscription { ciPipelineStatusesUpdated { id } }",
  variables: { projectFullPath: "group/project" },
  operationName: null,
  nonce,
});

it.live("fails the feed when the server rejects it", () =>
  Effect.gen(function* () {
    const server = yield* startServer({ reject: () => true });
    const socket = yield* startCable(server.url);
    const failure = yield* Effect.flip(socket.subscribe(identifier("rejected")));
    expect(failure._tag).toBe("Source.Rejected");
  }),
);

it.live("backs off failed welcome sends despite pings and resets after opening", () =>
  Effect.gen(function* () {
    const server = yield* startServer({ ping: 10 });
    const attempts: number[] = [];
    const backoff = Schedule.spaced("10 millis").pipe(
      Schedule.tap(({ attempt }) => Effect.sync(() => attempts.push(attempt))),
    );
    const socket = yield* startCable(server.url, { backoff });
    const fail = () => {
      throw new Error("send failed");
    };
    const send = vi
      .spyOn(WebSocket.prototype, "send")
      .mockImplementationOnce(fail)
      .mockImplementationOnce(fail);
    yield* Effect.addFinalizer(() => Effect.sync(() => send.mockRestore()));
    const channel = identifier("retry");
    const log = yield* healthLog(socket);
    yield* Effect.asVoid(socket.subscribe(channel));
    yield* log.next("Live");
    expect(server.connections()).toBe(3);
    expect(frameIdentifier(server.subscribes()[0])).toBe(JSON.stringify(channel));
    server.drop();
    yield* log.next("Live");
    expect(attempts).toEqual([1, 2, 1]);
  }),
);

it.live("resubscribes and returns to Live after a dropped connection", () =>
  Effect.gen(function* () {
    const server = yield* startServer();
    const socket = yield* startCable(server.url);
    const log = yield* healthLog(socket);
    const stream = yield* socket.subscribe(identifier("drop"));
    const messages = yield* Stream.toQueue(stream, { capacity: "unbounded" });
    yield* server.waitFor(() => server.subscribes().length === 1);
    yield* log.next("Live");
    server.drop();
    yield* server.waitFor(() => server.connections() === 2 && server.subscribes().length === 2);
    yield* log.next("Live");
    const wire = frameIdentifier(server.subscribes()[1]);
    server.message(wire, { event: "after-reconnect" });
    expect(yield* Queue.take(messages).pipe(Effect.timeout("2 seconds"))).toEqual({
      event: "after-reconnect",
    });
    expect(log.tags).toContain("Degraded");
    expect(log.tags.at(-1)).toBe("Live");
  }),
);

it.live("restores live health when GitLab rejects only the last feed on reconnect", () =>
  Effect.gen(function* () {
    const channel = identifier("revoked");
    const server = yield* startServer({
      reject: (wire, connection) => connection > 1 && wire === JSON.stringify(channel),
    });
    const socket = yield* startCable(server.url);
    const log = yield* healthLog(socket);
    yield* Effect.asVoid(socket.subscribe(identifier("kept")));
    yield* log.next("Live");
    const rejected = yield* Effect.forkScoped(
      socket.subscribe(channel).pipe(Effect.flatMap(Stream.runDrain), Effect.scoped, Effect.flip),
    );
    yield* server.waitFor(() => server.subscribes().length === 2);
    server.drop();
    expect((yield* Fiber.join(rejected))._tag).toBe("Source.Rejected");
    yield* log.next("Degraded");
    yield* log.next("Live");
  }),
);

it.live("fails every feed when the server refuses to reconnect", () =>
  Effect.gen(function* () {
    const server = yield* startServer();
    const socket = yield* startCable(server.url);
    const stream = yield* socket.subscribe(identifier("unauthorized"));
    const failed = yield* stream.pipe(Stream.runDrain, Effect.flip, Effect.forkScoped);
    yield* server.waitFor(() => server.subscribes().length === 1);
    server.disconnect(false, "unauthorized");
    expect((yield* Fiber.join(failed))._tag).toBe("Source.Rejected");
  }),
);

it.live("reconnects after missed pings", () =>
  Effect.gen(function* () {
    const server = yield* startServer({ ping: 5, pingFrom: 2 });
    const socket = yield* startCable(server.url, { pingTimeout: 25 });
    const stream = yield* socket.subscribe(identifier("ping"));
    const messages = yield* Stream.toQueue(stream, { capacity: "unbounded" });
    yield* server.waitFor(() => server.connections() >= 2 && server.subscribes().length >= 2);
    yield* socket.health.pipe(
      Stream.filter((value) => value._tag === "Live"),
      Stream.take(1),
      Stream.runDrain,
    );
    const wire = frameIdentifier(server.subscribes().at(-1));
    server.message(wire, { event: "after-ping-timeout" });
    expect(yield* Queue.take(messages).pipe(Effect.timeout("2 seconds"))).toEqual({
      event: "after-ping-timeout",
    });
  }),
);

it.live("fails the feed when the server refuses the token before welcoming", () =>
  Effect.gen(function* () {
    const server = yield* startServer({ welcome: "disconnect" });
    const socket = yield* startCable(server.url);
    const failure = yield* Effect.flip(socket.subscribe(identifier("unauthorized-before-welcome")));
    expect(failure._tag).toBe("Source.Rejected");
    expect(server.connections()).toBe(1);
  }),
);
