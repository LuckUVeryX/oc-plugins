import { expect, it } from "@effect/vitest";
import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import type { Interface, Json } from "../../src/gitlab/socket.ts";
import { makeGitlabSocket } from "../../src/gitlab/socket.ts";
import type { Health } from "../../src/source/contract.ts";

const WireFrame = Schema.Struct({ identifier: Schema.String, command: Schema.String });

type Frame = typeof WireFrame.Type;

const decodeFrame = Schema.decodeResult(Schema.fromJsonString(WireFrame));

const encodeJson = Schema.encodeResult(Schema.fromJsonString(Schema.JsonObject));

const wireText = (frame: Schema.JsonObject) => Result.getOrThrow(encodeJson(frame));

const frameIdentifier = (frame: Frame | undefined): string => {
  if (frame === undefined) {
    throw new Error("missing frame");
  }

  return frame.identifier;
};

const startServer = Effect.fnUntraced(function* startServer(
  options: {
    readonly reject?: (identifier: string, connection: number) => boolean;
    readonly welcome?: "welcome" | "disconnect";
    readonly ping?: number;
    readonly pingFrom?: number;
  } = {},
) {
  const frames: Frame[] = [];
  const sockets = new Set<Bun.ServerWebSocket<unknown>>();
  const pingTargets = new Set<Bun.ServerWebSocket<unknown>>();
  const waiters = new Set<() => void>();
  let connections = 0;

  const notify = () => {
    for (const waiter of waiters) {
      waiter();
    }
  };

  const waitFor = (predicate: () => boolean) =>
    Effect.callback<true>((resume) => {
      if (predicate()) {
        resume(Effect.succeed(true));

        return Effect.void;
      }

      const waiter = () => {
        if (!predicate()) {
          return;
        }

        waiters.delete(waiter);
        resume(Effect.succeed(true));
      };

      waiters.add(waiter);

      return Effect.sync(() => waiters.delete(waiter));
    });

  const server = Bun.serve({
    port: 0,
    fetch(request, listener) {
      return listener.upgrade(request)
        ? undefined
        : new Response("upgrade required", { status: 400 });
    },
    websocket: {
      open(socket) {
        connections += 1;
        sockets.add(socket);

        if (options.welcome === "disconnect") {
          socket.send(wireText({ type: "disconnect", reconnect: false, reason: "unauthorized" }));
        } else {
          socket.send(wireText({ type: "welcome" }));
        }

        if (options.ping !== undefined && connections >= (options.pingFrom ?? 1)) {
          pingTargets.add(socket);
        }

        notify();
      },
      message(socket, data) {
        const frame = Result.getOrThrow(decodeFrame(String(data)));
        frames.push(frame);

        if (frame.command === "subscribe") {
          socket.send(
            wireText({
              identifier: frame.identifier,
              type:
                options.reject?.(frameIdentifier(frame), connections) === true
                  ? "reject_subscription"
                  : "confirm_subscription",
            }),
          );
        }

        notify();
      },
      close(socket) {
        sockets.delete(socket);
        pingTargets.delete(socket);
        notify();
      },
    },
  });

  yield* Effect.addFinalizer(() => Effect.promise(() => server.stop(true)));

  if (options.ping !== undefined) {
    const ping = wireText({ type: "ping", message: {} });
    yield* Effect.sync(() => {
      for (const socket of pingTargets) {
        socket.send(ping);
      }
    }).pipe(Effect.repeat(Schedule.spaced(options.ping)), Effect.forkScoped);
  }

  const broadcast = (frame: Schema.JsonObject) => {
    for (const socket of sockets) {
      socket.send(wireText(frame));
    }
  };

  return {
    url: `ws://localhost:${server.port}/`,
    waitFor,
    connections: () => connections,
    subscribes: () =>
      pipe(
        frames,
        Arr.filter((frame) => frame.command === "subscribe"),
      ),
    unsubscribes: () =>
      pipe(
        frames,
        Arr.filter((frame) => frame.command === "unsubscribe"),
      ),
    message: (identifier: string, message: Json) => {
      broadcast({ identifier, message });
    },
    disconnect: (reconnect: boolean, reason: string) => {
      broadcast({ type: "disconnect", reconnect, reason });
    },
    drop: () => {
      for (const socket of sockets) {
        socket.terminate();
      }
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

const healthLog = Effect.fnUntraced(function* healthLog(socket: Interface) {
  const tags: string[] = [];

  const values = yield* socket.health.pipe(
    Stream.tap((value) => Effect.sync(() => tags.push(value._tag))),
    Stream.toQueue({ capacity: "unbounded" }),
  );

  return {
    tags,
    next: (tag: Health["_tag"]) =>
      Queue.take(values).pipe(Effect.repeat({ until: (value) => Predicate.isTagged(value, tag) })),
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
  Effect.gen(function* rejectFeed() {
    const server = yield* startServer({ reject: () => true });
    const socket = yield* startCable(server.url);
    const failure = yield* Effect.flip(socket.subscribe(identifier("rejected")));
    expect(failure._tag).toBe("Source.Rejected");
  }),
);

it.live("backs off failed welcome sends despite pings and resets after opening", () =>
  Effect.gen(function* backOff() {
    const server = yield* startServer({ ping: 10 });
    const attempts: number[] = [];

    const backoff = Schedule.spaced("10 millis").pipe(
      Schedule.tap(({ attempt }) => Effect.sync(() => attempts.push(attempt))),
    );

    const socket = yield* makeGitlabSocket({
      url: server.url,
      headers: Effect.succeed({}),
      backoff,
      connect: (url) => {
        const client = new WebSocket(url);

        if (attempts.length < 2) {
          client.addEventListener(
            "message",
            () => {
              client.close();
            },
            { once: true },
          );
        }

        return client;
      },
    });

    const channel = identifier("retry");
    const log = yield* healthLog(socket);
    yield* Effect.asVoid(socket.subscribe(channel));
    yield* log.next("Live");
    expect(server.connections()).toBe(3);
    expect(frameIdentifier(server.subscribes()[0])).toBe(wireText(channel));
    server.drop();
    yield* log.next("Live");
    expect(attempts).toEqual([1, 2, 1]);
  }),
);

it.live("resubscribes and returns to Live after a dropped connection", () =>
  Effect.gen(function* resubscribe() {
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
    const received = yield* Queue.take(messages).pipe(Effect.timeout("2 seconds"));
    expect(received).toEqual({
      event: "after-reconnect",
    });
    expect(log.tags).toContain("Degraded");
    expect(log.tags.at(-1)).toBe("Live");
  }),
);

it.live("restores live health when GitLab rejects only the last feed on reconnect", () =>
  Effect.gen(function* revokeFeed() {
    const channel = identifier("revoked");

    const server = yield* startServer({
      reject: (wire, connection) => connection > 1 && wire === wireText(channel),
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
  Effect.gen(function* refuse() {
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
  Effect.gen(function* missPings() {
    const server = yield* startServer({ ping: 5, pingFrom: 2 });
    const socket = yield* startCable(server.url, { pingTimeout: 25 });
    const stream = yield* socket.subscribe(identifier("ping"));
    const messages = yield* Stream.toQueue(stream, { capacity: "unbounded" });
    yield* server.waitFor(() => server.connections() >= 2 && server.subscribes().length >= 2);
    yield* socket.health.pipe(
      Stream.filter((value) => Predicate.isTagged(value, "Live")),
      Stream.take(1),
      Stream.runDrain,
    );
    const wire = frameIdentifier(server.subscribes().at(-1));
    server.message(wire, { event: "after-ping-timeout" });
    const received = yield* Queue.take(messages).pipe(Effect.timeout("2 seconds"));
    expect(received).toEqual({
      event: "after-ping-timeout",
    });
  }),
);

it.live("fails the feed when the server refuses the token before welcoming", () =>
  Effect.gen(function* refuseToken() {
    const server = yield* startServer({ welcome: "disconnect" });
    const socket = yield* startCable(server.url);
    const failure = yield* Effect.flip(socket.subscribe(identifier("unauthorized-before-welcome")));
    expect(failure._tag).toBe("Source.Rejected");
    expect(server.connections()).toBe(1);
  }),
);
