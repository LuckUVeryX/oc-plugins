import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { makeSocket } from "../../src/codemagic/socket.ts";

const encodeUpdate = Schema.encodeEffect(Schema.fromJsonString(Schema.Json));

const startServer = (
  options: { readonly refuse?: boolean; readonly disconnect?: boolean } = {},
) => {
  let connections = 0;

  const server = Bun.serve({
    port: 0,
    fetch(request, host) {
      return host.upgrade(request) ? undefined : new Response(null, { status: 400 });
    },
    websocket: {
      open(socket) {
        socket.send(
          '0{"sid":"engine","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}',
        );
      },
      message(socket, data) {
        if (String(data) !== "40") {
          return;
        }

        if (options.refuse === true) {
          socket.send('44{"message":"Connection rejected by server"}');

          return;
        }

        connections += 1;
        socket.subscribe("updates");
        socket.send('40{"sid":"socket"}');

        if (options.disconnect === true && connections === 1) {
          socket.send("41");
        }
      },
    },
  });

  return {
    url: `ws://localhost:${server.port}`,
    connections: () => connections,
    update: (payload: { readonly status?: string }) => {
      const message = { buildId: "b", context: { appId: "a" }, payload };

      return encodeUpdate(["BUILD_UPDATE", message]).pipe(
        Effect.map((encoded) => server.publish("updates", `42${encoded}`)),
      );
    },
    stop: () => server.stop(true),
  };
};

const token = "test-token";

const openServer = (options?: Parameters<typeof startServer>[0]) =>
  Effect.acquireRelease(
    Effect.sync(() => startServer(options)),
    (server) => Effect.promise(server.stop),
  );

it.live("skips step patches and broadcasts only flat status changes", () =>
  Effect.gen(function* broadcast() {
    const server = yield* openServer();
    const socket = yield* makeSocket({ url: server.url, token });
    const session = yield* socket.subscribe;
    yield* server.update({});
    yield* server.update({ status: "building" });
    const changes = yield* session.updates.pipe(Stream.take(1), Stream.runCollect);
    expect(changes).toEqual([{ buildId: "b", appId: "a", status: "building" }]);
  }).pipe(Effect.timeout("4 seconds")),
);

it.live("reconnects after Codemagic closes the connection itself", () =>
  Effect.gen(function* reconnect() {
    const server = yield* openServer({ disconnect: true });
    const socket = yield* makeSocket({ url: server.url, token });
    const session = yield* socket.subscribe;
    yield* session.health.pipe(
      Stream.filter((health) => Predicate.isTagged(health, "Live") && server.connections() === 2),
      Stream.take(1),
      Stream.runDrain,
      Effect.timeout("4 seconds"),
    );
  }),
);

it.live("rejects the watch when Codemagic refuses the token", () =>
  Effect.gen(function* refuse() {
    const server = yield* openServer({ refuse: true });
    const socket = yield* makeSocket({ url: server.url, token });
    const error = yield* socket.subscribe.pipe(Effect.flip);
    expect(error._tag).toBe("Source.Rejected");
    expect(error.message).toContain("CODEMAGIC_TOKEN");
  }),
);
