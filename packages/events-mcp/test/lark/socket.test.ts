import { it } from "@effect/vitest";
import type { EventDispatcher } from "@larksuiteoapi/node-sdk";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { expect, vi } from "vitest";

import { LarkAuth } from "../../src/lark/auth.ts";
import { LarkSocket } from "../../src/lark/socket.ts";
import type { SocketFactory } from "../../src/lark/socket.ts";
import { Lark } from "../../src/lark/source.ts";
import type { Source } from "../../src/source/contract.ts";
import { scopedConnection } from "../support.ts";

const { filter, map, some } = Arr;

const openSource = Effect.fnUntraced(function* open(
  options: { readonly silent?: boolean; readonly online?: number } = {},
) {
  const started = yield* Deferred.make<EventDispatcher>();
  const sdk = { starts: 0, closes: 0 };

  const createClient: SocketFactory = (config) => ({
    start: ({ eventDispatcher }) => {
      sdk.starts += 1;
      Deferred.doneUnsafe(started, Effect.succeed(eventDispatcher));

      if (options.silent === true) {
        return Promise.withResolvers<never>().promise;
      }

      config.onReady?.();

      return Promise.resolve();
    },
    close: () => {
      sdk.closes += 1;
    },
  });

  const auth = Layer.succeed(LarkAuth.Service, {
    appId: "cli_0123456789abcdef",
    appSecret: "offline",
    request: () =>
      Promise.resolve({ code: 0, msg: "", data: { online_instance_cnt: options.online ?? 0 } }),
  });

  const context = yield* LarkSocket.layerWith(createClient).pipe(
    Layer.provideMerge(auth),
    Layer.build,
  );

  const source = yield* Lark.source.pipe(Effect.provide(context));

  return { source, sdk, dispatcher: Deferred.await(started) };
});

const messageEvent = (source: Source) =>
  Arr.findFirst(source.events, (event) => event.name === "im.message.receive_v1").pipe(
    Effect.fromOption,
  );

const Events = Schema.Struct({
  events: Schema.Array(Schema.Struct({ name: Schema.String })),
});

it.live("delivers fresh Lark events and drops stale events", () =>
  Effect.gen(function* deliver() {
    const lark = yield* openSource();
    const h = yield* scopedConnection({ sources: [lark.source] });

    const listing = yield* Effect.promise(() =>
      h.client.request({ method: "events/list", params: {} }, Schema.toStandardSchemaV1(Events)),
    );

    const names = map(listing.events, (event) => event.name);
    expect(listing.events).toHaveLength(14);
    expect(names).toContain("lark.im.message.receive_v1");
    expect(names).not.toContain("order_paid");
    const invalid = yield* (yield* h.stream({}, "order_paid")).done;
    expect(invalid).toMatchObject({ code: -32_602 });
    yield* h.stream({}, "lark.im.message.receive_v1");
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(filter(h.notifications, (n) => n.type === "active")).toHaveLength(1);
      }),
    );
    const dispatcher = yield* lark.dispatcher;

    const dispatch = (id: string, time: string) =>
      Effect.promise(() =>
        dispatcher.invoke(
          {
            schema: "2.0",
            header: {
              event_id: id,
              event_type: "im.message.receive_v1",
              create_time: time,
            },
            event: { message: { chat_id: "oc_test", message_id: id } },
          },
          { needCheck: false },
        ),
      );

    const now = yield* DateTime.now;
    yield* dispatch("stale", "946684800000");
    yield* dispatch("fresh-sentinel", String(DateTime.toEpochMillis(now)));
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(some(h.notifications, (n) => n.eventId === "fresh-sentinel")).toBe(true);
      }),
    );
    expect(filter(h.notifications, (n) => n.type === "event")).toMatchObject([
      {
        eventId: "fresh-sentinel",
        timestamp: DateTime.formatIso(now),
        data: { message: { message_id: "fresh-sentinel" } },
      },
    ]);
  }),
);

it.effect("closes the socket when an interrupted watch is still waiting for readiness", () =>
  Effect.gen(function* interrupt() {
    const { source, sdk, dispatcher } = yield* openSource({ silent: true });
    const event = yield* messageEvent(source);
    const fiber = yield* event.subscribe({}).pipe(Effect.scoped, Effect.forkScoped);
    yield* dispatcher;
    expect(sdk.starts).toBe(1);
    yield* Fiber.interrupt(fiber);
    expect(sdk.closes).toBe(1);
  }),
);

it.effect("refuses to connect while another app connection is online", () =>
  Effect.gen(function* refuse() {
    const { source, sdk } = yield* openSource({ online: 1 });
    const event = yield* messageEvent(source);
    const error = yield* Effect.flip(event.subscribe({}));
    expect(error._tag).toBe("Source.Unavailable");
    expect(error.message).toContain("Another connection for this Lark app is online (1)");
    expect(error.message).toContain("Lark delivers each event to only one connection");
    expect(sdk.starts).toBe(0);
  }),
);
