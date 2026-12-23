import { Domain, EventDispatcher, WSClient } from "@larksuiteoapi/node-sdk";
import { flow } from "effect";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as RcMap from "effect/RcMap";
import * as RcRef from "effect/RcRef";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import { Health, Unavailable } from "../source/contract.ts";
import type { Event, SourceError, Feed } from "../source/contract.ts";
import * as Subscription from "../source/subscription.ts";
import { LarkAuth } from "./auth.ts";
import { getLark } from "./get.ts";
import type { LarkRequester } from "./get.ts";
import { sdkLogger } from "./sdk-logger.ts";

const STALE_EVENT_CUTOFF_MS = 60 * 60 * 1000;

const unavailable = (message: string) => Unavailable.make({ message });

const ConnectionCount = Schema.Struct({
  online_instance_cnt: Schema.Natural.pipe(
    Schema.brand("LarkConnectionCount"),
    Schema.withDecodingDefaultKey(Effect.succeed(0)),
  ),
});

const assertSoleConnection = Effect.fnUntraced(function* checkConnection(request: LarkRequester) {
  const data = yield* getLark(request, { path: "/event/v1/connection" }).pipe(
    Effect.mapError((error) =>
      unavailable(
        `Could not read the Lark event connection count, so the watch will not risk splitting events: ${error.message}`,
      ),
    ),
  );

  const { online_instance_cnt: online } = yield* Schema.decodeUnknownEffect(ConnectionCount)(
    data,
  ).pipe(
    Effect.mapError(() =>
      unavailable("Lark returned an unexpected response to the event connection check"),
    ),
  );

  if (online > 0) {
    return yield* unavailable(
      `Another connection for this Lark app is online (${online}). Lark delivers each event to only one connection, so this watch would miss events. Stop the other consumer, such as lark-cli or this server on another machine, and arm a new watch.`,
    );
  }

  return yield* Effect.void;
});

const CreatedAt = Schema.String.check(Schema.isPattern(/^\d+$/u)).pipe(
  Schema.decodeTo(Schema.FiniteFromString),
  Schema.decodeTo(Schema.DateTimeUtcFromMillis),
);

const EventEnvelope = Schema.Struct({
  schema: Schema.Literal("2.0"),
  event_id: Schema.optionalKey(Schema.String),
  create_time: Schema.OptionFromOptionalKey(Schema.String),
});

const decodePayload = Schema.decodeUnknownOption(Schema.JsonObject);

const decodeEnvelope = Schema.decodeUnknownOption(EventEnvelope);

const decodeCreatedAt = Schema.decodeOption(CreatedAt);

const toEvent = (payload: Schema.JsonObject, now: number): Option.Option<Event> => {
  const envelope = decodeEnvelope(payload);

  if (Option.isNone(envelope)) {
    return Option.some({ payload });
  }

  const { event_id: id, create_time: time } = envelope.value;

  const occurredAt = time.pipe(Option.flatMap(decodeCreatedAt));

  const staleBefore = now - STALE_EVENT_CUTOFF_MS;

  if (Option.isSome(occurredAt) && DateTime.toEpochMillis(occurredAt.value) < staleBefore) {
    return Option.none();
  }

  const event = id === undefined ? { payload } : { payload, id };

  return Option.some(
    Option.isSome(occurredAt) ? { ...event, occurredAt: occurredAt.value } : event,
  );
};

export interface Interface {
  readonly subscribe: (options: {
    readonly event: string;
  }) => Effect.Effect<Feed, SourceError, Scope.Scope>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/lark/socket/Service",
) {}

export type SocketFactory = (
  options: ConstructorParameters<typeof WSClient>[0],
) => Pick<WSClient, "start" | "close">;

const layerWith = (createClient: SocketFactory) =>
  Layer.effect(
    Service,
    Effect.gen(function* layer() {
      const credentials = yield* LarkAuth.Service;

      const connection = yield* RcRef.make({
        acquire: Effect.gen(function* acquire() {
          yield* assertSoleConnection(credentials.request);

          const { setHealth, ready, settle, fail, subscribe } =
            yield* Subscription.makeSubscription(Health.Live());

          const clock = yield* Clock.Clock;
          const dispatcher = new EventDispatcher({ logger: sdkLogger });

          const channels = yield* RcMap.make({
            lookup: Effect.fnUntraced(function* lookup(event: string) {
              const channel = yield* Effect.acquireRelease(
                PubSub.unbounded<Event>(),
                PubSub.shutdown,
              );

              dispatcher.register({
                [event]: flow(
                  decodePayload,
                  Option.flatMap((json) => toEvent(json, clock.currentTimeMillisUnsafe())),
                  (item) => {
                    if (Option.isSome(item)) {
                      PubSub.publishUnsafe(channel, item.value);
                    }
                  },
                ),
              });

              return channel;
            }),
          });

          yield* Effect.acquireRelease(
            Effect.sync(() => {
              const client = createClient({
                appId: credentials.appId,
                appSecret: credentials.appSecret,
                domain: Domain.Lark,
                logger: sdkLogger,
                onReady: () => {
                  settle();
                },
                onReconnecting: () => {
                  setHealth(
                    Health.Degraded({
                      reason: "Lark connection reconnecting; events may be missed",
                    }),
                  );
                },
                onReconnected: () => {
                  setHealth(Health.Live());
                },
                onError: (error) => {
                  fail(unavailable(error.message));
                },
              });

              void client.start({ eventDispatcher: dispatcher }).catch((error: unknown) => {
                fail(unavailable(error instanceof Error ? error.message : String(error)));
              });

              return client;
            }),
            (client) =>
              Effect.sync(() => {
                client.close({ force: true });
              }),
          );
          yield* ready;

          return { channels, subscribe };
        }),
      });

      const subscribe: Interface["subscribe"] = Effect.fn("LarkSocket.subscribe")(
        function* subscribeToEvent(request: { readonly event: string }) {
          const { channels, subscribe: listen } = yield* RcRef.get(connection);
          const channel = yield* RcMap.get(channels, request.event);

          return yield* listen(channel);
        },
      );

      return Service.of({ subscribe });
    }),
  );

export const LarkSocket = {
  Service,
  layerWith,
  layer: layerWith((options) => new WSClient(options)),
};
