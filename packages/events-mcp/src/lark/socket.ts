import { Domain, EventDispatcher, WSClient } from "@larksuiteoapi/node-sdk";
import {
  Clock,
  Context,
  DateTime,
  Effect,
  Layer,
  Option,
  PubSub,
  RcMap,
  RcRef,
  Schema,
  type Scope,
} from "effect";
import {
  Health,
  type Event,
  type SourceError,
  type Feed,
  Unavailable,
} from "../source/contract.ts";
import { makeSubscription } from "../source/subscription.ts";
import { LarkAuth } from "./auth.ts";
import { getLark, type LarkRequester } from "./get.ts";
import { sdkLogger } from "./sdk-logger.ts";

const STALE_EVENT_CUTOFF_MS = 60 * 60 * 1000;

const unavailable = (message: string) => new Unavailable({ message });

const ConnectionCount = Schema.Struct({
  online_instance_cnt: Schema.optionalKey(Schema.Number),
});

const assertSoleConnection = (request: LarkRequester) =>
  Effect.gen(function* () {
    const data = yield* getLark(request, { path: "/event/v1/connection" }).pipe(
      Effect.mapError((error) =>
        unavailable(
          `Could not read the Lark event connection count, so the watch will not risk splitting events: ${error.message}`,
        ),
      ),
    );
    const count = Schema.decodeUnknownOption(ConnectionCount)(data);
    if (Option.isNone(count))
      return yield* Effect.fail(
        unavailable("Lark returned an unexpected response to the event connection check"),
      );
    const online = count.value.online_instance_cnt ?? 0;
    if (online > 0)
      return yield* Effect.fail(
        unavailable(
          `Another connection for this Lark app is online (${online}). Lark delivers each event to only one connection, so this watch would miss events. Stop the other consumer, such as lark-cli or this server on another machine, and arm a new watch.`,
        ),
      );
  });

const EventEnvelope = Schema.Struct({
  schema: Schema.optionalKey(Schema.String),
  event_id: Schema.optionalKey(Schema.String),
  create_time: Schema.optionalKey(Schema.String),
});

const decodePayload = Schema.decodeUnknownOption(Schema.JsonObject);
const decodeEnvelope = Schema.decodeUnknownOption(EventEnvelope);

const toEvent = (payload: unknown, now: number): Option.Option<Event> => {
  const json = decodePayload(payload);
  if (Option.isNone(json)) return Option.none();
  const envelope = decodeEnvelope(json.value);
  if (Option.isNone(envelope) || envelope.value.schema !== "2.0")
    return Option.some({ payload: json.value });
  const { event_id: id, create_time: time } = envelope.value;
  const occurredAt =
    time === undefined || !/^\d+$/.test(time) ? Option.none() : DateTime.make(Number(time));
  const staleBefore = now - STALE_EVENT_CUTOFF_MS;
  if (Option.isSome(occurredAt) && DateTime.toEpochMillis(occurredAt.value) < staleBefore)
    return Option.none();
  return Option.some({
    ...(id === undefined ? {} : { id }),
    ...(Option.isNone(occurredAt) ? {} : { occurredAt: occurredAt.value }),
    payload: json.value,
  });
};

export interface Interface {
  readonly subscribe: (options: {
    readonly event: string;
  }) => Effect.Effect<Feed, SourceError, Scope.Scope>;
}

export class Service extends Context.Service<Service, Interface>()("@events-mcp/LarkSocket") {}

export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const api = yield* LarkAuth.Service;
    const connection = yield* RcRef.make({
      acquire: Effect.gen(function* () {
        const credentials = yield* api.credentials();
        yield* assertSoleConnection(credentials.request);
        const { setHealth, ready, settle, fail, subscribe } = yield* makeSubscription(
          Health.Live(),
        );
        const clock = yield* Clock.Clock;
        const dispatcher = new EventDispatcher({ logger: sdkLogger });
        const channels = yield* RcMap.make({
          lookup: (event: string) =>
            Effect.gen(function* () {
              const channel = yield* Effect.acquireRelease(
                PubSub.unbounded<Event>(),
                PubSub.shutdown,
              );
              dispatcher.register({
                [event]: (payload: unknown) => {
                  const item = toEvent(payload, clock.currentTimeMillisUnsafe());
                  if (Option.isSome(item)) PubSub.publishUnsafe(channel, item.value);
                },
              });
              return channel;
            }),
        });
        // Effect masks interruption during acquisition, so register the socket before waiting for readiness or an interrupted watch leaks it.
        yield* Effect.acquireRelease(
          Effect.sync(() => {
            const client = new WSClient({
              appId: credentials.appId,
              appSecret: credentials.appSecret,
              domain: Domain.Lark,
              logger: sdkLogger,
              onReady: settle,
              onReconnecting: () =>
                setHealth(
                  Health.Degraded({
                    reason: "Lark connection reconnecting; events may be missed",
                  }),
                ),
              onReconnected: () => setHealth(Health.Live()),
              onError: (error) => fail(unavailable(error.message)),
            });
            void client
              .start({ eventDispatcher: dispatcher })
              .catch((error: unknown) =>
                fail(unavailable(error instanceof Error ? error.message : String(error))),
              );
            return client;
          }),
          (client) => Effect.sync(() => client.close({ force: true })),
        );
        yield* ready;
        return { channels, subscribe };
      }),
    });
    const subscribe: Interface["subscribe"] = Effect.fn("LarkSocket.subscribe")(
      function* (request: { readonly event: string }) {
        const { channels, subscribe } = yield* RcRef.get(connection);
        const channel = yield* RcMap.get(channels, request.event);
        return yield* subscribe(channel);
      },
    );
    return Service.of({ subscribe });
  }),
);

export * as LarkSocket from "./socket.ts";
