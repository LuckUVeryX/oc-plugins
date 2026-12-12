import { Domain, EventDispatcher, WSClient } from "@larksuiteoapi/node-sdk";
import {
  Clock,
  Context,
  DateTime,
  Deferred,
  Effect,
  FiberSet,
  Layer,
  Option,
  PubSub,
  RcMap,
  RcRef,
  Schema,
  type Scope,
  Stream,
  SubscriptionRef,
} from "effect";
import {
  Health,
  type Event,
  type SourceError,
  type Feed,
  Unavailable,
} from "../source/contract.ts";
import { LarkAuth } from "./auth.ts";
import { getLark, type LarkRequester } from "./get.ts";
import { sdkLogger } from "./sdk-logger.ts";

const STALE_EVENT_CUTOFF_MS = 60 * 60 * 1000;

const unavailable = (message: string) => new Unavailable({ message });

const ConnectionCount = Schema.Struct({
  online_instance_cnt: Schema.optionalKey(Schema.Finite),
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
      return yield* unavailable(
        "Lark returned an unexpected response to the event connection check",
      );
    const online = count.value.online_instance_cnt ?? 0;
    if (online > 0)
      return yield* unavailable(
        `Another connection for this Lark app is online (${online}). Lark delivers each event to only one connection, so this watch would miss events. Stop the other consumer, such as lark-cli or this server on another machine, and arm a new watch.`,
      );
  });

const EventEnvelope = Schema.Struct({
  schema: Schema.optionalKey(Schema.String),
  event_id: Schema.optionalKey(Schema.String),
  create_time: Schema.optionalKey(Schema.String),
});

const toEvent = Effect.fn("Lark.toEvent")(function* (
  payload: unknown,
): Effect.fn.Return<Option.Option<Event>> {
  const json = Schema.decodeUnknownOption(Schema.JsonObject)(payload);
  if (Option.isNone(json)) return Option.none();
  const envelope = Schema.decodeOption(EventEnvelope)(json.value);
  if (Option.isNone(envelope) || envelope.value.schema !== "2.0")
    return Option.some({ payload: json.value });
  const { event_id: id, create_time: time } = envelope.value;
  const occurredAt =
    time === undefined || !/^\d+$/.test(time) ? Option.none() : DateTime.make(Number(time));
  const staleBefore = (yield* Clock.currentTimeMillis) - STALE_EVENT_CUTOFF_MS;
  if (Option.isSome(occurredAt) && DateTime.toEpochMillis(occurredAt.value) < staleBefore)
    return Option.none();
  return Option.some({
    ...(id === undefined ? {} : { id }),
    ...(Option.isNone(occurredAt) ? {} : { occurredAt: occurredAt.value }),
    payload: json.value,
  });
});

const forward = Effect.fn("Lark.forward")(function* (
  channel: PubSub.PubSub<Event>,
  payload: unknown,
) {
  const event = yield* toEvent(payload);
  if (Option.isSome(event)) yield* PubSub.publish(channel, event.value);
});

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
        const credentials = yield* api.credentials;
        yield* assertSoleConnection(credentials.request);
        const health = yield* SubscriptionRef.make<Health>(Health.Live());
        const run = yield* FiberSet.makeRuntime();
        const publishHealth = (next: Health) => run(SubscriptionRef.set(health, next));
        const terminal = yield* Deferred.make<never, SourceError>();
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
                  run(forward(channel, payload));
                },
              });
              return channel;
            }),
        });
        const ready = yield* Deferred.make<void, SourceError>();
        const abort = (error: SourceError) => {
          Deferred.doneUnsafe(terminal, Effect.fail(error));
          Deferred.doneUnsafe(ready, Effect.fail(error));
        };
        // Effect masks interruption during acquisition, so register the socket before waiting for readiness or an interrupted watch leaks it.
        yield* Effect.acquireRelease(
          Effect.sync(() => {
            const client = new WSClient({
              appId: credentials.appId,
              appSecret: credentials.appSecret,
              domain: Domain.Lark,
              logger: sdkLogger,
              onReady: () => Deferred.doneUnsafe(ready, Effect.void),
              onReconnecting: () =>
                publishHealth(
                  Health.Degraded({
                    reason: "Lark connection reconnecting; events may be missed",
                  }),
                ),
              onReconnected: () => publishHealth(Health.Live()),
              onError: (error) => abort(unavailable(error.message)),
            });
            void client
              .start({ eventDispatcher: dispatcher })
              .catch((error: unknown) =>
                abort(unavailable(error instanceof Error ? error.message : String(error))),
              );
            return client;
          }),
          (client) => Effect.sync(() => client.close({ force: true })),
        );
        yield* Deferred.await(ready);
        return { channels, health, terminal };
      }),
    });
    const subscribe: Interface["subscribe"] = Effect.fn("LarkSocket.subscribe")(
      function* (request: { readonly event: string }) {
        const { channels, health, terminal } = yield* RcRef.get(connection);
        const channel = yield* RcMap.get(channels, request.event);
        const feed = yield* PubSub.subscribe(channel);
        return {
          events: Stream.fromSubscription(feed).pipe(
            Stream.merge(Stream.fromEffect(Deferred.await(terminal))),
          ),
          health: SubscriptionRef.changes(health),
        };
      },
    );
    return Service.of({ subscribe });
  }),
);

export * as LarkSocket from "./socket.ts";
