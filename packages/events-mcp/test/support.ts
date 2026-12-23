import { Client } from "@modelcontextprotocol/client";
import { InMemoryTransport, SUBSCRIPTION_ID_META_KEY } from "@modelcontextprotocol/server";
import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as ConfigProvider from "effect/ConfigProvider";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import * as DecisionModel from "../src/decision/decision-model.ts";
import type { Name as HarnessName } from "../src/harness/catalog.ts";
import { LarkAuth } from "../src/lark/auth.ts";
import type { LarkRequester } from "../src/lark/get.ts";
import { LarkSocket } from "../src/lark/socket.ts";
import { Lark } from "../src/lark/source.ts";
import { Server } from "../src/server/server.ts";
import { Health, SourceName } from "../src/source/contract.ts";
import type { EventType, Event, Source, SourceError } from "../src/source/contract.ts";
import { Registry } from "../src/source/registry.ts";
import { Feeds } from "../src/watch/feeds.ts";

const other = SourceName.make("other");

const larkMessage = "lark.im.message.receive_v1";

export const unusedDecide: DecisionModel.Decide = () =>
  Effect.fail(DecisionModel.Failed.make({ message: "unused" }));

interface Publish {
  readonly eventId?: string;
  readonly occurredAt?: string;
  readonly payload: Schema.JsonObject;
}

type Arguments = NonNullable<Parameters<Client["callTool"]>[0]["arguments"]>;

interface Options {
  makeRunCode?: Parameters<typeof Server.make>[0]["makeRunCode"];
  defaultExpiresInSeconds?: number;
  decide?: DecisionModel.Decide | undefined;
  eventTimeoutSeconds?: number;
  harness?: HarnessName;
  request?: LarkRequester;
  otherSubscribeError?: SourceError | undefined;
  sources?: readonly Source[];
  transport?: (transport: ReturnType<typeof InMemoryTransport.createLinkedPair>[1]) => void;
  config?: ConfigProvider.ConfigProvider;
}

export const scopedConnection = Effect.fnUntraced(function* scopedConnection(
  options: Options = {},
) {
  const request: LarkRequester =
    options.request ?? (() => Promise.resolve({ code: 0, msg: "ok", data: null }));

  const scope = yield* Scope.make();
  yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void));
  const larkChannel = yield* Effect.acquireRelease(PubSub.unbounded<Event>(), PubSub.shutdown);
  const otherChannel = yield* Effect.acquireRelease(PubSub.unbounded<Event>(), PubSub.shutdown);
  const health = yield* SubscriptionRef.make<Health>(Health.Live());

  const subscribe = Effect.fnUntraced(function* subscribe(channel: PubSub.PubSub<Event>) {
    const pubsub = yield* PubSub.subscribe(channel);

    return { events: Stream.fromSubscription(pubsub), health: SubscriptionRef.changes(health) };
  });

  const lark = Lark.source.pipe(
    Effect.provideService(LarkAuth.Service, { appId: "test", appSecret: "test", request }),
    Effect.provideService(LarkSocket.Service, { subscribe: () => subscribe(larkChannel) }),
  );

  const sources: readonly Source[] = options.sources ?? [
    {
      ...(yield* lark),
      instructions: "Lark instructions.",
      events: [
        {
          name: "im.message.receive_v1",
          description: "A message was received.",
          payload: {
            type: "object",
            properties: {
              message: { type: "object", properties: { chat_id: { type: "string" } } },
            },
          },
          subscribe: () => subscribe(larkChannel),
        },
      ] satisfies readonly EventType[],
    },
    {
      name: other,
      tools: {},
      instructions: "Other instructions.",
      events: [
        {
          name: "ping",
          description: "A ping.",
          payload: { type: "object" },
          subscribe: () =>
            options.otherSubscribeError === undefined
              ? subscribe(otherChannel)
              : Effect.fail(options.otherSubscribeError),
        },
      ] satisfies readonly EventType[],
    },
  ];

  const registryLayer = Registry.layer(Effect.succeed(sources));

  const decisionModelLayer = Layer.succeed(
    DecisionModel.Service,
    DecisionModel.Service.of({ decide: options.decide ?? unusedDecide }),
  );

  const context = yield* Feeds.layer.pipe(
    Layer.provideMerge(registryLayer),
    Layer.merge(decisionModelLayer),
    Layer.buildWithScope(scope),
  );

  const server = yield* Server.make({
    makeRunCode: options.makeRunCode,
    harness: options.harness ?? "opencode",
    scope,
    watches: new Map(),
    defaultExpiresInSeconds: options.defaultExpiresInSeconds ?? 60,
    eventTimeoutSeconds: options.eventTimeoutSeconds ?? 30,
  }).pipe(
    Effect.provide(context),
    Effect.provideService(
      ConfigProvider.ConfigProvider,
      options.config ?? ConfigProvider.fromEnv(),
    ),
  );

  const client = new Client({ name: "test", version: "1" });

  const notifications: {
    type: string;
    id: string | number;
    eventId?: string;
    name?: string;
    data?: unknown;
    timestamp?: string;
    reason?: string;
  }[] = [];

  const subscribed = {
    cursor: Schema.Null,
    _meta: Schema.Struct({
      [SUBSCRIPTION_ID_META_KEY]: Schema.Union([Schema.String, Schema.Finite]),
    }),
  };

  const params = Schema.toStandardSchemaV1(
    Schema.Struct({
      ...subscribed,
      eventId: Schema.optionalKey(Schema.String),
      name: Schema.optionalKey(Schema.String),
      timestamp: Schema.optionalKey(Schema.String),

      data: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
      error: Schema.optionalKey(Schema.Struct({ code: Schema.Finite, message: Schema.String })),
    }),
  );

  const activeParams = Schema.toStandardSchemaV1(
    Schema.Struct({
      ...subscribed,
      heartbeatMs: Schema.Int.check(Schema.isGreaterThan(0)),
    }),
  );

  client.setNotificationHandler(
    "notifications/events/active",
    { params: activeParams },
    (value) => {
      notifications.push({ type: "active", id: value._meta[SUBSCRIPTION_ID_META_KEY] });
    },
  );

  for (const type of ["heartbeat", "event", "error", "terminated"]) {
    client.setNotificationHandler(`notifications/events/${type}`, { params }, (value) => {
      notifications.push({
        type,
        id: value._meta[SUBSCRIPTION_ID_META_KEY],
        ...(value.eventId !== undefined && { eventId: value.eventId }),
        ...(value.name !== undefined && { name: value.name }),
        ...(value.timestamp !== undefined && { timestamp: value.timestamp }),
        ...(value.data !== undefined && { data: value.data }),
        ...(value.error && { reason: value.error.message }),
      });
    });
  }

  const channel: { content: string; meta?: Record<string, string> }[] = [];
  const deliveries = yield* Queue.unbounded<(typeof channel)[number]>();

  client.setNotificationHandler(
    "notifications/claude/channel",
    {
      params: Schema.toStandardSchemaV1(
        Schema.Struct({
          content: Schema.String,
          meta: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
        }),
      ),
    },
    (value) => {
      channel.push(value);
      Queue.offerUnsafe(deliveries, value);
    },
  );
  const [a, b] = InMemoryTransport.createLinkedPair();
  options.transport?.(b);
  yield* Effect.promise(() => server.connect(b));
  yield* Effect.promise(() => client.connect(a));
  yield* Effect.addFinalizer(() =>
    Effect.promise(() => client.close()).pipe(Effect.andThen(Effect.promise(() => server.close()))),
  );
  const channels = { lark: larkChannel, other: otherChannel };
  const result = Schema.toStandardSchemaV1(Schema.Unknown);

  const requestTool = (name: string, args: Arguments) =>
    Effect.promise(() =>
      client.request(
        { method: "tools/call", params: { name, arguments: args } },
        Schema.toStandardSchemaV1(
          Schema.Struct({
            content: Schema.Array(Schema.Struct({ text: Schema.String })),
            isError: Schema.optionalKey(Schema.Boolean),
          }),
        ),
      ),
    );

  const callRaw = (name: string, args: Arguments = {}) =>
    requestTool(name, args).pipe(
      Effect.map((response) => ({
        text: response.content[0]?.text ?? "",
        isError: response.isError === true,
      })),
    );

  const call = (name: string, args: Arguments = {}) =>
    requestTool(name, args).pipe(
      Effect.flatMap((response) =>
        Schema.decodeEffect(Schema.fromJsonString(Schema.Json))(
          response.content[0]?.text ?? "null",
        ),
      ),
    );

  return {
    client,
    notifications,
    channel,
    nextWake: Queue.take(deliveries),
    stream: Effect.fnUntraced(function* stream(args: Arguments, name: string = larkMessage) {
      const fiber = yield* Effect.promise((signal) =>
        client
          .request({ method: "events/stream", params: { name, arguments: args } }, result, {
            signal,
            timeout: 120_000,
          })
          .catch((error: unknown) => error),
      ).pipe(Effect.forkScoped);

      return { done: Fiber.join(fiber), abort: Fiber.interrupt(fiber) };
    }),
    publish(event: Publish, source: keyof typeof channels = "lark") {
      const data = {
        occurredAt:
          event.occurredAt === undefined
            ? DateTime.nowUnsafe()
            : DateTime.makeUnsafe(event.occurredAt),
        payload: event.payload,
      };

      PubSub.publishUnsafe(
        channels[source],
        event.eventId === undefined ? data : { ...data, id: event.eventId },
      );
    },
    call,
    callRaw,
    watchIds: call("watches").pipe(
      Effect.flatMap(
        Schema.decodeUnknownEffect(
          Schema.Struct({ watches: Schema.Array(Schema.Struct({ id: Schema.String })) }),
        ),
      ),
      Effect.map(({ watches }) =>
        pipe(
          watches,
          Arr.map(({ id }) => id),
        ),
      ),
    ),
    watch: (id: string, code: string, event: string = larkMessage) =>
      call("watch", { event, id, code }),
  };
});
