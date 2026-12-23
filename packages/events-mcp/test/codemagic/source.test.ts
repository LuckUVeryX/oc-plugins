import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Match from "effect/Match";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as String from "effect/String";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";

import { CodemagicClient, makeClient } from "../../src/codemagic/client.ts";
import type { Interface as Client } from "../../src/codemagic/client.ts";
import { CodemagicSocket } from "../../src/codemagic/socket.ts";
import type { StatusChange } from "../../src/codemagic/socket.ts";
import { Codemagic } from "../../src/codemagic/source.ts";
import { Health, Unavailable } from "../../src/source/contract.ts";

const appId = "0000000000000000000000a1";

const buildId = "0000000000000000000000b1";

const update = (id: string, status: string, app = appId): StatusChange => ({
  buildId: id,
  appId: app,
  status,
});

const makeEvent = Effect.fnUntraced(function* createEvent(client: Client) {
  const updates = yield* Queue.unbounded<StatusChange>();
  const health = yield* SubscriptionRef.make<Health>(Health.Live());

  const source = yield* Codemagic.source.pipe(
    Effect.provideService(CodemagicClient.Service, client),
    Effect.provideService(CodemagicSocket.Service, {
      subscribe: Effect.succeed({
        updates: Stream.fromQueue(updates),
        health: SubscriptionRef.changes(health),
      }),
    }),
  );

  const [event] = source.events;

  if (event === undefined) {
    throw new Error("missing event");
  }

  return { event, updates, health };
});

const statuses = Effect.fnUntraced(function* collectStatuses(
  read: Client["read"],
  params: { readonly appId: string } | { readonly buildId: string },
  count: number,
  drive: (feed: {
    readonly send: (...updates: readonly StatusChange[]) => Effect.Effect<void>;
    readonly setHealth: (health: Health) => Effect.Effect<void>;
  }) => Effect.Effect<void>,
) {
  const { event, updates, health } = yield* makeEvent({
    read,
    send: () => Effect.die(new Error("a watch only reads")),
  });

  const feed = yield* event.subscribe(params);

  const fiber = yield* feed.events.pipe(
    Stream.take(count),
    Stream.map(({ payload }) => [payload["id"], payload["status"]]),
    Stream.runCollect,
    Effect.forkScoped,
  );

  yield* TestClock.adjust("1 millis");
  yield* drive({
    send: (...values) => Queue.offerAll(updates, values).pipe(Effect.asVoid),
    setHealth: (value) =>
      SubscriptionRef.set(health, value).pipe(Effect.andThen(TestClock.adjust("1 millis"))),
  });
  yield* TestClock.adjust("2 minutes");

  return yield* Fiber.join(fiber);
});

const build = (path: string, status: string) =>
  Option.some({ data: { id: String.replace("/builds/", "")(path), status } });

const readAppBuild: Client["read"] = (path) =>
  Match.value(path).pipe(
    Match.when("/builds/gone", () => Effect.succeedNone),
    Match.when("/builds/broken", () =>
      Effect.fail(Unavailable.make({ message: "Codemagic HTTP 503" })),
    ),
    Match.orElse(() => Effect.succeed(build(path, "finishing"))),
  );

it.effect(
  "an app watch sends each change of its builds once, and outlives one it cannot read",
  () =>
    Effect.gen(function* watchApp() {
      const changes = yield* statuses(readAppBuild, { appId }, 2, ({ send }) =>
        send(
          update("gone", "failed"),
          update("broken", "failed"),
          update(buildId, "failed", "another app"),
          update(buildId, "building"),
          update(buildId, "building"),
          update(buildId, "finished"),
        ),
      );

      expect(changes).toEqual([
        [buildId, "building"],
        [buildId, "finished"],
      ]);
    }),
);

it.effect("a build watch starts with the current status, then sends its own changes once", () =>
  Effect.gen(function* watchBuild() {
    const changes = yield* statuses(
      (path) => Effect.succeed(build(path, "building")),
      { buildId },
      2,
      ({ send }) =>
        send(update(buildId, "building"), update("other", "failed"), update(buildId, "finished")),
    );

    expect(changes).toEqual([
      [buildId, "building"],
      [buildId, "finished"],
    ]);
  }),
);

it.effect("a build watch sends a status it missed while disconnected", () =>
  Effect.gen(function* recoverStatus() {
    let status = "building";

    const changes = yield* statuses(
      (path) => Effect.sync(() => build(path, status)),
      { buildId },
      2,
      ({ setHealth }) =>
        Effect.gen(function* disconnect() {
          yield* setHealth(Health.Degraded({ reason: "test" }));
          status = "finished";
          yield* setHealth(Health.Live());
        }),
    );

    expect(changes).toEqual([
      [buildId, "building"],
      [buildId, "finished"],
    ]);
  }),
);

it.effect("a build Codemagic answers with its HTML page is rejected", () =>
  Effect.gen(function* rejectHtml() {
    const http = HttpClient.make((request) =>
      Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          new Response("<!doctype html>", { headers: { "content-type": "text/html" } }),
        ),
      ),
    );

    const { event } = yield* makeEvent(makeClient({ token: "test", http }));

    if (event.target === undefined) {
      throw new Error("missing target");
    }

    const error = yield* event.target
      .resolve(`https://codemagic.io/app/${appId}/build/${buildId}`)
      .pipe(Effect.flip);

    expect(error.message).toContain("does not exist");
  }),
);
