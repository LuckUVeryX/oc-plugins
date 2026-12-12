import { choice, expect, host, test } from "@anomaly/tear/mbt";
import { Effect, Fiber, ManagedRuntime, Stream } from "effect";
import { Health, type EventType, type SourceError } from "../../src/source/contract.ts";
import { Feeds } from "../../src/watch/feeds.ts";
import { runWatch } from "../../src/watch/watch.ts";

type Action = { op: "start" | "cancel" };

const open = () => {
  const runtime = ManagedRuntime.make(Feeds.layer);
  const watches: Fiber.Fiber<string, SourceError>[] = [];
  let subscriptions = 0;
  const eventType: EventType = {
    name: "test.shared",
    description: "Shared source",
    payload: {},
    subscribe: () =>
      Effect.acquireRelease(
        Effect.gen(function* () {
          yield* Effect.yieldNow;
          subscriptions++;
          return { events: Stream.never, health: Stream.succeed(Health.Live()) };
        }),
        () =>
          Effect.sync(() => {
            subscriptions--;
          }),
      ),
  };

  return {
    async act({ op }: Action) {
      if (op === "cancel") {
        const watch = watches.shift();
        if (watch) await Effect.runPromise(Fiber.interrupt(watch));
        return;
      }
      const active = Promise.withResolvers<void>();
      const watch = runtime.runFork(
        runWatch({
          eventType,
          params: { project: 1 },
          eventTimeoutSeconds: 1,
          notify: (message) =>
            Effect.sync(() => {
              if (message.type === "active") active.resolve();
            }),
        }),
      );
      watch.addObserver(() => active.reject(new Error("Watch exited before becoming active")));
      await active.promise;
      watches.push(watch);
    },
    observe: () => ({
      watches: watches.length,
      stopped: watches.filter((watch) => watch.pollUnsafe() !== undefined).length,
      subscriptions,
    }),
    async close() {
      await Effect.runPromise(Fiber.interruptAll(watches));
      await runtime.dispose();
    },
  };
};

const server = host({
  open,
  act: (app, action: Action) => app.act(action),
  observe: (app) => app.observe(),
  close: (app) => app.close(),
});

export default test<Action, {}, { server: typeof server }>({
  id: "watch-sharing",
  hosts: { server },
  maxSteps: 12,
  concurrency: 2,
  choices: (w) =>
    w.snapshots.server.watches
      ? [choice<Action>({ op: "start" }), choice<Action>({ op: "cancel" })]
      : [choice<Action>({ op: "start" })],
  act: (w, action) => {
    w.hosts.server.send(action);
  },
  check(w) {
    const { watches, stopped, subscriptions } = w.snapshots.server;
    expect(stopped, "uncancelled watches stay running").toEqual(0);
    expect(subscriptions, "one subscription until the last cancellation").toEqual(watches ? 1 : 0);
  },
});
