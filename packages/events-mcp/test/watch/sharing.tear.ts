import { choice, expect, host, test } from "@anomaly/tear/mbt";
import { DateTime, Effect, Fiber, ManagedRuntime, Queue, Scheduler, Stream } from "effect";
import { Health, type Event, type EventType, type SourceError } from "../../src/source/contract.ts";
import { Feeds } from "../../src/watch/feeds.ts";
import { runWatch } from "../../src/watch/watch.ts";

type Action = { op: "start" | "cancel" | "publish" };

interface Watch {
  fiber: Fiber.Fiber<string, SourceError>;
  expected: string[];
  received: Set<string>;
}

const open = () => {
  const runtime = ManagedRuntime.make(Feeds.layer);
  const watches: Watch[] = [];
  const subscriptions = new Set<Queue.Queue<Event>>();
  const mixed = new Scheduler.MixedScheduler();
  const dispatcher = mixed.makeDispatcher();
  const scheduler: Scheduler.Scheduler = {
    executionMode: mixed.executionMode,
    shouldYield: (fiber) => mixed.shouldYield(fiber),
    makeDispatcher: () => dispatcher,
  };
  let published = 0;
  const duplicates: string[] = [];
  const late: string[] = [];
  const eventType: EventType = {
    name: "test.shared",
    description: "Shared source",
    payload: {},
    subscribe: () =>
      Effect.acquireRelease(
        Effect.gen(function* () {
          yield* Effect.yieldNow;
          const queue = yield* Queue.unbounded<Event>();
          subscriptions.add(queue);
          return queue;
        }),
        (queue) =>
          Effect.sync(() => {
            subscriptions.delete(queue);
          }),
      ).pipe(
        Effect.map((queue) => ({
          events: Stream.fromQueue(queue),
          health: Stream.succeed(Health.Live()),
        })),
      ),
  };

  return {
    async act({ op }: Action) {
      if (op === "publish") {
        const id = String(++published);
        const event = { id, occurredAt: DateTime.makeUnsafe(0), payload: {} };
        for (const watch of watches) watch.expected.push(id);
        for (const queue of subscriptions) {
          // The source can retry the same event.
          Queue.offerUnsafe(queue, event);
          Queue.offerUnsafe(queue, event);
        }
        return;
      }
      if (op === "cancel") {
        const watch = watches.shift();
        if (watch) await Effect.runPromise(Fiber.interrupt(watch.fiber));
        return;
      }
      const active = Promise.withResolvers<void>();
      const received = new Set<string>();
      let finished = false;
      const watch = runtime.runFork(
        runWatch({
          eventType,
          params: { project: 1 },
          eventTimeoutSeconds: 1,
          notify: (message) =>
            Effect.sync(() => {
              if (message.type === "active") active.resolve();
              if (message.type === "event") {
                if (finished) late.push(message.eventId);
                if (received.has(message.eventId)) duplicates.push(message.eventId);
                received.add(message.eventId);
              }
            }),
        }),
        { scheduler },
      );
      watch.addObserver(() => {
        finished = true;
        active.reject(new Error("Watch exited before becoming active"));
      });
      await active.promise;
      watches.push({ fiber: watch, received, expected: [] });
    },
    observe() {
      // Drain queued deliveries before checking watches that survived the round.
      dispatcher.flush();
      return {
        watches: watches.length,
        stopped: watches.filter((watch) => watch.fiber.pollUnsafe() !== undefined).length,
        subscriptions: subscriptions.size,
        missing: watches.flatMap(({ expected, received }) =>
          expected.filter((id) => !received.has(id)),
        ),
        duplicates: [...duplicates],
        late: [...late],
      };
    },
    async close() {
      await Effect.runPromise(Fiber.interruptAll(watches.map((watch) => watch.fiber)));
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
      ? [
          choice<Action>({ op: "start" }),
          choice<Action>({ op: "cancel" }),
          choice<Action>({ op: "publish" }),
        ]
      : [choice<Action>({ op: "start" })],
  act: (w, action) => {
    w.hosts.server.send(action);
  },
  check(w) {
    const { watches, stopped, subscriptions } = w.snapshots.server;
    expect(stopped, "uncancelled watches stay running").toEqual(0);
    expect(subscriptions, "one subscription until the last cancellation").toEqual(watches ? 1 : 0);
    expect(w.snapshots.server.missing, "surviving watches receive every event").toEqual([]);
    expect(w.snapshots.server.duplicates, "each watch receives an event only once").toEqual([]);
    expect(w.snapshots.server.late, "no deliveries after cancellation").toEqual([]);
  },
});
