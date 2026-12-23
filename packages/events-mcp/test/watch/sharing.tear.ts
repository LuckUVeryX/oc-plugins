import { choice, expect, host, test } from "@anomaly/tear/mbt";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Latch from "effect/Latch";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Number from "effect/Number";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Scheduler from "effect/Scheduler";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { Health, Unavailable } from "../../src/source/contract.ts";
import type { Event, EventType, SourceError } from "../../src/source/contract.ts";
import { Feeds } from "../../src/watch/feeds.ts";
import { runWatch } from "../../src/watch/watch.ts";

const { filter, flatMap, map, some } = Arr;

type Action =
  | { op: "start"; project: number }
  | { op: "cancel" }
  | { op: "publish" }
  | { op: "burst" };

interface Watch {
  project: number;
  delivery: Latch.Latch;
  fiber: Fiber.Fiber<string, SourceError>;
  expected: string[];
  received: Set<string>;
}

const open = () => {
  const runtime = ManagedRuntime.make(Feeds.layer);
  const watches: Watch[] = [];
  const subscriptions = new Map<Queue.Queue<Event>, number>();
  const mixed = new Scheduler.MixedScheduler();
  const dispatcher = mixed.makeDispatcher();

  const scheduler: Scheduler.Scheduler = {
    executionMode: mixed.executionMode,
    shouldYield: (fiber) => mixed.shouldYield(fiber),
    makeDispatcher: () => dispatcher,
  };

  let attempts = 0;
  const outage = Unavailable.make({ message: "Source restarting" });
  let published = 0;
  const duplicates: string[] = [];
  const late: string[] = [];
  const misrouted: { project: number; data: unknown }[] = [];

  const eventType: EventType = {
    name: "test.shared",
    description: "Shared source",
    payload: {},
    subscribe: ({ project }) =>
      Effect.acquireRelease(
        Effect.gen(function* subscribe() {
          attempts += 1;
          const attempt = attempts;
          yield* Effect.yieldNow;

          if (attempt === 1) {
            return yield* outage;
          }

          const queue = yield* Queue.unbounded<Event>();

          if (!Schema.is(Schema.Finite)(project)) {
            return yield* Effect.die("Missing project");
          }

          subscriptions.set(queue, project);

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

  const publish = () => {
    published += 1;
    const id = String(published);

    for (const watch of watches) {
      watch.expected.push(id);
    }

    for (const [queue, project] of subscriptions) {
      const event = { id, occurredAt: DateTime.makeUnsafe(0), payload: { project } };

      Queue.offerUnsafe(queue, event);
      Queue.offerUnsafe(queue, event);
    }
  };

  const missing = ({ expected, received }: Watch) => filter(expected, (id) => !received.has(id));

  const sharedWatch = () =>
    Arr.findFirst(watches, (watch) =>
      some(watches, (other) => other !== watch && other.project === watch.project),
    );

  const burst = () => {
    const shared = sharedWatch();

    if (Option.isNone(shared)) {
      return [];
    }

    const slow = shared.value;
    slow.delivery.closeUnsafe();

    try {
      for (let i = 0; i < 4; i += 1) {
        publish();

        dispatcher.flush();
      }

      return flatMap(watches, (watch) => (watch === slow ? [] : missing(watch)));
    } finally {
      slow.delivery.openUnsafe();
    }
  };

  const start = Effect.fnUntraced(function* start(project: number) {
    const delivery = Latch.makeUnsafe(true);
    const started = Promise.withResolvers<"active" | "unavailable" | "unexpected exit">();
    const received = new Set<string>();
    let finished = false;

    const watch = runtime.runFork(
      runWatch({
        eventType,
        params: { project },
        eventTimeoutSeconds: 1,
        notify: (message) =>
          delivery.whenOpen(
            Effect.sync(() => {
              if (message.type === "active") {
                started.resolve("active");
              }

              if (message.type === "event") {
                const { data } = message;

                if (!Equal.equals(data, { project })) {
                  misrouted.push({ project, data });
                }

                if (finished) {
                  late.push(message.eventId);
                }

                if (received.has(message.eventId)) {
                  duplicates.push(message.eventId);
                }

                received.add(message.eventId);
              }
            }),
          ),
      }),
      { scheduler },
    );

    watch.addObserver((exit) => {
      finished = true;
      const error = exit.pipe(Exit.findErrorOption, Option.getOrUndefined);
      started.resolve(
        Schema.is(Unavailable)(error) && error.message === outage.message
          ? "unavailable"
          : "unexpected exit",
      );
    });
    const status = yield* Effect.promise(() => started.promise);

    if (status === "active") {
      watches.push({ project, delivery, fiber: watch, received, expected: [] });
    }

    return status;
  });

  const act = (action: Action) => {
    switch (action.op) {
      case "publish": {
        return Effect.sync(publish);
      }

      case "burst": {
        return Effect.sync(burst);
      }

      case "cancel": {
        const watch = watches.shift();

        return watch === undefined ? Effect.void : Fiber.interrupt(watch.fiber);
      }

      case "start": {
        return start(action.project);
      }

      default: {
        return Effect.die(action satisfies never);
      }
    }
  };

  return {
    act,
    observe() {
      dispatcher.flush();

      return {
        projects: Arr.sort(new Set(map(watches, (watch) => watch.project)), Number.Order),
        shared: Option.isSome(sharedWatch()),
        attempts,
        stopped: filter(watches, (watch) => watch.fiber.pollUnsafe() !== undefined).length,
        subscriptions: Arr.sort(subscriptions.values(), Number.Order),
        misrouted: [...misrouted],
        missing: flatMap(watches, missing),
        duplicates: [...duplicates],
        late: [...late],
      };
    },
    close() {
      return Fiber.interruptAll(map(watches, (watch) => watch.fiber)).pipe(
        Effect.ensuring(runtime.disposeEffect),
      );
    },
  };
};

const server = host({
  open,
  act: (app, action: Action) => app.act(action).pipe(Effect.runPromise),
  observe: (app) => app.observe(),
  close: (app) => app.close().pipe(Effect.runPromise),
});

export default test<Action, undefined, { server: typeof server }>({
  id: "watch-sharing",
  hosts: { server },
  maxSteps: 12,
  concurrency: 2,
  choices: (w) =>
    w.snapshots.server.projects.length > 0
      ? [
          choice<Action>({ op: "start", project: 1 }),
          choice<Action>({ op: "start", project: 2 }),
          choice<Action>({ op: "cancel" }),
          choice<Action>({ op: "publish" }),
          ...(w.snapshots.server.shared ? [choice<Action>({ op: "burst" })] : []),
        ]
      : [choice<Action>({ op: "start", project: 1 })],
  act: (w, action) => {
    w.hosts.server.send(action);
  },
  reply(_, sent, reply) {
    if (sent.action.op === "burst") {
      expect(reply, "a blocked watch does not stall its peers").toEqual([]);
    }

    if (sent.action.op !== "start") {
      return;
    }

    if (sent.step === 1) {
      expect(reply, "all initial starts report the outage").toEqual("unavailable");
    } else {
      expect(reply, "starts recover after the outage").toEqual("active");
    }
  },
  check(w) {
    if (w.step === 1) {
      expect(w.snapshots.server.attempts, "one shared failed attempt").toEqual(1);
    }

    const { projects, stopped, subscriptions, misrouted } = w.snapshots.server;
    expect(stopped, "uncancelled watches stay running").toEqual(0);
    expect(subscriptions, "one subscription per watched project").toEqual(projects);
    expect(misrouted, "events stay in their project").toEqual([]);
    expect(w.snapshots.server.missing, "surviving watches receive every event").toEqual([]);
    expect(w.snapshots.server.duplicates, "each watch receives an event only once").toEqual([]);
    expect(w.snapshots.server.late, "no deliveries after cancellation").toEqual([]);
  },
});
