import { choice, expect, host, test } from "@anomaly/tear/mbt";
import {
  DateTime,
  Effect,
  Equal,
  Exit,
  Fiber,
  Latch,
  ManagedRuntime,
  Option,
  Queue,
  Scheduler,
  Stream,
} from "effect";

import {
  Health,
  Unavailable,
  type Event,
  type EventType,
  type SourceError,
} from "../../src/source/contract.ts";
import { Feeds } from "../../src/watch/feeds.ts";
import { runWatch } from "../../src/watch/watch.ts";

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
  const outage = new Unavailable({ message: "Source restarting" });
  let published = 0;
  const duplicates: string[] = [];
  const late: string[] = [];
  const misrouted: string[] = [];
  const eventType: EventType = {
    name: "test.shared",
    description: "Shared source",
    payload: {},
    subscribe: ({ project }) =>
      Effect.acquireRelease(
        Effect.gen(function* () {
          const attempt = ++attempts;
          yield* Effect.yieldNow;
          if (attempt === 1) return yield* outage;
          const queue = yield* Queue.unbounded<Event>();
          if (typeof project !== "number") return yield* Effect.die("Missing project");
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
    const id = String(++published);
    for (const watch of watches) watch.expected.push(id);
    // Event IDs are unique within a project, not across projects.
    for (const [queue, project] of subscriptions) {
      const event = { id, occurredAt: DateTime.makeUnsafe(0), payload: { project } };
      // The source can retry the same event.
      Queue.offerUnsafe(queue, event);
      Queue.offerUnsafe(queue, event);
    }
  };

  const missing = ({ expected, received }: Watch) => expected.filter((id) => !received.has(id));
  const sharedWatch = () =>
    watches.find((watch) =>
      watches.some((other) => other !== watch && other.project === watch.project),
    );

  return {
    async act(action: Action) {
      if (action.op === "publish") {
        publish();
        return;
      }
      if (action.op === "burst") {
        const slow = sharedWatch();
        if (!slow) return [];
        slow.delivery.closeUnsafe();
        try {
          for (let i = 0; i < 4; i++) {
            publish();
            // Separate stream batches so one blocked consumer can fill its buffer.
            dispatcher.flush();
          }
          return watches.filter((watch) => watch !== slow).flatMap(missing);
        } finally {
          slow.delivery.openUnsafe();
        }
      }
      if (action.op === "cancel") {
        const watch = watches.shift();
        if (watch) await Effect.runPromise(Fiber.interrupt(watch.fiber));
        return;
      }
      const { project } = action;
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
                if (message.type === "active") started.resolve("active");
                if (message.type === "event") {
                  const data = message.data;
                  if (!Equal.equals(data, { project }))
                    misrouted.push(`project ${project} received ${JSON.stringify(data)}`);
                  if (finished) late.push(message.eventId);
                  if (received.has(message.eventId)) duplicates.push(message.eventId);
                  received.add(message.eventId);
                }
              }),
            ),
        }),
        { scheduler },
      );
      watch.addObserver((exit) => {
        finished = true;
        const error = Option.getOrUndefined(Exit.findErrorOption(exit));
        started.resolve(
          error instanceof Unavailable && error.message === outage.message
            ? "unavailable"
            : "unexpected exit",
        );
      });
      const status = await started.promise;
      if (status === "active")
        watches.push({ project, delivery, fiber: watch, received, expected: [] });
      return status;
    },
    observe() {
      // Drain queued deliveries before checking watches that survived the round.
      dispatcher.flush();
      return {
        projects: [...new Set(watches.map((watch) => watch.project))].sort(),
        shared: sharedWatch() !== undefined,
        attempts,
        stopped: watches.filter((watch) => watch.fiber.pollUnsafe() !== undefined).length,
        subscriptions: [...subscriptions.values()].sort(),
        misrouted: [...misrouted],
        missing: watches.flatMap(missing),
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
    w.snapshots.server.projects.length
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
    if (sent.action.op === "burst")
      expect(reply, "a blocked watch does not stall its peers").toEqual([]);
    if (sent.action.op !== "start") return;
    if (sent.step === 1)
      expect(reply, "all initial starts report the outage").toEqual("unavailable");
    else expect(reply, "starts recover after the outage").toEqual("active");
  },
  check(w) {
    if (w.step === 1) expect(w.snapshots.server.attempts, "one shared failed attempt").toEqual(1);
    const { projects, stopped, subscriptions, misrouted } = w.snapshots.server;
    expect(stopped, "uncancelled watches stay running").toEqual(0);
    expect(subscriptions, "one subscription per watched project").toEqual(projects);
    expect(misrouted, "events stay in their project").toEqual([]);
    expect(w.snapshots.server.missing, "surviving watches receive every event").toEqual([]);
    expect(w.snapshots.server.duplicates, "each watch receives an event only once").toEqual([]);
    expect(w.snapshots.server.late, "no deliveries after cancellation").toEqual([]);
  },
});
