import { expect, it } from "@effect/vitest";
import type { Plugin } from "@opencode/plugin/effect";
import { Session } from "@opencode/schema/session";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Latch from "effect/Latch";
import * as Logger from "effect/Logger";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { SessionFailure, start } from "../src/idle.ts";
import type { IdleEvent } from "../src/idle.ts";

const getSession = () => Effect.succeed({ parentID: undefined });

const finished = (name: string, input: number): IdleEvent[] => {
  const sessionID = Session.ID.make(`ses_${name}`);

  return [
    {
      type: "session.step.ended",
      data: { sessionID, tokens: { input, output: 0, cache: { read: 0, write: 0 } } },
    },
    {
      type: "session.execution.succeeded",
      data: { sessionID },
    },
  ];
};

const run = Effect.fnUntraced(function* run(
  events: readonly IdleEvent[],
  options: Plugin.Context["options"] = {},
) {
  const requests: { sessionID: Session.ID; at: number }[] = [];
  const logs: unknown[] = [];

  const logger = Logger.make(({ message }) => {
    logs.push(message);
  });

  yield* start({
    options,
    events: Stream.fromIterable(events),
    getSession,
    compact: (sessionID) =>
      sessionID === "ses_broken"
        ? Effect.fail(SessionFailure.make({ cause: "SDK failure" }))
        : Clock.currentTimeMillis.pipe(
            Effect.tap((at) => Effect.sync(() => requests.push({ sessionID, at }))),
            Effect.asVoid,
          ),
  }).pipe(Effect.provideService(Logger.CurrentLoggers, new Set([logger])));
  yield* TestClock.adjust("54 minutes");

  return { requests, logs };
});

it.effect("new execution cancels only that session's timer", () =>
  Effect.gen(function* execution() {
    const { requests } = yield* run(
      [
        ...finished("cancelled", 200_001),
        {
          type: "session.execution.started",
          data: { sessionID: Session.ID.make("ses_cancelled") },
        },
        ...finished("idle", 200_001),
      ],
      { idleMinutes: 1 },
    );

    expect(requests).toEqual([{ sessionID: "ses_idle", at: 60_000 }]);
  }),
);

it.effect("new inbox input cancels a pending timer", () =>
  Effect.gen(function* inbox() {
    const { requests } = yield* run([
      ...finished("cancelled", 200_001),
      {
        type: "session.inbox.enqueued",
        data: { sessionID: Session.ID.make("ses_cancelled") },
      },
    ]);

    expect(requests).toEqual([]);
  }),
);

it.effect.each([
  "session.inbox.enqueued",
  "session.execution.started",
  "session.compaction.started",
] satisfies IdleEvent["type"][])("%s does not interrupt a compaction request", (type) =>
  Effect.gen(function* request() {
    const events = yield* Queue.unbounded<IdleEvent>();
    const allowWake = yield* Latch.make();
    let admitted = false;
    let woke = false;
    yield* start({
      options: {},
      events: Stream.fromQueue(events),
      getSession,
      compact: Effect.fnUntraced(function* compact(sessionID) {
        admitted = true;
        yield* Queue.offer(events, { type, data: { sessionID } });
        yield* allowWake.await;
        woke = true;
      }),
    });
    yield* Queue.offerAll(events, finished("large", 200_001));
    yield* TestClock.adjust("54 minutes");
    expect(admitted).toBe(true);
    expect(woke).toBe(false);

    yield* allowWake.open;
    yield* TestClock.adjust("0 seconds");
    expect(woke).toBe(true);
  }),
);

it.effect("plugin shutdown interrupts an in-flight compaction request", () =>
  Effect.gen(function* shutdown() {
    let admitted = false;
    let interrupted = false;

    const compact = Effect.fnUntraced(
      function* inFlight() {
        admitted = true;

        return yield* Effect.never;
      },
      Effect.onInterrupt(() =>
        Effect.sync(() => {
          interrupted = true;
        }),
      ),
    );

    yield* Effect.scoped(
      Effect.gen(function* pluginScope() {
        yield* start({
          options: {},
          events: Stream.fromIterable(finished("large", 200_001)),
          getSession,
          compact,
        });
        yield* TestClock.adjust("54 minutes");
        expect(admitted).toBe(true);
        expect(interrupted).toBe(false);
      }),
    );
    expect(interrupted).toBe(true);
  }),
);

it.effect("skips usage equal to the token limit", () =>
  Effect.gen(function* threshold() {
    const { requests } = yield* run([...finished("equal", 200_000), ...finished("above", 200_001)]);
    expect(requests).toEqual([{ sessionID: "ses_above", at: 3_240_000 }]);
  }),
);

it.effect("logs compaction failures without affecting other sessions", () =>
  Effect.gen(function* failure() {
    const { requests, logs } = yield* run([...finished("broken", 2), ...finished("healthy", 2)], {
      minTokens: 1,
    });

    expect(logs).toEqual([
      ["oc-idle compaction failed", { sessionID: "ses_broken", e: "SDK failure" }],
    ]);
    expect(requests).toEqual([{ sessionID: "ses_healthy", at: 3_240_000 }]);
  }),
);
