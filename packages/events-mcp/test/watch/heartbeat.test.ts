import { expect, it, vi } from "@effect/vitest";
import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";

import { scopedConnection } from "../support.ts";

const { filter, some } = Arr;

it.effect("OpenCode heartbeats survive the default expiry and stop on cancellation", () =>
  Effect.gen(function* heartbeat() {
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        vi.useRealTimers();
      }),
    );
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });

    const h = yield* scopedConnection({ defaultExpiresInSeconds: 30 });
    const watch = yield* h.stream({});
    yield* Effect.promise(() => vi.advanceTimersByTimeAsync(20_000));
    expect(filter(h.notifications, (n) => n.type === "heartbeat")).toHaveLength(1);
    h.publish({ eventId: "event", payload: {} });
    yield* Effect.promise(() => vi.advanceTimersByTimeAsync(20_000));
    expect(some(h.notifications, (n) => n.type === "terminated")).toBe(false);
    expect(filter(h.notifications, (n) => n.type === "heartbeat")).toHaveLength(2);
    yield* watch.abort;
    yield* Effect.promise(() => vi.advanceTimersByTimeAsync(20_000));
    expect(filter(h.notifications, (n) => n.type === "heartbeat")).toHaveLength(2);
  }),
);
