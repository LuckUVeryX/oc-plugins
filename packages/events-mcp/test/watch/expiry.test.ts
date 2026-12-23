import { expect, it, vi } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { scopedConnection } from "../support.ts";

it.effect("a watch stays open until its chosen expiry", () =>
  Effect.gen(function* expiry() {
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        vi.useRealTimers();
      }),
    );
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });

    const h = yield* scopedConnection({ harness: "claude", defaultExpiresInSeconds: 3600 });

    const watch = { event: "lark.im.message.receive_v1", code: "return null" };
    yield* h.call("watch", { ...watch, id: "long", expiresInSeconds: 28_800 });
    yield* h.call("watch", { ...watch, id: "standard" });
    yield* Effect.promise(() => vi.advanceTimersByTimeAsync(2 * 3_600_000));
    const afterTwoHours = yield* h.watchIds;
    expect(afterTwoHours).toEqual(["long"]);
    yield* Effect.promise(() => vi.advanceTimersByTimeAsync(6 * 3_600_000));
    const afterEightHours = yield* h.watchIds;
    expect(afterEightHours).toEqual([]);
  }),
);
