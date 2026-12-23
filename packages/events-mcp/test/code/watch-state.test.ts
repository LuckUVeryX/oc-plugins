import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { expect } from "vitest";

import { scopedConnection } from "../support.ts";

it.live("keeps per-watch state between events and rejects state over 64 KB", () =>
  Effect.gen(function* watchState() {
    const h = yield* scopedConnection({ harness: "claude" });

    yield* h.watch(
      "memory",
      "const previous = await tools.watch.state.get(); await tools.watch.state.set((previous ?? 0) + 1); return { previous }",
    );
    h.publish({ eventId: "first", payload: {} });
    h.publish({ eventId: "second", payload: {} });
    yield* h.nextWake;
    yield* h.nextWake;
    expect(h.channel).toHaveLength(2);

    const previous = yield* Schema.decodeEffect(
      Schema.Array(Schema.Struct({ content: Schema.fromJsonString(Schema.Json) })),
    )(h.channel);

    expect(previous).toEqual([{ content: { previous: null } }, { content: { previous: 1 } }]);

    yield* h.watch(
      "too-big",
      'await tools.watch.state.set({ text: "x".repeat(70000) }); return null',
    );
    h.publish({ eventId: "oversized", payload: {} });

    const oversized = yield* h.nextWake.pipe(
      Effect.repeat({ until: (wake) => wake.meta?.["watch_id"] === "too-big" }),
    );

    expect(oversized.content).toContain("65536");
    expect(oversized.content).toContain("code failed on oversized:");
  }),
);
