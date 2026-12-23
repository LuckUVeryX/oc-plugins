import { expect, it, vi } from "@effect/vitest";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { scopedConnection } from "../support.ts";

it.live("stops a watch whose wake exceeds the cap", () =>
  Effect.gen(function* eventSize() {
    const h = yield* scopedConnection({ harness: "claude" });

    const timestamp = yield* DateTime.now.pipe(Effect.map(DateTime.formatIso));
    const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Json));
    const empty = yield* encode({ id: "size", timestamp, data: "" });
    const overhead = Buffer.byteLength(empty);
    yield* h.watch("fits", `return "x".repeat(${16_384 - overhead})`);
    yield* h.watch("over", `return "x".repeat(${16_385 - overhead})`);
    h.publish({ eventId: "size", occurredAt: timestamp, payload: {} });
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(h.channel).toHaveLength(2);
      }),
    );

    const of = (id: string) =>
      Arr.findFirst(h.channel, (wake) => wake.meta?.["watch_id"] === id).pipe(Option.getOrUndefined)
        ?.content;

    expect(of("fits")).toHaveLength(16_384 - overhead);
    expect(of("over")).toContain("exceeds 16384 bytes");
  }),
);
