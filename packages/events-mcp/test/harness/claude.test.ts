import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { vi } from "vitest";

import { scopedConnection } from "../support.ts";

it.live("Claude receives the watch result and no extra wake on unwatch", () =>
  Effect.gen(function* receiveWake() {
    const h = yield* scopedConnection({ harness: "claude" });
    const listed = yield* h.call("list_events");
    expect(listed).toHaveProperty(
      "events",
      expect.arrayContaining([expect.objectContaining({ name: "lark.im.message.receive_v1" })]),
    );

    const armed = yield* h
      .call("watch", {
        event: "lark.im.message.receive_v1",
        id: "pipeline",
        code: "return 'wake: ' + input.event.data.message.chat_id",
      })
      .pipe(Effect.flatMap(Schema.decodeUnknownEffect(Schema.Struct({ id: Schema.String }))));

    expect(armed.id).toBe("pipeline");
    h.publish({ eventId: "one", payload: { message: { chat_id: "oc_one" } } });
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(h.channel).toHaveLength(1);
      }),
    );
    expect(h.channel[0]).toEqual({
      content: "wake: oc_one",
      meta: { watch_id: "pipeline", event: "lark.im.message.receive_v1" },
    });
    yield* h.call("unwatch", { id: armed.id });
    expect(h.channel).toHaveLength(1);
  }),
);
