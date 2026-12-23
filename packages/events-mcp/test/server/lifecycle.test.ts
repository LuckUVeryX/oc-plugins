import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { vi } from "vitest";

import { SourceName } from "../../src/source/contract.ts";
import type { Source } from "../../src/source/contract.ts";
import { scopedConnection } from "../support.ts";

const blocked: Source = {
  name: SourceName.make("blocked"),
  tools: {},
  events: [
    {
      name: "ping",
      description: "A ping.",
      payload: { type: "object" },
      subscribe: () => Effect.never,
    },
  ],
};

it.live("a watch that expires before its feed is ready returns the reason", () =>
  Effect.gen(function* expires() {
    const h = yield* scopedConnection({ harness: "claude", sources: [blocked] });

    const armed = yield* h.call("watch", {
      event: "blocked.ping",
      id: "expiring",
      code: "return null",
      expiresInSeconds: 1,
    });

    expect(armed).toEqual({ id: "expiring", ended: "Expired" });
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(h.channel).toHaveLength(1);
      }),
    );
    expect(h.channel[0]).toEqual({
      content: "Watch expiring ended: Expired",
      meta: { watch_id: "expiring", event: "blocked.ping" },
    });
  }).pipe(Effect.timeout("8 seconds")),
);

it.live("a rejected Claude wake ends the watch with the delivery failure", () =>
  Effect.gen(function* delivery() {
    const h = yield* scopedConnection({
      harness: "claude",
      transport: (transport) => {
        const send = transport.send.bind(transport);
        let rejected = false;
        transport.send = (message, options) => {
          if (
            !rejected &&
            "method" in message &&
            message.method === "notifications/claude/channel"
          ) {
            rejected = true;

            return Promise.reject(new Error("channel unavailable"));
          }

          return send(message, options);
        };
      },
    });

    yield* h.call("watch", {
      event: "lark.im.message.receive_v1",
      id: "delivery",
      code: "return 'wake'",
    });
    h.publish({ eventId: "one", payload: { message: { chat_id: "oc_one" } } });
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(h.channel).toEqual([
          {
            content: "Watch delivery ended: Wake failed: channel unavailable",
            meta: { watch_id: "delivery", event: "lark.im.message.receive_v1" },
          },
        ]);
      }),
    );
  }),
);

it.effect("a watch reusing an open id fails and leaves the first watch open", () =>
  Effect.gen(function* duplicate() {
    const h = yield* scopedConnection({ harness: "claude" });

    const watch = { event: "lark.im.message.receive_v1", id: "taken", code: "return null" };
    yield* h.call("watch", watch);
    const second = yield* h.callRaw("watch", watch);
    expect(second).toEqual({
      isError: true,
      text: "id is already open in this or another session; choose another id",
    });
    const ids = yield* h.watchIds;
    expect(ids).toEqual(["taken"]);
  }),
);
