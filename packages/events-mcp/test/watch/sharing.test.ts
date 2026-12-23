import { expect, it, vi } from "@effect/vitest";
import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";

import { scopedConnection } from "../support.ts";

const { filter, map } = Arr;

it.live("an event published as the second watch becomes active reaches both watches", () =>
  Effect.gen(function* sharing() {
    const h = yield* scopedConnection({
      transport: (transport) => {
        const send = transport.send.bind(transport);
        let active = 0;
        transport.send = (message, options) => {
          if ("method" in message && message.method === "notifications/events/active") {
            active += 1;

            if (active === 2) {
              h.publish({ eventId: "shared", payload: { message: { chat_id: "oc_shared" } } });
            }
          }

          return send(message, options);
        };
      },
    });

    const ofType = (type: string) =>
      filter(h.notifications, (notification) => notification.type === type);

    yield* h.stream({});
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(ofType("active")).toHaveLength(1);
      }),
    );
    yield* h.stream({});
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(ofType("event")).toHaveLength(2);
      }),
    );
    expect(new Set(map(ofType("event"), (notification) => notification.id))).toEqual(
      new Set(map(ofType("active"), (notification) => notification.id)),
    );
  }),
);
