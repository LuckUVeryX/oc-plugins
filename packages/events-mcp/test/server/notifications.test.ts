import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import { Health, Rejected, Unavailable } from "../../src/source/contract.ts";
import type { SourceError } from "../../src/source/contract.ts";
import { Feeds } from "../../src/watch/feeds.ts";
import { runWatch } from "../../src/watch/watch.ts";
import { scopedConnection } from "../support.ts";

const subscribeOnce = Effect.fnUntraced(function* subscribeOnce(otherSubscribeError: SourceError) {
  const h = yield* scopedConnection({ otherSubscribeError });

  return yield* (yield* h.stream({}, "other.ping")).done;
});

it.effect("a rejected feed answers with the permanent code", () =>
  Effect.gen(function* rejected() {
    const response = yield* subscribeOnce(
      Rejected.make({ message: "The token cannot read that project" }),
    );

    expect(response).toMatchObject({
      code: -32_024,
      message: "The token cannot read that project",
    });
  }),
);

it.effect("an unavailable feed answers with the transient code", () =>
  Effect.gen(function* unavailable() {
    const response = yield* subscribeOnce(Unavailable.make({ message: "GitLab is restarting" }));
    expect(response).toMatchObject({
      code: -32_603,
    });
  }),
);

it.effect("announces active before delivering the first event of a short stream", () =>
  Effect.gen(function* shortStream() {
    const types: string[] = [];

    const feeds = yield* Layer.build(Feeds.layer);

    const reason = yield* runWatch({
      eventType: {
        name: "tick",
        description: "A tick.",
        payload: {},
        subscribe: () =>
          Effect.succeed({
            events: Stream.succeed({ id: "one", payload: {} }),
            health: Stream.succeed(Health.Live()),
          }),
      },
      params: {},
      eventTimeoutSeconds: 30,
      notify: (n) => Effect.sync(() => types.push(n.type)),
    }).pipe(Effect.provide(feeds));

    expect(reason).toBe("Events stopped arriving. Arm a new watch");
    expect(types).toEqual(["active", "event", "terminated"]);
  }),
);
