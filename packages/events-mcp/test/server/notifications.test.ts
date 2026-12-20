import { Effect, Stream } from "effect";
import { expect, test } from "vitest";

import { Health, Rejected, type SourceError, Unavailable } from "../../src/source/contract.ts";
import { Feeds } from "../../src/watch/feeds.ts";
import { runWatch } from "../../src/watch/watch.ts";
import { connect } from "../support.ts";

// OpenCode treats -32024 as a permanent rejection and retries -32603 as a transient failure.
const subscribeOnce = async (error: SourceError) => {
  const h = await connect({ otherSubscribeError: error });
  try {
    return await h.stream({}, "other.ping").done;
  } finally {
    await h.close();
  }
};

test("a rejected feed answers with the permanent code", async () => {
  expect(
    await subscribeOnce(new Rejected({ message: "The token cannot read that project" })),
  ).toMatchObject({
    code: -32024,
    message: "The token cannot read that project",
  });
});

test("an unavailable feed answers with the transient code", async () => {
  expect(await subscribeOnce(new Unavailable({ message: "GitLab is restarting" }))).toMatchObject({
    code: -32603,
  });
});

test("announces active before delivering the first event of a short stream", async () => {
  const types: Array<string> = [];
  const reason = await Effect.runPromise(
    runWatch({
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
    }).pipe(Effect.provide(Feeds.layer)),
  );
  expect(reason).toBe("Events stopped arriving. Arm a new watch");
  expect(types).toEqual(["active", "event", "terminated"]);
});
