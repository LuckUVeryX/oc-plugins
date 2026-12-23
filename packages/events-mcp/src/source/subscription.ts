import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import type { Health, SourceError } from "./contract.ts";

export const makeSubscription = Effect.fnUntraced(function* makeSubscription(initial: Health) {
  const run = yield* FiberSet.makeRuntime();
  const health = yield* SubscriptionRef.make(initial);
  const ready = yield* Deferred.make<undefined, SourceError>();
  const terminal = yield* Deferred.make<never, SourceError>();

  return {
    run,
    setHealth: (next: Health) => health.pipe(SubscriptionRef.set(next), run),
    ready: Deferred.await(ready),
    settle: () => Deferred.doneUnsafe(ready, Effect.undefined),
    fail: (error: SourceError) => {
      Deferred.doneUnsafe(terminal, Effect.fail(error));
      Deferred.doneUnsafe(ready, Effect.fail(error));
    },
    subscribe: Effect.fnUntraced(function* subscribe<A>(channel: PubSub.PubSub<A>) {
      const subscription = yield* PubSub.subscribe(channel);

      return {
        events: Stream.fromSubscription(subscription).pipe(
          Stream.merge(terminal.pipe(Deferred.await, Stream.fromEffect)),
        ),
        health: SubscriptionRef.changes(health),
      };
    }),
  };
});
