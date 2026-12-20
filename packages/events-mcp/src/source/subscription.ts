import { Deferred, Effect, FiberSet, PubSub, Stream, SubscriptionRef } from "effect";

import type { Health, SourceError } from "./contract.ts";

export const makeSubscription = (initial: Health) =>
  Effect.gen(function* () {
    const run = yield* FiberSet.makeRuntime();
    const health = yield* SubscriptionRef.make(initial);
    const ready = yield* Deferred.make<void, SourceError>();
    const terminal = yield* Deferred.make<never, SourceError>();
    return {
      run,
      setHealth: (next: Health) => run(SubscriptionRef.set(health, next)),
      ready: Deferred.await(ready),
      settle: () => Deferred.doneUnsafe(ready, Effect.void),
      fail(error: SourceError) {
        // A failure can arrive before acquisition finishes or after subscribers start reading.
        Deferred.doneUnsafe(terminal, Effect.fail(error));
        Deferred.doneUnsafe(ready, Effect.fail(error));
      },
      subscribe: <A>(channel: PubSub.PubSub<A>) =>
        Effect.gen(function* () {
          const subscription = yield* PubSub.subscribe(channel);
          return {
            events: Stream.fromSubscription(subscription).pipe(
              Stream.merge(Stream.fromEffect(Deferred.await(terminal))),
            ),
            health: SubscriptionRef.changes(health),
          };
        }),
    };
  });
