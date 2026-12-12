import { Plugin } from "@opencode/plugin/effect";
import type { SessionID } from "@opencode/schema/session-id";
import { Duration, Effect, FiberMap, HashMap, Option, Ref, Schema, Scope, Stream } from "effect";

const Options = Schema.Struct({
  idleMinutes: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)).pipe(
    Schema.withDecodingDefault(Effect.succeed(54)),
  ),
  minTokens: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)).pipe(
    Schema.withDecodingDefault(Effect.succeed(200_000)),
  ),
});

interface Options extends Schema.Schema.Type<typeof Options> {}

export default Plugin.define({
  id: "oc-idle",
  effect: (ctx) =>
    Effect.gen(function* () {
      const rawOptions = ctx.options;
      const options: Options = yield* Schema.decodeEffect(Options)(rawOptions).pipe(Effect.orDie);
      const pluginScope = yield* Scope.Scope;

      const sessions = yield* Ref.make(HashMap.empty<SessionID, "eligible" | "compacting">());
      const timers = yield* FiberMap.make<SessionID>();

      const canCompact = (sessionID: SessionID) =>
        Effect.map(Ref.get(sessions), (states) =>
          Option.contains(HashMap.get(states, sessionID), "eligible"),
        );

      const schedule = Effect.fn("oc-idle.schedule")(function* (sessionID: SessionID) {
        yield* FiberMap.remove(timers, sessionID);
        if (!(yield* canCompact(sessionID))) return;
        yield* FiberMap.run(
          timers,
          sessionID,
          Effect.gen(function* () {
            if (!(yield* canCompact(sessionID))) return;
            const session = yield* ctx.session.get({ sessionID });
            if (session.parentID) return;

            const claimed = yield* Ref.modify(sessions, (states) =>
              Option.contains(HashMap.get(states, sessionID), "eligible")
                ? [true, HashMap.remove(states, sessionID)]
                : [false, states],
            );
            if (claimed) yield* ctx.session.compact({ sessionID });
          }).pipe(
            Effect.catch((e) => Effect.logError("oc-idle compaction failed", { sessionID, e })),
            Effect.forkIn(pluginScope),
            Effect.delay(Duration.minutes(options.idleMinutes)),
          ),
        );
      });

      yield* ctx.event
        .subscribe({
          types: [
            "session.step.ended",
            "session.execution.succeeded",
            "session.execution.failed",
            "session.execution.interrupted",
            "session.inbox.enqueued",
            "session.execution.started",
            "session.compaction.started",
            "session.compaction.ended",
            "session.compaction.failed",
            "session.deleted",
          ],
        })
        .pipe(
          Stream.runForEach((event) => {
            const { sessionID } = event.data;
            switch (event.type) {
              case "session.step.ended": {
                const { input, output, cache } = event.data.tokens;
                const total = input + output + cache.read + cache.write;
                return Ref.update(sessions, (states) => {
                  if (Option.contains(HashMap.get(states, sessionID), "compacting")) return states;
                  return total > options.minTokens
                    ? HashMap.set(states, sessionID, "eligible")
                    : HashMap.remove(states, sessionID);
                });
              }
              case "session.execution.succeeded":
              case "session.execution.failed":
              case "session.execution.interrupted":
                return schedule(sessionID);
              case "session.inbox.enqueued":
              case "session.execution.started":
                return FiberMap.remove(timers, sessionID);
              case "session.compaction.started":
                return Effect.gen(function* () {
                  yield* FiberMap.remove(timers, sessionID);
                  yield* Ref.update(sessions, (states) =>
                    HashMap.set(states, sessionID, "compacting"),
                  );
                });
              case "session.compaction.ended":
              case "session.compaction.failed":
              case "session.deleted":
                return Effect.gen(function* () {
                  yield* Ref.update(sessions, HashMap.remove(sessionID));
                  yield* FiberMap.remove(timers, sessionID);
                });
            }
          }),
          Effect.catch((e) => Effect.logError("oc-idle event listener stopped", { e })),
          Effect.forkScoped(),
        );
    }),
});
