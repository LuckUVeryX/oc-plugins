import { Plugin } from "@opencode/plugin/effect";
import type { SessionID } from "@opencode/schema/session-id";
import { Duration, Effect, Fiber, Schema, Scope, Stream } from "effect";

type SessionState =
  | { kind: "eligible" }
  | { kind: "scheduled"; timer: Fiber.Fiber<void> }
  | { kind: "compacting" };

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

      const sessions = new Map<SessionID, SessionState>();

      const cancel = Effect.fnUntraced(function* (sessionID: SessionID) {
        const state = sessions.get(sessionID);
        if (state?.kind !== "scheduled") return;
        sessions.set(sessionID, { kind: "eligible" });
        yield* Fiber.interrupt(state.timer);
      });

      const schedule = Effect.fn("oc-idle.schedule")(function* (sessionID: SessionID) {
        yield* cancel(sessionID);
        if (sessions.get(sessionID)?.kind !== "eligible") return;
        const timer = yield* Effect.gen(function* () {
          yield* Effect.sleep(Duration.minutes(options.idleMinutes));
          const session = yield* ctx.session.get({ sessionID });
          if (session.parentID || sessions.get(sessionID)?.kind !== "scheduled") return;

          // Once admitted, only plugin shutdown can interrupt the request.
          sessions.delete(sessionID);
          yield* ctx.session.compact({ sessionID });
        }).pipe(
          Effect.catch((e) => Effect.logError("oc-idle compaction failed", { sessionID, e })),
          Effect.forkIn(pluginScope),
        );
        sessions.set(sessionID, { kind: "scheduled", timer });
        timer.addObserver(() => {
          const state = sessions.get(sessionID);
          if (state?.kind === "scheduled" && state.timer === timer)
            sessions.set(sessionID, { kind: "eligible" });
        });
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
          Stream.runForEach(
            Effect.fnUntraced(function* (event) {
              const { sessionID } = event.data;
              switch (event.type) {
                case "session.step.ended": {
                  const { input, output, cache } = event.data.tokens;
                  const total = input + output + cache.read + cache.write;
                  const state = sessions.get(sessionID);
                  if (state?.kind === "compacting") return;
                  if (total > options.minTokens) {
                    if (!state) sessions.set(sessionID, { kind: "eligible" });
                  } else {
                    yield* cancel(sessionID);
                    sessions.delete(sessionID);
                  }
                  return;
                }
                case "session.execution.succeeded":
                case "session.execution.failed":
                case "session.execution.interrupted":
                  return yield* schedule(sessionID);
                case "session.inbox.enqueued":
                case "session.execution.started":
                  return yield* cancel(sessionID);
                case "session.compaction.started":
                  yield* cancel(sessionID);
                  sessions.set(sessionID, { kind: "compacting" });
                  return;
                case "session.compaction.ended":
                case "session.compaction.failed":
                case "session.deleted":
                  yield* cancel(sessionID);
                  sessions.delete(sessionID);
                  return;
              }
            }),
          ),
          Effect.catch((e) => Effect.logError("oc-idle event listener stopped", { e })),
          Effect.forkScoped(),
        );
    }),
});
