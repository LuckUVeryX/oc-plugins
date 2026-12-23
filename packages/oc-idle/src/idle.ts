import type { Plugin } from "@opencode/plugin/effect";
import type { SessionID } from "@opencode/schema/session-id";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Function from "effect/Function";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

export class SessionFailure extends Schema.TaggedError<
  SessionFailure,
  { readonly brand: unique symbol }
>()("Idle.SessionFailure", { cause: Schema.Unknown }) {}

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

const eventTypes = [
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
] as const;

export const subscribe = (ctx: Plugin.Context) => ctx.event.subscribe({ types: eventTypes });

type Step = Extract<Stream.Success<ReturnType<typeof subscribe>>, { type: "session.step.ended" }>;

export type IdleEvent =
  | {
      type: Step["type"];
      data: {
        sessionID: SessionID;
        tokens: Pick<Step["data"]["tokens"], "input" | "output" | "cache">;
      };
    }
  | { type: Exclude<(typeof eventTypes)[number], Step["type"]>; data: { sessionID: SessionID } };

interface IdleInput {
  options: Plugin.Context["options"];
  events: Stream.Stream<IdleEvent, unknown>;
  getSession: (
    sessionID: SessionID,
  ) => Effect.Effect<{ readonly parentID?: SessionID | undefined }, SessionFailure>;
  compact: (sessionID: SessionID) => Effect.Effect<void, SessionFailure>;
}

export const start = Effect.fnUntraced(function* start({
  options: rawOptions,
  events,
  getSession,
  compact,
}: IdleInput) {
  const options = yield* Schema.decodeEffect(Options)(rawOptions).pipe(Effect.orDie);
  const pluginScope = yield* Scope.Scope;
  const sessions = new Map<SessionID, SessionState>();

  const cancel = Effect.fnUntraced(function* cancel(sessionID: SessionID) {
    const state = sessions.get(sessionID);

    if (state?.kind !== "scheduled") {
      return;
    }

    sessions.set(sessionID, { kind: "eligible" });
    yield* Fiber.interrupt(state.timer);
  });

  const schedule = Effect.fn("oc-idle.schedule")(function* schedule(sessionID: SessionID) {
    yield* cancel(sessionID);

    if (sessions.get(sessionID)?.kind !== "eligible") {
      return;
    }

    const timer = yield* Effect.gen(function* timer() {
      yield* Effect.sleep(Duration.minutes(options.idleMinutes));
      const session = yield* getSession(sessionID);

      if (session.parentID !== undefined || sessions.get(sessionID)?.kind !== "scheduled") {
        return;
      }

      sessions.delete(sessionID);
      yield* compact(sessionID);
    }).pipe(
      Effect.catch(({ cause: e }) =>
        Effect.logError("oc-idle compaction failed", { sessionID, e }),
      ),
      Effect.forkIn(pluginScope),
    );

    sessions.set(sessionID, { kind: "scheduled", timer });
    timer.addObserver(() => {
      const state = sessions.get(sessionID);

      if (state?.kind === "scheduled" && state.timer === timer) {
        sessions.set(sessionID, { kind: "eligible" });
      }
    });
  });

  yield* events.pipe(
    Stream.runForEach(
      Effect.fnUntraced(function* handleEvent(event) {
        const { sessionID } = event.data;

        switch (event.type) {
          case "session.step.ended": {
            const { input, output, cache } = event.data.tokens;
            const total = input + output + cache.read + cache.write;
            const state = sessions.get(sessionID);

            if (state?.kind === "compacting") {
              return;
            }

            if (total > options.minTokens) {
              if (state === undefined) {
                sessions.set(sessionID, { kind: "eligible" });
              }
            } else {
              yield* cancel(sessionID);
              sessions.delete(sessionID);
            }

            break;
          }

          case "session.execution.succeeded":
          case "session.execution.failed":
          case "session.execution.interrupted": {
            yield* schedule(sessionID);
            break;
          }

          case "session.inbox.enqueued":
          case "session.execution.started": {
            yield* cancel(sessionID);
            break;
          }

          case "session.compaction.started": {
            yield* cancel(sessionID);
            sessions.set(sessionID, { kind: "compacting" });
            break;
          }

          case "session.compaction.ended":
          case "session.compaction.failed":
          case "session.deleted": {
            yield* cancel(sessionID);
            sessions.delete(sessionID);
            break;
          }

          default: {
            Function.absurd(event);
          }
        }
      }),
    ),
    Effect.catch((error) => Effect.logError("oc-idle event listener stopped", { e: error })),
    Effect.forkScoped(),
  );
});
