import { Cause, DateTime, Effect, Latch, Schema, Stream } from "effect";

import { Failed, type RunCode } from "../code/code.ts";
import { Health, type EventType, type Event, type SourceError } from "../source/contract.ts";
import { Feeds } from "./feeds.ts";

// OpenCode ends an event stream after three of these pass without a notification.
export const HEARTBEAT_MS = 20_000;

export type Notification =
  | { readonly type: "active" | "heartbeat" }
  | {
      readonly type: "event";
      readonly eventId: string;
      readonly name: string;
      readonly timestamp: string;
      readonly data: Schema.Json;
    }
  | { readonly type: "error" | "terminated"; readonly reason: string };

class StepFailed extends Schema.TaggedError<StepFailed, { readonly brand: unique symbol }>()(
  "Watch.StepFailed",
  {
    message: Schema.String,
  },
) {}

export interface Delivery {
  /** Ends the watch with the reason it succeeds with. */
  readonly until?: Effect.Effect<string>;
  readonly runCode?: RunCode;
  readonly notify: (notification: Notification) => Effect.Effect<void>;
}

interface WatchRunOptions extends Delivery {
  readonly eventType: EventType;
  readonly params: Schema.JsonObject;
  readonly eventTimeoutSeconds: number;
}

const messageOf = (cause: Cause.Cause<unknown>): string => {
  const failure = Cause.squash(cause);
  return failure instanceof Failed ? failure.message : String(failure);
};

export const runWatch = Effect.fn("Watch.run")(function* (
  options: WatchRunOptions,
): Effect.fn.Return<string, SourceError, Feeds.Service> {
  const feeds = yield* Feeds.Service;
  const announce = Health.$match({
    Live: () => options.notify({ type: "active" }),
    Degraded: ({ reason }) => options.notify({ type: "error", reason }),
  });
  const deliver = Effect.fnUntraced(function* (input: Event) {
    const occurredAt = input.occurredAt ?? (yield* DateTime.now);
    const eventId = input.id ?? `local-${crypto.randomUUID()}`;
    const timestamp = DateTime.formatIso(occurredAt);
    const name = options.eventType.name;
    let data: Schema.Json = input.payload;
    if (options.runCode) {
      data = yield* options.runCode({ eventId, timestamp, data }).pipe(
        Effect.timeout(`${options.eventTimeoutSeconds} seconds`),
        Effect.catchCause(
          Effect.fnUntraced(function* (cause) {
            if (Cause.hasInterruptsOnly(cause)) return yield* Effect.interrupt;
            yield* Effect.logWarning("Event step failed").pipe(
              Effect.annotateLogs({ event: name, eventId }),
            );
            return yield* new StepFailed({
              message: `code failed on ${eventId}: ${messageOf(cause)}`,
            });
          }),
        ),
      );
      if (data === null) return;
    }
    yield* options.notify({ type: "event", eventId, name, timestamp, data });
  });
  const session = Effect.gen(function* () {
    const feed = yield* feeds.acquire({
      eventType: options.eventType,
      params: options.params,
    });
    const events = options.eventType.watch
      ? yield* options.eventType.watch(options.params, feed.events)
      : feed.events;
    const firstHealthAnnounced = yield* Latch.make();
    return yield* Effect.raceFirst(
      events.pipe(
        Stream.runForEach((event) => firstHealthAnnounced.whenOpen(deliver(event))),
        Effect.as("Events stopped arriving. Arm a new watch"),
        Effect.catch((failure) => Effect.succeed(failure.message)),
      ),
      feed.health.pipe(
        Stream.runForEach((value) =>
          announce(value).pipe(Effect.andThen(firstHealthAnnounced.open)),
        ),
        Effect.andThen(Effect.never),
      ),
    );
  });
  const heartbeat = Effect.sleep(HEARTBEAT_MS).pipe(
    Effect.andThen(options.notify({ type: "heartbeat" })),
    Effect.forever,
  );
  const reason = yield* Effect.raceAllFirst([
    options.until ?? Effect.never,
    Effect.scoped(session),
    heartbeat,
  ]);
  yield* options.notify({ type: "terminated", reason });
  return reason;
});
