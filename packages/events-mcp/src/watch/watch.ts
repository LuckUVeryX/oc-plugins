import * as Cause from "effect/Cause";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Latch from "effect/Latch";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { Failed } from "../code/code.ts";
import type { RunCode } from "../code/code.ts";
import { Health } from "../source/contract.ts";
import type { EventType, Event, SourceError } from "../source/contract.ts";
import * as Feeds from "./feeds.ts";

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
    eventId: Schema.String,
    reason: Schema.String,
  },
) {
  override get message() {
    return `code failed on ${this.eventId}: ${this.reason}`;
  }
}

export interface Delivery {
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

  return Schema.is(Failed)(failure) ? failure.message : String(failure);
};

export const runWatch = Effect.fn("Watch.run")(function* runWatch(
  options: WatchRunOptions,
): Effect.fn.Return<string, SourceError, Feeds.Service> {
  const feeds = yield* Feeds.Service;

  const announce = Health.$match({
    Live: () => options.notify({ type: "active" }),
    Degraded: ({ reason }) => options.notify({ type: "error", reason }),
  });

  const deliver = Effect.fnUntraced(function* deliver(input: Event) {
    const occurredAt = input.occurredAt ?? (yield* DateTime.now);
    const eventId = input.id ?? `local-${yield* Effect.sync(() => SecureRandom.uuidV4Unsafe())}`;
    const timestamp = DateTime.formatIso(occurredAt);
    const { name } = options.eventType;

    const data =
      options.runCode === undefined
        ? input.payload
        : yield* options.runCode({ eventId, timestamp, data: input.payload }).pipe(
            Effect.timeout(`${options.eventTimeoutSeconds} seconds`),
            Effect.catchCause(
              Effect.fnUntraced(function* handleFailure(cause) {
                if (Cause.hasInterruptsOnly(cause)) {
                  return yield* Effect.interrupt;
                }

                yield* Effect.logWarning("Event step failed").pipe(
                  Effect.annotateLogs({ event: name, eventId }),
                );

                return yield* StepFailed.make({ eventId, reason: messageOf(cause) });
              }),
            ),
          );

    if (data === null) {
      return;
    }

    yield* options.notify({ type: "event", eventId, name, timestamp, data });
  });

  const session = Effect.gen(function* session() {
    const feed = yield* feeds.acquire({
      eventType: options.eventType,
      params: options.params,
    });

    const events =
      options.eventType.watch === undefined
        ? feed.events
        : yield* options.eventType.watch(options.params, feed.events);

    const firstHealthAnnounced = yield* Latch.make();

    return yield* Effect.raceFirst(
      events.pipe(
        Stream.runForEach((event) => firstHealthAnnounced.whenOpen(deliver(event))),
        Effect.as("Events stopped arriving. Arm a new watch"),
        Effect.catch((error) => Effect.succeed(error.message)),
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
