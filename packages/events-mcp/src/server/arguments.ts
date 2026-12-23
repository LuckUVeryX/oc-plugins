import * as Array from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";

import { bytes, MAX_CODE_BYTES, MAX_EVENT_BYTES } from "../limits.ts";

export class Invalid extends Schema.TaggedError<Invalid, { readonly brand: unique symbol }>()(
  "Arguments.Invalid",
  {
    reason: Schema.Literals([
      "Schema",
      "Target",
      "UnknownEvent",
      "Cursor",
      "Session",
      "Expiry",
      "DuplicateId",
    ]),
    message: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {}

const WatchId = Schema.NonEmptyString.pipe(Schema.brand("WatchId"));

const WatchCode = Schema.String.check(
  Schema.makeFilter(
    (code) => bytes(code) <= MAX_CODE_BYTES || `code exceeds ${MAX_CODE_BYTES} bytes; shorten it`,
  ),
).pipe(Schema.brand("WatchCode"));

export type Code = typeof WatchCode.Type;

const WatchSeconds = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)).pipe(
  Schema.brand("WatchSeconds"),
);

export const decodeExpiry = ({
  startedAt,
  seconds,
}: {
  readonly startedAt: DateTime.Utc;
  readonly seconds: typeof WatchSeconds.Type;
}) =>
  Schema.decodeEffect(Schema.DateTimeUtcFromMillis)(
    DateTime.toEpochMillis(startedAt) + seconds * 1000,
  ).pipe(
    Effect.mapError((cause) =>
      Invalid.make({ cause, reason: "Expiry", message: "expiresInSeconds is too large" }),
    ),
  );

const Target = Schema.NonEmptyString;

const strict = { onExcessProperty: "error" } as const;

export const inputDocument = (input: Schema.Top) => {
  const { schema, definitions } = Schema.toJsonSchemaDocument(input, strict);

  const document = { required: [], ...schema };

  return Record.isEmptyRecord(definitions) ? document : { ...document, $defs: definitions };
};

export const targetSchemaDocument = (target: { readonly description: string } | undefined) => {
  if (target === undefined) {
    return { type: "object", properties: {}, required: [], additionalProperties: false };
  }

  return inputDocument(
    Schema.Struct({ target: Target.annotate({ description: target.description }) }),
  );
};

export const Unwatch = Schema.Struct({
  id: WatchId.annotate({
    description:
      "The watch to end, as the `watches` tool lists it or as you named it when you armed it.",
  }),
});

export const watchInput = (options: {
  readonly session: Schema.Struct.Fields;
  readonly toolPaths: readonly string[];
  readonly defaultExpiresInSeconds: number;
}) => {
  const tools = Array.join(
    [...options.toolPaths, "tools.watch.state.get", "tools.watch.state.set", "tools.events.decide"],
    ", ",
  );

  return Schema.Struct({
    event: Schema.String.annotate({ description: "The event to watch, from list_events." }),
    id: WatchId.annotate({
      description:
        "Your name for this watch, unique among open watches. The `watches` tool lists it, and `unwatch` takes it.",
    }),
    target: Schema.optionalKey(
      Target.annotate({
        description:
          "A link or shorthand that names the resource, required for events whose list_events entry lists target.",
      }),
    ),
    code: WatchCode.annotate({
      description: `JavaScript that runs for each event and decides whether to wake you. Read the payload at input.event.data and its metadata at input.event.eventId and input.event.timestamp. It can await any of ${tools}. Return null to drop the event, or a string or JSON value to wake you with it. The delivered event is capped at ${MAX_EVENT_BYTES} bytes, so return only what the session needs. One event's code has a time limit, and a slow event delays the ones behind it. Wake on every event with \`return input.event.data\`.`,
    }),
    expiresInSeconds: WatchSeconds.annotate({
      description: `How long the watch stays open, in seconds. When it elapses the watch closes and sends nothing more. Defaults to ${options.defaultExpiresInSeconds} seconds.`,
    }).pipe(Schema.withDecodingDefaultKey(Effect.succeed(options.defaultExpiresInSeconds))),
    ...options.session,
  });
};

export const decode =
  <A>(schema: Schema.Codec<A, unknown>) =>
  (value: Schema.JsonObject) =>
    Schema.decodeEffect(schema)(value, strict).pipe(
      Effect.mapError((issue) => Invalid.make({ reason: "Schema", message: issue.message })),
    );

export const decodeTarget = decode(Schema.Struct({ target: Schema.optionalKey(Target) }));
