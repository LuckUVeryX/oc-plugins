import { Effect, Schema } from "effect";

import { MAX_EVENT_BYTES } from "../limits.ts";

export class Invalid extends Schema.TaggedError<Invalid, { readonly brand: unique symbol }>()(
  "Arguments.Invalid",
  {
    message: Schema.String,
  },
) {}

const WatchId = Schema.NonEmptyString.pipe(Schema.brand("WatchId"));

const Target = Schema.NonEmptyString;
const strict = { onExcessProperty: "error" } as const;

export const inputDocument = (input: Schema.Top) => {
  const { schema, definitions } = Schema.toJsonSchemaDocument(input, strict);
  return {
    required: [],
    ...schema,
    ...(Object.keys(definitions).length === 0 ? {} : { $defs: definitions }),
  };
};

export const targetSchemaDocument = (target: { readonly description: string } | undefined) => {
  // Effect's empty Struct accepts any non-null value. MCP needs a closed object.
  if (!target) return { type: "object", properties: {}, required: [], additionalProperties: false };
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

export const watchInput = (
  session: Schema.Struct.Fields,
  options: {
    readonly toolPaths: ReadonlyArray<string>;
    readonly defaultExpiresInSeconds: number;
  },
) => {
  const tools = [
    ...options.toolPaths,
    "tools.watch.state.get",
    "tools.watch.state.set",
    "tools.events.decide",
  ].join(", ");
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
    code: Schema.String.annotate({
      description: `JavaScript that runs for each event and decides whether to wake you. Read the payload at input.event.data and its metadata at input.event.eventId and input.event.timestamp. It can await any of ${tools}. Return null to drop the event, or a string or JSON value to wake you with it. The delivered event is capped at ${MAX_EVENT_BYTES} bytes, so return only what the session needs. One event's code has a time limit, and a slow event delays the ones behind it. Wake on every event with \`return input.event.data\`.`,
    }),
    expiresInSeconds: Schema.optionalKey(
      Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)).annotate({
        description: `How long the watch stays open, in seconds. When it elapses the watch closes and sends nothing more. Defaults to ${options.defaultExpiresInSeconds} seconds.`,
      }),
    ),
    ...session,
  });
};

export const decode =
  <A>(schema: Schema.Codec<A, unknown>) =>
  (value: unknown) =>
    Schema.decodeUnknownEffect(schema)(value, strict).pipe(
      Effect.mapError((issue) => new Invalid({ message: issue.message })),
    );

export const decodeTarget = decode(Schema.Struct({ target: Schema.optionalKey(Target) }));
