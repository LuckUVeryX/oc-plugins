import type { ServerCapabilities } from "@modelcontextprotocol/server";
import * as Array from "effect/Array";
import * as Data from "effect/Data";
import type * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import type { Source } from "../source/contract.ts";

export type Send = (notification: {
  readonly method: string;
  readonly params: Schema.JsonObject;
}) => Effect.Effect<void, WakeFailed>;

export class WakeFailed extends Schema.TaggedError<WakeFailed, { readonly brand: unique symbol }>()(
  "Harness.WakeFailed",
  {
    message: Schema.String,
    cause: Schema.optionalKey(Schema.Unknown),
  },
) {}

export interface Wake {
  readonly id: string;
  readonly event: string;
  readonly text: string;
}

interface Common {
  readonly capabilities: ServerCapabilities;
  readonly instructions: (sources: readonly Source[]) => string;
}

interface ToolOptions extends Common {
  readonly watchParams: Schema.Struct<Schema.Struct.Fields>;
  readonly bind: (
    send: Send,
    session: Record<string, Schema.Json>,
  ) => Effect.Effect<(wake: Wake) => Effect.Effect<void, WakeFailed>, WakeFailed>;
}

export type Harness = Data.TaggedEnum<{ Events: Common; Tools: ToolOptions }>;

export const variants = Data.taggedEnum<Harness>();

export type Events = ReturnType<typeof variants.Events>;

export type Tools = ReturnType<typeof variants.Tools>;

export const listEventsInstructions = Array.join(
  [
    "Call list_events to see what this server can watch, with each event's arguments and payload. Arm one with the watch tool. The watch runs its code on each event, and whatever the code returns, unless null, reaches this session.",
    "A watch is live. It sees events from the moment it arms until it expires or you stop it, and nothing older is replayed. Choose an id. The `watches` tool shows the arguments of every open watch, and `unwatch` ends one early.",
    "When plain code cannot tell whether an event deserves a wake, ask the decision model from the code with tools.events.decide.",
    'When a watch ends with "code failed", fix the code and arm a new watch.',
  ],
  "\n\n",
);

export const instructions =
  (options: { readonly arm: string; readonly wakes?: readonly string[] }) =>
  (sources: readonly Source[]): string =>
    Array.join(
      [
        options.arm,
        ...Array.flatMap((source: Source) =>
          source.instructions === undefined ? [] : [source.instructions],
        )(sources),
        ...(options.wakes ?? []),
      ],
      "\n\n",
    );
