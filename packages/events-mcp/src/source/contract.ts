import type { Tool as CodeModeTool } from "@opencode/codemode";
import type * as DateTime from "effect/DateTime";
import type * as Effect from "effect/Effect";
import type * as JsonSchema from "effect/JsonSchema";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import type * as Stream from "effect/Stream";

import type { Rejected } from "./rejected.ts";
import type { HealthState, SourceName as SourceNameSchema } from "./schemas.ts";
import type { Unavailable } from "./unavailable.ts";

export { Rejected } from "./rejected.ts";

export { Unavailable } from "./unavailable.ts";

export type SourceName = typeof SourceNameSchema.Type;

export type Health = HealthState;

export { Health, SourceName } from "./schemas.ts";

export const Secret = Schema.RedactedFromValue(Schema.Trim.check(Schema.isNonEmpty()));

export interface Event {
  readonly id?: string;
  readonly occurredAt?: DateTime.Utc;
  readonly payload: Schema.JsonObject;
}

export type SourceError = Rejected | Unavailable;

export interface Feed {
  readonly events: Stream.Stream<Event, SourceError>;

  readonly health: Stream.Stream<Health>;
}

export interface EventType {
  readonly name: string;
  readonly description: string;
  readonly payload: JsonSchema.JsonSchema;

  readonly recipe?: { readonly Events: string; readonly Tools: string } | undefined;

  readonly target?:
    | {
        readonly description: string;
        readonly resolve: (target: string) => Effect.Effect<Schema.JsonObject, SourceError>;
      }
    | undefined;

  readonly subscribe: (params: Schema.JsonObject) => Effect.Effect<Feed, SourceError, Scope.Scope>;
  readonly watch?: (
    params: Schema.JsonObject,
    events: Stream.Stream<Event, SourceError>,
  ) => Effect.Effect<Stream.Stream<Event, SourceError>, SourceError, Scope.Scope>;
}

export class ToolError extends Schema.TaggedError<ToolError, { readonly brand: unique symbol }>()(
  "Tool.Failed",
  {
    message: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {}

export interface Tool {
  readonly description: string;
  readonly inputSchema: JsonSchema.JsonSchema;
  readonly run: (
    input: Parameters<CodeModeTool.ExecuteFn>[0],
  ) => Effect.Effect<Schema.Json, ToolError>;
}

export interface Source {
  readonly name: SourceName;
  readonly tools: Readonly<Record<string, Tool>>;
  readonly events: readonly EventType[];
  readonly instructions?: string;
}
