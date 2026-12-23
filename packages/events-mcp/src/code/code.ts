import { CodeMode, Tool } from "@opencode/codemode";
import { flow } from "effect";
import * as Effect from "effect/Effect";
import * as Record from "effect/Record";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";

import { DecideInput } from "../decision/decision-model.ts";
import type { Decide } from "../decision/decision-model.ts";
import { bytes, MAX_CODE_BYTES, MAX_EVENT_BYTES } from "../limits.ts";
import { ToolError } from "../source/contract.ts";
import type { Source, Tool as SourceTool } from "../source/contract.ts";
import * as SourceTools from "../source/tool.ts";
import { StateTooLarge } from "./state-too-large.ts";

export class Failed extends Schema.TaggedError<Failed, { readonly brand: unique symbol }>()(
  "Code.Failed",
  {
    reason: Schema.Literals(["Execution", "Truncated", "Oversized"]),
    message: Schema.String,
  },
) {}

export interface WatchEvent {
  readonly eventId: string;
  readonly timestamp: string;
  readonly data: Schema.JsonObject;
}

export type RunCode = (event: WatchEvent) => Effect.Effect<Schema.Json, Failed>;

const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Json));

export interface WatchState {
  readonly get: Effect.Effect<Schema.Json>;
  readonly set: (value: Schema.Json) => Effect.Effect<Schema.Json, StateTooLarge>;
}

export const makeWatchState: Effect.Effect<WatchState> = Effect.gen(function* makeWatchState() {
  const value = yield* Ref.make<Schema.Json>(null);

  return {
    get: Ref.get(value),
    set: Effect.fnUntraced(function* set(next: Schema.Json) {
      const encoded = yield* encodeJson(next).pipe(Effect.orDie);
      const size = bytes(encoded);

      if (size > MAX_CODE_BYTES) {
        return yield* StateTooLarge.make({ limit: MAX_CODE_BYTES });
      }

      yield* Ref.set(value, next);

      return next;
    }),
  };
});

const codeModeTool = flow(
  (tool: SourceTool): Tool.Options<SourceTool["inputSchema"], typeof Schema.Json> => ({
    description: tool.description,
    input: tool.inputSchema,
    output: Schema.Json,
    execute: (input) => tool.run(input).pipe(Effect.mapError(({ message }) => message)),
  }),
  Tool.make,
);

const stateGet = (state: WatchState) =>
  codeModeTool(
    SourceTools.makeTool({
      description:
        "Read this watch's own JSON memory, which starts as null. Use it to carry state between events, such as the newest note id you handled.",
      input: Schema.Struct({}),
      run: () => state.get,
    }),
  );

const stateSet = (state: WatchState) =>
  codeModeTool(
    SourceTools.makeTool({
      description: `Replace this watch's own JSON memory and return the new value. It holds up to ${MAX_CODE_BYTES / 1024} KB and lasts only as long as the watch.`,
      input: Schema.Json,
      run: (value) =>
        state
          .set(value)
          .pipe(Effect.mapError((cause) => ToolError.make({ message: cause.message, cause }))),
    }),
  );

export const decideTool = (decide: Decide): SourceTool =>
  SourceTools.makeTool({
    description:
      "Judge a payload that plain code cannot settle, such as whether a message is a real request. Send text or JSON input and one or more named questions of type predicate, choice, or score. Check each answer's type before reading its probability. A question can return an error instead. One call is one model request.",
    input: DecideInput,
    run: (input) =>
      decide(input).pipe(
        Effect.mapError((cause) => ToolError.make({ message: cause.message, cause })),
      ),
  });

export const makeRunCode = (options: {
  readonly code: string;
  readonly sources: readonly Source[];
  readonly state: WatchState;
  readonly decide: Decide;
}): RunCode => {
  const runtime = CodeMode.make({
    tools: {
      watch: { state: { get: stateGet(options.state), set: stateSet(options.state) } },
      ...Record.fromIterableWith(options.sources, (source) => [
        source.name,
        Record.map(codeModeTool)(source.tools),
      ]),
      events: { decide: codeModeTool(decideTool(options.decide)) },
    },
    limits: { maxOutputBytes: MAX_CODE_BYTES },
  });

  return Effect.fn("Code.run")(function* run(event: WatchEvent) {
    const result = yield* runtime.execute(options.code, { input: { event: { ...event } } });

    if (!result.ok) {
      return yield* Failed.make({
        reason: "Execution",
        message: `${result.error.kind}: ${result.error.message}`,
      });
    }

    if (result.truncated === true) {
      return yield* Failed.make({ reason: "Truncated", message: "Truncated" });
    }

    const encoded = yield* encodeJson({
      id: event.eventId,
      timestamp: event.timestamp,
      data: result.value,
    }).pipe(Effect.orDie);

    if (bytes(encoded) > MAX_EVENT_BYTES) {
      return yield* Failed.make({
        reason: "Oversized",
        message: `the delivered event exceeds ${MAX_EVENT_BYTES} bytes; return less`,
      });
    }

    return result.value;
  });
};
